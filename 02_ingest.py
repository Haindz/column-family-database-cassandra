import time
from collections import defaultdict
from datetime import datetime
import pandas as pd
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.concurrent import execute_concurrent, execute_concurrent_with_args
from cassandra.query import BatchStatement, BatchType, ConsistencyLevel

# Pemetaan 26 kolom sensor ke (channel_id, metric, unit) sesuai satuan asli dataset
CHANNEL_MAP = {
    "Appliances": ("Appliances", "energy_use", "Wh"),
    "lights": ("lights", "energy_use", "Wh"),
    **{f"T{i}": (f"T{i}", "temperature", "Celsius") for i in range(1, 10)},
    **{f"RH_{i}": (f"RH_{i}", "humidity", "%") for i in range(1, 10)},
    "T_out": ("weather_chievres", "temperature", "Celsius"),
    "Press_mm_hg": ("weather_chievres", "pressure", "mm Hg"),
    "RH_out": ("weather_chievres", "humidity", "%"),
    "Windspeed": ("weather_chievres", "windspeed", "m/s"),
    "Visibility": ("weather_chievres", "visibility", "km"),
    "Tdewpoint": ("weather_chievres", "dewpoint", "Celsius"),
}


def init_schema(session, cql_path="schema.cql"):
    with open(cql_path, "r", encoding="utf-8") as f:
        statements = [s.strip() for s in f.read().split(";") if s.strip()]
    for stmt in statements:
        session.execute(stmt)
    session.set_keyspace("smart_building")


def build_grouped_records(df_subset):
    history_grouped = defaultdict(list)
    metric_grouped = defaultdict(list)
    latest_map = {}
    total_measurements = 0

    for row in df_subset.itertuples(index=False):
        ts = datetime.strptime(row.date, "%Y-%m-%d %H:%M:%S")
        day_str = row.date[:10]
        row_dict = row._asdict()

        for col, (channel_id, metric, unit) in CHANNEL_MAP.items():
            val = float(row_dict[col])
            history_grouped[(channel_id, day_str)].append(
                (channel_id, day_str, ts, metric, val, unit, col)
            )
            metric_grouped[(metric, day_str)].append(
                (metric, day_str, ts, channel_id, val, unit, col)
            )
            latest_map[(channel_id, metric)] = (channel_id, metric, ts, val, unit, col)
            total_measurements += 1

    latest_params = list(latest_map.values())
    return history_grouped, metric_grouped, latest_params, total_measurements


def make_partition_batches(grouped_rows, prep_stmt, chunk_size=25):
    batches = []
    for rows in grouped_rows.values():
        for i in range(0, len(rows), chunk_size):
            batch = BatchStatement(
                batch_type=BatchType.UNLOGGED,
                consistency_level=ConsistencyLevel.LOCAL_ONE,
            )
            for r in rows[i : i + chunk_size]:
                batch.add(prep_stmt, r)
            batches.append(batch)
    return batches


def execute_batches_with_retry(session, batches, concurrency=24, max_retries=3):
    pending = batches
    for attempt in range(1, max_retries + 1):
        tasks = [(b, ()) for b in pending]
        results = execute_concurrent(
            session, tasks, concurrency=concurrency, raise_on_first_error=False
        )
        failed = [
            pending[idx]
            for idx, (success, _) in enumerate(results)
            if not success
        ]
        if not failed:
            return
        if attempt == max_retries:
            raise RuntimeError(f"Gagal menulis {len(failed)} batch setelah {max_retries} percobaan.")
        time.sleep(1.5 * attempt)
        pending = failed


def run_ingest(session, hist_grouped, met_grouped, latest_params, total_measurements, prep_stmts):
    prep_hist, prep_metric, prep_latest = prep_stmts
    hist_batches = make_partition_batches(hist_grouped, prep_hist, chunk_size=25)
    met_batches = make_partition_batches(met_grouped, prep_metric, chunk_size=25)

    total_ops = (total_measurements * 2) + len(latest_params)

    t0 = time.perf_counter()
    execute_batches_with_retry(session, hist_batches, concurrency=24)
    execute_batches_with_retry(session, met_batches, concurrency=24)
    execute_concurrent_with_args(session, prep_latest, latest_params, concurrency=16)
    elapsed = time.perf_counter() - t0

    return total_ops, elapsed


def main():
    df = pd.read_csv("data/energydata_complete.csv").sort_values("date").reset_index(drop=True)

    profile = ExecutionProfile(
        request_timeout=60.0,
        consistency_level=ConsistencyLevel.LOCAL_ONE,
    )
    cluster = Cluster(
    ["127.0.0.1"],
    port=9042,
    connect_timeout=15,
    execution_profiles={EXEC_PROFILE_DEFAULT: profile},
)

    session = cluster.connect()
    init_schema(session)

    prep_hist = session.prepare("""
        INSERT INTO history_by_channel_day (channel_id, day, ts, metric, value, unit, source_column)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """)
    prep_metric = session.prepare("""
        INSERT INTO measurements_by_metric_day (metric, day, ts, channel_id, value, unit, source_column)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """)
    prep_latest = session.prepare("""
        INSERT INTO latest_by_channel (channel_id, metric, ts, value, unit, source_column)
        VALUES (?, ?, ?, ?, ?, ?)
    """)
    prep_stmts = (prep_hist, prep_metric, prep_latest)

    print("=== BENCHMARK LAJU TULIS (INGEST THROUGHPUT) ===")
    subsets = [1000, 5000, len(df)]

    for n_rows in subsets:
        for tbl in ["latest_by_channel", "history_by_channel_day", "measurements_by_metric_day"]:
            session.execute(f"TRUNCATE {tbl}")

        df_sub = df.iloc[:n_rows]
        hist_g, met_g, lat_p, total_m = build_grouped_records(df_sub)
        total_ops, elapsed = run_ingest(
            session, hist_g, met_g, lat_p, total_m, prep_stmts
        )
        throughput = total_ops / elapsed

        print(
            f"Subset {n_rows:>6,} baris CSV | "
            f"Pengukuran: {total_m:>7,} | "
            f"Total Insert (3 tabel): {total_ops:>9,} | "
            f"Waktu: {elapsed:>6.2f} dtk | "
            f"Throughput: {throughput:>8,.0f} ops/dtk"
        )

    print("\n=== VALIDASI DATA HASIL IMPOR (FULL DATASET) ===")
    c_latest = session.execute("SELECT COUNT(*) FROM latest_by_channel").one()[0]
    c_hist = session.execute("SELECT COUNT(*) FROM history_by_channel_day").one()[0]
    c_metric = session.execute("SELECT COUNT(*) FROM measurements_by_metric_day").one()[0]

    print(f"Target pengukuran sumber      : {len(df) * len(CHANNEL_MAP):,} baris")
    print(f"Tabel history_by_channel_day  : {c_hist:,} baris")
    print(f"Tabel measurements_by_metric  : {c_metric:,} baris")
    print(f"Tabel latest_by_channel       : {c_latest:,} baris (26 kanal x metric)")

    cluster.shutdown()


if __name__ == "__main__":
    main()
