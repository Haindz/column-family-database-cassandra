import statistics
import time
from datetime import datetime
import pandas as pd
from cassandra import WriteTimeout
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.query import ConsistencyLevel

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


def timed_runs(fn, runs=5):
    latencies_ms = []
    last_result = None
    for _ in range(runs):
        t0 = time.perf_counter()
        last_result = fn()
        latencies_ms.append((time.perf_counter() - t0) * 1000.0)
    return statistics.mean(latencies_ms), max(latencies_ms), last_result


def main():
    df = pd.read_csv("data/energydata_complete.csv").sort_values("date").reset_index(drop=True)
    df["day"] = df["date"].str[:10]

    days = sorted(df["day"].unique().tolist())
    unique_channels = sorted({ch for ch, _, _ in CHANNEL_MAP.values()})
    unique_metrics = sorted({m for _, m, _ in CHANNEL_MAP.values()})

    day_counts = df.groupby("day").size()
    sparse_day = day_counts.idxmin()
    full_day = day_counts.idxmax()
    mid_day = days[len(days) // 2]

    profile = ExecutionProfile(
        request_timeout=30.0,
        consistency_level=ConsistencyLevel.LOCAL_ONE,
    )
    cluster = Cluster(
        ["127.0.0.1"],
        port=9042,
        connect_timeout=15,
        control_connection_timeout=30,
        execution_profiles={EXEC_PROFILE_DEFAULT: profile},
    )
    session = cluster.connect("smart_building")

    # 1. Validasi jumlah baris per partisi (menghindari full table scan)
    print("=== 1. VALIDASI JUMLAH BARIS PER PARTISI ===")
    target_total = len(df) * len(CHANNEL_MAP)
    c_latest = session.execute("SELECT COUNT(*) FROM latest_by_channel").one()[0]

    prep_cnt_hist = session.prepare(
        "SELECT COUNT(*) FROM history_by_channel_day WHERE channel_id = ? AND day = ?"
    )
    hist_keys = [(ch, d) for ch in unique_channels for d in days]
    hist_results = execute_concurrent_with_args(
        session, prep_cnt_hist, hist_keys, concurrency=16, raise_on_first_error=True
    )
    hist_counts = {
        key: res.one()[0] for key, (ok, res) in zip(hist_keys, hist_results) if ok
    }
    total_hist = sum(hist_counts.values())

    prep_cnt_met = session.prepare(
        "SELECT COUNT(*) FROM measurements_by_metric_day WHERE metric = ? AND day = ?"
    )
    met_keys = [(m, d) for m in unique_metrics for d in days]
    met_results = execute_concurrent_with_args(
        session, prep_cnt_met, met_keys, concurrency=16, raise_on_first_error=True
    )
    met_counts = {
        key: res.one()[0] for key, (ok, res) in zip(met_keys, met_results) if ok
    }
    total_met = sum(met_counts.values())

    print(f"Target sumber CSV           : {target_total:,} baris ({len(df):,} x {len(CHANNEL_MAP)} kanal)")
    print(f"history_by_channel_day      : {total_hist:,} baris ({len(hist_keys):,} partisi) | Match: {total_hist == target_total}")
    print(f"measurements_by_metric_day  : {total_met:,} baris ({len(met_keys):,} partisi) | Match: {total_met == target_total}")
    print(f"latest_by_channel           : {c_latest:,} baris (target: {len(CHANNEL_MAP)}) | Match: {c_latest == len(CHANNEL_MAP)}")
    print(f"Rentang waktu sumber        : {df['date'].min()} s.d. {df['date'].max()}")
    print(f"Timestamp duplikat di CSV   : {df['date'].duplicated().sum()}")
    print(f"Nilai hilang (NaN) di CSV   : {df[list(CHANNEL_MAP.keys())].isna().sum().sum()}")
    print("Catatan kualitas/RSSI       : Dataset UCI tidak menyediakan kolom RSSI.")

    # 2. Validasi sampel titik data terhadap sumber CSV
    print("\n=== 2. VALIDASI SAMPEL NILAI TERHADAP SUMBER ===")
    prep_point = session.prepare("""
        SELECT ts, value, unit FROM history_by_channel_day
        WHERE channel_id = ? AND day = ? AND ts = ? AND metric = ?
    """)
    for idx, col in [(0, "T1"), (len(df) // 2, "Appliances"), (len(df) - 1, "T_out")]:
        src = df.iloc[idx]
        ch, metric, unit = CHANNEL_MAP[col]
        ts = datetime.strptime(src["date"], "%Y-%m-%d %H:%M:%S")
        db_row = session.execute(prep_point, (ch, src["day"], ts, metric)).one()
        src_val = float(src[col])
        matched = db_row is not None and abs(db_row.value - src_val) < 1e-9 and db_row.unit == unit
        print(
            f"Baris {idx:>6} | {src['date']} | {col:<11} -> CSV={src_val:.4f} {unit} | "
            f"DB={db_row.value:.4f} {db_row.unit} | Match: {matched}"
        )

    # 3. Kueri fitur operator: Data terbaru, Riwayat, Metric, Ringkasan harian
    print("\n=== 3. CONTOH HASIL KUERI OPERATOR ===")
    prep_latest = session.prepare(
        "SELECT channel_id, metric, ts, value, unit FROM latest_by_channel WHERE channel_id = ?"
    )
    print("[Data Terbaru per Kanal — Contoh Sampel]")
    for ch in ["T1", "RH_1", "Appliances", "lights", "weather_chievres"]:
        for r in session.execute(prep_latest, (ch,)):
            print(f"  {r.channel_id:<17} | {r.metric:<11} | {r.ts} | {r.value:>8.2f} {r.unit}")

    prep_hist = session.prepare("""
        SELECT ts, metric, value, unit FROM history_by_channel_day
        WHERE channel_id = ? AND day = ?
    """)
    sample_hist = list(session.execute(prep_hist, ("T1", mid_day)))
    vals = [r.value for r in sample_hist]
    print(f"\n[Ringkasan Harian — T1 pada {mid_day}]")
    print(
        f"  Jumlah: {len(vals)} | Min: {min(vals):.2f} | Max: {max(vals):.2f} | "
        f"Rata-rata: {statistics.mean(vals):.2f} {sample_hist[0].unit}"
    )

    prep_metric = session.prepare("""
        SELECT ts, channel_id, value, unit FROM measurements_by_metric_day
        WHERE metric = ? AND day = ?
    """)
    met_rows = list(session.execute(prep_metric, ("temperature", mid_day)))
    print(f"\n[Kueri per Parameter — temperature pada {mid_day}]")
    print(f"  Total baris: {len(met_rows):,} | Kanal unik: {len({r.channel_id for r in met_rows})}")

    # 4. Uji kasus khusus: Hari data jarang vs penuh & idempotency timestamp duplikat
    print("\n=== 4. UJI KASUS KHUSUS (DATA JARANG & DUPLIKAT) ===")
    sparse_cnt = len(list(session.execute(prep_hist, ("T1", sparse_day))))
    full_cnt = len(list(session.execute(prep_hist, ("T1", full_day))))
    print(f"Hari terjarang (parsial) : T1 pada {sparse_day} -> {sparse_cnt} baris")
    print(f"Hari penuh               : T1 pada {full_day} -> {full_cnt} baris")

    first = df.iloc[0]
    first_ts = datetime.strptime(first["date"], "%Y-%m-%d %H:%M:%S")
    cnt_before = session.execute(prep_cnt_hist, ("T1", first["day"])).one()[0]
    prep_dup = session.prepare("""
        INSERT INTO history_by_channel_day (channel_id, day, ts, metric, value, unit, source_column)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """)
    dup_params = ("T1", first["day"], first_ts, "temperature", float(first["T1"]), "Celsius", "T1")

    for attempt in range(1, 4):
        try:
            session.execute(prep_dup, dup_params)
            break
        except WriteTimeout:
            if attempt == 3:
                raise
            print(f"  [Info] WriteTimeout percobaan {attempt}, menunggu node stabil...")
            time.sleep(3 * attempt)


    cnt_after = session.execute(prep_cnt_hist, ("T1", first["day"])).one()[0]
    print(
        f"Uji timestamp duplikat   : T1 pada {first['date']} | "
        f"Count sebelum={cnt_before}, sesudah={cnt_after} | Idempoten: {cnt_before == cnt_after}"
    )

    # 5. Benchmark waktu baca (Latency)
    print("\n=== 5. BENCHMARK WAKTU BACA (RATA-RATA 5 RUN) ===")
    def read_range(ch, target_days):
        rows = []
        for d in target_days:
            rows.extend(session.execute(prep_hist, (ch, d)))
        return len(rows)

    mid_idx = len(days) // 2
    tests = [
        ("Latest (1 kanal: T1)", lambda: len(list(session.execute(prep_latest, ("T1",))))),
        ("History T1 — 1 hari", lambda: read_range("T1", days[mid_idx : mid_idx + 1])),
        ("History T1 — 7 hari", lambda: read_range("T1", days[mid_idx : mid_idx + 7])),
        ("History T1 — 30 hari", lambda: read_range("T1", days[mid_idx : mid_idx + 30])),
        ("History T1 — seluruh hari", lambda: read_range("T1", days)),
        ("Metric temperature — 1 hari", lambda: len(list(session.execute(prep_metric, ("temperature", mid_day))))),
    ]
    for label, fn in tests:
        avg_ms, max_ms, nrows = timed_runs(fn, runs=5)
        print(f"  {label:<28} | {nrows:>6,} baris | Avg: {avg_ms:>6.2f} ms | Max: {max_ms:>6.2f} ms")

    # 6. Statistik ukuran partisi (jumlah baris per partisi)
    print("\n=== 6. DISTRIBUSI JUMLAH BARIS PER PARTISI ===")
    h_min_k, h_min_v = min(hist_counts.items(), key=lambda x: x[1])
    h_max_k, h_max_v = max(hist_counts.items(), key=lambda x: x[1])
    h_avg = statistics.mean(hist_counts.values())
    m_min_k, m_min_v = min(met_counts.items(), key=lambda x: x[1])
    m_max_k, m_max_v = max(met_counts.items(), key=lambda x: x[1])
    m_avg = statistics.mean(met_counts.values())
    print(f"history_by_channel_day     -> Min: {h_min_v} {h_min_k} | Avg: {h_avg:.1f} | Max: {h_max_v} {h_max_k}")
    print(f"measurements_by_metric_day -> Min: {m_min_v} {m_min_k} | Avg: {m_avg:.1f} | Max: {m_max_v} {m_max_k}")

    cluster.shutdown()


if __name__ == "__main__":
    main()
