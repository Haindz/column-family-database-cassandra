CREATE KEYSPACE IF NOT EXISTS smart_building
WITH replication = {
    'class': 'SimpleStrategy',
    'replication_factor': 1
};

USE smart_building;

-- 1. Pembacaan kondisi terkini per kanal sensor (Last-Write-Wins)
CREATE TABLE IF NOT EXISTS latest_by_channel (
    channel_id text,
    metric text,
    ts timestamp,
    value double,
    unit text,
    source_column text,
    PRIMARY KEY ((channel_id), metric)
);

-- 2. Riwayat pengukuran per kanal dan hari (mencegah wide partition)
-- default_time_to_live = 31536000 (365 hari) sebagai eksperimen kebijakan retensi desain
CREATE TABLE IF NOT EXISTS history_by_channel_day (
    channel_id text,
    day date,
    ts timestamp,
    metric text,
    value double,
    unit text,
    source_column text,
    PRIMARY KEY ((channel_id, day), ts, metric)
) WITH CLUSTERING ORDER BY (ts DESC, metric ASC)
  AND default_time_to_live = 31536000;

-- 3. Pembacaan seluruh kanal berdasarkan jenis parameter dan hari
CREATE TABLE IF NOT EXISTS measurements_by_metric_day (
    metric text,
    day date,
    ts timestamp,
    channel_id text,
    value double,
    unit text,
    source_column text,
    PRIMARY KEY ((metric, day), ts, channel_id)
) WITH CLUSTERING ORDER BY (ts DESC, channel_id ASC);
