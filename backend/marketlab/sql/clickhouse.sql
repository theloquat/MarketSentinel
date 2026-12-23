CREATE TABLE IF NOT EXISTS observations (id String, run_id String, day Date, payload String) ENGINE=ReplacingMergeTree PARTITION BY toYYYYMM(day) ORDER BY (run_id,day,id);
CREATE TABLE IF NOT EXISTS features (id String, run_id String, day Date, payload String) ENGINE=ReplacingMergeTree PARTITION BY toYYYYMM(day) ORDER BY (run_id,day,id);
CREATE TABLE IF NOT EXISTS states (id String, run_id String, day Date, payload String) ENGINE=ReplacingMergeTree PARTITION BY toYYYYMM(day) ORDER BY (run_id,day,id);
CREATE TABLE IF NOT EXISTS alerts (id String, run_id String, day Date, payload String) ENGINE=ReplacingMergeTree PARTITION BY toYYYYMM(day) ORDER BY (run_id,day,id);
