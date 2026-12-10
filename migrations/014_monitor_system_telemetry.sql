CREATE TABLE IF NOT EXISTS monitor_system_1m (
  bucket_start        timestamptz PRIMARY KEY,
  cpu_pct             real NOT NULL DEFAULT 0,
  load_1m             real NOT NULL DEFAULT 0,
  ram_used_mb         integer NOT NULL DEFAULT 0,
  ram_total_mb        integer NOT NULL DEFAULT 0,
  swap_used_mb        integer NOT NULL DEFAULT 0,
  disk_used_gb        real NOT NULL DEFAULT 0,
  disk_total_gb       real NOT NULL DEFAULT 0,
  net_rx_bytes        bigint NOT NULL DEFAULT 0,
  net_tx_bytes        bigint NOT NULL DEFAULT 0,
  hot_queries         integer NOT NULL DEFAULT 0,
  cold_queries        integer NOT NULL DEFAULT 0,
  zero_result_queries integer NOT NULL DEFAULT 0,
  pg_active_conns     smallint NOT NULL DEFAULT 0,
  go_goroutines       integer NOT NULL DEFAULT 0,
  go_heap_mb          real NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS monitor_system_1h (
  bucket_start        timestamptz PRIMARY KEY,
  cpu_avg_pct         real NOT NULL DEFAULT 0,
  cpu_max_pct         real NOT NULL DEFAULT 0,
  ram_avg_mb          integer NOT NULL DEFAULT 0,
  ram_max_mb          integer NOT NULL DEFAULT 0,
  disk_used_gb        real NOT NULL DEFAULT 0,
  net_rx_bytes        bigint NOT NULL DEFAULT 0,
  net_tx_bytes        bigint NOT NULL DEFAULT 0,
  hot_queries         bigint NOT NULL DEFAULT 0,
  cold_queries        bigint NOT NULL DEFAULT 0,
  zero_result_queries bigint NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS monitor_system_daily_usage (
  usage_date          date PRIMARY KEY,
  net_rx_bytes        bigint NOT NULL DEFAULT 0,
  net_tx_bytes        bigint NOT NULL DEFAULT 0,
  hot_queries         bigint NOT NULL DEFAULT 0,
  cold_queries        bigint NOT NULL DEFAULT 0,
  zero_result_queries bigint NOT NULL DEFAULT 0,
  tmdb_calls          bigint NOT NULL DEFAULT 0,
  omdb_calls          bigint NOT NULL DEFAULT 0
);
