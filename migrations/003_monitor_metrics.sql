CREATE TABLE IF NOT EXISTS monitor_metrics_1m (
  bucket_start       timestamptz NOT NULL,
  route_group        text NOT NULL,
  request_count      bigint NOT NULL DEFAULT 0,
  response_bytes     bigint NOT NULL DEFAULT 0,
  status_2xx         bigint NOT NULL DEFAULT 0,
  status_3xx         bigint NOT NULL DEFAULT 0,
  status_4xx         bigint NOT NULL DEFAULT 0,
  status_5xx         bigint NOT NULL DEFAULT 0,
  latency_sum_ms     bigint NOT NULL DEFAULT 0,
  latency_max_ms     bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (bucket_start, route_group)
);

CREATE TABLE IF NOT EXISTS monitor_latency_1m (
  bucket_start  timestamptz NOT NULL,
  route_group   text NOT NULL,
  upper_bound_ms bigint NOT NULL,
  sample_count  bigint NOT NULL,
  PRIMARY KEY (bucket_start, route_group, upper_bound_ms)
);

CREATE TABLE IF NOT EXISTS monitor_metrics_1h (
  bucket_start       timestamptz NOT NULL,
  route_group        text NOT NULL,
  request_count      bigint NOT NULL DEFAULT 0,
  response_bytes     bigint NOT NULL DEFAULT 0,
  status_2xx         bigint NOT NULL DEFAULT 0,
  status_3xx         bigint NOT NULL DEFAULT 0,
  status_4xx         bigint NOT NULL DEFAULT 0,
  status_5xx         bigint NOT NULL DEFAULT 0,
  latency_sum_ms     bigint NOT NULL DEFAULT 0,
  latency_max_ms     bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (bucket_start, route_group)
);

CREATE TABLE IF NOT EXISTS monitor_latency_1h (
  bucket_start  timestamptz NOT NULL,
  route_group   text NOT NULL,
  upper_bound_ms bigint NOT NULL,
  sample_count  bigint NOT NULL,
  PRIMARY KEY (bucket_start, route_group, upper_bound_ms)
);

CREATE TABLE IF NOT EXISTS monitor_daily_usage (
  usage_date       date NOT NULL,
  route_group      text NOT NULL,
  request_count    bigint NOT NULL DEFAULT 0,
  response_bytes   bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (usage_date, route_group)
);
