-- Apply with a schema-administrator identity, never the collector identity.
CREATE DATABASE IF NOT EXISTS atto_telemetry;

CREATE TABLE IF NOT EXISTS atto_telemetry.events_v1
(
    timestamp_ms UInt64,
    event_time DateTime64(3, 'UTC') MATERIALIZED
        fromUnixTimestamp64Milli(toInt64(timestamp_ms), 'UTC'),
    process_id UUID,
    process_generation UUID,
    sequence UInt64,
    actor_id Nullable(UUID),
    actor_generation Nullable(UInt64),
    kind LowCardinality(String),
    value UInt64,
    sample_weight UInt32,
    CONSTRAINT positive_weight CHECK sample_weight > 0,
    CONSTRAINT actor_pair CHECK isNull(actor_id) = isNull(actor_generation),
    CONSTRAINT valid_timestamp CHECK timestamp_ms < 4102444800000
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (process_id, process_generation, timestamp_ms, sequence)
TTL toDateTime(event_time) + INTERVAL 30 DAY DELETE;

-- Grant INSERT on atto_telemetry.events_v1 to a dedicated collector role.
-- Provision a separate read-only analytics role. This reference DDL does not
-- create credentials or provision tenant isolation.
-- MergeTree does not enforce uniqueness: ambiguous insert retries can duplicate
-- an event. Deduplicate by (process_id, process_generation, sequence) before
-- exact aggregation; sequence allocation is a producer obligation.
