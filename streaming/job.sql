-- Reads usage events from Kafka and writes two topics back:
--   nexus.spend.1m      calls, tokens and cost per user per minute
--   nexus.spend.alerts  users who spent more than $1 in one minute

SET 'pipeline.name' = 'nexus-spend';

-- One task per Kafka partition.
SET 'parallelism.default' = '3';

-- Minutes in the output are UTC.
SET 'table.local-time-zone' = 'UTC';

-- Saves window totals and Kafka offsets every 10 seconds, so a crashed task
-- resumes from the last save instead of losing its place.
SET 'execution.checkpointing.interval' = '10s';

-- A partition with no traffic must not hold every window open.
SET 'table.exec.source.idle-timeout' = '5s';

CREATE TABLE usage_events (
    id            STRING,
    user_id       STRING,
    team          STRING,
    department    STRING,
    input_tokens  BIGINT,
    output_tokens BIGINT,
    cost_usd      DOUBLE,
    ts_ms         BIGINT,
    event_time AS TO_TIMESTAMP_LTZ(ts_ms, 3),
    -- Group by when the call happened, not when it got here. A window stays
    -- open 5 extra seconds for late events.
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'nexus.usage',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'nexus-spend',
    'properties.auto.offset.reset' = 'earliest',
    'scan.startup.mode' = 'group-offsets',
    'format' = 'json'
);

CREATE TABLE spend_per_minute (
    user_id    STRING,
    team       STRING,
    department STRING,
    minute_utc STRING,
    calls      BIGINT,
    tokens     BIGINT,
    cost_usd   DOUBLE
) WITH (
    'connector' = 'kafka',
    'topic' = 'nexus.spend.1m',
    'properties.bootstrap.servers' = 'kafka:9092',
    'format' = 'json'
);

CREATE TABLE spend_alerts (
    user_id    STRING,
    team       STRING,
    department STRING,
    minute_utc STRING,
    cost_usd   DOUBLE
) WITH (
    'connector' = 'kafka',
    'topic' = 'nexus.spend.alerts',
    'properties.bootstrap.servers' = 'kafka:9092',
    'format' = 'json'
);

CREATE TEMPORARY VIEW per_minute AS
SELECT
    user_id,
    team,
    department,
    DATE_FORMAT(window_start, 'yyyy-MM-dd HH:mm') AS minute_utc,
    COUNT(*)                          AS calls,
    SUM(input_tokens + output_tokens) AS tokens,
    SUM(cost_usd)                     AS cost_usd
FROM TABLE(TUMBLE(TABLE usage_events, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
GROUP BY user_id, team, department, window_start, window_end;

-- One job, so the topic is read once for both outputs.
EXECUTE STATEMENT SET
BEGIN
    INSERT INTO spend_per_minute
    SELECT user_id, team, department, minute_utc, calls, tokens, cost_usd FROM per_minute;

    INSERT INTO spend_alerts
    SELECT user_id, team, department, minute_utc, cost_usd FROM per_minute WHERE cost_usd > 1;
END;
