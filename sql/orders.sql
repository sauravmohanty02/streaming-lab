-- Show times in your local time zone.
SET 'table.local-time-zone' = 'America/Los_Angeles';

-- Describes the Kafka topic "orders" as a table.
CREATE TABLE orders (
    order_id    STRING,
    user_id     STRING,
    product     STRING,
    category    STRING,
    price       DECIMAL(10, 2),
    quantity    INT,
    event_time  BIGINT,
    order_time  AS TO_TIMESTAMP_LTZ(event_time, 3),
    WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders',
    'properties.bootstrap.servers' = 'kafka:29092',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);