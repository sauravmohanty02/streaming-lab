-- Show times in your local time zone.
SET 'table.local-time-zone' = 'America/Chicago';

-- The same tables as orders.sql, but orders are read as Avro from "orders_avro".
-- The names stay the same, so revenue_job.sql and unpaid_job.sql work unchanged.

-- Describes the Kafka topic "orders_avro" as a table.
CREATE TABLE orders (
    order_id    STRING,
    user_id     STRING,
    product     STRING,
    category    STRING,
    price       DOUBLE,          -- must match the schema
    quantity    INT,
    event_time  BIGINT,
    -- A time more than an hour ahead is wrong. Leave it empty, so it can't move Flink's clock.
    order_time  AS CASE WHEN event_time < (UNIX_TIMESTAMP() + 3600) * 1000
                        THEN TO_TIMESTAMP_LTZ(event_time, 3) END,
    WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders_avro',
    'properties.bootstrap.servers' = 'kafka:29092',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'avro-confluent',
    'avro-confluent.url' = 'http://schema-registry:8081'
);

-- Describes the Kafka topic "payments" as a table.
CREATE TABLE payments (
    payment_id  STRING,
    order_id    STRING,
    pay_method  STRING,
    amount      DECIMAL(10, 2),
    event_time  BIGINT,
    pay_time    AS TO_TIMESTAMP_LTZ(event_time, 3),
    WATERMARK FOR pay_time AS pay_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'payments',
    'properties.bootstrap.servers' = 'kafka:29092',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

-- Only the usable orders. The schema guarantees every field is there and has the right type,
-- so only the values need checking.
CREATE VIEW good_orders AS
SELECT order_id, user_id, product, category,
       CAST(price AS DECIMAL(10, 2)) AS price,
       quantity, event_time, order_time
FROM orders
WHERE price > 0 AND price < 1000000
  AND quantity > 0
  AND order_time IS NOT NULL;
