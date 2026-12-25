-- Show times in your local time zone.
SET 'table.local-time-zone' = 'America/Chicago';

-- Describes the Kafka topic "orders" as a table.
CREATE TABLE orders (
    order_id    STRING,
    user_id     STRING,
    product     STRING,
    category    STRING,
    price       DECIMAL(10, 2),
    quantity    INT,
    event_time  BIGINT,
    -- A time more than an hour ahead is wrong. Leave it empty, so it can't move Flink's clock.
    order_time  AS CASE WHEN event_time < (UNIX_TIMESTAMP() + 3600) * 1000
                        THEN TO_TIMESTAMP_LTZ(event_time, 3) END,
    WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders',
    'properties.bootstrap.servers' = 'kafka:29092',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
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

-- Only the usable orders. The jobs read this instead of "orders".
CREATE VIEW good_orders AS
SELECT * FROM orders
WHERE order_id   IS NOT NULL
  AND user_id    IS NOT NULL
  AND category   IS NOT NULL
  AND price      IS NOT NULL
  AND quantity   IS NOT NULL
  AND order_time IS NOT NULL;
