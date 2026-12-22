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
    order_time  AS TO_TIMESTAMP_LTZ(event_time, 3),
    WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders',
    'properties.bootstrap.servers' = 'kafka:29092',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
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
    'format' = 'json'
);
