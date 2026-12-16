-- Describes the Kafka topic "orders" as a table.
CREATE TABLE orders (
    order_id    STRING,
    user_id     STRING,
    product     STRING,
    category    STRING,
    price       DECIMAL(10, 2),
    quantity    INT,
    event_time  BIGINT
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders',
    'properties.bootstrap.servers' = 'kafka:29092',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);