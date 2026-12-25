-- How many orders used each coupon? Reads every stored order once, then stops.
SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';

-- Only the columns this query needs. "coupon" exists only since version 2 of the schema.
CREATE TABLE orders_with_coupon (
    order_id  STRING,
    coupon    STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders_avro',
    'properties.bootstrap.servers' = 'kafka:29092',
    'scan.startup.mode' = 'earliest-offset',
    'scan.bounded.mode' = 'latest-offset',
    'format' = 'avro-confluent',
    'avro-confluent.url' = 'http://schema-registry:8081'
);

SELECT coupon, COUNT(*) AS orders
FROM orders_with_coupon
GROUP BY coupon;
