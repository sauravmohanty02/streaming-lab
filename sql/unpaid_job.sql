SET 'pipeline.name' = 'unpaid-orders';
SET 'execution.checkpointing.interval' = '30 s';

CREATE TABLE unpaid_orders (
    order_id    STRING,
    user_id     STRING,
    category    STRING,
    amount      DECIMAL(12, 2),
    order_time  TIMESTAMP(3)
) WITH (
    'connector' = 'kafka',
    'topic' = 'unpaid_orders',
    'properties.bootstrap.servers' = 'kafka:29092',
    'key.format' = 'raw',
    'key.fields' = 'user_id',
    'value.format' = 'json',
    'value.json.encode.decimal-as-plain-number' = 'true'
);

INSERT INTO unpaid_orders
SELECT o.order_id, o.user_id, o.category, o.price * o.quantity,
       CAST(o.order_time AS TIMESTAMP(3))
FROM good_orders AS o
LEFT JOIN payments AS p
  ON  o.order_id = p.order_id
  AND p.pay_time BETWEEN o.order_time AND o.order_time + INTERVAL '30' SECOND
WHERE p.order_id IS NULL;
