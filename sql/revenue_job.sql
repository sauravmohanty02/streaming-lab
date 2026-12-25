SET 'pipeline.name' = 'revenue-per-window';
SET 'execution.checkpointing.interval' = '30 s';

CREATE TABLE revenue_per_window (
    category      STRING,
    window_start  TIMESTAMP(3),
    window_end    TIMESTAMP(3),
    orders        BIGINT,
    revenue       DECIMAL(12, 2)
) WITH (
    'connector' = 'kafka',
    'topic' = 'revenue_per_window',
    'properties.bootstrap.servers' = 'kafka:29092',
    'key.format' = 'raw',
    'key.fields' = 'category',
    'value.format' = 'json',
    'sink.delivery-guarantee' = 'exactly-once',
    'sink.transactional-id-prefix' = 'revenue',
    'properties.transaction.timeout.ms' = '600000'
);

INSERT INTO revenue_per_window
SELECT category, window_start, window_end, COUNT(*), SUM(price * quantity)
FROM TABLE(TUMBLE(TABLE good_orders, DESCRIPTOR(order_time), INTERVAL '10' SECOND))
GROUP BY category, window_start, window_end;