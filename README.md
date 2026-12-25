# Streaming Lab

A small real-time data pipeline that runs on a laptop. A Python producer writes shop orders to **Apache Kafka**. A Python consumer group reads them, and **Apache Flink** runs SQL jobs on the same stream: one calculates live revenue, and one joins orders with payments to find orders nobody paid for. Bad messages are set aside instead of stopping the pipeline, and a **schema registry** keeps the format of an order from changing in a way that breaks the readers. The same pipeline also runs on a **three-server Kafka cluster** and keeps working when a server crashes.

I built it to learn how streaming systems behave, including when a consumer stops, when orders arrive late, when a message is broken, and when old data has to be processed again.

![Kafka 4.3.2](https://img.shields.io/badge/Kafka-4.3.2-231F20?logo=apachekafka&logoColor=white)
![Flink 2.2.1](https://img.shields.io/badge/Flink-2.2.1-E6526F?logo=apacheflink&logoColor=white)
![Python 3](https://img.shields.io/badge/Python-3-3776AB?logo=python&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

## Architecture

```mermaid
flowchart LR
    subgraph host["Your computer"]
        P["order_producer.py (JSON)"]
        AP["avro_producer.py (Avro)"]
        A["order_consumer.py (A)"]
        B["order_consumer.py (B)"]
        PS["payment_service.py or<br/>safe_payment_service.py"]
        R["revenue_consumer.py"]
    end
    subgraph docker["Docker network"]
        K[("Kafka<br/>orders, orders_avro,<br/>payments, orders_dlq,<br/>revenue_per_window,<br/>unpaid_orders")]
        SR["Schema Registry :8085"]
        UI["Kafka UI :8080"]
        JM["Flink JobManager :8081"]
        TM["Flink TaskManager<br/>4 slots"]
    end
    P -->|"localhost:9092, key = user_id"| K
    K -->|"group: shipping"| A
    K -->|"group: shipping"| B
    AP -->|"orders_avro"| K
    AP -.->|"looks up the schema"| SR
    K -->|"orders or orders_avro"| PS
    PS -->|"payments, orders_dlq"| K
    K -->|"orders or orders_avro, payments"| TM
    TM -.->|"looks up the schema"| SR
    TM -->|"revenue_per_window, unpaid_orders"| K
    K -->|"revenue_per_window"| R
    K -->|"kafka:29092"| UI
    JM <-->|"schedules jobs"| TM
```

Kafka has two client listeners because `localhost` means something different inside a container. Programs on your computer use `localhost:9092`, and containers use `kafka:29092`.

| Port | Used by | Purpose |
|---|---|---|
| 9092 | Python programs | Kafka, from your computer |
| 29092 | Flink, Kafka UI | Kafka, inside Docker only |
| 8080 | Browser | Kafka UI |
| 8081 | Browser | Flink dashboard |
| 8085 | Python programs | Schema Registry (`schema-registry:8081` inside Docker) |

## Quick start

You need Docker with Compose, and Python 3.

```bash
git clone https://github.com/sauravmohanty02/streaming-lab.git
cd streaming-lab

# Start Kafka, Kafka UI, the schema registry and Flink (the first build takes a few minutes)
docker compose up -d --build

# Create the topics
./scripts/create-topics.sh

# Set up Python
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Check the connection: all three checks should say "ok"
python netcheck.py
```

Start a consumer in one terminal, then send orders from another. Run `source .venv/bin/activate` in each new terminal.

```bash
python order_consumer.py --name A
python order_producer.py --count 60 --rate 2
```

To stop everything, run `docker compose stop`. `docker compose down` also removes the containers, and the orders with them.

## Live SQL with Flink

```bash
docker exec -it jobmanager /opt/flink/bin/sql-client.sh -i /opt/sql/orders.sql
```

The table reads new orders only, so send some while a query is running.

**Revenue for every 10 seconds (tumbling window)**

```sql
SELECT window_start, window_end, COUNT(*) AS orders, SUM(price * quantity) AS revenue
FROM TUMBLE(TABLE orders, DESCRIPTOR(order_time), INTERVAL '10' SECOND)
GROUP BY window_start, window_end;
```

**One customer's visit, ending after 10 quiet seconds (session window)**

```sql
SELECT user_id, window_start, window_end, COUNT(*) AS orders, SUM(price * quantity) AS spent
FROM SESSION(TABLE orders PARTITION BY user_id, DESCRIPTOR(order_time), INTERVAL '10' SECOND)
GROUP BY user_id, window_start, window_end;
```

## Flink jobs

These run on their own and write their results back to Kafka. Each uses 2 of the 4 task slots.

**Revenue per category, every 10 seconds, exactly once**

```bash
docker exec jobmanager /opt/flink/bin/sql-client.sh -i /opt/sql/orders.sql -f /opt/sql/revenue_job.sql
python revenue_consumer.py
```

Results are committed with each checkpoint, so they appear in batches about every 30 seconds. To also see rows that are not committed yet, run a second reader with `--group raw --isolation read_uncommitted`.

**Orders not paid within 30 seconds**

`payment_service.py` simulates a payment system. By default it pays 80% of orders within 15 seconds, 10% too late (40–60 seconds), and 10% never.

```bash
python payment_service.py             # terminal 1, start this first
python order_producer.py --rate 2     # terminal 2

docker exec jobmanager /opt/flink/bin/sql-client.sh -i /opt/sql/orders.sql -f /opt/sql/unpaid_job.sql
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic unpaid_orders --formatter-property print.key=true
```

An alert arrives about 35–50 seconds after the order. Flink has to wait until a payment can no longer arrive in time.

Cancel a job from the dashboard at http://localhost:8081.

## A payment service that survives a crash

`payment_service.py` keeps its planned payments in memory. If it stops, Kafka already counts those orders as read, so nobody pays them and Flink reports them as unpaid. `safe_payment_service.py` does the same job, but keeps the plans in a SQLite file:

```mermaid
flowchart LR
    O["Read an order"] --> N["Save the planned payment<br/>in payments.db"]
    N --> C["Commit the<br/>Kafka offset"]
    C --> S["When due, send it<br/>and wait for Kafka"]
    S --> M["Mark it as sent"]
```

Each step is recorded only after the work is done, so a crash can repeat a step but never skip one. Repeats are harmless: an order can have only one planned payment, and a payment keeps the same `payment_id` every time it is sent. Anything reading `payments` should ignore an ID it has already seen.

Run it in place of `payment_service.py`, not next to it, because both use the same consumer group:

```bash
python safe_payment_service.py        # terminal 1
python order_producer.py --rate 2     # terminal 2
pkill -9 -f safe_payment_service.py   # terminal 3: crash it, then start it again
```

A fixed `group.instance.id` lets the restarted service take its partitions back at once. Without it, Kafka waits up to 45 seconds after a crash, and some payments go out too late.

SQLite keeps this simple, but it ties the service to one machine. To run several copies, I would use a shared database such as PostgreSQL. If the service is down for longer than about 30 seconds, payments are still sent, but Flink may already have reported those orders.

## Handling bad messages

One broken message can stop a whole pipeline: the reader fails on it, restarts at the same place, and fails again. Here, bad messages are set aside and everything else carries on.

- **The payment service** checks each order with `order_check.py`. It copies a bad one to the `orders_dlq` topic (a dead letter queue), with the reason and where it came from, and only then moves on.
- **The Flink jobs** skip messages that are not valid JSON, and read a view called `good_orders` that leaves out orders with missing or impossible values. An order dated more than an hour ahead is ignored too, because it would push Flink's clock forward and make good orders look late.

```bash
python replay_dlq.py          # see what was set aside, and why
python replay_dlq.py --send   # repair what can be repaired and send it back to orders
```

A replayed order keeps its original time. If it was set aside more than about 30 seconds ago, Flink may report it as unpaid.

## Schemas

JSON lets a producer rename a field without telling anyone, which breaks every reader. `avro_producer.py` writes to a separate topic, `orders_avro`, in Avro, and checks each order against a registered schema first. An order that doesn't fit is never sent.

```bash
python register_schema.py                # register schemas/order.avsc
python avro_producer.py --count 60       # send checked orders
python avro_producer.py --bug rename     # rename a field: every order is refused

python safe_payment_service.py --avro    # the payment service, reading Avro
docker exec jobmanager /opt/flink/bin/sql-client.sh -i /opt/sql/orders_avro.sql -f /opt/sql/unpaid_job.sql
```

The Flink jobs are the same files as before. Only the table definition changes, from `orders.sql` to `orders_avro.sql`.

**Changing the schema.** Version 2 adds an optional `coupon`. The registry accepts it because it has a default value, so old readers can read new orders and new readers can read old ones.

```bash
python register_schema.py --check schemas/order_v2.avsc   # only ask
python register_schema.py schemas/order_v2.avsc
python avro_producer.py --count 60 --schema schemas/order_v2.avsc --coupons
docker exec jobmanager /opt/flink/bin/sql-client.sh -f /opt/sql/coupons.sql
```

| Change | Registry's answer |
|---|---|
| Add a field with a default | Accepted |
| Add a required field | Refused |
| Rename or remove `price` | Refused |
| Change the type of `price` or `quantity` | Refused |

A schema checks the shape of an order, not whether it makes sense: `-18.0` is a valid number. The readers still check the values.

**Known limits.** Flink's `avro-confluent` format can't skip a message that isn't Avro, so one in `orders_avro` puts the job in a restart loop. The registry is set to `FULL`, which compares a change only with the latest version. `FULL_TRANSITIVE` would compare it with all of them.

## Three Kafka servers

With one server, a crash stops everything. `docker-compose.cluster.yml` starts three that keep copies of each other's data. It is separate from the main setup and uses ports 9192, 9292 and 9392.

```mermaid
flowchart LR
    P["Python programs"] --> L
    F["Flink jobs"] --> L
    subgraph cluster["One partition on three servers"]
        L[("kafka-1<br/>leader")] -->|"copy"| A[("kafka-2<br/>follower")]
        L -->|"copy"| B[("kafka-3<br/>follower")]
    end
```

Each partition has a leader and two followers. If the leader crashes, an up-to-date follower takes over. With `acks=all` and `min.insync.replicas=2`, Kafka confirms an order only when at least two servers have it.

```bash
docker compose -f docker-compose.cluster.yml up -d --wait
./scripts/create-topics.sh kafka-1

python failover_test.py --seconds 60     # terminal 1: send orders, then check that none are lost
docker kill kafka-1                      # terminal 2: crash a server while it runs
docker start kafka-1
```

To see how orders get lost, run the test with `--acks 1`, where the leader's word alone is enough. I cut the leader off from the other two servers, then crashed it:

| Setting | Orders confirmed | Confirmed but missing | Longest wait |
|---|---|---|---|
| `acks=1` | 292 | 37 | 11 s |
| `acks=all` | 294 | 0 | 20 s |

With two of the three servers down, `acks=all` makes orders wait instead of keeping only one copy.

**The whole pipeline on the cluster**

Start with an empty cluster (`docker compose -f docker-compose.cluster.yml down`, then `up` and create the topics as above), and cancel any running Flink jobs, because these two need all 4 slots.

```bash
# Let Flink reach the cluster's Docker network
docker network connect kafka-cluster_default jobmanager
docker network connect kafka-cluster_default taskmanager

./scripts/run-on-cluster.sh unpaid_job
./scripts/run-on-cluster.sh revenue_job

SERVERS=localhost:9192,localhost:9292,localhost:9392        # set this in each terminal
python safe_payment_service.py --bootstrap $SERVERS --notes payments-cluster.db    # terminal 1
python order_producer.py --bootstrap $SERVERS --rate 5 --count 750                 # terminal 2
docker kill kafka-3                                         # terminal 3, then: docker start kafka-3

python pipeline_check.py                                    # when the producer has finished
```

`pipeline_check.py` works out the right alerts and revenue from the stored orders and payments, and compares them with Flink's. It leaves out about the last minute, which Flink may not have decided yet.

A payment can be stored twice if a server crashes before its confirmation arrives. Both copies have the same `payment_id`.

All three servers run on one computer, so this shows a server crashing, not a computer failing.

## Joining two streams

Run these in the SQL client while the producer and the payment service are running.

**Paid within 30 seconds (interval join)**

```sql
SELECT o.order_id, o.category, p.amount, p.pay_method,
       TIMESTAMPDIFF(SECOND, o.order_time, p.pay_time) AS secs_to_pay
FROM orders AS o
JOIN payments AS p
  ON  o.order_id = p.order_id
  AND p.pay_time BETWEEN o.order_time AND o.order_time + INTERVAL '30' SECOND;
```

**The same join without a time limit (regular join)**

```sql
SET 'sql-client.execution.result-mode' = 'changelog';

SELECT o.order_id, o.category, p.pay_method
FROM orders AS o
LEFT JOIN payments AS p
  ON o.order_id = p.order_id;
```

The regular join first shows an order with no payment, then takes that row back and replaces it when the payment arrives. It also has to remember every order forever. The interval join forgets an order once its 30 seconds are over, and its results never change.

## Experiments and results

| Experiment | What happened |
|---|---|
| **Failover:** stop one of two consumers while orders are flowing | The other took over its partition at the next offset. All 60 orders were read once. |
| **Lag:** send 30 orders with no consumer running | Kafka kept them, lag rose to 30, and the consumer caught up when it restarted. |
| **Replay:** move the group back to the start | All 170 stored orders were read again. |
| **Late orders:** give 30% of 500 orders a time 5–30 seconds in the past | Waiting 5 seconds for late orders missed 70 of them. Waiting 30 seconds missed none, but results came later. |
| **Crash, at-least-once:** kill the Flink worker between two checkpoints | It recovered from the last checkpoint. No results were lost, but 4 rows were written twice. |
| **Crash, exactly-once:** the same crash with transactions on | A `read_committed` reader saw no duplicates. A `read_uncommitted` reader still saw 4. |
| **Unpaid orders:** compare Flink's alerts with what the payment service decided | All 71 unpaid orders were flagged. None were missed and none were wrong. |
| **Payment service crashes:** stop or kill the safe version 6 times during 214 orders | No planned payment was lost. 2 were sent twice, each with the same `payment_id`. Flink raised no false alerts. |
| **Kafka freezes:** pause Kafka for 9 seconds while payments are due | The service kept retrying, and all 18 planned payments were sent. |
| **Slow takeover:** restart once and kill once during 383 orders, with and without a fixed `group.instance.id` | Without it, Flink raised 4 false alerts. With it, none. |
| **Bad messages:** send 21 broken orders and 3 broken payments | Both Flink jobs kept running, and all results were correct. Before the fix, one message that wasn't JSON put a job in a restart loop. |
| **Producer bugs:** rename, remove or add a field with the schema check on | Every broken order was refused before it reached Kafka. |
| **Registry down:** restart the payment service while the registry is stopped | It stopped without setting any order aside. Once the registry was back, it handled the waiting orders. |
| **Schema change:** send 457 orders in two schema versions to readers that only know the first | All were handled. Flink's 69 alerts and 28 revenue rows were all correct. |
| **Kafka server crash:** kill one of three servers while 273 orders are sent | None were lost or stored twice. The longest wait for a confirmation was 10 seconds. |
| **Two of three servers down:** send 331 orders with `acks=all` | Kafka stopped confirming orders until a second server was back. Then all 331 were stored. |
| **Pipeline on the cluster:** send 2,170 orders in two runs, with three server crashes in total | No order was lost and neither Flink job restarted. All 398 alerts and 79 revenue windows were correct. 20 payments were stored twice, each copy with the same `payment_id`. |

## How it works

- **Order per customer.** Each message is keyed by `user_id`, so one customer's orders stay in one partition and in sequence.
- **No silent loss.** The consumer saves its position after handling an order. A crash can repeat an order, but not skip one.
- **No duplicates from retries.** The producer uses `acks=all` and idempotent writes.
- **Event time.** Flink groups orders by when they happened, not when they arrived. A watermark decides how long to wait for late ones.
- **Crash recovery.** A checkpoint saves Flink's position in Kafka and its working memory together, so both go back to the same moment after a crash.
- **No lost payments.** The safe payment service saves its plan before it commits the Kafka offset, and marks a payment as sent only after Kafka confirms it.
- **Bad messages don't block good ones.** They are copied to a dead letter queue before the offset is committed. If the registry is the problem, the service stops instead, so an outage can't empty good orders into the queue.
- **No lost orders when a server crashes.** On the cluster, every topic has three copies, and an order is confirmed only when at least two servers have it.
- **Exactly-once results.** Flink writes revenue rows in a Kafka transaction and commits it with the checkpoint.

This is a learning setup: everything runs on one computer, there is no encryption, and Kafka's data lives inside its containers.

## Project layout

```
docker-compose.yml          Kafka, Kafka UI, the schema registry and Flink
docker-compose.cluster.yml  three Kafka servers that copy each other's data
flink/Dockerfile            Flink image with the Kafka and Avro add-ons
scripts/create-topics.sh    creates the topics, on the single server or the cluster
scripts/run-on-cluster.sh   starts a Flink job that uses the cluster
netcheck.py                 tests the Kafka connection in three steps
order_producer.py           writes random orders as JSON
avro_producer.py            writes orders as Avro, checked against the schema
register_schema.py          registers a schema, or asks if a change is safe
schemas/                    the order schema, versions 1 and 2
order_check.py              decides whether an order is usable
replay_dlq.py               shows, repairs and resends orders that were set aside
failover_test.py            sends orders while you crash a server, and counts any losses
pipeline_check.py           checks the orders, payments, alerts and revenue in the cluster
order_consumer.py           reads orders as part of a consumer group
payment_service.py          reads orders and writes simulated payments
safe_payment_service.py     the same, but survives restarts and crashes
notebook.py                 stores planned payments in a SQLite file
revenue_consumer.py         prints revenue results and marks duplicates
sql/orders.sql              describes the orders and payments topics as Flink tables
sql/orders_avro.sql         the same tables, with orders read as Avro
sql/coupons.sql             counts the coupons in all stored orders
sql/revenue_job.sql         Flink job: revenue per category every 10 seconds
sql/unpaid_job.sql          Flink job: orders not paid within 30 seconds
```

## Next

- [x] Write Flink's results back to Kafka
- [x] Recover a Flink job from a checkpoint after a crash
- [x] Join two streams to find unpaid orders
- [x] Keep the payment service's work safe across crashes
- [x] Set bad messages aside instead of stopping
- [x] Check orders against a schema, and change it safely
- [x] Run Kafka on three servers and stop one
- [ ] Monitor lag and checkpoints
- [ ] Build the same job with Flink's DataStream API
