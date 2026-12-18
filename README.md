# Streaming Lab

A small real-time data pipeline that runs on a laptop. A Python producer writes shop orders to **Apache Kafka**. A Python consumer group reads them, and **Apache Flink** calculates live revenue from the same stream with SQL.

I built it to learn how streaming systems behave, including when a consumer stops, when orders arrive late, and when old data has to be processed again.

![Kafka 4.3.2](https://img.shields.io/badge/Kafka-4.3.2-231F20?logo=apachekafka&logoColor=white)
![Flink 2.2.1](https://img.shields.io/badge/Flink-2.2.1-E6526F?logo=apacheflink&logoColor=white)
![Python 3](https://img.shields.io/badge/Python-3-3776AB?logo=python&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

## Architecture

```mermaid
flowchart LR
    subgraph host["Your computer"]
        P["order_producer.py"]
        A["order_consumer.py (A)"]
        B["order_consumer.py (B)"]
    end
    subgraph docker["Docker network"]
        K[("Kafka<br/>topic: orders<br/>3 partitions")]
        UI["Kafka UI :8080"]
        JM["Flink JobManager :8081"]
        TM["Flink TaskManager<br/>4 slots"]
    end
    P -->|"localhost:9092, key = user_id"| K
    K -->|"group: shipping"| A
    K -->|"group: shipping"| B
    K -->|"kafka:29092"| TM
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

## Quick start

You need Docker with Compose, and Python 3.

```bash
git clone https://github.com/sauravmohanty02/streaming-lab.git
cd streaming-lab

# Start Kafka, Kafka UI and Flink (the first build takes a few minutes)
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

## Experiments and results

| Experiment | What happened |
|---|---|
| **Failover:** stop one of two consumers while orders are flowing | The other took over its partition at the next offset. All 60 orders were read once. |
| **Lag:** send 30 orders with no consumer running | Kafka kept them, lag rose to 30, and the consumer caught up when it restarted. |
| **Replay:** move the group back to the start | All 170 stored orders were read again. |
| **Late orders:** give 30% of 500 orders a time 5–30 seconds in the past | Waiting 5 seconds for late orders missed 70 of them. Waiting 30 seconds missed none, but results came later. |

## How it works

- **Order per customer.** Each message is keyed by `user_id`, so one customer's orders stay in one partition and in sequence.
- **No silent loss.** The consumer saves its position after handling an order. A crash can repeat an order, but not skip one.
- **No duplicates from retries.** The producer uses `acks=all` and idempotent writes.
- **Event time.** Flink groups orders by when they happened, not when they arrived. A watermark decides how long to wait for late ones.

This is a learning setup: one Kafka broker, no encryption, and Kafka's data lives inside its container.

## Project layout

```
docker-compose.yml          Kafka, Kafka UI and Flink
flink/Dockerfile            Flink image with the Kafka connector
scripts/create-topics.sh    creates the topics
netcheck.py                 tests the Kafka connection in three steps
order_producer.py           writes random orders
order_consumer.py           reads orders as part of a consumer group
sql/orders.sql              describes the topic as a Flink table
```

## Next

- [ ] Write Flink's results back to Kafka
- [ ] Recover a Flink job from a checkpoint after a crash
- [ ] Build the same job with Flink's DataStream API
