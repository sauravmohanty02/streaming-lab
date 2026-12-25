"""
Read everything the pipeline stored in the cluster, and check it adds up.

Run:  python pipeline_check.py
"""

import argparse
import json
import sqlite3
from collections import Counter, defaultdict
from datetime import datetime
from zoneinfo import ZoneInfo

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition

from failover_test import SERVERS

SETTLE_MS = 60_000      # Flink needs up to about a minute to decide about an order


def read_all(bootstrap, topic):
    """Every message in a topic, as (partition, dict)."""
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "pipeline-check",
                         "enable.auto.commit": False, "enable.partition.eof": True,
                         "isolation.level": "read_committed", "log_level": 2})
    partitions = consumer.list_topics(topic, timeout=20).topics[topic].partitions
    consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in partitions])
    rows, finished = [], set()
    while len(finished) < len(partitions):
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error() is None:
            rows.append((msg.partition(), json.loads(msg.value())))
        elif msg.error().code() == KafkaError._PARTITION_EOF:
            finished.add(msg.partition())           # reached the end of this partition
    consumer.close()
    return rows


def slowest_partition(rows):
    """The newest event time in each partition, then the oldest of those: Flink's clock."""
    newest = defaultdict(int)
    for partition, row in rows:
        newest[partition] = max(newest[partition], row["event_time"])
    return min(newest.values(), default=0)


def main():
    parser = argparse.ArgumentParser(description="Check orders, payments, alerts and revenue")
    parser.add_argument("--bootstrap", default=SERVERS)
    parser.add_argument("--notes", default="payments-cluster.db")
    args = parser.parse_args()

    order_rows = read_all(args.bootstrap, "orders")
    payment_rows = read_all(args.bootstrap, "payments")
    alerts = Counter(row["order_id"] for _, row in read_all(args.bootstrap, "unpaid_orders"))
    revenue = read_all(args.bootstrap, "revenue_per_window")

    orders = {row["order_id"]: row for _, row in order_rows}
    paid_at = {row["order_id"]: row["event_time"] for _, row in payment_rows}
    noted = {row[0] for row in sqlite3.connect(args.notes).execute("SELECT order_id FROM notes")}

    # Leave out the newest orders: Flink may still be waiting for their payments.
    clock = min(slowest_partition(order_rows), slowest_partition(payment_rows))
    decided = {i: o for i, o in orders.items() if o["event_time"] < clock - SETTLE_MS}

    print(f"orders:   {len(order_rows)} stored, {len(order_rows) - len(orders)} twice")
    print(f"payments: {len(payment_rows)} stored, {len(payment_rows) - len(paid_at)} twice")
    print(f"orders the payment service missed: {len(set(decided) - noted)}")

    # An alert is right when no payment came within 30 seconds of the order.
    expected = {i for i, o in decided.items()
                if not (i in paid_at and 0 <= paid_at[i] - o["event_time"] <= 30_000)}
    got = set(alerts) & set(decided)
    print(f"alerts:   {len(expected)} expected, {len(expected - got)} missing, "
          f"{len(got - expected)} wrong, {sum(alerts[i] - 1 for i in got)} twice")

    # Add up the same 10-second windows ourselves, and compare with Flink's rows.
    ours = defaultdict(lambda: [0, 0.0])
    for order in orders.values():
        start = order["event_time"] // 10_000 * 10_000
        if start + 10_000 < clock - SETTLE_MS:
            window = ours[(order["category"], start)]
            window[0] += 1
            window[1] += order["price"] * order["quantity"]
    flink = defaultdict(list)
    for _, row in revenue:
        start = datetime.fromisoformat(row["window_start"]).replace(tzinfo=ZoneInfo("America/Chicago"))
        flink[(row["category"], int(start.timestamp() * 1000))].append((row["orders"], float(row["revenue"])))
    right = sum(1 for key, (n, total) in ours.items() if flink[key] == [(n, round(total, 2))])
    print(f"revenue:  {len(ours)} windows expected, {right} right")


if __name__ == "__main__":
    main()
