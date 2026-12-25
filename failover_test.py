"""
Send orders to the 3-server cluster, then check that every confirmed one is really there.
Stop a server while it runs.

Run:  python failover_test.py --seconds 60
      python failover_test.py --seconds 40 --acks 1
"""

import argparse
import json
import time
from collections import Counter

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from order_producer import make_order

SERVERS = "localhost:9192,localhost:9292,localhost:9392"
TOPIC = "orders"


def end_offsets(consumer):
    """Where each partition ends right now."""
    for attempt in range(10):
        try:
            partitions = consumer.list_topics(TOPIC, timeout=20).topics[TOPIC].partitions
            return {p: consumer.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=20)[1] for p in partitions}
        except KafkaException:
            time.sleep(2)                   # a new leader may need a moment
    raise SystemExit("Kafka can't tell us what it has stored. Are at least two servers running?")


def read_back(consumer, start, end):
    """Count how often each order id is stored between two points."""
    found = Counter()
    for p in start:
        if start[p] == end[p]:
            continue                        # nothing new here
        consumer.assign([TopicPartition(TOPIC, p, start[p])])
        while consumer.position([TopicPartition(TOPIC, p)])[0].offset < end[p]:
            msg = consumer.poll(1.0)
            if msg is not None and msg.error() is None:
                found[json.loads(msg.value())["order_id"]] += 1
    return found


def main():
    parser = argparse.ArgumentParser(description="Send orders and check that none are lost")
    parser.add_argument("--bootstrap", default=SERVERS)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--rate", type=float, default=10.0, help="orders per second")
    parser.add_argument("--acks", choices=["all", "1"], default="all", help="who must have the order before it counts as saved")
    args = parser.parse_args()

    consumer = Consumer({"bootstrap.servers": args.bootstrap, "group.id": "failover-test",
                         "enable.auto.commit": False, "log_level": 2})
    start = end_offsets(consumer)

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "acks": args.acks,                  # all = every up-to-date copy, 1 = only the leader
        "enable.idempotence": args.acks == "all",   # a retry never stores an order twice (needs acks=all)
        "log_level": 2,                     # hide the many "connection lost" lines
    })
    confirmed = set()       # orders Kafka said it saved
    slowest = 0.0           # longest wait for a confirmation

    def send():
        order = make_order(0)
        sent_at = time.time()

        def on_delivery(err, msg):
            nonlocal slowest
            if err is None:
                confirmed.add(order["order_id"])
                slowest = max(slowest, time.time() - sent_at)
            else:
                print(f"  not saved: {err}")

        producer.produce(TOPIC, key=order["user_id"], value=json.dumps(order), on_delivery=on_delivery)

    send()                                  # the first one is slow: it opens the connections
    producer.flush(60)
    slowest = 0.0

    sent = 1
    began = time.time()
    while time.time() - began < args.seconds:
        send()
        sent += 1
        time.sleep(1 / args.rate)
        producer.poll(0)                    # collect the answers that have arrived
        if sent % int(args.rate * 2) == 0:
            print(f"{time.time() - began:4.0f} s   sent {sent:4}   waiting for Kafka {sent - len(confirmed):3}")
    producer.flush(120)

    found = read_back(consumer, start, end_offsets(consumer))
    consumer.close()
    print(f"\nsent {sent}, confirmed {len(confirmed)}")
    print(f"missing from Kafka: {len(confirmed - set(found))}")
    print(f"stored twice:       {sum(1 for n in found.values() if n > 1)}")
    print(f"longest wait for a confirmation: {slowest:.1f} s")


if __name__ == "__main__":
    main()
