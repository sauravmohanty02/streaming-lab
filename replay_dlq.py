"""
Look at the orders that were set aside, and send back the ones that can be fixed.

Run:  python replay_dlq.py           only look
      python replay_dlq.py --send    fix what can be fixed and send it to `orders`
"""

import argparse
import json

from confluent_kafka import Consumer, Producer

from order_check import read_order


def fix_order(raw, stored_ms):
    """Returns a repaired order, or None if we can't repair it safely."""
    try:
        order = json.loads(raw)
    except (ValueError, TypeError):
        return None                                 # not JSON, or empty
    if not isinstance(order, dict):
        return None

    try:                                            # "18.0" -> 18.0
        if isinstance(order.get("price"), str):
            order["price"] = float(order["price"])
        if isinstance(order.get("quantity"), str):
            order["quantity"] = int(order["quantity"])
    except ValueError:
        return None                                 # "abc" can't become a number

    if "event_time" not in order:
        order["event_time"] = stored_ms             # best guess: when Kafka stored it

    good, _ = read_order(json.dumps(order))         # does it pass the normal check now?
    return good


def main():
    parser = argparse.ArgumentParser(description="Look at bad orders, or send fixed ones back")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--send", action="store_true", help="send the fixed orders to `orders`")
    args = parser.parse_args()

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": "dlq-replay" if args.send else "dlq-viewer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(["orders_dlq"])
    producer = Producer({"bootstrap.servers": args.bootstrap, "acks": "all", "enable.idempotence": True})

    try:
        while (msg := consumer.poll(5.0)) is not None:      # stop after 5 quiet seconds
            if msg.error():
                raise RuntimeError(msg.error())
            reason = dict(msg.headers() or [])["reason"].decode()
            order = fix_order(msg.value(), msg.timestamp()[1])

            print(f"{reason:<32} {(msg.value() or b'').decode(errors='replace')[:60]}")
            if order is None:
                print("    can't fix, stays in the DLQ")
            elif not args.send:
                print("    can be fixed")
            else:
                producer.produce("orders", key=order["user_id"], value=json.dumps(order))
                if producer.flush(10):
                    raise RuntimeError("Kafka did not confirm, stopping")
                print("    fixed and sent back")

            if args.send:
                consumer.commit(message=msg, asynchronous=False)   # don't send it again next time
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
