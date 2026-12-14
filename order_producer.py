"""
Kafka producer: pretends to be a shop's checkout service and writes
one JSON event to the topic `orders` for every order placed.

Run:  python order_producer.py --rate 5 --count 50
"""

import argparse   # reads command-line flags such as --rate and --count
import json       # turns a dict into JSON text (Kafka only stores bytes)
import random     # picks random products and users
import time       # sleeping between orders and reading the clock
import uuid       # unique order ids

from confluent_kafka import Producer

# Fake catalogue: product name -> (category, unit price in dollars).
PRODUCTS = {
    "laptop":     ("electronics", 1200.00),
    "headphones": ("electronics",  150.00),
    "phone":      ("electronics",  800.00),
    "sneakers":   ("fashion",      110.00),
    "jacket":     ("fashion",      180.00),
    "coffee":     ("grocery",       14.50),
    "olive-oil":  ("grocery",       22.00),
    "novel":      ("books",         18.00),
}

# 20 fake customers. user_id becomes the message key, and the key decides the partition.
USERS = [f"user-{i}" for i in range(1, 21)]

def make_order(late_pct: float) -> dict:
    """Build one fake order event as a dict."""
    product = random.choice(list(PRODUCTS))         # a random product name
    category, price = PRODUCTS[product]             # unpack its (category, price) tuple
    event_time_ms = int(time.time() * 1000)         # now, in milliseconds since 1970

    # Some real events arrive late, e.g. from a phone that was offline.
    # With probability late_pct, pretend this order happened 5-30 s ago.
    # Flink's watermarks exist to handle exactly this.
    if random.random() < late_pct:
        event_time_ms -= random.randint(5_000, 30_000)

    return {
        "order_id": str(uuid.uuid4()),              # random, globally unique id
        "user_id": random.choice(USERS),
        "product": product,
        "category": category,
        "price": price,
        "quantity": random.randint(1, 3),           # 1, 2 or 3
        "event_time": event_time_ms,                # WHEN it happened, not when Kafka got it
    }

def on_delivery(err, msg):
    """Delivery report: runs inside poll() or flush() once the broker answers."""
    if err is not None:
        print(f"  !! delivery failed: {err}")
        return
    print(f"  -> stored in partition {msg.partition()} at offset {msg.offset()} "
          f"(key={msg.key().decode()})")

def main():
    parser = argparse.ArgumentParser(description="Produce fake orders to Kafka")
    parser.add_argument("--bootstrap", default="localhost:9092", help="Kafka address (the EXTERNAL listener)")
    parser.add_argument("--topic", default="orders", help="topic to write to")
    parser.add_argument("--rate", type=float, default=2.0, help="orders per second")
    parser.add_argument("--count", type=int, default=0, help="how many to send (0 = run until Ctrl-C)")
    parser.add_argument("--late-pct", type=float, default=0.0, help="fraction of orders with an old timestamp (0.0-1.0)")
    args = parser.parse_args()                      # --late-pct becomes args.late_pct

    producer = Producer({
        "bootstrap.servers": args.bootstrap,        # first broker to ask for metadata
        "acks": "all",                              # confirm only once every in-sync replica has it
        "enable.idempotence": True,                 # retries never create duplicates; order is kept
        "linger.ms": 5,                             # wait up to 5 ms to batch messages together
        "client.id": "checkout",                    # name shown in broker logs and metrics
    })

    sent = 0
    try:
        while args.count == 0 or sent < args.count:  # forever, or until --count is reached
            order = make_order(args.late_pct)
            print(f"order {order['order_id'][:8]} {order['user_id']:>8} bought "
                  f"{order['quantity']}x {order['product']}")

            producer.produce(
                topic=args.topic,
                key=order["user_id"],               # same user -> same partition -> in order
                value=json.dumps(order),
                on_delivery=on_delivery,
            )
            producer.poll(0)                        # serve ready delivery reports without waiting

            sent += 1
            time.sleep(1.0 / args.rate)             # rate 2 -> half a second between orders
    except KeyboardInterrupt:                       # Ctrl-C lands here instead of a stack trace
        print("\nstopping...")
    finally:
        # Block until everything buffered is delivered (at most 10 s).
        # Skip this and the last few orders are lost when the program exits.
        remaining = producer.flush(10)
        print(f"sent {sent} orders, {remaining} still undelivered")

if __name__ == "__main__":                          # run main() only when executed, not imported
    main()