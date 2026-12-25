"""
Payment service that survives a restart: its notes are in a file, not in memory.

Run:  python safe_payment_service.py           reads JSON from `orders`
      python safe_payment_service.py --avro    reads Avro from `orders_avro`
"""

import argparse
import json
import random
import time
import uuid

from confluent_kafka import Consumer, Producer

from notebook import open_notebook, save_note, due_notes, mark_sent, count_waiting
from order_check import avro_reader, read_order
from payment_service import METHODS, payment_delay_ms


def plan_payment(order, late_pct, never_pct):
    """Decide when this order is paid. Returns (due_ms, payment as text)."""
    delay = payment_delay_ms(late_pct, never_pct)
    if delay is None:
        return None, None                           # this customer never pays
    due_ms = order["event_time"] + delay
    payment = {
        "payment_id": str(uuid.uuid4()),            # chosen once, then saved in the note
        "order_id": order["order_id"],
        "pay_method": random.choice(METHODS),
        "amount": round(order["price"] * order["quantity"], 2),
        "event_time": due_ms,
    }
    return due_ms, json.dumps(payment)


def send_due_payments(db, producer):
    """Send every payment whose time has come, and tick off the confirmed ones."""
    confirmed = []                                  # order ids Kafka says it has stored

    def on_delivery(err, msg):                      # Kafka's answer for one message
        if err is None:
            confirmed.append(msg.key().decode())
        else:
            print(f"  not delivered, will try again: {err}")

    now_ms = int(time.time() * 1000)
    for order_id, payment in due_notes(db, now_ms):
        producer.produce("payments", key=order_id, value=payment, on_delivery=on_delivery)   # 1. send
    producer.flush(10)                                                                       # 2. wait for the answers

    for order_id in confirmed:
        mark_sent(db, order_id)                                                              # 3. tick it off
        print(f"  paid    {order_id[:8]}")


def set_aside(producer, msg, reason):
    """Copy a bad message to the dead letter topic, with a note saying why."""
    problems = []
    producer.produce(
        "orders_dlq",
        key=msg.key(),
        value=msg.value(),                          # the original, unchanged
        headers={"reason": reason, "came_from": f"{msg.topic()}/{msg.partition()}/{msg.offset()}"},
        on_delivery=lambda err, _: problems.append(err) if err else None,
    )
    if producer.flush(10) or problems:
        raise RuntimeError(f"could not set the message aside: {problems}")   # bookmark stays where it is


def main():
    parser = argparse.ArgumentParser(description="Pay for orders, and survive restarts")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--late-pct", type=float, default=0.1, help="fraction paid after 40-60 s")
    parser.add_argument("--never-pct", type=float, default=0.1, help="fraction never paid")
    parser.add_argument("--avro", action="store_true", help="read Avro from orders_avro")
    parser.add_argument("--registry", default="http://localhost:8085")
    parser.add_argument("--notes", default="payments.db", help="the notebook file; use one per Kafka cluster")
    args = parser.parse_args()

    topic = "orders_avro" if args.avro else "orders"
    read = avro_reader(args.registry) if args.avro else read_order

    db = open_notebook(args.notes)                  # payments.db, unless you choose another file
    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": "payment-service",
        "group.instance.id": "payment-service-1",   # a fixed name: after a crash, take over at once
        "auto.offset.reset": "earliest",            # no bookmark yet: start at the beginning, skip nothing
        "enable.auto.commit": False,                # we move the bookmark ourselves
    })
    consumer.subscribe([topic])

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 5000,                 # give up on a message after 5 s; its note stays unsent
    })

    print(f"{count_waiting(db)} payments still waiting from last time")
    print(f"waiting for orders in {topic}... (Ctrl-C to stop)")
    try:
        while True:
            msg = consumer.poll(0.2)
            if msg is not None and msg.error() is None:
                order, reason = read(msg.value())
                if reason:
                    set_aside(producer, msg, reason)                      # 1. keep a copy
                    consumer.commit(message=msg, asynchronous=False)      # 2. move the bookmark
                    print(f"BAD message set aside: {reason}")
                    continue

                due_ms, payment = plan_payment(order, args.late_pct, args.never_pct)

                new = save_note(db, order["order_id"], due_ms, payment)   # 1. save the note
                consumer.commit(message=msg, asynchronous=False)          # 2. move the bookmark

                print(f"order {order['order_id'][:8]} " + ("noted" if new else "already noted, skipped"))

            send_due_payments(db, producer)         # runs about 5 times a second, even with no new orders
    except KeyboardInterrupt:
        print(f"\nstopping, {count_waiting(db)} payments still waiting (they are saved)")
    finally:
        consumer.close()
        db.close()


if __name__ == "__main__":
    main()
