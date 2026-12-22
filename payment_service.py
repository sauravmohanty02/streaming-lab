"""
Payment service: reads every order from `orders` and, a few seconds later,
writes a payment for it to `payments`. Some orders are paid late, some never.

Run:  python payment_service.py
"""

import argparse   # reads command-line flags
import heapq      # a list that always hands back the smallest item first
import json       # bytes <-> dict
import random     # decides how long each customer takes to pay
import time       # the clock
import uuid       # unique payment ids

from confluent_kafka import Consumer, Producer

METHODS = ["card", "paypal", "apple-pay"]

def payment_delay_ms(late_pct: float, never_pct: float):
    """How long after the order this customer pays, in ms. None = never pays."""
    roll = random.random()                          # a number from 0.0 to 1.0
    if roll < never_pct:
        return None                                 # abandons the order
    if roll < never_pct + late_pct:
        return random.randint(40_000, 60_000)       # pays, but after the 30 s limit
    return random.randint(1_000, 15_000)            # the normal case: 1-15 s

def main():
    parser = argparse.ArgumentParser(description="Pay for orders, a little later")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--late-pct", type=float, default=0.1, help="fraction paid after 40-60 s")
    parser.add_argument("--never-pct", type=float, default=0.1, help="fraction never paid")
    args = parser.parse_args()

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": "payment-service",              # its own group: reads every order
        "auto.offset.reset": "latest",              # first run: start from new orders only
    })
    consumer.subscribe(["orders"])

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "client.id": "payments",
    })

    # Payments waiting for their time, earliest first: (due_ms, order_id, payment).
    # order_id breaks ties, so Python never has to compare two dicts.
    waiting = []
    print("waiting for orders... (Ctrl-C to stop)")
    try:
        while True:
            # 1. Take in a new order, if one has arrived (wait at most 0.2 s).
            msg = consumer.poll(0.2)
            if msg is not None and msg.error() is None:
                order = json.loads(msg.value())
                delay = payment_delay_ms(args.late_pct, args.never_pct)
                short_id = order["order_id"][:8]
                if delay is None:
                    print(f"order {short_id} will never be paid")
                else:
                    payment = {
                        "payment_id": str(uuid.uuid4()),
                        "order_id": order["order_id"],   # the join key
                        "pay_method": random.choice(METHODS),
                        "amount": round(order["price"] * order["quantity"], 2),
                        "event_time": order["event_time"] + delay,   # when the customer pays
                    }
                    heapq.heappush(waiting, (payment["event_time"], order["order_id"], payment))
                    print(f"order {short_id} will be paid in {delay / 1000:.0f} s")

            # 2. Send every payment whose time has come.
            now_ms = int(time.time() * 1000)
            while waiting and waiting[0][0] <= now_ms:
                _, order_id, payment = heapq.heappop(waiting)
                producer.produce("payments", key=order_id, value=json.dumps(payment))
                print(f"  paid    {order_id[:8]} {payment['amount']:>8.2f} by {payment['pay_method']}")
            producer.poll(0)                        # serve delivery reports
    except KeyboardInterrupt:
        print(f"\nstopping, {len(waiting)} payments still waiting (they are lost)")
    finally:
        consumer.close()                            # leave the group cleanly
        producer.flush(10)

if __name__ == "__main__":
    main()
