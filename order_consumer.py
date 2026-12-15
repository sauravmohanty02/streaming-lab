import argparse
import json
from confluent_kafka import Consumer

parser = argparse.ArgumentParser()
parser.add_argument("--name", default="A")           # a label, so we can tell copies apart
parser.add_argument("--group", default="shipping")   # which team this copy joins
args = parser.parse_args()

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": args.group,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})

def on_assign(consumer, partitions):                 # Kafka gave us partitions
    print(f"[{args.name}] assigned {[p.partition for p in partitions]}")

def on_revoke(consumer, partitions):                 # Kafka is taking them back
    print(f"[{args.name}] revoked  {[p.partition for p in partitions]}")

consumer.subscribe(["orders"], on_assign=on_assign, on_revoke=on_revoke)
print(f"[{args.name}] waiting for orders... (Ctrl-C to stop)")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("error:", msg.error())
            continue

        order = json.loads(msg.value())
        print(f"[{args.name}] p{msg.partition()} offset {msg.offset()}  {order['user_id']} bought {order['quantity']}x {order['product']}")
        consumer.commit(message=msg, asynchronous=False)
except KeyboardInterrupt:
    print(f"\n[{args.name}] stopping...")
finally:
    consumer.close()