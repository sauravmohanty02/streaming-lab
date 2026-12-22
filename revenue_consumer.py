import argparse
import json
from confluent_kafka import Consumer

parser = argparse.ArgumentParser()
parser.add_argument("--group", default="dashboard")
parser.add_argument("--isolation", default="read_committed",
                    choices=["read_committed", "read_uncommitted"])
args = parser.parse_args()

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": args.group,
    "auto.offset.reset": "latest",
    "isolation.level": args.isolation,
})
consumer.subscribe(["revenue_per_window"])
print(f"waiting for results, {args.isolation}... (Ctrl-C to stop)")

seen = set()                                         # windows we have already printed

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("error:", msg.error())
            continue

        category = msg.key().decode()
        row = json.loads(msg.value())
        window = (category, row["window_start"])
        note = "  <-- DUPLICATE" if window in seen else ""
        seen.add(window)

        start = row["window_start"][11:19]
        end = row["window_end"][11:19]
        print(f"{start} - {end}  {category:<12} {row['orders']:>3} orders  {row['revenue']:>10.2f}{note}")
except KeyboardInterrupt:
    print("\nstopping...")
finally:
    consumer.close()
