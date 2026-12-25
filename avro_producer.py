"""
Kafka producer that checks every order against the schema before sending it.
Writes Avro to the topic `orders_avro`.

Run:  python avro_producer.py --count 10
      python avro_producer.py --count 10 --bug rename    pretend a developer renamed `price`
      python avro_producer.py --count 10 --schema schemas/order_v2.avsc --coupons
"""

import argparse
import json
import random
import sys
import time

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.serialization import MessageField, SerializationContext

from order_producer import make_order, on_delivery

TOPIC = "orders_avro"


def add_bug(order, bug):
    """Break an order on purpose, the way a coding mistake would."""
    if bug == "rename":
        order["unit_price"] = order.pop("price")
    elif bug == "missing":
        del order["event_time"]
    elif bug == "extra":
        order["coupon"] = "XMAS10"
    elif bug == "text":
        order["price"] = "eighteen dollars"
    elif bug == "negative":
        order["price"] = -order["price"]


def main():
    parser = argparse.ArgumentParser(description="Produce schema-checked orders")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--registry", default="http://localhost:8085")
    parser.add_argument("--rate", type=float, default=2.0, help="orders per second")
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--bug", choices=["rename", "missing", "extra", "text", "negative"])
    parser.add_argument("--schema", default="schemas/order.avsc", help="which version to write with")
    parser.add_argument("--coupons", action="store_true", help="give about 30%% of the orders a coupon")
    args = parser.parse_args()

    with open(args.schema) as f:
        schema = f.read()
    registry = SchemaRegistryClient({"url": args.registry})
    to_avro = AvroSerializer(registry, schema, conf={
        "auto.register.schemas": False,   # never add a schema by accident
        "validate.strict.allow.default": True,   # an unknown field is an error; a missing one
                                                 # is fine only if the schema has a default
    })
    where = SerializationContext(TOPIC, MessageField.VALUE)

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "acks": "all",
        "enable.idempotence": True,
    })

    sent = refused = 0
    try:
        for _ in range(args.count):
            order = make_order(0)
            if args.coupons and random.random() < 0.3:
                order["coupon"] = "XMAS10"
            add_bug(order, args.bug)
            try:
                value = to_avro(order, where)
            except (ValueError, TypeError) as e:
                refused += 1
                print(f"REFUSED, not sent: {e}")
            except SchemaRegistryError as e:
                sys.exit(f"The registry doesn't have this schema: {e}\nRegister it first: python register_schema.py {args.schema}")
            else:
                producer.produce(TOPIC, key=order["user_id"], value=value, on_delivery=on_delivery)
                sent += 1
                print(f"order {order['order_id'][:8]}: {len(value)} bytes as Avro, "
                      f"{len(json.dumps(order))} as JSON")
            producer.poll(0)
            time.sleep(1 / args.rate)
    except KeyboardInterrupt:
        print("\nstopping...")
    finally:
        left = producer.flush(10)
        print(f"sent {sent}, refused {refused}, {left} still undelivered")


if __name__ == "__main__":
    main()
