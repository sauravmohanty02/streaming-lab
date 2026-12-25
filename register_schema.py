"""
Give the order schema to the registry, or only ask whether it would be accepted.

Run:  python register_schema.py                              register schemas/order.avsc
      python register_schema.py --check schemas/other.avsc   only ask, change nothing
"""

import argparse
import sys

from confluent_kafka.schema_registry import Schema, SchemaRegistryClient

SUBJECT = "orders_avro-value"   # the topic name + "-value": the form for that topic's messages


def main():
    parser = argparse.ArgumentParser(description="Register the order schema")
    parser.add_argument("file", nargs="?", default="schemas/order.avsc")
    parser.add_argument("--registry", default="http://localhost:8085")
    parser.add_argument("--check", action="store_true", help="only ask, change nothing")
    args = parser.parse_args()

    with open(args.file) as f:
        schema = Schema(f.read(), schema_type="AVRO")
    registry = SchemaRegistryClient({"url": args.registry})

    if args.check:
        ok = registry.test_compatibility(SUBJECT, schema)
        print("accepted: this change is safe" if ok else "REFUSED: this change would break someone")
        sys.exit(0 if ok else 1)

    schema_id = registry.register_schema(SUBJECT, schema)
    version = registry.lookup_schema(SUBJECT, schema).version
    print(f"{SUBJECT}: version {version}, id {schema_id}")


if __name__ == "__main__":
    main()
