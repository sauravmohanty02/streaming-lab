"""Decide whether an order message is usable."""

import json
import struct
import time

# Every order needs these fields, with these types.
FIELDS = {
    "order_id": str,
    "user_id": str,
    "product": str,
    "category": str,
    "price": (int, float),
    "quantity": int,
    "event_time": int,
}


def check_values(order):
    """Do the values make sense? Returns the problem, or None."""
    if not 0 < order["price"] < 1_000_000:
        return "price is out of range"
    if order["quantity"] < 1:
        return "quantity is below 1"
    if order["event_time"] > (time.time() + 3600) * 1000:
        return "event_time is in the future"
    return None


def read_order(raw):
    """JSON. Returns (order, None) for a good message, (None, reason) for a bad one."""
    if raw is None:
        return None, "empty message"
    try:
        order = json.loads(raw)
    except ValueError:
        return None, "not valid JSON"
    if not isinstance(order, dict):
        return None, "not a JSON object"
    for field, kind in FIELDS.items():
        if field not in order:
            return None, f"missing field: {field}"
        if not isinstance(order[field], kind):
            return None, f"wrong type: {field}"
    problem = check_values(order)
    return (None, problem) if problem else (order, None)


def avro_reader(registry_url):
    """Returns a function like read_order, but for Avro messages."""
    # Imported here so the JSON version works without the Avro extras.
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer
    from confluent_kafka.schema_registry.error import SchemaRegistryError
    from confluent_kafka.serialization import MessageField, SerializationContext, SerializationError

    with open("schemas/order.avsc") as f:
        our_schema = f.read()
    from_avro = AvroDeserializer(SchemaRegistryClient({"url": registry_url}), our_schema)
    where = SerializationContext("orders_avro", MessageField.VALUE)

    def read_avro_order(raw):
        if raw is None:
            return None, "empty message"
        try:
            order = from_avro(raw, where)
        except (SerializationError, ValueError, EOFError, IndexError, struct.error):
            return None, "not valid Avro"
        except SchemaRegistryError as e:
            if e.http_status_code == 404:
                return None, "unknown schema id"
            raise                       # the registry has a problem, not the message
        problem = check_values(order)
        return (None, problem) if problem else (order, None)

    return read_avro_order
