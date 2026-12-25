"""Decide whether a message from `orders` is usable."""

import json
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


def read_order(raw):
    """Returns (order, None) for a good message, (None, reason) for a bad one."""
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
    if order["event_time"] > (time.time() + 3600) * 1000:
        return None, "event_time is in the future"
    return order, None
