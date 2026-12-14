"""Test Kafka's connection steps one at a time and say which one breaks."""
import socket                                          # raw TCP, no Kafka involved
import sys                                             # command-line arguments and exit
from confluent_kafka import KafkaException, Producer   # the Kafka client and its error type
from confluent_kafka.admin import AdminClient          # admin client: asks for metadata

bootstrap = sys.argv[1] if len(sys.argv) > 1 else "localhost:9092"
host, port = bootstrap.rsplit(":", 1)                  # "localhost:9092" -> "localhost", "9092"

# Check 1: is anything listening at the bootstrap address?
try:
    socket.create_connection((host, int(port)), timeout=3).close()
    print(f"check 1 ok: something is listening at {bootstrap}")
except OSError as e:
    sys.exit(f"check 1 FAILED: cannot connect to {bootstrap}: {e}")

# Check 2: ask for metadata. The answer includes the broker's ADVERTISED address.
try:
    metadata = AdminClient({"bootstrap.servers": bootstrap}).list_topics(timeout=5)
except KafkaException as e:
    sys.exit("check 2 FAILED: the bootstrap answered, but the advertised address is unusable here.\n"
             f"  The log lines above say why (look for 'Failed to resolve' or 'refused'). {e}")
for broker in metadata.brokers.values():
    print(f"check 2 ok: broker {broker.id} advertises {broker.host}:{broker.port}")

# Check 3: write one message. This goes to the advertised address.
results = []
producer = Producer({"bootstrap.servers": bootstrap, "message.timeout.ms": 5000})  # give up after 5 s
producer.produce("netcheck", b"ping", on_delivery=lambda err, msg: results.append((err, msg)))
producer.flush(7)                                      # wait up to 7 s for the broker's answer
err, msg = results[0] if results else ("no answer", None)
if err:
    print(f"check 3 FAILED: could not write: {err}")
else:
    print(f"check 3 ok: wrote to partition {msg.partition()} at offset {msg.offset()}")