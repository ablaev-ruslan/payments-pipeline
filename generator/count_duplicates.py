import json
from collections import Counter

from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "dup-checker",
    "auto.offset.reset": "earliest",
})
consumer.subscribe(["payment_events"])

counts = Counter()
empty_polls = 0

while empty_polls < 5:
    msg = consumer.poll(1.0)
    if msg is None:
        empty_polls += 1
        continue
    if msg.error():
        print("error:", msg.error())
        continue
    empty_polls = 0
    event = json.loads(msg.value())
    counts[event["event_id"]] += 1

consumer.close()

total = sum(counts.values())
duplicated = sum(1 for c in counts.values() if c > 1)
print("messages read:", total)
print("unique event_id:", len(counts))
print("event_id with duplicates:", duplicated)