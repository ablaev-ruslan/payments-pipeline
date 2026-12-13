from confluent_kafka import Producer
import json

producer = Producer({"bootstrap.servers": "localhost:9092"})

for i in range(10):
    key = f"t-{i % 3}"
    event = {"event_id": f"e-{i}", "transaction_id": key}
    producer.produce("payment_events", key=key, value=json.dumps(event))

producer.flush()
print("sent 10")