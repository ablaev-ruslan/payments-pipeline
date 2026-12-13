from confluent_kafka import Producer
import json

producer = Producer({"bootstrap.servers": "localhost:9092"})

event = {
    "event_id": "e-1",
    "transaction_id": "t-1",
    "event_type": "authorization",
    "amount": 100.0,
    "status": "approved",
}

producer.produce(
    topic="payment_events",
    key=event["transaction_id"],
    value=json.dumps(event),
)
producer.flush()
print("sent")