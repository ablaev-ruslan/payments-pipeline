import json
import random
import time
import sys 
from datetime import datetime, timezone

from confluent_kafka import Producer

from events import make_transaction

TOPIC = "payment_events"
DUPLICATE_RATE = 0.02

producer = Producer({"bootstrap.servers": "localhost:9092"})


def send(event):
    producer.produce(
        TOPIC,
        key=event["transaction_id"],
        value=json.dumps(event),
    )


def main(n_transactions=1000, pause=0.01):
    sent = 0
    for _ in range(n_transactions):
        for event in make_transaction(datetime.now(timezone.utc)):
            send(event)
            sent += 1
            if random.random() < DUPLICATE_RATE:
                send(event)
                sent += 1
        producer.poll(0)
        time.sleep(pause)
    producer.flush()
    print("events sent:", sent)


if __name__ == "__main__":
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 1000
    main(n_transactions=n)