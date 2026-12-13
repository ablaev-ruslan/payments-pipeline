import random
import uuid
from datetime import datetime, timedelta, timezone

PROVIDERS = {
    "stripe": 0.93,
    "adyen": 0.92,
    "paypal": 0.90,
    "payfast": 0.78,
}

COUNTRIES = {
    "US": ("USD", 0.005),
    "DE": ("EUR", 0.004),
    "GB": ("GBP", 0.005),
    "UA": ("UAH", 0.006),
    "BR": ("BRL", 0.030),
}

MCCS = ["5411", "5812", "5999", "4829", "7995"]
DECLINE_REASONS = ["insufficient_funds", "do_not_honor", "expired_card", "suspected_fraud"]
MERCHANTS = [f"m-{i}" for i in range(1, 51)]

def make_event(txn, event_type, status, event_time, decline_reason=None):
    return {
        "event_id": str(uuid.uuid4()),
        "transaction_id": txn["transaction_id"],
        "event_type": event_type,
        "merchant_id": txn["merchant_id"],
        "provider": txn["provider"],
        "country": txn["country"],
        "mcc": None if random.random() < 0.02 else txn["mcc"],
        "card_bin": None if random.random() < 0.02 else txn["card_bin"],
        "amount": txn["amount"],
        "currency": txn["currency"],
        "status": status,
        "decline_reason": decline_reason,
        "latency_ms": int(random.lognormvariate(5.3, 0.5)),
        "event_time": event_time.isoformat(),
    }


def make_transaction(start_time):
    country = random.choice(list(COUNTRIES))
    currency, chargeback_rate = COUNTRIES[country]
    provider = random.choice(list(PROVIDERS))
    txn = {
        "transaction_id": str(uuid.uuid4()),
        "merchant_id": random.choice(MERCHANTS),
        "provider": provider,
        "country": country,
        "mcc": random.choice(MCCS),
        "card_bin": str(random.randint(400000, 559999)),
        "amount": round(random.lognormvariate(3.5, 1.0), 2),
        "currency": currency,
    }

    events = []
    t = start_time
    if random.random() < PROVIDERS[provider]:
        events.append(make_event(txn, "authorization", "approved", t))
        t += timedelta(seconds=random.randint(1, 60))
        events.append(make_event(txn, "capture", "captured", t))
        if random.random() < 0.03:
            t += timedelta(days=random.randint(1, 10))
            events.append(make_event(txn, "refund", "refunded", t))
        elif random.random() < chargeback_rate:
            t += timedelta(days=random.randint(5, 40))
            events.append(make_event(txn, "chargeback", "lost", t))
    else:
        reason = random.choice(DECLINE_REASONS)
        events.append(make_event(txn, "authorization", "declined", t, reason))
    return events

if __name__ == "__main__":
    for e in make_transaction(datetime.now(timezone.utc)):
        print(e)