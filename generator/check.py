from datetime import datetime, timezone
from events import make_transaction

total = 0
missing_mcc = 0
missing_bin = 0

for _ in range(10000):
    for e in make_transaction(datetime.now(timezone.utc)):
        total += 1
        if e["mcc"] is None:
            missing_mcc += 1
        if e["card_bin"] is None:
            missing_bin += 1

print("events:", total)
print("mcc None:", missing_mcc, round(missing_mcc / total * 100, 2), "%")
print("card_bin None:", missing_bin, round(missing_bin / total * 100, 2), "%")