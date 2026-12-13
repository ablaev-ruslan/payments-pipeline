import glob  
import pandas as pd 

files = sorted(glob.glob("data/history/events_*.parquet"))
total = 0
auth = 0
approved = 0
by_provider = {}
by_country_cb = {}

for f in files:
    df = pd.read_parquet(f, columns=["event_type", "status", "provider", "country"])
    total += len(df)
    a = df[df["event_type"] == "authorization"]
    auth += len(a)
    approved += (a["status"] == "approved").sum()
    for p, g in a.groupby("provider"):
        s = by_provider.setdefault(p, [0, 0])
        s[0] += (g["status"] == "approved").sum()
        s[1] += len(g)
    for c, g in df.groupby("country"):
        s = by_country_cb.setdefault(c, [0, 0])
        s[0] += (g["event_type"] == "chargeback").sum()
        s[1] += (g["event_type"] == "capture").sum()

print("files:", len(files), "rows:", total)
print("approval rate:", round(approved / auth, 4))
for p, (ok, n) in sorted(by_provider.items()):
    print("approval", p, round(ok / n, 4))
for c, (cb, cap) in sorted(by_country_cb.items()):
    print("chargeback ratio", c, round(cb / cap, 4))