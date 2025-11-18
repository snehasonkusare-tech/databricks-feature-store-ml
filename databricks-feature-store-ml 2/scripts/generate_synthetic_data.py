import os, csv, random
from datetime import datetime, timedelta
import pathlib

base = os.getenv("OUT_BASE", "./synthetic_raw")
paths = {
    "transactions": os.path.join(base, "transactions"),
    "customers": os.path.join(base, "customers"),
    "interactions": os.path.join(base, "interactions")
}
for p in paths.values():
    pathlib.Path(p).mkdir(parents=True, exist_ok=True)

cust_path = os.path.join(paths["customers"], "customers.csv")
with open(cust_path, "w", newline="") as f:
    w = csv.writer(f); w.writerow(["customer_id","signup_ts","segment"])
    for cid in range(1000, 1100):
        signup = datetime.utcnow() - timedelta(days=random.randint(30, 400))
        w.writerow([cid, signup.isoformat(), random.choice(["basic","pro","enterprise"])])

txn_path = os.path.join(paths["transactions"], "transactions.csv")
with open(txn_path, "w", newline="") as f:
    w = csv.writer(f); w.writerow(["transaction_id","customer_id","txn_ts","amount","mcc"])
    tid = 1
    for cid in range(1000, 1100):
        for _ in range(random.randint(5, 40)):
            ts = datetime.utcnow() - timedelta(days=random.randint(0, 60), minutes=random.randint(0, 1440))
            amt = round(random.uniform(5, 800), 2)
            w.writerow([tid, cid, ts.isoformat(), amt, random.choice([5411,5541,5732,5999])])
            tid += 1

intx_path = os.path.join(paths["interactions"], "interactions.csv")
with open(intx_path, "w", newline="") as f:
    w = csv.writer(f); w.writerow(["event_id","customer_id","event_ts","channel"])
    eid = 1
    for cid in range(1000, 1100):
        for _ in range(random.randint(3, 25)):
            ts = datetime.utcnow() - timedelta(days=random.randint(0, 90), minutes=random.randint(0, 1440))
            w.writerow([eid, cid, ts.isoformat(), random.choice(["email","app","web","support"])])
            eid += 1

print(f"Wrote synthetic CSVs under {base}/...")
