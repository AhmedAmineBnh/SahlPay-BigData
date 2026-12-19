
import json
import random
import argparse
from pathlib import Path
from datetime import datetime, timedelta, timezone
import sys

if "--mode" in sys.argv:
    if sys.argv[sys.argv.index("--mode") + 1] == "kafka":
        from producer_stream import main
        main()
        sys.exit(0)

random.seed(42)

parser = argparse.ArgumentParser()
parser.add_argument("--mode", choices=["file"], default="file")
parser.add_argument("--n", type=int, default=50000)
args = parser.parse_args()

data = Path(__file__).resolve().parent / "data"
data.mkdir(exist_ok=True)

cities = [
    "Rabat", "Casablanca", "Tanger", "Marrakech",
    "Fes", "Agadir", "Sale", "Meknes"
]

categories = [
    "Epicerie", "Carburant", "Telecom",
    "Restauration", "Pharmacie", "E-commerce"
]

merchants = []

for i in range(1, 301):
    merchants.append({
        "id": f"M-{i:03d}",
        "name": f"Merchant {i}",
        "city": random.choice(cities),
        "category": random.choice(categories),
        "latitude": round(random.uniform(29, 36), 6),
        "longitude": round(random.uniform(-9, -2), 6)
    })

with open(data / "merchants.json", "w", encoding="utf-8") as f:
    for merchant in merchants:
        f.write(json.dumps(merchant) + "\n")

statuses = [
    "INITIATED", "AUTHORIZED", "COMPLETED",
    "REJECTED", "REVERSED"
]

base_time = datetime(2026, 11, 15, tzinfo=timezone.utc)
previous = None

with open(data / "transactions_history.jsonl", "w", encoding="utf-8") as f:

    for i in range(1, args.n + 1):

        if previous is not None and random.random() < 0.02:
            f.write(json.dumps(previous) + "\n")
            continue

        merchant = random.choice(merchants)
        tx_type = random.choices(
            ["P2M", "P2P"], weights=[70, 30]
        )[0]

        event_time = base_time + timedelta(seconds=i)

        if random.random() < 0.05:
            event_time -= timedelta(
                seconds=random.randint(1, 900)
            )

        event = {
            "tx_id": f"TX-{i:08d}",
            "type": tx_type,
            "payer_wallet": f"W-{random.randint(1, 5000):05d}",
            "payee_id": merchant["id"] if tx_type == "P2M"
                        else f"W-{random.randint(1, 5000):05d}",
            "device_id": f"D-{random.randint(1, 4500):05d}",
            "city": merchant["city"] if tx_type == "P2M"
                    else random.choice(cities),
            "channel": random.choice(["APP", "QR", "USSD"]),
            "status": random.choices(
                statuses, weights=[5, 10, 75, 8, 2]
            )[0],
            "amount_mad": round(random.uniform(5, 3500), 2),
            "event_time": event_time.isoformat()
        }

        f.write(json.dumps(event) + "\n")
        previous = event

print(f"{args.n} evenements generes")
print(f"{len(merchants)} commercants generes")
print(f"Dossier : {data}")
