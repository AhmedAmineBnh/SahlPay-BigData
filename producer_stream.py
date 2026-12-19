
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", default="kafka")
    parser.add_argument("--rate", type=float, default=20)
    args = parser.parse_args()

    with open("/workspace/data/merchants.json", "r") as f:
        merchants = [json.loads(line) for line in f]

    producer = KafkaProducer(
        bootstrap_servers="kafka:29092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all"
    )

    cities = [
        "Rabat", "Casablanca", "Tanger", "Marrakech",
        "Fes", "Agadir", "Sale", "Meknes"
    ]

    sequence = 0
    sent = 0
    previous = None

    print("Kafka producer started", flush=True)
    print(f"Target: {args.rate} events/sec", flush=True)

    def publish(event):
        nonlocal sent, previous

        producer.send(
            "transactions",
            key=event["tx_id"],
            value=event
        ).get(timeout=10)

        previous = event.copy()
        sent += 1

        if sent % 100 == 0:
            print(f"Published: {sent} events", flush=True)

    next_send = time.monotonic()

    try:
        while True:
            sequence += 1

            merchant = random.choice(merchants)

            tx_type = random.choices(
                ["P2M", "P2P"], weights=[70, 30]
            )[0]

            event = {
                "tx_id": "TX-" + uuid.uuid4().hex,
                "type": tx_type,
                "payer_wallet": f"W-{random.randint(1, 5000):05d}",
                "payee_id": merchant["id"] if tx_type == "P2M"
                    else f"W-{random.randint(1, 5000):05d}",
                "device_id": f"D-{random.randint(1, 4500):05d}",
                "city": merchant["city"] if tx_type == "P2M"
                    else random.choice(cities),
                "channel": random.choice(["APP", "QR", "USSD"]),
                "amount_mad": round(random.uniform(5, 3500), 2)
            }

            scenario = sequence % 100
            injected = True

            # Fraud scenario 1: shared device
            if scenario < 5:
                event["payer_wallet"] = f"W-SHARED-{sequence % 31:02d}"
                event["device_id"] = "D-SHARED-001"

            # Fraud scenario 2: circular transfers
            elif scenario < 8:
                ring = ["W-RING-A", "W-RING-B", "W-RING-C"]
                i = scenario - 5
                event["type"] = "P2P"
                event["payer_wallet"] = ring[i]
                event["payee_id"] = ring[(i + 1) % 3]
                event["amount_mad"] = 500.0

            # Fraud scenario 3: collector wallet
            elif scenario < 13:
                event["type"] = "P2P"
                event["payer_wallet"] = f"W-SENDER-{sequence}"
                event["payee_id"] = "W-COLLECTOR-001"
                event["amount_mad"] = round(random.uniform(5, 40), 2)

            else:
                injected = False

            final_status = "COMPLETED" if injected else random.choices(
                ["COMPLETED", "REJECTED", "REVERSED"],
                weights=[85, 12, 3]
            )[0]

            if final_status == "REJECTED":
                statuses = ["INITIATED", "REJECTED"]
            elif final_status == "REVERSED":
                statuses = [
                    "INITIATED", "AUTHORIZED", "COMPLETED", "REVERSED"
                ]
            else:
                statuses = [
                    "INITIATED", "AUTHORIZED", "COMPLETED"
                ]

            late = not injected and random.random() < 0.05

            for status in statuses:

                # Approximately 2% duplicate events
                if previous and random.random() < 0.02:
                    publish(previous.copy())
                    next_send += 1 / args.rate
                    time.sleep(max(0, next_send - time.monotonic()))

                timestamp = datetime.now(timezone.utc)

                if late:
                    timestamp -= timedelta(seconds=900)

                current = {
                    **event,
                    "status": status,
                    "event_time": timestamp.isoformat()
                }

                publish(current)

                next_send += 1 / args.rate
                time.sleep(max(0, next_send - time.monotonic()))

    except KeyboardInterrupt:
        print(f"\nStopped after {sent} events")

    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
