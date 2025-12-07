import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

PRODUCT_IDS = [f"P{i:03d}" for i in range(1, 51)]
COUNTRIES = ["IN", "US", "UK", "DE", "CA"]
DEVICES = ["mobile", "desktop"]


def utc_now_iso():
    return datetime.now(timezone.utc).isoformat()


def random_page_view():
    return {
        "event_type": "page_view",
        "user_id": f"U{random.randint(1, 1000)}",
        "session_id": f"S{random.randint(1, 5000)}",
        "product_id": random.choice(PRODUCT_IDS),
        "timestamp": utc_now_iso(),
        "device": random.choice(DEVICES),
        "country": random.choice(COUNTRIES),
    }


def random_add_to_cart():
    base = random_page_view()
    base["event_type"] = "add_to_cart"
    return base


def random_purchase():
    base = random_page_view()
    base.update(
        {
            "event_type": "purchase",
            "order_id": f"O{random.randint(1, 100000)}",
            "quantity": random.randint(1, 3),
            "price": round(random.uniform(5, 200), 2),
            "currency": "USD",
        }
    )
    return base


def random_event():
    r = random.random()
    if r < 0.6:
        return random_page_view()
    elif r < 0.85:
        return random_add_to_cart()
    else:
        return random_purchase()


def main():
    producer = KafkaProducer(
        bootstrap_servers=["localhost:9092"],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    topic = "ecom-events-raw"
    print(f"Producing events to topic '{topic}'...")

    while True:
        event = random_event()
        producer.send(topic, value=event)
        print("Sent:", event)
        time.sleep(0.2)  # ~5 events per second


if __name__ == "__main__":
    main()
