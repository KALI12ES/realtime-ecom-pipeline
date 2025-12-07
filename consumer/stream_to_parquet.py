import json
import os
from datetime import datetime
from pathlib import Path
from typing import List

import pandas as pd
from kafka import KafkaConsumer


KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "ecom-events-raw"

RAW_OUTPUT_BASE = Path("data/raw/ecom_events")
BATCH_SIZE = 500  # number of messages before writing a file
POLL_TIMEOUT_MS = 1000  # 1 second


def parse_event(value: bytes) -> dict:
    """Decode and normalize one Kafka message."""
    try:
        event = json.loads(value.decode("utf-8"))
    except Exception:
        return None

    # Ensure all expected keys exist
    base = {
        "event_type": event.get("event_type"),
        "user_id": event.get("user_id"),
        "session_id": event.get("session_id"),
        "product_id": event.get("product_id"),
        "order_id": event.get("order_id"),
        "quantity": event.get("quantity"),
        "price": event.get("price"),
        "currency": event.get("currency"),
        "device": event.get("device"),
        "country": event.get("country"),
        "timestamp": event.get("timestamp"),
    }

    # Parse event_date from timestamp
    ts = event.get("timestamp")
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        base["event_date"] = dt.date().isoformat()
    except Exception:
        base["event_date"] = None

    return base


def write_batch_to_parquet(events: List[dict]):
    if not events:
        return

    df = pd.DataFrame(events)

    # Drop rows with no date (bad or malformed events)
    df = df.dropna(subset=["event_date"])
    if df.empty:
        return

    # Group by event_date and write separate Parquet per day
    for event_date, group in df.groupby("event_date"):
        out_dir = RAW_OUTPUT_BASE / f"event_date={event_date}"
        out_dir.mkdir(parents=True, exist_ok=True)

        ts_suffix = datetime.utcnow().strftime("%Y%m%dT%H%M%S%f")
        out_file = out_dir / f"batch_{ts_suffix}.parquet"

        print(f"Writing {len(group)} records to {out_file}")
        group.to_parquet(out_file, index=False)


def main():
    RAW_OUTPUT_BASE.mkdir(parents=True, exist_ok=True)

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda v: v,  # we'll decode manually
    )

    print(f"Consuming from topic '{TOPIC}'...")
    buffer: List[dict] = []

    try:
        while True:
            msgs = consumer.poll(timeout_ms=POLL_TIMEOUT_MS)
            for _, records in msgs.items():
                for record in records:
                    evt = parse_event(record.value)
                    if evt is not None:
                        buffer.append(evt)

                    # When buffer is large enough → write to Parquet
                    if len(buffer) >= BATCH_SIZE:
                        write_batch_to_parquet(buffer)
                        buffer.clear()

    except KeyboardInterrupt:
        print("Interrupted by user, flushing remaining messages...")
    finally:
        # Flush any remaining
        if buffer:
            write_batch_to_parquet(buffer)
        consumer.close()


if __name__ == "__main__":
    main()
