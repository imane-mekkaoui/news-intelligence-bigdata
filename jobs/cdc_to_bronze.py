"""Lit le topic Debezium et écrit le Bronze speed en Delta Lake."""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.bronze_delta import BRONZE_COLUMNS, write_delta
from jobs.common import BRONZE_SPEED, CDC_TOPIC, kafka_bootstrap
from jobs.spark_session import run_cli


def _records(max_messages: int, timeout_s: int) -> list:
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        CDC_TOPIC,
        bootstrap_servers=kafka_bootstrap(),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id="bronze-speed",
        consumer_timeout_ms=timeout_s * 1000,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")) if raw else None,
    )
    rows = []
    try:
        for message in consumer:
            payload = message.value or {}
            after = payload.get("after")
            if not after:
                continue
            ts_ms = payload.get("ts_ms")
            if ts_ms:
                ingest_ts = datetime.fromtimestamp(ts_ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
            else:
                ingest_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
            rows.append({
                "source_file": "debezium",
                "source_category": after.get("theme_label") or "",
                "title": after.get("title") or "",
                "link": after.get("link") or "",
                "keywords": "",
                "creator": "",
                "description": after.get("description") or "",
                "content": "",
                "pubDate": after.get("published_at") or "",
                "full_description": "",
                "source_id": after.get("source_name") or "",
                "ingest_ts": ingest_ts,
                "ingest_path": "speed",
                "source_system": "debezium_cdc",
                "split": after.get("split") or "test",
            })
            if max_messages and len(rows) >= max_messages:
                break
        consumer.commit()
    finally:
        consumer.close()
    return rows


def consume_to_bronze(spark, max_messages: int = 0, timeout_s: int = 20) -> int:
    import pandas as pd

    rows = _records(max_messages, timeout_s)
    frame = pd.DataFrame(rows, columns=BRONZE_COLUMNS)
    if frame.empty:
        print(f"Aucun événement sur {CDC_TOPIC}")
        return 0
    before = BRONZE_SPEED
    print(f"{len(frame)} événements CDC")
    return write_delta(spark, frame, before, mode="append")


def main() -> None:
    run_cli(lambda spark: consume_to_bronze(spark))


if __name__ == "__main__":
    main()
