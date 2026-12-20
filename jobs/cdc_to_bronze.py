"""Lit le topic Debezium et ecrit le Bronze speed en Delta Lake."""

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.bronze_delta import BRONZE_COLUMNS, write_delta
from jobs.common import API_CORPUS, BRONZE_SPEED, CDC_TOPIC, kafka_bootstrap, spark_path
from jobs.spark_session import run_cli
from jobs.text_features import normalize_link


def parse_cdc_event(payload: dict | None, source_filter: str = "api") -> dict | None:
    """Transforme un evenement CDC Debezium en ligne Bronze, ou None s'il est ignore."""
    if not isinstance(payload, dict):
        return None
    event = payload.get("payload") if isinstance(payload.get("payload"), dict) else payload
    after = event.get("after")
    if not isinstance(after, dict) or not after:
        return None

    corpus = str(after.get("corpus") or "")
    is_api = corpus == API_CORPUS
    if source_filter == "api" and not is_api:
        return None

    ts_ms = event.get("ts_ms")
    if ts_ms:
        ingest_ts = datetime.fromtimestamp(ts_ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    else:
        ingest_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")

    return {
        "source_file": "newsdata_api" if is_api else "debezium",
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
        "country": after.get("country") or "",
        "language": after.get("language") or "",
        "ingest_ts": ingest_ts,
        "ingest_path": "speed",
        "source_system": "newsdata_api_cdc" if is_api else "debezium_cdc",
        "split": after.get("split") or "test",
    }


def _existing_speed_links(spark) -> set[str]:
    try:
        df = spark.read.format("delta").load(spark_path(BRONZE_SPEED)).select("link")
        return {
            normalize_link(row.link)
            for row in df.collect()
            if row.link and normalize_link(row.link)
        }
    except Exception:
        return set()


def deduplicate_rows(rows: list[dict], existing_links: set[str] | None = None) -> list[dict]:
    """Supprime les doublons intra-lot et ceux deja presents dans Bronze Speed."""
    seen = set(existing_links or set())
    unique = []
    for row in rows:
        key = normalize_link(row.get("link")) or f"title:{row.get('title', '').strip()}"
        if key in seen:
            continue
        seen.add(key)
        unique.append(row)
    return unique


def _build_consumer(timeout_s: int):
    from kafka import KafkaConsumer

    return KafkaConsumer(
        CDC_TOPIC,
        bootstrap_servers=kafka_bootstrap(),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id="bronze-speed",
        consumer_timeout_ms=timeout_s * 1000,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")) if raw else None,
    )


def consume_to_bronze(
    spark,
    max_messages: int = 0,
    timeout_s: int = 20,
    consumer=None,
    source_filter: str | None = None,
) -> int:
    import pandas as pd

    effective_filter = (source_filter or os.environ.get("CDC_SOURCE_FILTER", "api")).strip().lower()
    active_consumer = consumer or _build_consumer(timeout_s)
    rows = []
    seen_messages = 0

    try:
        for message in active_consumer:
            seen_messages += 1
            row = parse_cdc_event(getattr(message, "value", None), source_filter=effective_filter)
            if row is not None:
                rows.append(row)
                if max_messages and len(rows) >= max_messages:
                    break

        if not rows:
            print(f"Aucun nouvel evenement pertinent ({effective_filter}) sur {CDC_TOPIC}")
            if seen_messages > 0:
                active_consumer.commit()
            return 0

        existing_links = _existing_speed_links(spark)
        unique_rows = deduplicate_rows(rows, existing_links=existing_links)
        if not unique_rows:
            print(f"{len(rows)} evenements CDC recus mais deja presents dans Bronze Speed")
            active_consumer.commit()
            return 0

        frame = pd.DataFrame(unique_rows, columns=BRONZE_COLUMNS)
        print(f"{len(frame)} nouveaux evenements CDC -> Bronze Speed")
        written = write_delta(spark, frame, BRONZE_SPEED, mode="append")
        # Commit Kafka uniquement apres succes de l'ecriture Delta
        active_consumer.commit()
        return written
    finally:
        active_consumer.close()


def main() -> None:
    run_cli(lambda spark: consume_to_bronze(spark))


if __name__ == "__main__":
    main()