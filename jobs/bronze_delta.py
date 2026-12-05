"""Lecture des CSV NewsData.io et écriture Bronze Delta."""

import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.common import BRONZE_BATCH, BRONZE_SPEED, DATA_DIR, spark_path
from jobs.download_newsdata import ensure_dataset
from jobs.text_features import theme_from_folder

BRONZE_COLUMNS = [
    "source_file",
    "source_category",
    "title",
    "link",
    "keywords",
    "creator",
    "description",
    "content",
    "pubDate",
    "full_description",
    "source_id",
    "ingest_ts",
    "ingest_path",
    "source_system",
    "split",
]

_RAW_CACHE = {}


def _as_text(value) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    text = str(value)
    return "" if text.lower() == "nan" else text


def load_articles() -> pd.DataFrame:
    """Bronze : lignes telles que lues dans les CSV, plus l'horodatage et la source."""
    if "raw" in _RAW_CACHE:
        return _RAW_CACHE["raw"]
    ensure_dataset()
    frames = []
    for path in sorted(DATA_DIR.rglob("*.csv")):
        raw = pd.read_csv(path, encoding="utf-8", encoding_errors="replace", dtype=str)
        raw["source_file"] = path.name
        raw["source_category"] = theme_from_folder(path.parent.name)
        frames.append(raw)
    if not frames:
        raise RuntimeError(f"Aucun CSV dans {DATA_DIR}")
    raw = pd.concat(frames, ignore_index=True)
    for column in ("title", "link", "keywords", "creator", "description", "content", "pubDate", "full_description", "source_id"):
        if column not in raw.columns:
            raw[column] = ""
        raw[column] = raw[column].map(_as_text)
    parsed = pd.to_datetime(raw["pubDate"], errors="coerce", utc=True)
    ordered = parsed.dropna().sort_values()
    cutoff = int(len(ordered) * 0.8)
    speed_index = set(ordered.index[cutoff:])
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    raw["ingest_ts"] = now
    raw["ingest_path"] = ["speed" if index in speed_index else "batch" for index in raw.index]
    raw["source_system"] = ["debezium_cdc" if path == "speed" else "batch_file" for path in raw["ingest_path"]]
    raw["split"] = ["test" if path == "speed" else "train" for path in raw["ingest_path"]]
    frame = raw[BRONZE_COLUMNS].copy()
    _RAW_CACHE["raw"] = frame
    return frame


def load_split(split: str, per_class: int = 0) -> pd.DataFrame:
    """Split nettoyé pour l'insertion PostgreSQL du chemin speed."""
    from jobs.cleaning import clean_records

    raw = load_articles()
    raw = raw[raw["split"] == split].copy()
    silver, _ = clean_records(raw)
    if per_class and per_class > 0 and not silver.empty:
        parts = []
        for _, group in silver.groupby("theme"):
            take = min(len(group), per_class)
            parts.append(group.sample(n=take, random_state=42))
        silver = pd.concat(parts, ignore_index=True)
    silver = silver.rename(columns={"theme": "theme_label"})
    return silver.reset_index(drop=True)


def write_delta(spark, frame: pd.DataFrame, location: str, mode: str = "overwrite") -> int:
    if frame.empty:
        print(f"Aucune ligne à écrire dans {location}")
        return 0
    target = spark_path(location)
    if not target.startswith("s3a://"):
        Path(target).mkdir(parents=True, exist_ok=True)
    spark_df = spark.createDataFrame(frame.astype(str))
    writer = spark_df.write.format("delta").mode(mode)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    writer.save(target)
    print(f"Bronze Delta : {len(frame)} lignes -> {target}")
    return len(frame)


def write_batch(spark, per_class: int = 0) -> int:
    frame = load_articles()
    frame = frame[frame["ingest_path"] == "batch"].copy()
    if per_class and per_class > 0:
        frame = frame.groupby("source_category", group_keys=False).head(per_class)
    return write_delta(spark, frame, BRONZE_BATCH)


def write_speed_file(spark, per_class: int = 0) -> int:
    frame = load_articles()
    frame = frame[frame["ingest_path"] == "speed"].copy()
    if per_class and per_class > 0:
        frame = frame.groupby("source_category", group_keys=False).head(per_class)
    return write_delta(spark, frame, BRONZE_SPEED)


def load_speed_from_postgres() -> pd.DataFrame:
    """Bronze speed : les lignes déjà captées par Debezium dans source_articles."""
    from jobs.common import connect_postgres

    conn = connect_postgres()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT article_id, title, description, theme_label, split, source_name,
                   corpus, link, published_at
            FROM source_articles
            """
        )
        columns = [item[0] for item in cur.description]
        frame = pd.DataFrame(cur.fetchall(), columns=columns)
        cur.close()
    finally:
        conn.close()
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    frame["source_file"] = "debezium"
    frame["source_category"] = frame["theme_label"].map(lambda value: "" if value is None else str(value))
    frame["keywords"] = ""
    frame["creator"] = ""
    frame["content"] = ""
    frame["pubDate"] = frame["published_at"].map(lambda value: "" if value is None else str(value))
    frame["full_description"] = ""
    frame["source_id"] = frame["source_name"].map(lambda value: "" if value is None else str(value))
    frame["title"] = frame["title"].map(lambda value: "" if value is None else str(value))
    frame["description"] = frame["description"].map(lambda value: "" if value is None else str(value))
    frame["link"] = frame["link"].map(lambda value: "" if value is None else str(value))
    frame["ingest_ts"] = now
    frame["ingest_path"] = "speed"
    frame["source_system"] = "debezium_cdc"
    frame["split"] = frame["split"].map(lambda value: value or "test")
    return frame[BRONZE_COLUMNS]


def write_speed_postgres(spark) -> int:
    return write_delta(spark, load_speed_from_postgres(), BRONZE_SPEED)


def speed_is_empty(spark) -> bool:
    try:
        return spark.read.format("delta").load(spark_path(BRONZE_SPEED)).limit(1).count() == 0
    except Exception:
        return True


def main() -> None:
    from jobs.spark_session import run_cli

    run_cli(write_batch)


if __name__ == "__main__":
    main()
