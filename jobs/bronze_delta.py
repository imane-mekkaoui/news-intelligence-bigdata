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
from jobs.geo import fill_source_countries, normalize_language, resolve_country
from jobs.text_features import (
    ORIGINAL_ARCHIVE_FOLDERS,
    THEMES,
    parse_pubdates,
    theme_from_category,
    theme_from_folder,
)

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
    "country",
    "language",
    "ingest_ts",
    "ingest_path",
    "source_system",
    "split",
]
ARCHIVE_CUTOFF = "2026-12-21"

_RAW_CACHE = {}


_COLUMN_ALIASES = {
    "title": ("title",),
    "link": ("link", "article link"),
    "keywords": ("keywords",),
    "creator": ("creator", "author"),
    "description": ("description",),
    "content": ("content",),
    "pubDate": ("pubdate", "published date (utc)", "published_at"),
    "full_description": ("full_description",),
    "source_id": ("source_id", "source_name", "publisher"),
    "source_name": ("source_name", "publisher"),
    "source_url": ("source_url",),
    "country": ("country",),
    "language": ("language",),
    "category": ("category",),
}


def _as_text(value) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    if isinstance(value, (list, tuple)):
        value = ", ".join(_as_text(item) for item in value if _as_text(item))
    text = str(value).strip()
    if len(text) >= 2 and text[0] == text[-1] and text[0] in {'"', "'"}:
        text = text[1:-1].strip()
    return "" if text.lower() in {"nan", "none", "null"} else text


def _normalize_columns(raw: pd.DataFrame) -> pd.DataFrame:
    lookup = {str(column).strip().lower(): column for column in raw.columns}
    renamed = raw.copy()
    for target, aliases in _COLUMN_ALIASES.items():
        if target in renamed.columns:
            continue
        for alias in aliases:
            source = lookup.get(alias)
            if source is not None:
                renamed[target] = renamed[source]
                break
    return renamed


def _read_article_file(path: Path) -> pd.DataFrame:
    if path.suffix.lower() == ".json":
        raw = pd.read_json(path)
    else:
        raw = pd.read_csv(path, encoding="utf-8", encoding_errors="replace", dtype=str)
    return _normalize_columns(raw)


def _article_paths() -> list:
    grouped = {}
    for path in sorted(DATA_DIR.rglob("*")):
        if any(part.startswith("_") for part in path.parts):
            continue
        if not path.is_file() or path.suffix.lower() not in {".csv", ".json"}:
            continue
        grouped.setdefault(path.parent, []).append(path)
    selected = []
    for folder, paths in grouped.items():
        csvs = [path for path in paths if path.suffix.lower() == ".csv"]
        jsons = [path for path in paths if path.suffix.lower() == ".json"]
        selected.extend(csvs or jsons)
    unique = []
    seen = set()
    for path in sorted(selected, key=lambda item: (len(item.parts), str(item).lower())):
        key = path.name.lower()
        if key in seen:
            continue
        seen.add(key)
        unique.append(path)
    return unique


def load_articles() -> pd.DataFrame:
    """Bronze : lignes telles que lues dans les archives, plus l'horodatage et la source."""
    if "raw" in _RAW_CACHE:
        return _RAW_CACHE["raw"]
    ensure_dataset()
    frames = []
    for path in _article_paths():
        raw = _read_article_file(path)
        folder = path.parent.name
        fallback = theme_from_folder(folder)
        if fallback not in THEMES:
            fallback = theme_from_folder(path.stem)
        raw["source_file"] = path.name
        raw["archive_folder"] = folder.lower()
        if "category" in raw.columns:
            raw["source_category"] = [
                theme_from_category(category, fallback) for category in raw["category"]
            ]
        else:
            raw["source_category"] = fallback
        frames.append(raw)
    if not frames:
        raise RuntimeError(f"Aucun fichier article dans {DATA_DIR}")
    raw = pd.concat(frames, ignore_index=True)
    raw = raw[raw["source_category"].isin(THEMES)].copy()
    for column in (
        "title", "link", "keywords", "creator", "description", "content", "pubDate",
        "full_description", "source_id", "source_name", "country", "language", "source_url",
    ):
        if column not in raw.columns:
            raw[column] = ""
        raw[column] = raw[column].map(_as_text)
    empty_source = raw["source_id"].eq("")
    raw.loc[empty_source, "source_id"] = raw.loc[empty_source, "source_name"]
    parsed = parse_pubdates(raw["pubDate"])
    extra = ~raw["archive_folder"].isin(ORIGINAL_ARCHIVE_FOLDERS)
    cutoff = pd.Timestamp(ARCHIVE_CUTOFF, tz="UTC")
    raw = raw.loc[~(extra & parsed.ge(cutoff).fillna(False))].copy()
    parsed = parse_pubdates(raw["pubDate"])
    raw["pubDate"] = [
        stamp.strftime("%Y-%m-%d %H:%M:%S") if pd.notna(stamp) else original
        for stamp, original in zip(parsed, raw["pubDate"])
    ]
    original = raw["archive_folder"].isin(ORIGINAL_ARCHIVE_FOLDERS)
    ordered = parsed[original].dropna().sort_values()
    split_at = int(len(ordered) * 0.8)
    speed_index = set(ordered.index[split_at:])
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    raw["country"] = [
        resolve_country(country, link, source_url, source_id)
        for country, link, source_url, source_id in zip(
            raw["country"], raw["link"], raw["source_url"], raw["source_id"]
        )
    ]
    raw["country"] = fill_source_countries(raw["source_id"], raw["country"])
    raw["language"] = raw["language"].map(normalize_language)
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
    else:
        writer = writer.option("mergeSchema", "true")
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
    frame["country"] = [
        resolve_country(None, link) for link in frame["link"]
    ]
    frame["language"] = "unknown"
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
