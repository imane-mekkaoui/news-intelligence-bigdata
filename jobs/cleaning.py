"""Nettoyage Silver : le Bronze reste brut, les écarts vont dans les rejets."""

import pandas as pd

from jobs.common import CORPUS
from jobs.geo import fill_source_countries, normalize_language, resolve_country
from jobs.governance_rgpd import mask_pii_text
from jobs.text_features import (
    article_id,
    choose_description,
    clean_text,
    normalize_link,
    word_count,
)

SILVER_COLUMNS = [
    "article_id",
    "title",
    "description",
    "description_source",
    "text",
    "theme",
    "source_category",
    "source_name",
    "source_country",
    "link",
    "published_at",
    "ingestion_timestamp",
    "language",
    "split",
    "ingest_path",
    "source_system",
    "ingest_ts",
    "title_length",
    "description_length",
    "word_count",
    "corpus",
]


def _field(row, name: str) -> str:
    if name not in row.index:
        return ""
    value = row[name]
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    text = str(value)
    return "" if text.lower() == "nan" else text


def clean_records(raw: pd.DataFrame) -> tuple:
    """Construit Silver et la table de rejet à partir du Bronze brut."""
    kept = []
    rejected = []
    for _, row in raw.iterrows():
        title = mask_pii_text(clean_text(_field(row, "title")))
        link = normalize_link(_field(row, "link"))
        source_name = clean_text(_field(row, "source_id") or _field(row, "source_name"))
        published = pd.to_datetime(_field(row, "pubDate") or _field(row, "published_at"), errors="coerce", utc=True)
        description, description_source = choose_description(
            _field(row, "description"),
            _field(row, "content"),
            _field(row, "full_description"),
        )
        description = mask_pii_text(description)
        if len(description) > 50000:
            description = description[:50000]
        source_category = _field(row, "source_category") or _field(row, "theme_label")
        reason = ""
        if len(title) < 2:
            reason = "titre_absent"
        elif len(title) > 400:
            reason = "titre_trop_long"
        elif not link:
            reason = "lien_absent"
        elif not source_name:
            reason = "media_absent"
        elif pd.isna(published):
            reason = "date_illisible"
        elif not description:
            reason = "texte_absent"
        base = {
            "link": link or _field(row, "link"),
            "title": title or _field(row, "title"),
            "source_name": source_name,
            "source_category": source_category,
            "pubDate": _field(row, "pubDate") or _field(row, "published_at"),
            "ingest_path": _field(row, "ingest_path"),
            "reason": reason,
        }
        if reason:
            rejected.append(base)
            continue
        published_at = published.strftime("%Y-%m-%dT%H:%M:%S")
        ingest_ts = _field(row, "ingest_ts")
        kept.append({
            "article_id": article_id(link),
            "title": title,
            "description": description,
            "description_source": description_source,
            "text": mask_pii_text(clean_text(f"{title} {description}")),
            "theme": source_category,
            "source_category": source_category,
            "source_name": source_name,
            "source_country": resolve_country(
                _field(row, "country") or _field(row, "source_country"),
                link,
                _field(row, "source_url"),
                source_name,
            ),
            "link": link,
            "published_at": published_at,
            "ingestion_timestamp": ingest_ts,
            "language": normalize_language(_field(row, "language")),
            "split": _field(row, "split") or "train",
            "ingest_path": _field(row, "ingest_path") or "batch",
            "source_system": _field(row, "source_system") or "batch_file",
            "ingest_ts": ingest_ts,
            "title_length": len(title),
            "description_length": len(description),
            "word_count": word_count(description),
            "corpus": CORPUS,
        })

    silver = pd.DataFrame(kept, columns=SILVER_COLUMNS)
    if not silver.empty:
        silver = silver.sort_values(
            ["link", "description_length", "ingest_ts"],
            ascending=[True, False, False],
        )
        duplicate = silver.duplicated("link", keep="first")
        for row in silver.loc[duplicate].to_dict("records"):
            rejected.append({
                "link": row["link"],
                "title": row["title"],
                "source_name": row["source_name"],
                "source_category": row["source_category"],
                "pubDate": row["published_at"],
                "ingest_path": row["ingest_path"],
                "reason": "lien_doublon",
            })
        silver = silver.loc[~duplicate].reset_index(drop=True)
        silver["source_country"] = fill_source_countries(
            silver["source_name"], silver["source_country"]
        )
    rejects = pd.DataFrame(rejected, columns=[
        "link", "title", "source_name", "source_category", "pubDate", "ingest_path", "reason",
    ])
    return silver, rejects
