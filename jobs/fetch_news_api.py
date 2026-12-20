"""Collecteur NewsData.io (/api/1/latest) vers PostgreSQL source_articles."""

import logging
import os
import sys
from pathlib import Path

import pandas as pd
import requests
from psycopg2.extras import execute_values

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.common import API_CORPUS, connect_postgres, ensure_schema, load_env_file
from jobs.text_features import THEMES, clean_text, normalize_link

LOGGER = logging.getLogger("newsdata_collector")
if not LOGGER.handlers:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )

API_ENDPOINT = "https://newsdata.io/api/1/latest"
PAID_CONTENT_PLACEHOLDER = "ONLY AVAILABLE IN PAID PLANS"

# Plan gratuit NewsData.io : max 5 categories par requete.
# Deux requetes suffisent pour couvrir les 6 themes du projet.
CATEGORY_GROUPS = (
    "business,entertainment,health,science,technology",
    "politics,world,sports",
)

API_CATEGORY_MAP = {
    "business": "Business",
    "entertainment": "Entertainment",
    "health": "Health",
    "science": "Science & Technology",
    "technology": "Science & Technology",
    "politics": "World Politics",
    "world": "World Politics",
    "sports": "Sports",
}

INSERT_COLUMNS = (
    "article_id",
    "title",
    "description",
    "theme_label",
    "split",
    "source_name",
    "corpus",
    "link",
    "published_at",
)


class NewsDataApiError(RuntimeError):
    """Erreur levee lors d'un appel a l'API NewsData.io."""


class NewsDataQuotaError(NewsDataApiError):
    """Erreur specifique de quota ou de limitation HTTP 429."""


def _redact(text: str, api_key: str) -> str:
    if not api_key:
        return text
    return text.replace(api_key, "***")


def map_api_category(categories) -> str | None:
    """Normalise les categories NewsData.io vers les 5 themes du projet."""
    if not categories:
        return None
    if isinstance(categories, str):
        items = [part.strip() for part in categories.split(",")]
    elif isinstance(categories, (list, tuple)):
        items = [str(part).strip() for part in categories if part]
    else:
        return None

    for item in items:
        key = item.lower()
        if key in API_CATEGORY_MAP:
            mapped = API_CATEGORY_MAP[key]
            if mapped in THEMES:
                return mapped
        for theme in THEMES:
            if key == theme.lower():
                return theme
    return None


def _extract_description(raw: dict) -> str:
    for field in ("description", "content"):
        text = clean_text(raw.get(field))
        if not text:
            continue
        if PAID_CONTENT_PLACEHOLDER in text.upper():
            continue
        if len(text) >= 20:
            return text[:50000]
    return ""


def normalize_article(raw: dict) -> dict | None:
    """Valide et transforme un article JSON NewsData.io au format source_articles."""
    if not isinstance(raw, dict):
        return None

    article_id = clean_text(raw.get("article_id"))
    if not article_id:
        return None

    title = clean_text(raw.get("title"))
    if len(title) < 2:
        return None
    title = title[:400]

    link = normalize_link(raw.get("link"))
    if not link:
        return None

    source_name = clean_text(raw.get("source_id") or raw.get("source_name"))
    if not source_name:
        return None

    theme_label = map_api_category(raw.get("category"))
    if theme_label not in THEMES:
        return None

    description = _extract_description(raw)
    if len(description) < 20:
        return None

    published = pd.to_datetime(raw.get("pubDate"), errors="coerce", utc=True)
    if pd.isna(published):
        return None
    published_at = published.strftime("%Y-%m-%dT%H:%M:%S")

    return {
        "article_id": article_id,
        "title": title,
        "description": description,
        "theme_label": theme_label,
        "split": "test",
        "source_name": source_name,
        "corpus": API_CORPUS,
        "link": link,
        "published_at": published_at,
    }


def fetch_page(
    session: requests.Session,
    api_key: str,
    categories: str,
    language: str,
    page: str | None = None,
    timeout_s: int = 15,
) -> dict:
    """Execute une requete GET securisee sur /api/1/latest."""
    params = {
        "apikey": api_key,
        "language": language,
        "category": categories,
    }
    if page:
        params["page"] = page

    try:
        response = session.get(API_ENDPOINT, params=params, timeout=timeout_s)
    except requests.Timeout as exc:
        raise NewsDataApiError(f"Delai d'attente depasse ({timeout_s}s) sur NewsData.io") from exc
    except requests.RequestException as exc:
        raise NewsDataApiError(_redact(f"Erreur reseau NewsData.io : {exc}", api_key)) from exc

    if response.status_code == 429:
        raise NewsDataQuotaError("Quota ou limite de requetes NewsData.io depassee (HTTP 429)")
    if response.status_code in (401, 403):
        raise NewsDataApiError(f"Cle API refusee par NewsData.io (HTTP {response.status_code})")
    if response.status_code != 200:
        raise NewsDataApiError(f"Erreur HTTP NewsData.io {response.status_code}")

    try:
        payload = response.json()
    except ValueError as exc:
        raise NewsDataApiError("Reponse JSON invalide recue depuis NewsData.io") from exc

    if not isinstance(payload, dict):
        raise NewsDataApiError("Format de reponse JSON inattendu")

    if payload.get("status") == "error":
        results = payload.get("results") or {}
        code = results.get("code") if isinstance(results, dict) else ""
        msg = results.get("message") if isinstance(results, dict) else str(results)
        if str(code).lower() in ("ratelimitexceeded", "quotaexceeded"):
            raise NewsDataQuotaError(_redact(f"Quota API atteint : {msg}", api_key))
        raise NewsDataApiError(_redact(f"Erreur API ({code}) : {msg}", api_key))

    return payload


def collect_articles(
    api_key: str,
    language: str = "en",
    max_pages: int = 1,
    timeout_s: int = 15,
    category_groups: tuple[str, ...] = CATEGORY_GROUPS,
    session: requests.Session | None = None,
) -> tuple[list[dict], dict]:
    """Recupere et normalise les articles des 5 themes avec gestion de nextPage."""
    if not api_key or api_key == "YOUR_API_KEY":
        raise NewsDataApiError("NEWSDATA_API_KEY absente ou non configuree")

    own_session = session is None
    client = session or requests.Session()
    stats = {"received": 0, "ignored": 0, "pages_fetched": 0, "errors": 0}
    deduped: dict[str, dict] = {}

    try:
        for group in category_groups:
            next_page = None
            seen_pages: set[str] = set()
            for _ in range(max(1, max_pages)):
                try:
                    payload = fetch_page(
                        client,
                        api_key=api_key,
                        categories=group,
                        language=language,
                        page=next_page,
                        timeout_s=timeout_s,
                    )
                except NewsDataQuotaError as exc:
                    LOGGER.warning("Arret anticipe (quota) sur [%s] : %s", group, exc)
                    stats["errors"] += 1
                    return list(deduped.values()), stats
                except NewsDataApiError as exc:
                    LOGGER.error("Echec appel API sur [%s] : %s", group, exc)
                    stats["errors"] += 1
                    break

                stats["pages_fetched"] += 1
                results = payload.get("results") or []
                if not isinstance(results, list) or not results:
                    break

                stats["received"] += len(results)
                for raw in results:
                    normalized = normalize_article(raw)
                    if normalized is None:
                        stats["ignored"] += 1
                        continue
                    deduped.setdefault(normalized["article_id"], normalized)

                candidate_next = payload.get("nextPage")
                if not candidate_next or str(candidate_next) in seen_pages:
                    break
                seen_pages.add(str(candidate_next))
                next_page = str(candidate_next)
    finally:
        if own_session:
            client.close()

    return list(deduped.values()), stats


def insert_articles(rows: list[dict], conn=None) -> dict:
    """Insere les articles normalises dans source_articles de facon idempotente."""
    if not rows:
        return {"inserted": 0, "duplicates": 0}

    own_conn = conn is None
    if own_conn:
        ensure_schema()
        db_conn = connect_postgres()
    else:
        db_conn = conn

    values = [tuple(row[col] for col in INSERT_COLUMNS) for row in rows]
    sql = f"""
        INSERT INTO source_articles ({", ".join(INSERT_COLUMNS)})
        VALUES %s
        ON CONFLICT (article_id) DO NOTHING
        RETURNING article_id
    """
    try:
        cur = db_conn.cursor()
        returned = execute_values(cur, sql, values, page_size=200, fetch=True)
        db_conn.commit()
        cur.close()
    except Exception:
        db_conn.rollback()
        raise
    finally:
        if own_conn:
            db_conn.close()

    inserted = len(returned) if returned is not None else 0
    duplicates = max(0, len(rows) - inserted)
    return {"inserted": inserted, "duplicates": duplicates}


def run_collection() -> dict:
    """Point d'entree principal du collecteur API."""
    load_env_file()
    api_key = os.environ.get("NEWSDATA_API_KEY", "").strip()
    if not api_key or api_key == "YOUR_API_KEY":
        LOGGER.error("NEWSDATA_API_KEY manquante ou invalide dans .env / environnement.")
        return {"received": 0, "ignored": 0, "duplicates": 0, "inserted": 0, "errors": 1}

    language = os.environ.get("NEWSDATA_LANGUAGE", "en").strip() or "en"
    max_pages = int(os.environ.get("NEWSDATA_MAX_PAGES", "1"))
    timeout_s = int(os.environ.get("NEWSDATA_TIMEOUT_S", "15"))

    rows, stats = collect_articles(
        api_key=api_key,
        language=language,
        max_pages=max_pages,
        timeout_s=timeout_s,
    )

    try:
        db_stats = insert_articles(rows)
    except Exception as exc:
        LOGGER.error("Erreur PostgreSQL lors de l'insertion : %s", exc)
        stats["errors"] += 1
        db_stats = {"inserted": 0, "duplicates": 0}

    summary = {
        "received": stats["received"],
        "ignored": stats["ignored"],
        "duplicates": db_stats["duplicates"],
        "inserted": db_stats["inserted"],
        "pages_fetched": stats["pages_fetched"],
        "errors": stats["errors"],
    }
    LOGGER.info(
        "Collecte API terminee -> recus=%d, ignores=%d, doublons=%d, inseres=%d, pages=%d",
        summary["received"],
        summary["ignored"],
        summary["duplicates"],
        summary["inserted"],
        summary["pages_fetched"],
    )
    return summary


if __name__ == "__main__":
    run_collection()