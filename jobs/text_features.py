"""Fonctions pures sur le texte des articles. Aucune dépendance Spark."""

import hashlib
import re
from urllib.parse import urlsplit, urlunsplit

THEMES = [
    "Business",
    "Entertainment",
    "Health",
    "Science & Technology",
    "Sports",
    "World Politics",
]

_SPACES = re.compile(r"\s+")
_THEME_FROM_FOLDER = {
    "business_news": "Business",
    "entertainment_news": "Entertainment",
    "health_news": "Health",
    "science_&_technology_news": "Science & Technology",
    "science_technology_news": "Science & Technology",
    "world_politics_news": "World Politics",
    "us_politics_and_diplomacy": "World Politics",
    "ukraine_news": "World Politics",
    "covid_news": "Health",
    "covid_and_vaccine_news": "Health",
    "crypto_blockchain_news": "Business",
    "ai regulation & governance": "Science & Technology",
    "ai_regulation_governance": "Science & Technology",
    "ukraine": "World Politics",
    "global geopolitics & conflict news dataset": "World Politics",
    "fifa_world_cup_2026": "Sports",
    "ipl_2026": "Sports",
    "t20_world_cup_2026": "Sports",
    "sports_news": "Sports",
    "nvidia_ai_chips": "Science & Technology",
    "data_center_ai": "Science & Technology",
    "crude_oil_petroleum": "Business",
    "latest_news": "World Politics",
}

_CATEGORY_MAP = {
    "business": "Business",
    "entertainment": "Entertainment",
    "health": "Health",
    "science": "Science & Technology",
    "technology": "Science & Technology",
    "politics": "World Politics",
    "world": "World Politics",
    "sports": "Sports",
}

ORIGINAL_ARCHIVE_FOLDERS = {
    "business_news",
    "entertainment_news",
    "health_news",
    "science_&_technology_news",
    "science_technology_news",
    "world_politics_news",
}


def clean_text(value) -> str:
    if value is None:
        return ""
    text = str(value).replace("\x00", " ")
    if text.lower() == "nan":
        return ""
    return _SPACES.sub(" ", text).strip()


def parse_pubdates(series):
    """Lit les dates ISO, puis les dates JJ-MM-AAAA des archives Ukraine."""
    import pandas as pd

    text = series.fillna("").astype(str).str.strip()
    parsed = pd.Series(pd.NaT, index=series.index, dtype="datetime64[ns, UTC]")
    dashed = text.str.match(r"^\d{2}-\d{2}-\d{4}")
    if dashed.any():
        first = pd.to_numeric(text.loc[dashed].str.slice(0, 2), errors="coerce")
        dayfirst = bool((first > 12).any())
        parsed.loc[dashed] = pd.to_datetime(
            text.loc[dashed], errors="coerce", utc=True, dayfirst=dayfirst
        )
    rest = ~dashed & text.ne("") & ~text.str.lower().isin({"nan", "none", "null"})
    if rest.any():
        parsed.loc[rest] = pd.to_datetime(text.loc[rest], errors="coerce", utc=True)
    return parsed


def theme_from_folder(folder: str) -> str:
    key = folder.lower()
    if key in _THEME_FROM_FOLDER:
        return _THEME_FROM_FOLDER[key]
    compact = key.replace("_", " ").replace("-", " ")
    if "covid" in compact:
        return "Health"
    if "crypto" in compact:
        return "Business"
    if "ai regulation" in compact or "governance" in compact:
        return "Science & Technology"
    if "politic" in compact or "ukraine" in compact or "geopolitic" in compact:
        return "World Politics"
    if "fifa" in compact or "ipl" in compact or "t20" in compact or "sport" in compact:
        return "Sports"
    if "nvidia" in compact or "data center" in compact or "datacenter" in compact:
        return "Science & Technology"
    if "crude" in compact or "petroleum" in compact or "oil" in compact:
        return "Business"
    if compact.startswith("newsdata records 2025 10 27"):
        return "World Politics"
    if compact.startswith("newsdata records 2025 12 30"):
        return "Business"
    return folder.replace("_", " ")


def theme_from_category(category, fallback: str = "") -> str:
    if category:
        items = [part.strip().lower() for part in str(category).split(",") if part.strip()]
        for item in items:
            mapped = _CATEGORY_MAP.get(item)
            if mapped in THEMES:
                return mapped
            for theme in THEMES:
                if item == theme.lower():
                    return theme
    return fallback if fallback in THEMES else ""


def normalize_link(value) -> str:
    text = clean_text(value)
    if not text:
        return ""
    parts = urlsplit(text)
    if not parts.netloc:
        return text.rstrip("/")
    path = parts.path.rstrip("/")
    return urlunsplit((parts.scheme.lower(), parts.netloc.lower(), path, parts.query, ""))


def article_id(link, source="", published="") -> str:
    """Identifiant stable : hash du lien normalisé, identique d'une exécution à l'autre."""
    key = normalize_link(link)
    if not key:
        key = f"{clean_text(link)}|{clean_text(source)}|{clean_text(published)}"
    return "nd-" + hashlib.sha1(key.encode("utf-8")).hexdigest()[:16]


def choose_description(description, content, full_description) -> tuple:
    """Retourne le premier texte d'au moins 20 caractères, et le champ d'origine."""
    for name, value in (
        ("description", description),
        ("content", content),
        ("full_description", full_description),
    ):
        text = clean_text(value)
        if len(text) >= 20:
            return text, name
    return "", ""


def word_count(text) -> int:
    text = clean_text(text)
    if not text:
        return 0
    return len(text.split(" "))
