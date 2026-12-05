"""Fonctions pures sur le texte des articles. Aucune dépendance Spark."""

import hashlib
import re
from urllib.parse import urlsplit, urlunsplit

THEMES = [
    "Business",
    "Entertainment",
    "Health",
    "Science & Technology",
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
}


def clean_text(value) -> str:
    if value is None:
        return ""
    text = str(value).replace("\x00", " ")
    if text.lower() == "nan":
        return ""
    return _SPACES.sub(" ", text).strip()


def theme_from_folder(folder: str) -> str:
    key = folder.lower()
    return _THEME_FROM_FOLDER.get(key, folder.replace("_", " "))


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
