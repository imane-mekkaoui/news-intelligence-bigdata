"""Télécharge les CSV NewsData.io déjà publiés. Aucun scrape de site de presse."""

import sys
import zipfile
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.common import CORPUS_CITATION, DATA_DIR, ensure_dirs

GITHUB = "https://raw.githubusercontent.com/newsdataapi/newsdata.io-free-datasets/main"
ARCHIVES = {
    "Business_News.zip": f"{GITHUB}/Business_News.zip",
    "World_Politics_News.zip": f"{GITHUB}/World_Politics_News.zip",
    "Science_Technology_News.zip": f"{GITHUB}/Science_Technology_News.zip",
    "Entertainment_News.zip": f"{GITHUB}/Entertainment_News.zip",
    "Health_News.zip": f"{GITHUB}/Health_News.zip",
    "us_politics_and_diplomacy.zip": f"{GITHUB}/us_politics_and_diplomacy.zip",
    "Ukraine_News.zip": f"{GITHUB}/Ukraine_News.zip",
    "Covid_News.zip": f"{GITHUB}/Covid_News.zip",
    "Covid_and_Vaccine_News.zip": f"{GITHUB}/Covid_and_Vaccine_News.zip",
    "crypto_blockchain_news.zip": f"{GITHUB}/crypto_blockchain_news.zip",
    "ai_regulation_governance.zip": f"{GITHUB}/ai_regulation_governance.zip",
    "Global Geopolitics & Conflict News Dataset.zip": f"{GITHUB}/Global%20Geopolitics%20%26%20Conflict%20News%20Dataset.zip",
    "FIFA_World_Cup_2026.zip": f"{GITHUB}/FIFA%20World%20Cup%202026.zip",
    "NewsData.io_IPL.zip": f"{GITHUB}/NewsData.io_IPL.zip",
    "icc_mens_t20_world_cup_2026_news_dataset.zip": f"{GITHUB}/icc_mens_t20_world_cup_2026_news_dataset.zip",
}
EXTRACT_DIRS = {
    "us_politics_and_diplomacy.zip": "us_politics_and_diplomacy",
    "Ukraine_News.zip": "Ukraine_News",
    "Covid_News.zip": "Covid_News",
    "Covid_and_Vaccine_News.zip": "Covid_and_Vaccine_News",
    "crypto_blockchain_news.zip": "crypto_blockchain_news",
    "ai_regulation_governance.zip": "AI Regulation & Governance",
    "Global Geopolitics & Conflict News Dataset.zip": "Global Geopolitics & Conflict News Dataset",
    "FIFA_World_Cup_2026.zip": "FIFA_World_Cup_2026",
    "NewsData.io_IPL.zip": "IPL_2026",
    "icc_mens_t20_world_cup_2026_news_dataset.zip": "T20_World_Cup_2026",
}
LOOSE_FILES = {
    "ukraine.csv": "Ukraine_News",
    "ukraine.json": "Ukraine_News",
    "Newsdata_Records_2025_10_27_09_12_28.csv": "us_politics_and_diplomacy",
    "Newsdata_Records_2025_10_27_09_11_47.json": "us_politics_and_diplomacy",
    "Newsdata_Records_2025_12_30_04_58_30.json": "crypto_blockchain_news",
    "Newsdata_Records_2025_12_30_04_59_38.xlsx": "crypto_blockchain_news",
}


def _article_files() -> list:
    files = [
        path
        for path in DATA_DIR.rglob("*")
        if path.is_file() and path.suffix.lower() in {".csv", ".json"}
    ]
    return sorted(files)


def _organize_loose_files() -> None:
    for name, folder in LOOSE_FILES.items():
        source = DATA_DIR / name
        if not source.exists():
            continue
        target_dir = DATA_DIR / folder
        target_dir.mkdir(parents=True, exist_ok=True)
        target = target_dir / name
        if target.exists():
            source.unlink()
        else:
            source.replace(target)


def ensure_dataset(force: bool = False) -> list:
    ensure_dirs()
    (DATA_DIR / "CITATION.txt").write_text(CORPUS_CITATION + "\n", encoding="utf-8")
    missing = [name for name in ARCHIVES if not (DATA_DIR / name).exists()]
    extracted = _article_files()
    crypto_ready = any("crypto" in str(path).lower() for path in extracted)
    if len(extracted) >= 5 and not missing and crypto_ready and not force:
        _organize_loose_files()
        files = _article_files()
        print(f"Déjà présent : {len(files)} fichiers articles")
        return files
    for name, url in ARCHIVES.items():
        archive = DATA_DIR / name
        if not archive.exists() or force:
            print(f"Téléchargement {name}")
            urllib.request.urlretrieve(url, archive)
        target = DATA_DIR / EXTRACT_DIRS[name] if name in EXTRACT_DIRS else DATA_DIR
        target.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(archive) as zipped:
            zipped.extractall(target)
    _organize_loose_files()
    files = _article_files()
    print(f"{len(files)} fichiers articles dans {DATA_DIR}")
    return files


def main() -> None:
    ensure_dataset(force="--force" in sys.argv)


if __name__ == "__main__":
    main()
