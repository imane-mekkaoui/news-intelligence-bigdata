"""Télécharge les CSV NewsData.io déjà publiés. Aucun scrape de site de presse."""

import sys
import zipfile
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.common import CORPUS_CITATION, DATA_DIR, ensure_dirs

ARCHIVES = {
    "Business_News.zip": "https://raw.githubusercontent.com/newsdataapi/newsdata.io-free-datasets/main/Business_News.zip",
    "World_Politics_News.zip": "https://raw.githubusercontent.com/newsdataapi/newsdata.io-free-datasets/main/World_Politics_News.zip",
    "Science_Technology_News.zip": "https://raw.githubusercontent.com/newsdataapi/newsdata.io-free-datasets/main/Science_Technology_News.zip",
    "Entertainment_News.zip": "https://raw.githubusercontent.com/newsdataapi/newsdata.io-free-datasets/main/Entertainment_News.zip",
    "Health_News.zip": "https://raw.githubusercontent.com/newsdataapi/newsdata.io-free-datasets/main/Health_News.zip",
}


def ensure_dataset(force: bool = False) -> list:
    ensure_dirs()
    (DATA_DIR / "CITATION.txt").write_text(CORPUS_CITATION + "\n", encoding="utf-8")
    csvs = sorted(DATA_DIR.rglob("*.csv"))
    if len(csvs) >= 5 and not force:
        print(f"Déjà présent : {len(csvs)} CSV")
        return csvs
    for name, url in ARCHIVES.items():
        archive = DATA_DIR / name
        if not archive.exists() or force:
            print(f"Téléchargement {name}")
            urllib.request.urlretrieve(url, archive)
        with zipfile.ZipFile(archive) as zipped:
            zipped.extractall(DATA_DIR)
    csvs = sorted(DATA_DIR.rglob("*.csv"))
    print(f"{len(csvs)} CSV dans {DATA_DIR}")
    return csvs


def main() -> None:
    ensure_dataset(force="--force" in sys.argv)


if __name__ == "__main__":
    main()
