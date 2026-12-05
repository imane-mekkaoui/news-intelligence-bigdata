"""Insère le split test dans PostgreSQL pour que Debezium le capture.

Le train reste dans le fichier : il alimente le Bronze batch, pas le flux.
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from psycopg2.extras import execute_values

from jobs.bronze_delta import load_split
from jobs.common import ensure_schema, connect_postgres

COLUMNS = (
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


def load_test_into_source() -> int:
    frame = load_split("test")
    rows = [tuple(row[column] for column in COLUMNS) for _, row in frame.iterrows()]
    ensure_schema()
    conn = connect_postgres()
    try:
        cur = conn.cursor()
        execute_values(
            cur,
            f"""
            INSERT INTO source_articles ({", ".join(COLUMNS)})
            VALUES %s
            ON CONFLICT (article_id) DO NOTHING
            """,
            rows,
            page_size=500,
        )
        conn.commit()
        cur.execute("SELECT COUNT(*) FROM source_articles")
        stored = cur.fetchone()[0]
        cur.close()
    finally:
        conn.close()
    print(f"source_articles : {stored} lignes en base, {len(rows)} envoyées depuis le CSV")
    return stored


if __name__ == "__main__":
    load_test_into_source()
