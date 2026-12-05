"""Cube analytique Spark SQL et réconciliation Lambda en couche Gold."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.common import GOLD, SILVER, publish_to_minio, spark_path


CUBE_SQL = """
WITH base AS (
    SELECT
        theme,
        source_name,
        to_date(substring(published_at, 1, 10)) AS jour,
        ingest_path,
        word_count,
        title_length
    FROM silver
)
SELECT
    CASE WHEN GROUPING(theme) = 1 THEN 'toutes' ELSE theme END AS theme,
    CASE WHEN GROUPING(source_name) = 1 THEN 'tous' ELSE source_name END AS source_name,
    CASE WHEN GROUPING(jour) = 1 THEN 'toutes' ELSE CAST(jour AS STRING) END AS jour,
    CASE WHEN GROUPING(ingest_path) = 1 THEN 'tous' ELSE ingest_path END AS ingest_path,
    GROUPING_ID(theme, source_name, jour, ingest_path) AS grouping_id,
    COUNT(*) AS nb_articles,
    SUM(word_count) AS total_mots,
    ROUND(AVG(word_count), 1) AS moyenne_mots,
    ROUND(AVG(title_length), 1) AS longueur_titre_moyenne,
    COUNT(DISTINCT source_name) AS nb_medias
FROM base
GROUP BY CUBE(theme, source_name, jour, ingest_path)
"""

RECONCILIATION_SQL = """
SELECT
    CASE WHEN GROUPING(theme) = 1 THEN 'toutes' ELSE theme END AS theme,
    SUM(CASE WHEN ingest_path = 'batch' THEN 1 ELSE 0 END) AS nb_batch,
    SUM(CASE WHEN ingest_path = 'speed' THEN 1 ELSE 0 END) AS nb_speed,
    COUNT(*) AS nb_total
FROM silver
GROUP BY CUBE(theme)
ORDER BY theme
"""

INDICATEURS_SQL = """
SELECT
    COUNT(*) AS nb_articles,
    COUNT(DISTINCT source_name) AS nb_medias,
    COUNT(DISTINCT theme) AS nb_rubriques,
    SUM(CASE WHEN ingest_path = 'batch' THEN 1 ELSE 0 END) AS nb_batch,
    SUM(CASE WHEN ingest_path = 'speed' THEN 1 ELSE 0 END) AS nb_speed,
    MIN(substring(published_at, 1, 10)) AS premier_jour,
    MAX(substring(published_at, 1, 10)) AS dernier_jour
FROM silver
"""


def _write(frame, location: Path) -> int:
    target = spark_path(location)
    location.mkdir(parents=True, exist_ok=True)
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target)
    count = frame.count()
    print(f"Gold Delta : {count} lignes -> {target}", flush=True)
    return count


def build_gold(spark) -> dict:
    silver = spark.read.format("delta").load(spark_path(SILVER))
    silver.createOrReplaceTempView("silver")
    cube = spark.sql(CUBE_SQL)
    reconciliation = spark.sql(RECONCILIATION_SQL)
    indicateurs = spark.sql(INDICATEURS_SQL)
    counts = {
        "cube": _write(cube, GOLD / "cube"),
        "reconciliation": _write(reconciliation, GOLD / "reconciliation"),
        "indicateurs": _write(indicateurs, GOLD / "indicateurs"),
    }
    print("Réconciliation batch / speed", flush=True)
    for row in reconciliation.collect():
        print(
            f"  {row.theme} : batch {row.nb_batch}, speed {row.nb_speed}, total {row.nb_total}",
            flush=True,
        )
    row = indicateurs.collect()[0]
    print(
        f"Indicateurs : {row.nb_articles} articles, {row.nb_medias} médias, "
        f"{row.nb_rubriques} rubriques, du {row.premier_jour} au {row.dernier_jour}",
        flush=True,
    )
    return counts


def main() -> None:
    from jobs.spark_session import get_spark

    spark = get_spark()
    try:
        print(build_gold(spark), flush=True)
        print("UPLOAD", publish_to_minio(), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
