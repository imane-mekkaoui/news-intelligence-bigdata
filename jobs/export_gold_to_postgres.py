import os
from pathlib import Path

if os.name == "nt" and Path(r"C:\hadoop\bin").exists():
    os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
    if r"C:\hadoop\bin" not in os.environ.get("PATH", ""):
        os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from sqlalchemy import create_engine, text

PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = os.getenv("PG_PORT", "5432")
PG_DB = os.getenv("PG_DB", "news_dw")
PG_USER = os.getenv("PG_USER", "admin")
PG_PASSWORD = os.getenv("PG_PASSWORD", "admin")

GOLD_TABLES = {
    "indicateurs": "lakehouse/gold/indicateurs",
    "reconciliation": "lakehouse/gold/reconciliation",
    "cube": "lakehouse/gold/cube",
    "olap_ranking_categories": "lakehouse/gold/olap_ranking_categories",
    "olap_ranking_sources": "lakehouse/gold/olap_ranking_sources",
    "olap_ranking_keywords": "lakehouse/gold/olap_ranking_keywords",
    "olap_heures": "lakehouse/gold/olap_heures",
    "olap_rollup": "lakehouse/gold/olap_rollup",
    "dim_date": "lakehouse/gold/dim_date",
    "dim_source": "lakehouse/gold/dim_source",
    "dim_category": "lakehouse/gold/dim_category",
    "fact_news": "lakehouse/gold/fact_news",
    "articles_sentiment": "lakehouse/gold/articles_sentiment",
}


def create_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("NewsIntelligence-ExportGoldToPostgres")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.driver.memory", "2g")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def export_gold():
    spark = create_spark()
    db_url = f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    engine = create_engine(db_url)

    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS gold;"))

    for table_name, delta_path in GOLD_TABLES.items():
        if not Path(delta_path, "_delta_log").exists():
            print(f"[SKIP] {table_name} absent ({delta_path})")
            continue

        pdf = spark.read.format("delta").load(delta_path).toPandas()
        pdf.to_sql(
            name=table_name,
            con=engine,
            schema="gold",
            if_exists="replace",
            index=False,
            method="multi",
            chunksize=2000,
        )
        print(f"[OK] gold.{table_name} exporte ({len(pdf)} lignes | colonnes={list(pdf.columns)})")

    engine.dispose()
    spark.stop()
    print("\n[TERMINE] Toutes les tables Gold sont pretes dans PostgreSQL (schema 'gold').")


if __name__ == "__main__":
    export_gold()
