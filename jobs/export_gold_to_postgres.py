import os
from pathlib import Path

if os.name == "nt" and Path(r"C:\hadoop\bin").exists():
    os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
    if r"C:\hadoop\bin" not in os.environ.get("PATH", ""):
        os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")

from delta import configure_spark_with_delta_pip
import pandas as pd
from pyspark.sql import SparkSession
from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    MetaData,
    Table,
    Text,
    create_engine,
    inspect,
    text,
)

ROOT = Path(__file__).resolve().parents[1]

PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = os.getenv("PG_PORT", "5432")
PG_DB = os.getenv("PG_DB", "news_dw")
PG_USER = os.getenv("PG_USER", "admin")
PG_PASSWORD = os.getenv("PG_PASSWORD", "admin")

GOLD_TABLES = {
    "indicateurs": ROOT / "lakehouse/gold/indicateurs",
    "reconciliation": ROOT / "lakehouse/gold/reconciliation",
    "cube": ROOT / "lakehouse/gold/cube",
    "dim_date": ROOT / "lakehouse/gold/dim_date",
    "dim_source": ROOT / "lakehouse/gold/dim_source",
    "dim_category": ROOT / "lakehouse/gold/dim_category",
    "dim_country": ROOT / "lakehouse/gold/dim_country",
    "dim_sentiment": ROOT / "lakehouse/gold/dim_sentiment",
    "dim_keyword": ROOT / "lakehouse/gold/dim_keyword",
    "bridge_news_keyword": ROOT / "lakehouse/gold/bridge_news_keyword",
    "fact_news": ROOT / "lakehouse/gold/fact_news",
    "olap_slice": ROOT / "lakehouse/gold/olap_slice",
    "olap_dice": ROOT / "lakehouse/gold/olap_dice",
    "olap_drilldown": ROOT / "lakehouse/gold/olap_drilldown",
    "olap_agregation": ROOT / "lakehouse/gold/olap_agregation",
    "olap_sentiments": ROOT / "lakehouse/gold/olap_sentiments",
    "olap_ranking_categories": ROOT / "lakehouse/gold/olap_ranking_categories",
    "olap_ranking_sources": ROOT / "lakehouse/gold/olap_ranking_sources",
    "olap_ranking_keywords": ROOT / "lakehouse/gold/olap_ranking_keywords",
    "olap_heures": ROOT / "lakehouse/gold/olap_heures",
    "olap_rollup": ROOT / "lakehouse/gold/olap_rollup",
    "articles_sentiment": ROOT / "lakehouse/gold/articles_sentiment",
}


def _column_type(series: pd.Series):
    if pd.api.types.is_bool_dtype(series.dtype):
        return Boolean()
    if pd.api.types.is_integer_dtype(series.dtype):
        return BigInteger()
    if pd.api.types.is_float_dtype(series.dtype):
        return Float()
    if pd.api.types.is_datetime64_any_dtype(series.dtype):
        return DateTime()

    inferred = pd.api.types.infer_dtype(series.dropna(), skipna=True)
    if inferred == "date":
        return Date()
    if inferred == "datetime":
        return DateTime()
    if inferred == "boolean":
        return Boolean()
    if inferred in {"integer", "mixed-integer"}:
        return BigInteger()
    if inferred in {"floating", "mixed-integer-float", "decimal"}:
        return Float()
    if inferred in {"string", "unicode", "empty"}:
        return Text()
    raise TypeError(f"Type pandas non pris en charge pour PostgreSQL: {inferred}")


def _table_for_export(conn, table_name: str, pdf: pd.DataFrame) -> Table:
    metadata = MetaData()
    inspector = inspect(conn)
    if inspector.has_table(table_name, schema="gold"):
        existing = {
            column["name"]: column
            for column in inspector.get_columns(table_name, schema="gold")
        }
        for column_name in pdf.columns:
            if column_name not in existing:
                quoted_column = conn.dialect.identifier_preparer.quote(column_name)
                conn.execute(
                    text(
                        f'ALTER TABLE gold."{table_name}" ADD COLUMN {quoted_column} '
                        f"{_column_type(pdf[column_name]).compile(dialect=conn.dialect)}"
                    )
                )
        incoming_columns = set(pdf.columns)
        for column_name, column in existing.items():
            if (
                column_name not in incoming_columns
                and not column["nullable"]
                and column["default"] is None
            ):
                raise RuntimeError(
                    f"gold.{table_name}.{column_name} est obligatoire mais absente "
                    "des données Delta; migration manuelle requise."
                )
        return Table(table_name, metadata, schema="gold", autoload_with=conn)

    table = Table(
        table_name,
        metadata,
        *(Column(str(name), _column_type(pdf[name]), nullable=True) for name in pdf.columns),
        schema="gold",
    )
    table.create(conn)
    return table


def _insert_frame(conn, table: Table, pdf: pd.DataFrame) -> None:
    columns = list(pdf.columns)
    batch = []
    for values in pdf.itertuples(index=False, name=None):
        row = {}
        for name, value in zip(columns, values):
            if pd.isna(value):
                row[name] = None
            elif hasattr(value, "item"):
                row[name] = value.item()
            else:
                row[name] = value
        batch.append(row)
        if len(batch) == 2000:
            conn.execute(table.insert(), batch)
            batch.clear()
    if batch:
        conn.execute(table.insert(), batch)


def create_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("NewsIntelligence-ExportGoldToPostgres")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.driver.memory", "2g")
        .config("spark.jars.repositories", "https://repo.maven.apache.org/maven2")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def export_gold():
    spark = create_spark()
    db_url = f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    engine = create_engine(db_url)

    try:
        with engine.begin() as conn:
            conn.execute(text("CREATE SCHEMA IF NOT EXISTS gold;"))

        for table_name, delta_path in GOLD_TABLES.items():
            if not (delta_path / "_delta_log").exists():
                print(f"[SKIP] {table_name} absent ({delta_path})")
                continue

            pdf = spark.read.format("delta").load(str(delta_path)).toPandas()
            with engine.begin() as conn:
                table = _table_for_export(conn, table_name, pdf)
                if inspect(conn).has_table(table_name, schema="gold"):
                    conn.execute(text(f'TRUNCATE TABLE gold."{table_name}"'))
                if not pdf.empty:
                    _insert_frame(conn, table, pdf)
                print(
                    f"[OK] gold.{table_name} exporte "
                    f"({len(pdf)} lignes | colonnes={list(pdf.columns)})"
                )
    finally:
        engine.dispose()
        spark.stop()

    print("\n[TERMINE] Toutes les tables Gold sont pretes dans PostgreSQL (schema 'gold').")


if __name__ == "__main__":
    export_gold()
