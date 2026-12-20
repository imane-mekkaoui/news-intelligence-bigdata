import os
import re
import shutil
from pathlib import Path

if os.name == "nt" and Path(r"C:\hadoop\bin").exists():
    os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
    if r"C:\hadoop\bin" not in os.environ.get("PATH", ""):
        os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")

import pyarrow as pa
import pyarrow.compute as pc
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError

SILVER_DELTA_PATH = "lakehouse/silver/articles"
ICEBERG_ROOT = Path("lakehouse/iceberg").resolve()
WAREHOUSE_DIR = ICEBERG_ROOT / "warehouse"
CATALOG_DB = ICEBERG_ROOT / "pyiceberg_catalog.db"
NAMESPACE = "news_lakehouse"
TABLE_NAME = f"{NAMESPACE}.articles_iceberg"


def _normalize_arrow_types(table: pa.Table) -> pa.Table:
    """Iceberg supporte les timestamps en microsecondes (us), pas en nanosecondes (ns)."""
    for i, field in enumerate(table.schema):
        if pa.types.is_timestamp(field.type) and field.type.unit == "ns":
            table = table.set_column(
                i, field.name, pc.cast(table.column(i), pa.timestamp("us"), safe=False)
            )
        elif pa.types.is_null(field.type):
            table = table.set_column(i, field.name, pc.cast(table.column(i), pa.string()))
    return table


def load_silver_splits_as_arrow():
    """Lit Silver (Delta) via Spark et retourne deux tables PyArrow (batch et speed)."""
    builder = (
        SparkSession.builder.appName("NewsIntelligence-DeltaToIceberg")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.driver.memory", "2g")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.format("delta").load(SILVER_DELTA_PATH)

    selected = []
    for source, alias in (
        ("article_id", "article_id"),
        ("title", "title"),
        ("theme", "theme"),
        ("category", "theme"),
        ("source_name", "source_name"),
        ("source_id", "source_name"),
        ("ingest_path", "ingest_path"),
        ("source_system", "source_system"),
    ):
        if source in df.columns and alias not in {name for _, name in selected}:
            selected.append((source, alias))
    df = df.select(*[F.col(source).alias(alias) for source, alias in selected])

    batch_pdf = df.filter(F.col("ingest_path") == "batch").toPandas()
    speed_pdf = df.filter(F.col("ingest_path") != "batch").toPandas()
    spark.stop()

    batch_arrow = _normalize_arrow_types(pa.Table.from_pandas(batch_pdf, preserve_index=False))
    speed_arrow = _normalize_arrow_types(pa.Table.from_pandas(speed_pdf, preserve_index=False))
    return batch_arrow, speed_arrow


def build_and_demo_iceberg():
    ICEBERG_ROOT.mkdir(parents=True, exist_ok=True)
    shutil.rmtree(WAREHOUSE_DIR, ignore_errors=True)
    WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)

    # Fix PyIceberg/PyArrow sous Windows : supprime la lettre de lecteur ('/C:/' -> '/')
    warehouse_uri = WAREHOUSE_DIR.as_uri()
    if os.name == "nt":
        warehouse_uri = re.sub(r"^file:///[A-Za-z]:/", "file:///", warehouse_uri)

    # 1. Initialisation du catalogue Iceberg (SQLite + stockage Parquet local)
    catalog = SqlCatalog(
        "news_iceberg",
        **{
            "uri": f"sqlite:///{CATALOG_DB.as_posix()}",
            "warehouse": warehouse_uri,
        },
    )

    try:
        try:
            catalog.create_namespace(NAMESPACE)
        except NamespaceAlreadyExistsError:
            pass

        # Réinitialisation propre de la table sans supprimer le fichier .db
        try:
            catalog.drop_table(TABLE_NAME)
        except NoSuchTableError:
            pass

        batch_arrow, speed_arrow = load_silver_splits_as_arrow()
        print(f"[INFO] Lignes prêtes -> Batch={batch_arrow.num_rows}, Speed={speed_arrow.num_rows}")

        # 2. Création de la table Iceberg + Snapshot 1 (Batch)
        table = catalog.create_table(TABLE_NAME, schema=batch_arrow.schema)
        table.append(batch_arrow)
        print(f"[OK] Snapshot 1 écrit dans {TABLE_NAME} ({len(table.scan().to_arrow())} lignes)")

        # 3. Évolution de schéma Iceberg + Snapshot 2 (Speed)
        if speed_arrow.num_rows > 0:
            speed_arrow = speed_arrow.append_column(
                "iceberg_ingest_tag",
                pa.array(["near_realtime_cdc"] * speed_arrow.num_rows, type=pa.string()),
            )
            with table.update_schema() as update:
                update.union_by_name(speed_arrow.schema)
            table.append(speed_arrow)
            print(f"[OK] Schema Evolution + Snapshot 2 écrit ({len(table.scan().to_arrow())} lignes)")

        # 4. Historique des Snapshots Iceberg & Time Travel
        snapshots = table.snapshots()
        print("\n--- Historique des Snapshots Apache Iceberg ---")
        for idx, snap in enumerate(snapshots):
            print(f"  Snapshot #{idx + 1} | id={snap.snapshot_id} | timestamp_ms={snap.timestamp_ms}")

        if len(snapshots) >= 2:
            snap1_id = snapshots[0].snapshot_id
            snap2_id = snapshots[-1].snapshot_id
            count_v1 = len(table.scan(snapshot_id=snap1_id).to_arrow())
            count_v2 = len(table.scan(snapshot_id=snap2_id).to_arrow())
            print(
                f"\n--- Time Travel Apache Iceberg ---\n"
                f"  Snapshot 1 ({snap1_id}) : {count_v1} articles (avant flux Speed)\n"
                f"  Snapshot 2 ({snap2_id}) : {count_v2} articles (après flux Speed)"
            )

        # 5. Vérification des fichiers de métadonnées générés
        meta_files = sorted(WAREHOUSE_DIR.rglob("metadata/*"))
        print(f"\n--- Fichiers de métadonnées Iceberg générés ({len(meta_files)}) ---")
        for mf in meta_files[:10]:
            print(" ", mf.relative_to(ICEBERG_ROOT))

    finally:
        if hasattr(catalog, "engine"):
            catalog.engine.dispose()


if __name__ == "__main__":
    build_and_demo_iceberg()