"""Audit des tables Delta : journal _delta_log, historique ACID, time travel et VACUUM."""

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from jobs.common import BRONZE_BATCH, BRONZE_SPEED, GOLD, SILVER, spark_path

TABLES = {
    "bronze_batch": BRONZE_BATCH,
    "bronze_speed": BRONZE_SPEED,
    "silver_articles": SILVER,
    "gold_fact_news": GOLD / "fact_news",
}


def create_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("NewsIntelligence-DeltaLogAudit")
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


def inspect_delta_log_files(table_path: Path):
    """Lit les fichiers JSON réels dans _delta_log/ pour montrer la structure interne."""
    log_dir = Path(table_path) / "_delta_log"
    json_files = sorted(log_dir.glob("*.json"))
    print(f"\n=== Inspection physique de {log_dir} ({len(json_files)} commits JSON) ===")
    if not json_files:
        return

    latest_log = json_files[-1]
    print(f"Dernier journal de transaction : {latest_log.name}")
    actions_summary = {"commitInfo": 0, "protocol": 0, "metaData": 0, "add": 0, "remove": 0}
    sample_commit = None

    with latest_log.open("r", encoding="utf-8") as f:
        for line in f:
            entry = json.loads(line)
            for key in actions_summary:
                if key in entry:
                    actions_summary[key] += 1
            if "commitInfo" in entry:
                sample_commit = entry["commitInfo"]

    print(f"Actions enregistrées : {actions_summary}")
    if sample_commit:
        print(
            f"Operation: {sample_commit.get('operation')} | "
            f"Timestamp: {sample_commit.get('timestamp')} | "
            f"Metrics: {sample_commit.get('operationMetrics')}"
        )


def audit_delta_tables():
    spark = create_spark()

    for name, path in TABLES.items():
        if not Path(path, "_delta_log").exists():
            print(f"[SKIP] {name} ({path}) non trouvé.")
            continue

        location = spark_path(path)
        print("\n" + "=" * 70)
        print(f"TABLE DELTA : {name} ({location})")
        print("=" * 70)

        # 1. Inspection des fichiers JSON bruts dans _delta_log
        inspect_delta_log_files(path)

        # 2. Historique ACID via l'API DeltaTable
        dt = DeltaTable.forPath(spark, location)
        print("\n--- Historique ACID (DeltaTable.history) ---")
        history_df = dt.history(5).select("version", "timestamp", "operation", "operationMetrics")
        history_df.show(truncate=60)

        # 3. Time Travel (comparaison Version 0 vs Version courante)
        versions = [row["version"] for row in dt.history().select("version").collect()]
        latest_version = max(versions)
        earliest_version = min(versions)

        count_latest = spark.read.format("delta").load(location).count()
        count_earliest = (
            spark.read.format("delta")
            .option("versionAsOf", earliest_version)
            .load(location)
            .count()
        )
        print(
            f"--- Time Travel ---\n"
            f"  Version {earliest_version} : {count_earliest} lignes\n"
            f"  Version {latest_version} (actuelle) : {count_latest} lignes"
        )

    # 4. Gouvernance & rétention : nettoyage des anciens fichiers > 168h (7 jours) sur Silver
    silver_path = TABLES["silver_articles"]
    if Path(silver_path, "_delta_log").exists():
        print("\n--- Maintenance VACUUM (rétention 168h / 7 jours sur Silver) ---")
        dt_silver = DeltaTable.forPath(spark, spark_path(silver_path))
        dt_silver.vacuum(168)
        print("[OK] VACUUM exécuté avec succès (fichiers obsolètes > 7j purgés).")

    spark.stop()


if __name__ == "__main__":
    import os
    import traceback

    # Sortie forcée : sous Windows, Python reste parfois bloqué après spark.stop().
    exit_code = 0
    try:
        audit_delta_tables()
    except Exception:
        traceback.print_exc()
        exit_code = 1
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(exit_code)
