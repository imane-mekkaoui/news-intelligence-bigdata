"""Union batch + speed, nettoyage et couche Silver Delta."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.cleaning import clean_records
from jobs.common import BRONZE_BATCH, BRONZE_SPEED, REJECTS, SILVER, spark_path
from jobs.quality_expectations import run_expectations


def _read(spark, location: str):
    try:
        frame = spark.read.format("delta").load(spark_path(location))
    except Exception:
        return None
    if frame.limit(1).count() == 0:
        return None
    return frame


def build_silver(spark):
    silver, _ = build_tables(spark)
    return silver


def build_tables(spark):
    batch = _read(spark, BRONZE_BATCH)
    speed = _read(spark, BRONZE_SPEED)
    if batch is None and speed is None:
        raise RuntimeError("Bronze vide. Lancez d'abord l'écriture batch.")
    frames = [frame for frame in (batch, speed) if frame is not None]
    raw = frames[0] if len(frames) == 1 else frames[0].unionByName(frames[1], allowMissingColumns=True)
    silver, rejects = clean_records(raw.toPandas())
    return (
        spark.createDataFrame(silver),
        spark.createDataFrame(rejects) if not rejects.empty else None,
    )


def _save(frame, location) -> int:
    location.mkdir(parents=True, exist_ok=True)
    (
        frame.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(spark_path(location))
    )
    count = frame.count()
    return count


def publish_silver(spark, silver=None) -> dict:
    rejects = None
    if silver is None:
        silver, rejects = build_tables(spark)
    frame = silver.persist()
    checked = frame.toPandas()
    report = run_expectations(checked)
    if not report["success"]:
        frame.unpersist()
        raise SystemExit(1)
    count = _save(frame, SILVER)
    print(f"Silver Delta : {count} articles", flush=True)
    if rejects is not None:
        reject_count = _save(rejects, REJECTS)
        print(f"Rejets : {reject_count}", flush=True)
        print(checked["description_source"].value_counts().to_string(), flush=True)
    frame.unpersist()
    return report
