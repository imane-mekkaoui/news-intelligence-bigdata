"""Ecrit Bronze Batch, conserve Bronze Speed (CDC), valide Silver et publie dans MinIO."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.bronze_delta import write_batch
from jobs.common import BRONZE_SPEED, publish_to_minio, spark_path
from jobs.spark_session import get_spark
from jobs.transforms import publish_silver


def _speed_count(spark) -> int:
    try:
        return spark.read.format("delta").load(spark_path(BRONZE_SPEED)).count()
    except Exception:
        return 0


def main() -> None:
    spark = get_spark()
    try:
        print("BATCH", write_batch(spark), flush=True)
        print("SPEED (CDC conserve)", _speed_count(spark), flush=True)
        report = publish_silver(spark)
        print("QUALITY", report["success"], report.get("row_count"), flush=True)
        print("UPLOAD", publish_to_minio(), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()