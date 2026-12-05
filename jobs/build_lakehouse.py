"""Écrit Bronze et Silver en Delta, contrôle la qualité, publie dans MinIO."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.bronze_delta import write_batch, write_speed_file
from jobs.common import publish_to_minio
from jobs.spark_session import get_spark
from jobs.transforms import publish_silver


def main() -> None:
    spark = get_spark()
    try:
        print("BATCH", write_batch(spark), flush=True)
        print("SPEED", write_speed_file(spark), flush=True)
        report = publish_silver(spark)
        print("QUALITY", report["success"], report.get("row_count"), flush=True)
        print("UPLOAD", publish_to_minio(), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
