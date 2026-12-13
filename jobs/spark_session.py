"""Session Spark locale avec Delta Lake."""

import os
import sys
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.common import ROOT, ensure_bucket, ensure_dirs, spark_path


def get_spark(app_name: str = "newsdata-lakehouse"):
    ensure_dirs()
    ensure_bucket()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    ivy = os.environ.get("SPARK_JARS_IVY", str(ROOT / ".ivy2"))
    Path(ivy).mkdir(parents=True, exist_ok=True)
    warehouse = ROOT / "lakehouse" / "spark-warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    hadoop_bin = str(Path(os.environ.get("HADOOP_HOME", r"C:\hadoop")) / "bin")

    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.jars.ivy", ivy)
        .config("spark.sql.warehouse.dir", spark_path(warehouse))
        .config("spark.driver.host", os.environ.get("SPARK_DRIVER_HOST", "127.0.0.1"))
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.extraLibraryPath", hadoop_bin)
        .config("spark.jars.repositories", "https://repo.maven.apache.org/maven2")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def run_cli(work):
    spark = None
    code = 0
    try:
        spark = get_spark()
        work(spark)
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else 1
    except Exception:
        traceback.print_exc()
        code = 1
    finally:
        if spark is not None:
            spark.stop()
    os._exit(code)