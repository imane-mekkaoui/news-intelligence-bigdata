"""Tests du pipeline Machine Learning Spark MLlib (TF-IDF + MLflow)."""

import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.ml_train import prepare_ml_dataset, train_and_evaluate


class TestMlPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        cls.spark = (
            SparkSession.builder.appName("test-ml")
            .master("local[1]")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_tfidf_training_evaluation_and_mlflow_logging(self):
        samples = [
            ("b1", "Stock market rally boosts bank shares", "Investors buy technology and finance equities.", "Business", "train", "batch"),
            ("b2", "Central bank raises interest rates today", "Inflation report pushes bond yields higher.", "Business", "train", "batch"),
            ("b3", "Quarterly corporate profits beat forecasts", "Revenue growth strengthens retail markets.", "Business", "train", "batch"),
            ("b4", "Oil prices climb after OPEC summit", "Energy markets react to supply forecasts.", "Business", "train", "batch"),
            ("h1", "New vaccine clinical trial shows success", "Doctors report strong immune response in patients.", "Health", "train", "batch"),
            ("h2", "Hospital nutrition guidelines updated", "Medical study highlights heart disease prevention.", "Health", "train", "batch"),
            ("h3", "Sleep research links rest to immunity", "Physicians examine patient recovery rates.", "Health", "train", "batch"),
            ("h4", "Cancer screening technology improves survival", "Oncology clinic adopts early blood test.", "Health", "train", "batch"),
            ("s1", "Quantum processor breaks computing record", "Engineers unveil faster silicon chip architecture.", "Science & Technology", "train", "batch"),
            ("s2", "Space telescope discovers distant exoplanet", "Astronomers analyze atmospheric oxygen spectra.", "Science & Technology", "train", "batch"),
            ("s3", "Open source AI model accelerates robotics", "Software developers release neural network weights.", "Science & Technology", "train", "batch"),
            ("s4", "Battery chemistry extends electric range", "Researchers test solid state lithium cells.", "Science & Technology", "train", "batch"),
            ("e1", "Film festival awards top drama director", "Cinema audiences applaud independent actors.", "Entertainment", "train", "batch"),
            ("e2", "Music album tops global streaming charts", "Concert tour sells out stadium tickets.", "Entertainment", "train", "batch"),
            ("p1", "Parliament debates international trade treaty", "Diplomats meet at United Nations summit.", "World Politics", "train", "batch"),
            ("p2", "Prime minister addresses foreign policy", "Ambassadors negotiate regional ceasefire agreement.", "World Politics", "test", "speed"),
        ]
        df = self.spark.createDataFrame(
            samples,
            ["article_id", "title", "description", "theme", "split", "ingest_path"],
        )
        prepared = prepare_ml_dataset(df)
        self.assertEqual(prepared.count(), len(samples))

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            tmp_path = Path(tmp)
            summary = train_and_evaluate(
                self.spark,
                silver_df=df,
                num_features=256,
                min_doc_freq=1,
                tracking_uri=f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}",
                artifact_dir=tmp_path / "mlruns",
                output_dir=tmp_path / "models",
                register_best=False,
            )
            self.assertEqual(len(summary["runs"]), 2)
            for run in summary["runs"]:
                for metric in ("accuracy", "precision", "recall", "f1_score"):
                    self.assertGreaterEqual(run["metrics"][metric], 0.0)
                    self.assertLessEqual(run["metrics"][metric], 1.0)
            self.assertTrue((tmp_path / "models" / "best_topic_model").exists())
            self.assertTrue((tmp_path / "models" / "latest_ml_report.json").exists())


if __name__ == "__main__":
    unittest.main()