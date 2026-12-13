"""Tests de non-regression Batch, Silver, Qualite et preservation Speed."""

import ast
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.bronze_delta import BRONZE_COLUMNS, load_articles
from jobs.cdc_to_bronze import parse_cdc_event
from jobs.cleaning import SILVER_COLUMNS, clean_records
from jobs.common import DATA_DIR
from jobs.quality_expectations import run_expectations


class TestNonRegression(unittest.TestCase):
    def test_build_lakehouse_does_not_overwrite_speed_with_csv(self):
        source = (ROOT / "jobs" / "build_lakehouse.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        called_names = [
            node.func.id
            for node in ast.walk(tree)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
        ]
        self.assertIn("write_batch", called_names)
        self.assertNotIn("write_speed_file", called_names)

    def test_silver_cleaning_and_quality_combine_batch_and_api_speed(self):
        batch_row = {
            "source_file": "Business_News.csv",
            "source_category": "Business",
            "title": "Historical Market Report",
            "link": "https://example.com/historical-1",
            "keywords": "",
            "creator": "",
            "description": "Historical batch article description exceeding twenty characters.",
            "content": "",
            "pubDate": "2021-10-25 10:00:00",
            "full_description": "",
            "source_id": "bloomberg",
            "ingest_ts": "2026-12-06T20:00:00",
            "ingest_path": "batch",
            "source_system": "batch_file",
            "split": "train",
        }
        api_cdc_row = parse_cdc_event(
            {
                "after": {
                    "article_id": "api-777",
                    "title": "Live API Tech Update",
                    "description": "Real-time API article description exceeding twenty characters.",
                    "theme_label": "Science & Technology",
                    "split": "test",
                    "source_name": "techcrunch",
                    "corpus": "newsdata_api",
                    "link": "https://techcrunch.com/live-api-1",
                    "published_at": "2026-12-06T22:00:00",
                },
                "ts_ms": 1765058400000,
            },
            source_filter="api",
        )
        raw = pd.DataFrame([batch_row, api_cdc_row], columns=BRONZE_COLUMNS)
        silver, rejects = clean_records(raw)

        self.assertEqual(len(silver), 2)
        self.assertEqual(len(rejects), 0)
        self.assertEqual(list(silver.columns), SILVER_COLUMNS)
        self.assertEqual(set(silver["source_system"]), {"batch_file", "newsdata_api_cdc"})

        with tempfile.TemporaryDirectory() as tmp:
            with patch("jobs.quality_expectations.QUALITY_DIR", Path(tmp)):
                report = run_expectations(silver)
        self.assertTrue(report["success"], f"Echec GX : {report.get('failed_expectations')}")

    def test_silver_cleaning_masks_personal_data_in_text(self):
        raw = pd.DataFrame([{
            "title": "Contact editor at editor@example.com",
            "link": "https://example.com/article",
            "description": "Call +33 6 12 34 56 78; server 192.168.1.10",
            "source_id": "example",
            "pubDate": "2026-12-06T10:00:00Z",
            "source_category": "Business",
            "ingest_path": "speed",
            "source_system": "api",
        }])

        silver, rejects = clean_records(raw)

        self.assertTrue(rejects.empty)
        self.assertNotIn("editor@example.com", silver.iloc[0]["title"])
        self.assertNotIn("+33 6 12 34 56 78", silver.iloc[0]["description"])
        self.assertNotIn("192.168.1.10", silver.iloc[0]["description"])
        self.assertNotIn("editor@example.com", silver.iloc[0]["text"])

    @unittest.skipUnless(len(list(DATA_DIR.rglob("*.csv"))) >= 5, "CSV historiques absents")
    def test_batch_csv_loader_still_works(self):
        frame = load_articles()
        self.assertGreater(len(frame), 20000)
        self.assertIn("batch", set(frame["ingest_path"]))


if __name__ == "__main__":
    unittest.main()