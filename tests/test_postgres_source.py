"""Tests d'insertion PostgreSQL pour source_articles (avec mock DB)."""

import os
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import psycopg2

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.fetch_news_api import INSERT_COLUMNS, insert_articles, run_collection


class TestPostgresSource(unittest.TestCase):
    @patch("jobs.fetch_news_api.execute_values")
    def test_insert_valid_and_skip_duplicate(self, mock_exec_values):
        conn = MagicMock()
        rows = [
            {
                "article_id": "art-1",
                "title": "Valid News Title",
                "description": "A valid description with more than twenty characters.",
                "theme_label": "Business",
                "split": "test",
                "source_name": "reuters",
                "corpus": "newsdata_api",
                "link": "https://example.com/1",
                "published_at": "2026-12-06T12:00:00",
            },
            {
                "article_id": "art-2",
                "title": "Already Existing Title",
                "description": "Another valid description with enough characters.",
                "theme_label": "Health",
                "split": "test",
                "source_name": "bbc",
                "corpus": "newsdata_api",
                "link": "https://example.com/2",
                "published_at": "2026-12-06T12:05:00",
            },
        ]
        # Simule 1 nouvelle ligne inseree et 1 doublon ignore par ON CONFLICT DO NOTHING
        mock_exec_values.return_value = [("art-1",)]

        res = insert_articles(rows, conn=conn)
        self.assertEqual(res, {"inserted": 1, "duplicates": 1})
        conn.commit.assert_called_once()

        sql_used = mock_exec_values.call_args[0][1]
        self.assertIn("ON CONFLICT (article_id) DO NOTHING", sql_used)
        sent_values = mock_exec_values.call_args[0][2]
        self.assertEqual(len(sent_values), 2)
        self.assertEqual(len(sent_values[0]), len(INSERT_COLUMNS))
        self.assertEqual(sent_values[0][0], "art-1")
        self.assertEqual(sent_values[0][4], "test")
        self.assertEqual(sent_values[0][6], "newsdata_api")

    @patch("jobs.fetch_news_api.load_env_file")
    @patch("jobs.fetch_news_api.ensure_schema", side_effect=psycopg2.OperationalError("connection refused"))
    @patch("jobs.fetch_news_api.collect_articles")
    def test_postgres_connection_error_handled(self, mock_collect, _mock_schema, _mock_env):
        mock_collect.return_value = (
            [
                {
                    "article_id": "art-1",
                    "title": "Valid News Title",
                    "description": "A valid description with more than twenty characters.",
                    "theme_label": "Business",
                    "split": "test",
                    "source_name": "reuters",
                    "corpus": "newsdata_api",
                    "link": "https://example.com/1",
                    "published_at": "2026-12-06T12:00:00",
                }
            ],
            {"received": 1, "ignored": 0, "pages_fetched": 1, "errors": 0},
        )
        with patch.dict(os.environ, {"NEWSDATA_API_KEY": "fake-key"}, clear=False):
            summary = run_collection()
        self.assertEqual(summary["inserted"], 0)
        self.assertGreaterEqual(summary["errors"], 1)


if __name__ == "__main__":
    unittest.main()
    