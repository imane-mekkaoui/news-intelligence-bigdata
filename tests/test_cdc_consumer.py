"""Tests du Consumer Kafka / Debezium vers Bronze Speed."""

import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.bronze_delta import BRONZE_COLUMNS
from jobs.cdc_to_bronze import consume_to_bronze, deduplicate_rows, parse_cdc_event


class TestCdcConsumer(unittest.TestCase):
    def test_valid_api_cdc_event_and_legacy_distinction(self):
        api_payload = {
            "after": {
                "article_id": "api-99",
                "title": "New AI Policy Announced",
                "description": "Lawmakers introduced a new framework for AI governance today.",
                "theme_label": "Science & Technology",
                "split": "test",
                "source_name": "wired",
                "corpus": "newsdata_api",
                "link": "https://wired.com/story/ai-policy",
                "published_at": "2026-12-06T15:00:00",
            },
            "ts_ms": 1765033200000,
        }
        row = parse_cdc_event(api_payload, source_filter="api")
        self.assertIsNotNone(row)
        self.assertEqual(set(row.keys()), set(BRONZE_COLUMNS))
        self.assertEqual(row["source_system"], "newsdata_api_cdc")
        self.assertEqual(row["source_file"], "newsdata_api")
        self.assertEqual(row["ingest_path"], "speed")

        csv_payload = {
            "after": {
                **api_payload["after"],
                "corpus": "newsdata",
            }
        }
        self.assertIsNone(parse_cdc_event(csv_payload, source_filter="api"))
        legacy_row = parse_cdc_event(csv_payload, source_filter="all")
        self.assertEqual(legacy_row["source_system"], "debezium_cdc")

    def test_event_without_after_ignored_safely(self):
        self.assertIsNone(parse_cdc_event(None))
        self.assertIsNone(parse_cdc_event({}))
        self.assertIsNone(parse_cdc_event({"op": "d", "after": None}))

    def test_deduplicate_rows(self):
        rows = [
            {"link": "https://example.com/a/", "title": "A"},
            {"link": "https://example.com/a", "title": "A dup"},
            {"link": "https://example.com/b", "title": "B"},
        ]
        unique = deduplicate_rows(rows, existing_links={"https://example.com/b"})
        self.assertEqual(len(unique), 1)
        self.assertEqual(unique[0]["title"], "A")

    @patch("jobs.cdc_to_bronze._existing_speed_links", return_value=set())
    @patch("jobs.cdc_to_bronze.write_delta", return_value=1)
    def test_commit_only_after_successful_delta_write(self, mock_write, _mock_links):
        consumer = MagicMock()
        consumer.__iter__.return_value = iter([
            SimpleNamespace(
                value={
                    "after": {
                        "article_id": "api-1",
                        "title": "Test Title",
                        "description": "Description long enough for testing Bronze Speed.",
                        "theme_label": "Business",
                        "split": "test",
                        "source_name": "ft",
                        "corpus": "newsdata_api",
                        "link": "https://ft.com/news/1",
                        "published_at": "2026-12-06T16:00:00",
                    }
                }
            )
        ])
        written = consume_to_bronze(MagicMock(), consumer=consumer, source_filter="api")
        self.assertEqual(written, 1)
        mock_write.assert_called_once()
        consumer.commit.assert_called_once()
        consumer.close.assert_called_once()

    @patch("jobs.cdc_to_bronze._existing_speed_links", return_value=set())
    @patch("jobs.cdc_to_bronze.write_delta", side_effect=RuntimeError("Delta write failed"))
    def test_failed_delta_write_does_not_commit_offsets(self, _mock_write, _mock_links):
        consumer = MagicMock()
        consumer.__iter__.return_value = iter([
            SimpleNamespace(
                value={
                    "after": {
                        "article_id": "api-2",
                        "title": "Test Title Two",
                        "description": "Description long enough for testing failure path.",
                        "theme_label": "Health",
                        "split": "test",
                        "source_name": "bbc",
                        "corpus": "newsdata_api",
                        "link": "https://bbc.com/news/2",
                        "published_at": "2026-12-06T16:05:00",
                    }
                }
            )
        ])
        with self.assertRaises(RuntimeError):
            consume_to_bronze(MagicMock(), consumer=consumer, source_filter="api")
        consumer.commit.assert_not_called()
        consumer.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()