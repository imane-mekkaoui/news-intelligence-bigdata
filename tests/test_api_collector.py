"""Tests unitaires du collecteur NewsData.io (avec reponses API simulees)."""

import os
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import requests

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.fetch_news_api import (
    NewsDataApiError,
    collect_articles,
    map_api_category,
    normalize_article,
    run_collection,
)
from jobs.text_features import THEMES


def _mock_response(status_code=200, json_data=None, json_error=None):
    resp = MagicMock()
    resp.status_code = status_code
    if json_error is not None:
        resp.json.side_effect = json_error
    else:
        resp.json.return_value = json_data
    return resp


class TestApiCollector(unittest.TestCase):
    def test_valid_api_response_and_article_id_preserved(self):
        session = MagicMock()
        session.get.return_value = _mock_response(
            200,
            {
                "status": "success",
                "results": [
                    {
                        "article_id": "api-12345",
                        "title": "AI breakthrough in renewable energy grids",
                        "link": "https://example.com/news/ai-energy/",
                        "description": "Researchers announce a major efficiency gain in smart grid balancing.",
                        "pubDate": "2026-12-06 18:30:00",
                        "source_id": "techdaily",
                        "category": ["technology"],
                    }
                ],
                "nextPage": None,
            },
        )
        rows, stats = collect_articles(
            api_key="fake-key",
            max_pages=1,
            category_groups=("business,entertainment,health,science,technology",),
            session=session,
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["article_id"], "api-12345")
        self.assertEqual(rows[0]["theme_label"], "Science & Technology")
        self.assertEqual(rows[0]["split"], "test")
        self.assertEqual(rows[0]["corpus"], "newsdata_api")
        self.assertEqual(stats["received"], 1)
        self.assertEqual(stats["ignored"], 0)

    def test_empty_response_no_error(self):
        session = MagicMock()
        session.get.return_value = _mock_response(
            200, {"status": "success", "results": [], "nextPage": None}
        )
        rows, stats = collect_articles(
            api_key="fake-key",
            category_groups=("politics,world",),
            session=session,
        )
        self.assertEqual(rows, [])
        self.assertEqual(stats["errors"], 0)

    def test_http_error_and_timeout_handled(self):
        session = MagicMock()
        session.get.side_effect = [
            _mock_response(429, {"status": "error"}),
        ]
        rows, stats = collect_articles(
            api_key="fake-key",
            category_groups=("business", "world"),
            session=session,
        )
        self.assertEqual(rows, [])
        self.assertEqual(stats["errors"], 1)

        session.get.side_effect = requests.Timeout("timed out")
        rows2, stats2 = collect_articles(
            api_key="fake-key",
            category_groups=("business",),
            session=session,
        )
        self.assertEqual(rows2, [])
        self.assertEqual(stats2["errors"], 1)

    def test_invalid_json_handled(self):
        session = MagicMock()
        session.get.return_value = _mock_response(200, json_error=ValueError("bad json"))
        rows, stats = collect_articles(
            api_key="fake-key",
            category_groups=("business",),
            session=session,
        )
        self.assertEqual(rows, [])
        self.assertEqual(stats["errors"], 1)

    @patch("jobs.fetch_news_api.load_env_file")
    def test_missing_api_key_detected(self, _mock_env):
        with self.assertRaises(NewsDataApiError):
            collect_articles(api_key="")
        with patch.dict(os.environ, {"NEWSDATA_API_KEY": ""}, clear=False):
            summary = run_collection()
            self.assertEqual(summary["errors"], 1)
            self.assertEqual(summary["inserted"], 0)

    def test_optional_fields_and_category_mapping(self):
        # Description absente -> fallback content valide
        art = normalize_article({
            "article_id": "id-opt-1",
            "title": "Global health summit opens in Geneva",
            "link": "https://example.org/health?a=1",
            "description": None,
            "content": "Ministers gather to coordinate vaccine distribution across regions.",
            "pubDate": "2026-12-06T12:00:00Z",
            "source_name": "GlobalWire",
            "category": ["health"],
        })
        self.assertIsNotNone(art)
        self.assertEqual(art["theme_label"], "Health")
        self.assertEqual(art["source_name"], "GlobalWire")

        # Placeholder payant ignore -> article rejete proprement
        art_paid = normalize_article({
            "article_id": "id-opt-2",
            "title": "Short paid article",
            "link": "https://example.org/paid",
            "description": None,
            "content": "ONLY AVAILABLE IN PAID PLANS",
            "pubDate": "2026-12-06T12:00:00Z",
            "source_id": "src",
            "category": ["world"],
        })
        self.assertIsNone(art_paid)

        self.assertEqual(map_api_category(["politics"]), "World Politics")
        self.assertIn(map_api_category(["business"]), THEMES)
        self.assertIsNone(map_api_category(["sports"]))

    def test_pagination_next_page_and_loop_guard(self):
        session = MagicMock()
        session.get.side_effect = [
            _mock_response(
                200,
                {
                    "status": "success",
                    "results": [
                        {
                            "article_id": "p1",
                            "title": "Market rally continues on Monday",
                            "link": "https://example.com/p1",
                            "description": "Stocks climbed across major indices following positive earnings.",
                            "pubDate": "2026-12-06 10:00:00",
                            "source_id": "fin",
                            "category": ["business"],
                        }
                    ],
                    "nextPage": "cursor-2",
                },
            ),
            _mock_response(
                200,
                {
                    "status": "success",
                    "results": [
                        {
                            "article_id": "p2",
                            "title": "Cinema festival draws record crowds",
                            "link": "https://example.com/p2",
                            "description": "Audiences filled theaters during the annual international film showcase.",
                            "pubDate": "2026-12-06 11:00:00",
                            "source_id": "cine",
                            "category": ["entertainment"],
                        }
                    ],
                    "nextPage": "cursor-2",  # boucle simulee -> doit s'arreter
                },
            ),
        ]
        rows, stats = collect_articles(
            api_key="fake-key",
            max_pages=5,
            category_groups=("business,entertainment",),
            session=session,
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual(stats["pages_fetched"], 2)


if __name__ == "__main__":
    unittest.main()