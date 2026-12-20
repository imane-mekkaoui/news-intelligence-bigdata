import unittest

import pandas as pd

from jobs.geo import UNKNOWN_COUNTRY, country_from_link, fill_source_countries, resolve_country
from jobs.text_features import parse_pubdates, theme_from_category, theme_from_folder


class TestGeoAndThemes(unittest.TestCase):
    def test_country_from_national_tld(self):
        self.assertEqual(country_from_link("https://www.spiegel.de/politik/a"), "germany")
        self.assertEqual(country_from_link("https://www.bbc.co.uk/news/1"), "united kingdom")
        self.assertEqual(country_from_link("https://example.com/a"), "")

    def test_resolve_country_prefers_source_field(self):
        self.assertEqual(
            resolve_country("United States of America", "https://spiegel.de/a"),
            "united states of america",
        )
        self.assertEqual(resolve_country("", "https://www.lemonde.fr/a"), "france")
        self.assertEqual(resolve_country("", "https://example.com/a"), UNKNOWN_COUNTRY)
        self.assertEqual(resolve_country("", "https://example.com/a", source_name="bfmtv"), "france")

    def test_theme_mapping_for_extra_archives(self):
        self.assertEqual(theme_from_folder("Ukraine_News"), "World Politics")
        self.assertEqual(theme_from_folder("Covid_News"), "Health")
        self.assertEqual(theme_from_category("technology, top", "Business"), "Science & Technology")
        self.assertEqual(theme_from_folder("ukraine"), "World Politics")
        self.assertEqual(theme_from_folder("FIFA_World_Cup_2026"), "Sports")
        self.assertEqual(theme_from_category("sports, top", "Business"), "Sports")

    def test_ukraine_dates_are_day_first(self):
        parsed = parse_pubdates(pd.Series(["01-03-2022 13:53:11", "28-02-2022 23:58:59"]))
        self.assertEqual(str(parsed.iloc[0].date()), "2022-03-01")
        self.assertEqual(str(parsed.iloc[1].date()), "2022-02-28")

    def test_iso_country_code(self):
        self.assertEqual(resolve_country("us", "https://example.com/a"), "united states of america")
        self.assertEqual(resolve_country("world", "https://www.lemonde.fr/a"), "france")

    def test_fill_source_countries_reuses_known_media(self):
        filled = fill_source_countries(
            ["bbc", "bbc", "spiegel"],
            [UNKNOWN_COUNTRY, "united kingdom", "germany"],
        )
        self.assertEqual(filled, ["united kingdom", "united kingdom", "germany"])


if __name__ == "__main__":
    unittest.main()
