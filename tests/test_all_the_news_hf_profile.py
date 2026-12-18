"""Focused tests for aggregate-only All the News 2.1 profiling."""

import os
import sys
import tempfile
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from pyspark.sql import SparkSession

from src.spark_env import configure_windows_hadoop
from src.profile_all_the_news_hf import (
    DuplicateTracker,
    aggregate_batch,
    normalize_record,
    profile_dataset,
)


class TestAllTheNewsProfile(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        configure_windows_hadoop()
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("AllTheNewsProfileTests")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_normalize_record_keeps_only_profile_fields(self):
        result = normalize_record(
            {
                "date": "2020-04-02",
                "title": "Title",
                "publication": "Example",
                "section": "News",
                "article": "Body",
                "url": "https://example.test/article",
                "author": "Not needed for profiling",
            }
        )

        self.assertEqual(set(result), {"date", "title", "publication", "section", "article", "url"})
        self.assertEqual(result["article"], "Body")

    def test_spark_batch_returns_aggregates_without_article_text(self):
        result = aggregate_batch(
            self.spark,
            [
                {
                    "date": "2016-01-02",
                    "title": "First",
                    "publication": "Example",
                    "section": "News",
                    "article": "<p>one two three</p>",
                    "url": "https://example.test/1",
                },
                {
                    "date": "invalid-date",
                    "title": "",
                    "publication": "Example",
                    "section": "Opinion",
                    "article": "   ",
                    "url": None,
                },
                {
                    "date": "2020-04-02",
                    "title": "Third",
                    "publication": "Other",
                    "section": "News",
                    "article": "",
                    "url": "https://example.test/3",
                },
            ],
        )

        self.assertEqual(result["source_rows"], 3)
        self.assertEqual(result["nonempty_articles"], 1)
        self.assertEqual(result["empty_articles"], 2)
        self.assertEqual(result["invalid_date_count"], 1)
        self.assertEqual(result["invalid_record_count"], 2)
        self.assertEqual(result["date_min"], "2016-01-02")
        self.assertEqual(result["date_max"], "2020-04-02")
        self.assertEqual(result["total_word_count"], 3)
        self.assertEqual(result["publication_counts"], {"Example": 2, "Other": 1})
        self.assertEqual(result["year_counts"], {"2016": 1, "(missing)": 1, "2020": 1})
        self.assertEqual(result["word_count_buckets"], {"0": 2, "1-49": 1})
        self.assertEqual(result["null_or_blank_counts"]["title"], 1)
        self.assertNotIn("article", result)
        self.assertNotIn("one two three", str(result))

    def test_duplicate_tracker_detects_global_keys_without_storing_text(self):
        rows = [
            normalize_record(
                {
                    "date": "2020-01-01",
                    "title": "Headline",
                    "publication": "Example",
                    "section": "News",
                    "article": "Sensitive article body",
                    "url": "https://example.test/story",
                }
            ),
            normalize_record(
                {
                    "date": "2020-01-01",
                    "title": "Headline",
                    "publication": "Example",
                    "section": "News",
                    "article": "Sensitive article body",
                    "url": "https://example.test/story",
                }
            ),
            normalize_record(
                {
                    "date": "2020-01-01",
                    "title": "Headline",
                    "publication": "Example",
                    "section": "News",
                    "article": "Sensitive article body",
                    "url": "https://example.test/other",
                }
            ),
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "hashes.sqlite")
            tracker = DuplicateTracker(path)
            try:
                first = tracker.add_batch(rows[:1])
                duplicate = tracker.add_batch(rows[1:])
            finally:
                tracker.close()

            with open(path, "rb") as handle:
                database = handle.read()

        self.assertEqual(first["duplicate_exact_rows"], 0)
        self.assertEqual(duplicate["duplicate_url_rows"], 1)
        self.assertEqual(duplicate["duplicate_title_body_rows"], 2)
        self.assertEqual(duplicate["duplicate_exact_rows"], 1)
        self.assertNotIn(b"Sensitive article body", database)


class ProfileRunTests(unittest.TestCase):
    def test_profile_writes_provenance_and_aggregates_without_text(self):
        records = [
            {
                "date": "2016-01-02",
                "title": "Headline",
                "publication": "Example",
                "section": "News",
                "article": "A private source article body",
                "url": "https://example.test/1",
                "author": "Reporter",
            },
            {
                "date": "2016-01-02",
                "title": "Headline",
                "publication": "Example",
                "section": "News",
                "article": "A private source article body",
                "url": "https://example.test/1",
                "author": "Reporter",
            },
        ]
        with tempfile.TemporaryDirectory() as directory:
            output = os.path.join(directory, "profile.json")
            with mock.patch(
                "src.profile_all_the_news_hf._load_huggingface_stream",
                return_value=records,
            ):
                result = profile_dataset(
                    output_path=output,
                    batch_size=2,
                )

            with open(output, "rb") as handle:
                report_bytes = handle.read()

        self.assertEqual(result["processed_rows"], 2)
        self.assertTrue(result["complete_stream"])
        self.assertFalse(result["row_count_matches_reference"])
        self.assertIn("author", result["source_columns"])
        self.assertEqual(result["profile"]["duplicate_counts"]["duplicate_exact_rows"], 1)
        self.assertEqual(result["profile"]["year_counts"], {"2016": 2})
        self.assertNotIn(b"A private source article body", report_bytes)


if __name__ == "__main__":
    unittest.main()
