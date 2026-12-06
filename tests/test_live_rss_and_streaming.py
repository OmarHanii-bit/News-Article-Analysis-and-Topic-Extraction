"""
Committed Hybrid Evidence Tests
===============================
Component: Genuine RSS corpus, Structured Streaming sink, status and alerts.

These integration checks read the committed evidence only. They complement the
unit-level collector and Spark query tests with a fast audit of what a marker
or reviewer sees after a fresh clone.
"""

import json
import os
import unittest

import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class TestLiveRSSAndStreaming(unittest.TestCase):
    """Validates the committed genuine-RSS and streaming evidence."""

    def test_live_rss_dataset_exists(self):
        """Live RSS CSV must exist, have unique genuine rows and provenance."""
        csv_path = os.path.join(ROOT, "data", "real_news", "live_rss_articles.csv")
        prov_path = os.path.join(ROOT, "data", "real_news", "live_rss_provenance.json")

        self.assertTrue(os.path.exists(csv_path), f"Missing {csv_path}")
        df = pd.read_csv(csv_path)
        self.assertGreaterEqual(len(df), 500, "Expected the 521-article live snapshot")
        self.assertEqual(len(df), df["article_id"].nunique(), "duplicate live ids")
        self.assertTrue(df["article_id"].str.startswith("RSS_").all())
        self.assertTrue(df["url"].str.startswith("http").all())
        self.assertTrue(df["collected_at"].notna().all())
        self.assertIn("The New York Times", set(df["publication"]))
        self.assertIn("BBC News", set(df["publication"]))
        self.assertIn("NPR News", set(df["publication"]))

        with open(prov_path, "r", encoding="utf-8") as handle:
            prov = json.load(handle)
        self.assertFalse(prov["date_derived"], "Live RSS dates must not be derived")
        self.assertEqual(prov["schema_version"], "3.0")
        self.assertTrue(prov["collection_runs"])
        self.assertTrue(prov["last_successful_collection"])

    def test_genuine_live_parquet_sink_exists(self):
        """The live sink must be real RSS data with model outputs attached."""
        sink_dir = os.path.join(ROOT, "data", "live", "processed_parquet")
        self.assertTrue(os.path.isdir(sink_dir), f"Missing {sink_dir}")
        frame = pd.read_parquet(sink_dir)
        self.assertGreaterEqual(len(frame), 500)
        self.assertEqual(len(frame), frame["article_id"].nunique(),
                         "restart/replay double-counted live rows")
        self.assertTrue(frame["article_id"].str.startswith("RSS_").all())
        required = {"sentiment_compound", "sentiment_polarity", "topic_id",
                    "topic_label", "topic_confidence", "topic_method",
                    "processed_at", "stream_batch_id"}
        self.assertTrue(required <= set(frame.columns),
                        f"missing columns: {required - set(frame.columns)}")
        self.assertTrue(set(frame["topic_method"]).issubset(
            {"term-overlap", "feed-category"}))
        self.assertFalse(frame["topic_label"].isin(
            ["Unassigned", "Unused topic (no dominant assignments)"]).any())
        self.assertTrue(frame["topic_label"].notna().all())
        self.assertTrue(frame["sentiment_compound"].between(-1, 1).all())

    def test_live_status_matches_sink_and_alerts(self):
        """Status, batch audit and alerts must agree with the persisted sink."""
        status_path = os.path.join(ROOT, "data", "live", "live_status.json")
        alerts_path = os.path.join(ROOT, "data", "live", "alerts.jsonl")
        with open(status_path, "r", encoding="utf-8") as handle:
            status = json.load(handle)
        frame = pd.read_parquet(os.path.join(ROOT, "data", "live", "processed_parquet"))

        self.assertEqual(status["total_live_rows"], len(frame))
        self.assertGreaterEqual(status["last_nonempty_new_rows"], 1)
        self.assertTrue(status["recent_batches"])
        self.assertEqual(status["sink"].replace("\\", "/"),
                         "data/live/processed_parquet")

        self.assertTrue(os.path.exists(alerts_path))
        with open(alerts_path, "r", encoding="utf-8") as handle:
            alerts = [json.loads(line) for line in handle if line.strip()]
        self.assertGreater(len(alerts), 0)
        # The alert log is append-only, so it can contain earlier batches too.
        self.assertGreaterEqual(len(alerts), int(status.get("last_batch_alerts", 0)))
        self.assertTrue(all(row.get("trigger") for row in alerts))


if __name__ == "__main__":
    unittest.main(verbosity=2)
