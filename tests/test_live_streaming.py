"""
Verification Tests: Genuine Spark Structured Streaming
======================================================
Component: File-source streaming, cleaning, watermark deduplication, reused
           VADER/LDA inference, checkpoint restart and the idempotent sink.

The test writes only to a temporary directory. It exercises a real local Spark
query with `availableNow`, restarts the query against the same checkpoint, and
proves that replaying a file cannot double-count live articles.
"""

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from src import streaming_news_pipeline as streaming  # noqa: E402

SUMMARY = os.path.join(ROOT, "data", "pipeline_analytics_summary.json")


def _article(article_id, title, content, url, collected_at):
    return {
        "article_id": article_id,
        "title": title,
        "author": "Test Wire",
        "date": "2024-01-05",
        "year": 2024,
        "month": 1,
        "publication": "BBC News",
        "category": "World",
        "sub_topic": "World Wire",
        "content": content,
        "word_count": len(content.split()),
        "url": url,
        "collected_at": collected_at,
        "source_feed": "https://example.com/rss.xml",
        "source_type": "rss",
        "date_source": "rss_pubdate",
    }


class TestStreamingInference(unittest.TestCase):
    """Pure inference helpers reuse the fitted models without retraining."""

    def test_topic_model_is_loaded_from_fitted_summary(self):
        model = streaming.load_topic_model(SUMMARY)
        self.assertGreaterEqual(model["num_topics"], 2)
        self.assertEqual(model["source"], SUMMARY)
        self.assertTrue(model["labels"])
        self.assertTrue(all(terms for terms in model["terms"].values()))

    def test_vader_is_reused_and_directional(self):
        negative = streaming._sentiment_compound(
            "Horrible terrible awful disaster crisis death destruction failure."
        )
        positive = streaming._sentiment_compound(
            "Excellent wonderful success celebration happy brilliant victory."
        )
        self.assertLess(negative, -0.3)
        self.assertGreater(positive, 0.3)


class TestStructuredStreamingQuery(unittest.TestCase):
    """Real Spark file-source query, checkpoint restart and sink idempotence."""

    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        cls.spark = streaming.init_spark_session("LiveStreamingTestSuite")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.input = self.root / "input"
        self.input.mkdir()
        self.sink = self.root / "sink"
        self.checkpoint = self.root / "checkpoint"
        self.alerts = self.root / "alerts.jsonl"
        self.batches = self.root / "batches.jsonl"
        self.status = self.root / "status.json"

    def tearDown(self):
        self.tmp.cleanup()

    def _write(self, name, rows):
        path = self.input / name
        with path.open("w", encoding="utf-8") as handle:
            for row in rows:
                handle.write(json.dumps(row) + "\n")

    def _run(self):
        return streaming.run_available_now(
            self.spark,
            input_paths=[str(self.input)],
            sink_dir=str(self.sink),
            checkpoint_dir=str(self.checkpoint),
            alerts_path=str(self.alerts),
            batch_log_path=str(self.batches),
            status_path=str(self.status),
            summary_path=SUMMARY,
        )

    def _read_sink(self):
        frame = self.spark.read.parquet(str(self.sink))
        return frame.orderBy("article_id")

    def test_cleaning_inference_checkpoint_restart_and_idempotence(self):
        stamp = "2024-01-05T12:00:00+00:00"
        valid_one = _article(
            "RSS_TEST_0001",
            "Markets rally as inflation cools",
            "Markets rallied strongly after inflation cooled and investors welcomed "
            "steady growth across technology and energy companies worldwide.",
            "https://example.com/one",
            stamp,
        )
        valid_two = _article(
            "RSS_TEST_0002",
            "Horrible disaster strikes the region",
            "Horrible terrible awful disaster crisis death destruction failure "
            "suffering and grief overwhelmed the region after the storm.",
            "https://example.com/two",
            stamp,
        )
        malformed = {
            "article_id": "RSS_TEST_BAD",
            "title": "",
            "content": "too short",
            "url": "",
            "collected_at": stamp,
        }
        self._write("part-000.jsonl", [valid_one, valid_two, malformed])

        first = self._run()
        self.assertEqual(first["total_live_rows"], 2)
        self.assertEqual(first["last_nonempty_new_rows"], 2)

        committed = self._read_sink()
        self.assertEqual(committed.count(), 2)
        columns = set(committed.columns)
        self.assertTrue({"sentiment_compound", "sentiment_polarity", "topic_id",
                         "topic_label", "topic_confidence", "topic_method",
                         "processed_at", "stream_batch_id"} <= columns)
        rows = committed.collect()
        self.assertTrue(all(row["topic_method"] in {"term-overlap", "feed-category"}
                            for row in rows))
        self.assertTrue(all(row["topic_label"] not in
                            {"Unassigned", "Unused topic (no dominant assignments)"}
                            for row in rows))
        for row in rows:
            if row["topic_method"] == "feed-category":
                self.assertIn(row["topic_label"],
                              {"World", "Business", "Technology", "General News"})
                self.assertEqual(float(row["topic_confidence"]), 0.0)
            else:
                self.assertGreater(float(row["topic_confidence"]), 0.0)
        self.assertTrue(all(-1.0 <= float(row["sentiment_compound"]) <= 1.0
                            for row in rows))
        self.assertTrue(all(row["sentiment_polarity"] in
                            ("positive", "neutral", "negative") for row in rows))

        # Replay the same ids plus one genuinely new article through the same
        # checkpoint. The sink must grow by exactly one row.
        new_article = _article(
            "RSS_TEST_0003",
            "New battery pilot begins",
            "Engineers started a commercial battery pilot with grid storage "
            "partners in three countries after a manufacturing milestone.",
            "https://example.com/three",
            "2024-01-05T13:00:00+00:00",
        )
        self._write("part-001.jsonl", [valid_one, valid_two, new_article])

        second = self._run()
        self.assertEqual(second["total_live_rows"], 3)
        committed = self._read_sink()
        self.assertEqual(committed.count(), 3)
        ids = [row["article_id"] for row in committed.select("article_id").collect()]
        self.assertEqual(len(ids), len(set(ids)), "restart double-counted an article")

        # Persistence evidence: status and batch audit are append-only.
        status = json.loads(self.status.read_text(encoding="utf-8"))
        self.assertEqual(status["total_live_rows"], 3)
        self.assertGreaterEqual(len(status["recent_batches"]), 2)
        self.assertEqual(status["sink"], str(self.sink))
        self.assertTrue(self.batches.exists())
        self.assertGreaterEqual(len(self.batches.read_text(encoding="utf-8").splitlines()), 2)

        # A strongly negative article must produce at least one alert.
        self.assertTrue(self.alerts.exists())
        alert_rows = [json.loads(line) for line in
                      self.alerts.read_text(encoding="utf-8").splitlines()]
        self.assertTrue(alert_rows)
        self.assertTrue(all(row["trigger"] == "NEGATIVE_SENTIMENT_SPIKE"
                            for row in alert_rows))

    def test_empty_batch_does_not_rewrite_the_sink(self):
        stamp = "2024-01-05T12:00:00+00:00"
        self._write("part-000.jsonl", [_article(
            "RSS_TEST_EMPTY", "A valid article for the first batch",
            "This valid article contains enough words to pass the cleaning rule "
            "and produce a committed live row for the test.",
            "https://example.com/empty", stamp,
        )])
        first = self._run()
        self.assertEqual(first["total_live_rows"], 1)
        before = sorted(path.name for path in self.sink.rglob("*.parquet"))

        second = self._run()
        self.assertEqual(second["last_batch_new_rows"], 0)
        self.assertEqual(second["total_live_rows"], 1)
        after = sorted(path.name for path in self.sink.rglob("*.parquet"))
        self.assertEqual(before, after)


if __name__ == "__main__":
    unittest.main(verbosity=2)
