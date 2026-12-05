"""
Verification Tests: Genuine Live RSS Collector
==============================================
Component: Append-only acquisition, provenance, retry/error handling and the
           Spark JSONL hand-off.

These tests never touch the network. `fetch_feed` is patched with deterministic
fixtures, and every write goes to a temporary directory, so the committed
historical and live corpora remain byte-identical.
"""

import csv
import hashlib
import json
import os
import sys
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from src import ingest_live_rss as collector  # noqa: E402

RSS_XML = b"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel>
  <item>
    <title>Central banks hold rates as inflation cools</title>
    <link>https://example.com/story-one?utm_source=rss</link>
    <description>Policy makers kept borrowing costs unchanged after a long debate about growth and prices.</description>
    <pubDate>Mon, 01 Jan 2024 10:00:00 GMT</pubDate>
    <author>Jane Wire</author>
  </item>
  <item>
    <title>New battery chemistry reaches commercial pilot</title>
    <link>https://example.com/story-two</link>
    <description>Engineers reported a manufacturing milestone for grid storage cells in three countries.</description>
    <pubDate>Tue, 02 Jan 2024 11:30:00 GMT</pubDate>
  </item>
  <item>
    <title>Missing link must be rejected</title>
    <description>This record has enough words but no usable canonical link for deduplication.</description>
  </item>
  <item>
    <title>Too short</title>
    <link>https://example.com/short</link>
    <description>tiny</description>
  </item>
</channel></rss>"""

FEED = {
    "publication": "BBC News",
    "category": "World",
    "slug": "bbc",
    "url": "https://example.com/rss.xml",
}


def _valid_articles():
    articles, malformed = collector.parse_rss_items(
        RSS_XML, FEED, "2024-01-03T12:00:00+00:00"
    )
    assert malformed == 2
    return articles


class TestRSSParsing(unittest.TestCase):
    """Parsing must accept genuine items and count malformed records."""

    def test_parse_rss_items_accepts_valid_and_counts_malformed(self):
        articles, malformed = collector.parse_rss_items(
            RSS_XML, FEED, "2024-01-03T12:00:00+00:00"
        )
        self.assertEqual(len(articles), 2)
        self.assertEqual(malformed, 2)
        first = articles[0]
        self.assertTrue(first["article_id"].startswith("RSS_"))
        self.assertEqual(first["publication"], "BBC News")
        self.assertEqual(first["category"], "World")
        self.assertEqual(first["date"], "2024-01-01")
        self.assertEqual(first["source_type"], "rss")
        self.assertEqual(first["date_source"], "rss_pubdate")
        self.assertGreaterEqual(first["word_count"], collector.MIN_WORDS)

    def test_malformed_xml_raises_value_error(self):
        with self.assertRaises(ValueError):
            collector.parse_rss_items(b"<rss><channel>", FEED, "2024-01-03T12:00:00+00:00")

    def test_normalize_url_removes_tracking_and_www(self):
        self.assertEqual(
            collector.normalize_url("https://www.Example.com/a/b/?utm=1#frag"),
            "example.com/a/b",
        )


class TestAppendOnlyStorage(unittest.TestCase):
    """The CSV must append new ids/URLs and never rewrite history."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.csv = self.root / "live.csv"
        self.provenance = self.root / "provenance.json"

    def tearDown(self):
        self.tmp.cleanup()

    def test_append_is_idempotent_by_id_and_normalized_url(self):
        articles = _valid_articles()
        self.assertEqual(
            collector.append_new_articles(self.csv, self.provenance, articles), 2
        )
        self.assertEqual(
            collector.append_new_articles(self.csv, self.provenance, articles), 0
        )

        duplicate_url = dict(articles[0])
        duplicate_url["article_id"] = "RSS_DIFFERENT"
        duplicate_url["url"] = "https://example.com/story-one?utm_source=other"
        self.assertEqual(
            collector.append_new_articles(self.csv, self.provenance, [duplicate_url]), 0
        )

        with self.csv.open("r", encoding="utf-8", newline="") as handle:
            rows = list(csv.DictReader(handle))
        self.assertEqual(len(rows), 2)
        self.assertEqual(len({row["article_id"] for row in rows}), 2)
        self.assertTrue(all(column in rows[0] for column in collector.LIVE_COLUMNS))

    def test_emit_stream_files_is_atomic_and_grouped(self):
        written = collector.emit_stream_files(
            _valid_articles(), self.root / "stream", "20240103T120000Z"
        )
        self.assertEqual(len(written), 1)
        path = Path(written[0])
        self.assertTrue(path.exists())
        self.assertFalse(path.with_suffix(".jsonl.tmp").exists())
        lines = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(len(lines), 2)
        self.assertEqual(collector.load_stream_ids(self.root / "stream"),
                         {article["article_id"] for article in lines})


class TestCollectionOrchestration(unittest.TestCase):
    """End-to-end collect() with mocked feeds: status, provenance, failures."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.csv = self.root / "live.csv"
        self.provenance = self.root / "provenance.json"
        self.status = self.root / "status.json"
        self.stream = self.root / "stream"

    def tearDown(self):
        self.tmp.cleanup()

    def _collect(self, result, **kwargs):
        with mock.patch.object(collector, "fetch_feed", return_value=result):
            return collector.collect(
                [FEED], self.csv, self.provenance, self.status, self.stream,
                delay=0, **kwargs,
            )

    def test_collect_appends_once_and_records_provenance(self):
        result = collector.FeedResult(
            publication=FEED["publication"], category=FEED["category"],
            url=FEED["url"], status="ok", fetched=2,
            articles=_valid_articles(), malformed=0, attempts=1,
        )
        first = self._collect(result)
        self.assertEqual(first["totals"]["new"], 2)
        self.assertEqual(first["totals"]["errors"], 0)
        self.assertIsNotNone(first["last_successful_collection"])

        second = self._collect(result)
        self.assertEqual(second["totals"]["new"], 0)
        self.assertEqual(second["totals"]["duplicates"], 2)

        provenance = json.loads(self.provenance.read_text(encoding="utf-8"))
        self.assertEqual(provenance["schema_version"], "3.0")
        self.assertEqual(provenance["total_records"], 2)
        self.assertEqual(len(provenance["collection_runs"]), 2)
        self.assertEqual(len(list(self.stream.glob("*.jsonl"))), 1)

    def test_feed_outage_preserves_last_successful_collection_and_csv(self):
        good = collector.FeedResult(
            publication=FEED["publication"], category=FEED["category"],
            url=FEED["url"], status="ok", fetched=2,
            articles=_valid_articles(), malformed=0, attempts=1,
        )
        first = self._collect(good)
        successful_at = first["last_successful_collection"]
        before = self.csv.read_bytes()

        down = collector.FeedResult(
            publication=FEED["publication"], category=FEED["category"],
            url=FEED["url"], status="error", fetched=0,
            articles=[], malformed=0, attempts=3, error="network error: offline",
        )
        second = self._collect(down)
        self.assertEqual(second["totals"]["errors"], 1)
        self.assertEqual(second["last_successful_collection"], successful_at)
        self.assertEqual(self.csv.read_bytes(), before)

    def test_malformed_records_are_counted_without_aborting(self):
        result = collector.FeedResult(
            publication=FEED["publication"], category=FEED["category"],
            url=FEED["url"], status="ok", fetched=3,
            articles=[], malformed=3, attempts=1,
        )
        status = self._collect(result)
        self.assertEqual(status["totals"]["malformed"], 3)
        self.assertEqual(status["totals"]["errors"], 0)
        self.assertEqual(status["totals"]["new"], 0)
        self.assertFalse(self.csv.exists())


class TestRetryAndRateLimits(unittest.TestCase):
    """Bounded retries must recover from transient 5xx and report 429."""

    class _Response:
        status = 200

        def read(self):
            return RSS_XML

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    def test_retry_recovers_after_transient_server_errors(self):
        calls = {"count": 0}

        def fake_urlopen(request, timeout=10):
            calls["count"] += 1
            if calls["count"] < 3:
                raise urllib.error.HTTPError(
                    request.full_url, 503, "busy", {}, None
                )
            return self._Response()

        with mock.patch.object(collector.urllib.request, "urlopen", fake_urlopen), \
                mock.patch.object(collector.time, "sleep", lambda _: None):
            result = collector.fetch_feed(FEED, retries=3, backoff=1.5)

        self.assertEqual(result.status, "ok")
        self.assertEqual(result.attempts, 3)
        self.assertEqual(result.fetched, 4)

    def test_rate_limit_is_reported_and_retried(self):
        calls = {"count": 0}

        def fake_urlopen(request, timeout=10):
            calls["count"] += 1
            raise urllib.error.HTTPError(request.full_url, 429, "slow down", {}, None)

        with mock.patch.object(collector.urllib.request, "urlopen", fake_urlopen), \
                mock.patch.object(collector.time, "sleep", lambda _: None):
            result = collector.fetch_feed(FEED, retries=2, backoff=1.5)

        self.assertEqual(result.status, "rate_limited")
        self.assertEqual(result.attempts, 2)
        self.assertEqual(result.http_status, 429)


class TestCommittedLiveEvidence(unittest.TestCase):
    """The committed genuine-RSS snapshot must remain auditable."""

    def test_committed_live_csv_is_genuine_and_unique(self):
        path = os.path.join(ROOT, "data", "real_news", "live_rss_articles.csv")
        self.assertTrue(os.path.exists(path))
        with open(path, "r", encoding="utf-8", newline="") as handle:
            rows = list(csv.DictReader(handle))
        self.assertGreaterEqual(len(rows), 500)
        self.assertEqual(len({row["article_id"] for row in rows}), len(rows))
        self.assertTrue(all(row["source_type"] == "rss" for row in rows))
        self.assertTrue(all(row["collected_at"] for row in rows))
        self.assertTrue(all(row["url"].startswith("http") for row in rows))
        publishers = {row["publication"] for row in rows}
        self.assertTrue({"BBC News", "The New York Times", "NPR News"} <= publishers)

    def test_historical_corpora_are_content_identical(self):
        # Git checks out CRLF on Windows and LF on Linux, so the raw byte hash
        # is platform-dependent. The canonical LF hash is the committed blob;
        # the CRLF hash is the Windows working-tree equivalent. Both are pinned
        # here so a content change fails on either platform.
        expected = {
            "data/real_news/raw_news_articles_real.csv": {
                "raw": "0c89e155713ae0a265f5101922a9b0e798bc51d5ba3e18552ed9fa0934f9f6d1",
                "lf": "14c516c4e1de73d43af428b7bf6f6763c343b96ced1983bab57625ebe56da7cb",
            },
            "data/raw_news_articles.csv": {
                "raw": "5b404997986f98c493c4445ad7cbbd923d3234f433adbc76e67fd0ba841ca6b2",
                "lf": "6a7ca1206651f8feea363c89590d10835560d262ba8d6bbf66caea8badebe74a",
            },
        }
        for relative, digests in expected.items():
            path = os.path.join(ROOT, relative)
            with open(path, "rb") as handle:
                data = handle.read()
            raw = hashlib.sha256(data).hexdigest()
            normalized = hashlib.sha256(data.replace(b"\r\n", b"\n")).hexdigest()
            self.assertIn(
                raw,
                {digests["raw"], digests["lf"]},
                f"historical corpus changed: {relative}",
            )
            self.assertEqual(
                normalized,
                digests["lf"],
                f"historical corpus changed after line-ending normalization: {relative}",
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
