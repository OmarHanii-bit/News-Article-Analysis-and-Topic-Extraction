"""Unit tests for the five-layer All the News integration contract."""

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from src.atn_integration import (
    AUDIT_COLUMNS,
    OUTPUT_COLUMNS,
    PROCESSED_COLUMNS,
    DedupIndex,
    canonical_url,
    clean_text,
    normalize_atn_batch,
    normalize_for_hash,
    normalize_section,
    parse_dates,
    word_count_series,
)


class TextHelpersTests(unittest.TestCase):
    def test_clean_text_strips_markup_entities_and_whitespace(self):
        raw = "<p>Hello&nbsp;&amp;   world</p>\n\nSecond&nbsp;line"
        self.assertEqual(clean_text(raw), "Hello & world Second line")

    def test_clean_text_handles_missing_values(self):
        self.assertEqual(clean_text(None), "")
        self.assertEqual(clean_text(float("nan")), "")
        self.assertEqual(clean_text("   "), "")

    def test_normalize_for_hash_removes_urls_and_punctuation(self):
        value = "Breaking: https://example.test/a?b=1  DON'T stop!"
        self.assertEqual(normalize_for_hash(value), "breaking don t stop")

    def test_canonical_url_drops_scheme_query_and_trailing_slash(self):
        self.assertEqual(
            canonical_url("HTTPS://WWW.Example.com/Story/?utm=1#top"),
            "example.com/story",
        )
        self.assertEqual(canonical_url(""), "")

    def test_section_mapping_is_deterministic_and_preserves_raw(self):
        self.assertEqual(normalize_section("World News"), ("World", "World News"))
        self.assertEqual(normalize_section("Tech by VICE"), ("Technology", "Tech by VICE"))
        self.assertEqual(normalize_section(None), ("Unknown", ""))
        self.assertEqual(normalize_section("Local circular"), ("Other", "Local circular"))

    def test_word_count_counts_whitespace_tokens(self):
        values = word_count_series(pd.Series(["one two three", "", "spaced out"]))
        self.assertEqual(values.tolist(), [3, 0, 2])


class DateParsingTests(unittest.TestCase):
    def test_explicit_date_is_parsed_and_not_flagged_derived(self):
        frame = pd.DataFrame({"date": ["2018-03-01 12:30:00"], "year": [2018], "month": [3], "day": [1]})
        iso, derived, parsed = parse_dates(frame)
        self.assertEqual(iso.tolist(), ["2018-03-01"])
        self.assertEqual(derived.tolist(), [False])
        self.assertEqual(parsed.dt.year.tolist(), [2018])

    def test_year_month_day_fallback_is_flagged(self):
        frame = pd.DataFrame({"date": ["not-a-date"], "year": [2019], "month": [7], "day": [4]})
        iso, derived, parsed = parse_dates(frame)
        self.assertEqual(iso.tolist(), ["2019-07-04"])
        self.assertEqual(derived.tolist(), [True])


class NormalizationTests(unittest.TestCase):
    def _frame(self):
        return pd.DataFrame(
            {
                "idx": [10, 11],
                "article_idx": [1, 2],
                "date": ["2018-01-02 00:00:00", "bad-date"],
                "year": [2018, 2019],
                "month": [1, 2],
                "day": [2, 3],
                "author": ["Jane Doe", None],
                "title": ["<b>Budget</b> passes", "Second title"],
                "article": ["<p>Body one</p>\n\nwith two paragraphs", "Body two"],
                "url": ["https://example.test/a", ""],
                "section": ["Business News", None],
                "publication": ["Example Wire", "Other Wire"],
            }
        )

    def test_normalization_produces_unified_schema_and_provenance(self):
        result = normalize_atn_batch(
            self._frame(),
            source_file="data/raw/all_the_news_hf/data/train-00000.parquet",
            file_index=3,
            start_row=100,
            retrieved_at="2026-12-10T00:00:00+00:00",
        )
        self.assertEqual(list(result.columns), OUTPUT_COLUMNS)
        self.assertEqual(len(result), 2)
        self.assertEqual(result["article_id"].tolist(), ["ATN-03-0000100", "ATN-03-0000101"])
        self.assertEqual(result["collection_source"].unique().tolist(), ["all_the_news"])
        self.assertFalse(result["is_synthetic"].any())
        self.assertEqual(result["section"].tolist(), ["Business", "Unknown"])
        self.assertEqual(result["publication_date"].tolist(), ["2018-01-02", "2019-02-03"])
        self.assertEqual(result["date_is_derived"].tolist(), [False, True])
        self.assertEqual(result["word_count"].tolist(), [5, 2])
        self.assertEqual(result["author"].tolist(), ["Jane Doe", "Unknown Author"])
        provenance = json.loads(result["provenance"].iat[0])
        self.assertEqual(provenance["original_idx"], "10")
        self.assertEqual(provenance["source_row"], 100)
        self.assertEqual(provenance["original_section"], "Business News")
        self.assertTrue(result["content_hash"].iat[0])
        self.assertTrue(result["title_content_hash"].iat[0])
        self.assertTrue(result["url_hash"].iat[0])


class LeanLayerSchemaTests(unittest.TestCase):
    def test_interim_and_processed_layers_exclude_article_text(self):
        forbidden = {"article_text", "title", "article_url", "author", "provenance"}
        self.assertTrue(forbidden.isdisjoint(AUDIT_COLUMNS))
        self.assertTrue(forbidden.isdisjoint(PROCESSED_COLUMNS))
        self.assertIn("content_hash", AUDIT_COLUMNS)
        self.assertIn("is_duplicate", AUDIT_COLUMNS)
        self.assertIn("title_content_hash", PROCESSED_COLUMNS)
        self.assertIn("dedup_key", PROCESSED_COLUMNS)

    def test_processed_index_is_a_projection_of_the_unified_schema(self):
        self.assertTrue(set(PROCESSED_COLUMNS).issubset(set(OUTPUT_COLUMNS)))
        # The audit layer adds three dedup decisions that are computed by the
        # Spark pass; every source column must still exist in the unified
        # schema, and only those derived flags may be absent.
        derived_flags = {"is_duplicate", "duplicate_reason", "content_duplicate"}
        self.assertTrue(
            (set(AUDIT_COLUMNS) - derived_flags).issubset(set(OUTPUT_COLUMNS))
        )
        self.assertEqual(set(AUDIT_COLUMNS) - set(OUTPUT_COLUMNS), derived_flags)


class DedupIndexTests(unittest.TestCase):
    def test_mark_hashes_detects_url_title_and_exact_content_duplicates(self):
        with tempfile.TemporaryDirectory() as directory:
            index = DedupIndex(Path(directory) / "dedup.sqlite")
            try:
                first = index.mark_hashes(["a1"], ["u1"], ["t1"], ["c1"])
                second = index.mark_hashes(
                    ["a2", "a3", "a4"],
                    ["u1", "u2", "u3"],
                    ["t2", "t1", "t3"],
                    ["c2", "c3", "c1"],
                )
            finally:
                index.close()
        self.assertFalse(first[0]["is_duplicate"])
        self.assertTrue(second[0]["is_duplicate"])
        self.assertIn("duplicate_url", second[0]["duplicate_reason"])
        self.assertTrue(second[1]["is_duplicate"])
        self.assertIn("duplicate_title_content", second[1]["duplicate_reason"])
        self.assertFalse(second[2]["is_duplicate"])
        self.assertTrue(second[2]["content_duplicate"])


if __name__ == "__main__":
    unittest.main()
