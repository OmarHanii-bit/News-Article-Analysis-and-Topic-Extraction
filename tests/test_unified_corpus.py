"""
Unit Tests: Unified Corpus Audit, Deduplication & 500k Cap
===========================================================
Component: Phase 1 Dataset Integrity Suite
Author: Omar Hani (Project Lead & Solutions Architect)
        Mazen Salem (QA, Benchmarking & Presentation Lead)

Covers src/build_unified_corpus.py: text/URL normalization, content hashing,
source profiling, schema normalization, conservative deduplication,
cross-source overlap detection, deterministic cap enforcement and the
manifest/report build.
"""

import json
import os
import sys
import tempfile
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import pandas as pd

from src.build_unified_corpus import (
    MAX_RECORDS,
    SOURCE_CONFIG,
    UNIFIED_COLUMNS,
    audit_source,
    build,
    canonical_url,
    clean_text,
    deduplicate_unified,
    detect_overlaps,
    discover_all_the_news,
    enforce_cap,
    normalize_for_hash,
    normalize_source,
    sha256_text,
)

FIXTURE_COLUMNS = [
    "article_id",
    "title",
    "author",
    "date",
    "publication",
    "category",
    "content",
    "url",
]

CONFIG = {
    "display_name": "Fixture source",
    "licence": "Test licence",
    "date_is_derived": False,
    "content_type": "fixture full text",
    "is_synthetic": False,
}

BODY_A = "Central bank holds interest rates steady after cooling inflation data"
BODY_B = "Semiconductor exports rise as cloud providers expand data centre capacity"


def write_fixture(directory, rows, filename="fixture.csv"):
    """Write a canonical-schema CSV fixture and return its path."""
    frame = pd.DataFrame(rows, columns=FIXTURE_COLUMNS)
    path = os.path.join(directory, filename)
    frame.to_csv(path, index=False)
    return path


def row(article_id, title, content, url, author="Test Author", publisher="Test Wire"):
    return {
        "article_id": article_id,
        "title": title,
        "author": author,
        "date": "2024-03-04",
        "publication": publisher,
        "category": "Business",
        "content": content,
        "url": url,
    }


class TestTextNormalization(unittest.TestCase):
    """Cleaning, hashing and URL canonicalization contracts."""

    def test_clean_text_strips_html_and_collapses_whitespace(self):
        self.assertEqual(
            clean_text("  <p>Rates &amp; bonds</p>\n\n  rise  "),
            "Rates & bonds rise",
        )

    def test_clean_text_handles_none_and_nan(self):
        self.assertEqual(clean_text(None), "")
        self.assertEqual(clean_text(float("nan")), "")

    def test_normalize_for_hash_ignores_case_urls_and_punctuation(self):
        left = normalize_for_hash("Rates RISE, says Fed — https://example.com/x")
        right = normalize_for_hash("rates rise says fed")
        self.assertEqual(left, right)

    def test_canonical_url_normalizes_scheme_query_and_fragment(self):
        self.assertEqual(
            canonical_url("HTTPS://www.Example.com/story/?utm_source=x#top"),
            "example.com/story",
        )

    def test_canonical_url_keeps_empty_values_empty(self):
        self.assertEqual(canonical_url(""), "")
        self.assertEqual(canonical_url(None), "")

    def test_sha256_text_is_deterministic_and_sensitive(self):
        self.assertEqual(sha256_text("same"), sha256_text("same"))
        self.assertNotEqual(sha256_text("same"), sha256_text("different"))


class TestSourceAuditAndNormalization(unittest.TestCase):
    """Source profiling and unified-schema mapping."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = write_fixture(
            self.tmp.name,
            [
                row("A1", "Rates hold", BODY_A, "https://example.com/a1"),
                row("A2", "Rates hold", BODY_A, "https://example.com/a2"),
                row("A3", "Chips rise", BODY_B, "https://example.com/a3", author=""),
                row("A4", "Broken date", BODY_B, "https://example.com/a4"),
            ],
        )
        # Force one invalid date directly in the CSV.
        frame = pd.read_csv(self.path)
        frame.loc[3, "date"] = "not-a-date"
        frame.to_csv(self.path, index=False)

    def test_audit_source_profiles_rows_missing_values_and_duplicates(self):
        audit = audit_source(self.path, "fixture", CONFIG)
        self.assertEqual(audit["rows"], 4)
        self.assertTrue(audit["schema_ok"])
        self.assertEqual(audit["missing_author_rows"], 1)
        self.assertEqual(audit["invalid_date_rows"], 1)
        self.assertEqual(audit["duplicate_title_content_rows"], 1)
        self.assertEqual(audit["unique_content_hash"], 2)
        self.assertEqual(audit["date_min"], "2024-03-04")

    def test_normalize_source_maps_unified_schema_and_provenance(self):
        unified = normalize_source(self.path, "fixture", CONFIG)
        self.assertEqual(list(unified.columns[: len(UNIFIED_COLUMNS)]), UNIFIED_COLUMNS)
        self.assertEqual(unified.loc[0, "collection_source"], "fixture")
        self.assertFalse(bool(unified.loc[0, "is_synthetic"]))
        self.assertEqual(unified.loc[0, "article_text"], BODY_A)
        provenance = json.loads(unified.loc[0, "provenance"])
        self.assertEqual(provenance["source_name"], "fixture")
        self.assertEqual(provenance["source_licence"], "Test licence")
        self.assertFalse(provenance["is_synthetic"])

    def test_normalize_source_imputes_missing_author_and_publisher(self):
        path = write_fixture(
            self.tmp.name,
            [row("B1", "Title", BODY_A, "https://example.com/b1", author="", publisher="")],
            filename="missing.csv",
        )
        unified = normalize_source(path, "fixture", CONFIG)
        self.assertEqual(unified.loc[0, "author"], "Unknown Author")
        self.assertEqual(unified.loc[0, "publisher"], "Unknown Publisher")

    def test_normalize_source_hashes_are_deterministic(self):
        first = normalize_source(self.path, "fixture", CONFIG)
        second = normalize_source(self.path, "fixture", CONFIG)
        self.assertEqual(first["content_hash"].tolist(), second["content_hash"].tolist())

    def test_normalize_source_keeps_publication_date_when_invalid(self):
        unified = normalize_source(self.path, "fixture", CONFIG)
        self.assertEqual(unified.loc[3, "publication_date"], "")
        self.assertEqual(unified.loc[0, "publication_date"], "2024-03-04")


class TestDeduplicationPolicy(unittest.TestCase):
    """Conservative deduplication must not collapse distinct articles."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def _dedup(self, rows, aggressive=False):
        path = write_fixture(self.tmp.name, rows)
        unified = normalize_source(path, "fixture", CONFIG)
        return deduplicate_unified(unified, aggressive_content=aggressive)

    def test_same_title_different_content_is_preserved(self):
        deduped, stats = self._dedup(
            [
                row("C1", "Rates hold", BODY_A, "https://example.com/c1"),
                row("C2", "Rates hold", BODY_B, "https://example.com/c2"),
            ]
        )
        self.assertEqual(len(deduped), 2)
        self.assertEqual(stats["dropped_duplicate_title_content"], 0)

    def test_identical_title_and_content_is_collapsed(self):
        deduped, stats = self._dedup(
            [
                row("D1", "Rates hold", BODY_A, "https://example.com/d1"),
                row("D2", "Rates hold", BODY_A, "https://example.com/d2"),
            ]
        )
        self.assertEqual(len(deduped), 1)
        self.assertEqual(stats["dropped_duplicate_title_content"], 1)

    def test_duplicate_canonical_url_is_collapsed(self):
        deduped, stats = self._dedup(
            [
                row("E1", "Rates hold", BODY_A, "https://example.com/story?utm=1"),
                row("E2", "Chips rise", BODY_B, "https://www.example.com/story/#top"),
            ]
        )
        self.assertEqual(len(deduped), 1)
        self.assertEqual(stats["dropped_duplicate_url"], 1)

    def test_empty_and_short_records_are_dropped(self):
        deduped, stats = self._dedup(
            [
                row("F1", "Valid", BODY_A, "https://example.com/f1"),
                row("F2", "", "", "https://example.com/f2"),
                row("F3", "Too short", "three words only", "https://example.com/f3"),
            ]
        )
        self.assertEqual(len(deduped), 1)
        self.assertEqual(stats["dropped_empty_rows"], 1)
        self.assertEqual(stats["dropped_short_rows"], 1)

    def test_content_only_dedup_is_opt_in(self):
        rows = [
            row("G1", "Rates hold", BODY_A, "https://example.com/g1"),
            row("G2", "Different headline", BODY_A, "https://example.com/g2"),
        ]
        conservative, first = self._dedup(rows)
        aggressive, second = self._dedup(rows, aggressive=True)
        self.assertEqual(len(conservative), 2)
        self.assertEqual(first["dropped_duplicate_content_hash"], 0)
        self.assertEqual(len(aggressive), 1)
        self.assertEqual(second["dropped_duplicate_content_hash"], 1)

    def test_dedup_is_deterministic_for_retained_rows(self):
        rows = [
            row("H1", "Rates hold", BODY_A, "https://example.com/h1"),
            row("H2", "Rates hold", BODY_A, "https://example.com/h2"),
            row("H3", "Chips rise", BODY_B, "https://example.com/h3"),
        ]
        first, _ = self._dedup(rows)
        second, _ = self._dedup(rows)
        self.assertEqual(first["article_id"].tolist(), second["article_id"].tolist())


class TestOverlapDetection(unittest.TestCase):
    """Cross-source overlap must be measured, not assumed."""

    def test_disjoint_sources_report_zero_overlap(self):
        with tempfile.TemporaryDirectory() as tmp:
            left_path = write_fixture(
                tmp, [row("I1", "Rates hold", BODY_A, "https://example.com/i1")], "left.csv"
            )
            right_path = write_fixture(
                tmp, [row("J1", "Chips rise", BODY_B, "https://example.com/j1")], "right.csv"
            )
            frames = {
                "left": normalize_source(left_path, "left", CONFIG),
                "right": normalize_source(right_path, "right", CONFIG),
            }
            overlap = detect_overlaps(frames)["left__right"]
            self.assertEqual(overlap["title_overlap"], 0)
            self.assertEqual(overlap["url_overlap"], 0)
            self.assertEqual(overlap["content_hash_overlap"], 0)

    def test_shared_title_and_url_are_detected(self):
        with tempfile.TemporaryDirectory() as tmp:
            left_path = write_fixture(
                tmp, [row("K1", "Rates hold", BODY_A, "https://example.com/k1")], "left.csv"
            )
            right_path = write_fixture(
                tmp, [row("K2", "Rates hold", BODY_B, "https://example.com/k1")], "right.csv"
            )
            frames = {
                "left": normalize_source(left_path, "left", CONFIG),
                "right": normalize_source(right_path, "right", CONFIG),
            }
            overlap = detect_overlaps(frames)["left__right"]
            self.assertEqual(overlap["title_overlap"], 1)
            self.assertEqual(overlap["url_overlap"], 1)
            self.assertEqual(overlap["content_hash_overlap"], 0)


class TestCapEnforcement(unittest.TestCase):
    """0 < N_final <= 500,000 must be enforced without silent truncation."""

    @staticmethod
    def _frame(rows=100, publishers=4):
        publishers_list = [f"Publisher {i}" for i in range(publishers)]
        return pd.DataFrame(
            {
                "article_id": [f"CAP_{i:04d}" for i in range(rows)],
                "collection_source": ["fixture"] * rows,
                "publisher": [publishers_list[i % publishers] for i in range(rows)],
                "is_synthetic": [False] * rows,
            }
        )

    def test_within_cap_corpus_is_unchanged(self):
        frame = self._frame(rows=20)
        kept, report = enforce_cap(frame, max_records=MAX_RECORDS)
        self.assertEqual(len(kept), 20)
        self.assertTrue(report["within_cap"])
        self.assertEqual(report["dropped_rows"], 0)
        self.assertEqual(report["cap_utilization_pct"], 0.004)

    def test_over_cap_selection_is_bounded_and_deterministic(self):
        frame = self._frame(rows=100)
        first, first_report = enforce_cap(frame, max_records=40)
        second, second_report = enforce_cap(frame, max_records=40)
        self.assertEqual(len(first), 40)
        self.assertEqual(first_report["dropped_rows"], 60)
        self.assertFalse(first_report["within_cap"])
        self.assertEqual(first["article_id"].tolist(), second["article_id"].tolist())
        self.assertEqual(first_report["kept_rows"], second_report["kept_rows"])

    def test_over_cap_selection_preserves_publisher_diversity(self):
        frame = self._frame(rows=100, publishers=4)
        kept, _ = enforce_cap(frame, max_records=40)
        self.assertEqual(sorted(kept["publisher"].unique()), [f"Publisher {i}" for i in range(4)])
        self.assertEqual(kept["publisher"].value_counts().nunique(), 1)
        self.assertTrue((kept["publisher"].value_counts() == 10).all())

    def test_empty_corpus_is_rejected(self):
        frame = self._frame(rows=0)
        with self.assertRaises(ValueError):
            enforce_cap(frame, max_records=MAX_RECORDS)

    def test_non_positive_cap_is_rejected(self):
        with self.assertRaises(ValueError):
            enforce_cap(self._frame(rows=5), max_records=0)


class TestDiscoveryAndBuild(unittest.TestCase):
    """All-the-News discovery and the end-to-end manifest build."""

    def test_discovery_reports_absence_without_downloading(self):
        with tempfile.TemporaryDirectory() as tmp:
            discovery = discover_all_the_news(tmp)
            self.assertFalse(discovery["available"])
            self.assertEqual(discovery["files"], [])
            self.assertIn("No Kaggle All the News", discovery["note"])

    def test_build_writes_manifest_reports_and_parquet(self):
        with tempfile.TemporaryDirectory() as tmp:
            source_path = write_fixture(
                tmp,
                [
                    row("L1", "Rates hold", BODY_A, "https://example.com/l1"),
                    row("L2", "Rates hold", BODY_A, "https://example.com/l2"),
                    row("L3", "Chips rise", BODY_B, "https://example.com/l3"),
                ],
                filename="source.csv",
            )
            config = dict(SOURCE_CONFIG["synthetic"])
            config["path"] = source_path
            config["date_is_derived"] = False
            config["is_synthetic"] = False
            output = os.path.join(tmp, "unified")
            with mock.patch.dict(
                "src.build_unified_corpus.SOURCE_CONFIG", {"fixture": config}, clear=True
            ):
                manifest = build(output_dir=output, max_records=MAX_RECORDS)

            for name in [
                "corpus.parquet",
                "corpus_manifest.json",
                "dataset_audit.json",
                "DATA_QUALITY_REPORT.md",
            ]:
                self.assertTrue(os.path.exists(os.path.join(output, name)), name)

            self.assertEqual(manifest["unified"]["rows"], 2)
            self.assertEqual(manifest["deduplication"]["dropped_duplicate_title_content"], 1)
            self.assertTrue(manifest["cap"]["within_cap"])
            self.assertEqual(manifest["cap"]["max_records"], MAX_RECORDS)
            self.assertFalse(manifest["all_the_news_discovery"]["available"])
            self.assertEqual(
                manifest["files"]["parquet"].replace("\\", "/"),
                os.path.join(output, "corpus.parquet").replace("\\", "/"),
            )

            report = open(
                os.path.join(output, "DATA_QUALITY_REPORT.md"), encoding="utf-8"
            ).read()
            self.assertIn("500,000", report)
            self.assertIn("All the News", report)


if __name__ == "__main__":
    unittest.main(verbosity=2)
