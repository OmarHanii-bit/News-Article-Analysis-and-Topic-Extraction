"""
Unit Tests: Phase 2 Leakage-Safe Evaluation
===========================================
Component: Phase 2 Evaluation Harness

Covers src/phase2_leakage_eval.py: leak-group construction across content,
title and URL channels, deterministic group-disjoint splitting, absent-class
detection, leakage assertions, metric computation and the committed evidence
artifacts.
"""

import json
import os
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import numpy as np
import pandas as pd

from src.phase2_leakage_eval import (
    build_leak_groups,
    compute_classification_metrics,
    filter_supported_labels,
    leakage_report,
    load_corpus,
    stratified_split,
)


def make_frame(rows):
    """Build a minimal split fixture with the columns the harness reads."""
    return pd.DataFrame(rows)


def row(article_id, category, title, content_hash="", url="", text="body"):
    return {
        "article_id": article_id,
        "category": category,
        "title": title,
        "content_hash": content_hash,
        "article_url": url,
        "article_text": text,
        "publisher": "Fixture Wire",
        "publication_date": "2025-01-01",
        "collection_source": "fixture",
        "is_synthetic": False,
    }


class LeakGroupTests(unittest.TestCase):
    def test_content_hash_unions_rows(self):
        frame = make_frame([
            row("a1", "A", "First headline", content_hash="hash-1"),
            row("a2", "A", "Different headline", content_hash="hash-1"),
            row("b1", "B", "Other headline", content_hash="hash-2"),
        ])
        groups = build_leak_groups(frame)
        self.assertEqual(groups.iloc[0], groups.iloc[1])
        self.assertNotEqual(groups.iloc[0], groups.iloc[2])
        self.assertEqual(groups.nunique(), 2)

    def test_normalized_title_unions_rows(self):
        frame = make_frame([
            row("a1", "A", "Markets Rally On Rate News!"),
            row("a2", "A", "markets rally on rate news"),
            row("b1", "B", "Completely separate story"),
        ])
        groups = build_leak_groups(frame)
        self.assertEqual(groups.iloc[0], groups.iloc[1])
        self.assertNotEqual(groups.iloc[0], groups.iloc[2])

    def test_canonical_url_unions_rows(self):
        frame = make_frame([
            row("a1", "A", "First", url="https://example.com/story?id=1&utm_source=x"),
            row("a2", "A", "Second", url="http://example.com/story?id=1"),
            row("b1", "B", "Third", url="https://example.com/other"),
        ])
        groups = build_leak_groups(frame)
        self.assertEqual(groups.iloc[0], groups.iloc[1])
        self.assertNotEqual(groups.iloc[0], groups.iloc[2])

    def test_transitive_union_across_channels(self):
        frame = make_frame([
            row("a1", "A", "Shared headline", content_hash="hash-1"),
            row("a2", "A", "Shared headline", content_hash="hash-2"),
            row("a3", "A", "Third", content_hash="hash-2"),
        ])
        groups = build_leak_groups(frame)
        self.assertEqual(groups.nunique(), 1)

    def test_empty_values_do_not_union(self):
        frame = make_frame([
            row("a1", "A", "", content_hash="", url=""),
            row("a2", "A", "", content_hash="", url=""),
        ])
        groups = build_leak_groups(frame)
        self.assertEqual(groups.nunique(), 2)


class SplitTests(unittest.TestCase):
    def fixture(self):
        rows = []
        for index in range(30):
            category = "A" if index < 15 else "B"
            rows.append(
                row(
                    f"id-{index}",
                    category,
                    f"Unique story {index}",
                    content_hash=f"hash-{index}",
                    url=f"https://example.com/{index}",
                )
            )
        return make_frame(rows)

    def test_split_is_deterministic(self):
        frame = self.fixture()
        train_one, test_one, info_one = stratified_split(frame, seed=42)
        train_two, test_two, info_two = stratified_split(frame, seed=42)
        self.assertEqual(list(train_one["article_id"]), list(train_two["article_id"]))
        self.assertEqual(list(test_one["article_id"]), list(test_two["article_id"]))
        self.assertEqual(info_one["groups_crossing_split"], 0)
        self.assertEqual(info_two["groups_crossing_split"], 0)

    def test_split_keeps_groups_whole(self):
        frame = self.fixture()
        # Rows 0 and 1 share a title, so they must land on the same side.
        frame.loc[1, "title"] = frame.loc[0, "title"]
        train, test, info = stratified_split(frame, seed=7)
        train_ids = set(train["article_id"])
        test_ids = set(test["article_id"])
        self.assertEqual(info["groups_crossing_split"], 0)
        self.assertTrue(
            {"id-0", "id-1"} <= train_ids or {"id-0", "id-1"} <= test_ids
        )

    def test_split_reports_class_counts(self):
        train, test, info = stratified_split(self.fixture(), seed=42)
        self.assertEqual(
            sum(info["train_class_counts"].values()), len(train)
        )
        self.assertEqual(sum(info["test_class_counts"].values()), len(test))
        self.assertEqual(info["classes_absent_from_test"], [])
        self.assertEqual(info["classes_absent_from_train"], [])

    def test_collapsed_class_is_reported_absent(self):
        rows = [row(f"a{i}", "A", "One repeated template headline") for i in range(10)]
        rows += [
            row(f"b{i}", "B", f"Distinct B story {i}", content_hash=f"b-{i}")
            for i in range(10)
        ]
        train, test, info = stratified_split(make_frame(rows), seed=42)
        absent = set(info["classes_absent_from_test"]) | set(info["classes_absent_from_train"])
        self.assertIn("A", absent)


class LeakageReportTests(unittest.TestCase):
    def frames(self):
        train = make_frame([row("t1", "A", "Train headline", "hash-t", "https://e.com/t")])
        test = make_frame([row("e1", "A", "Test headline", "hash-e", "https://e.com/e")])
        return train, test

    def test_clean_split_reports_zero_overlap(self):
        train, test = self.frames()
        report = leakage_report(train, test)
        for key in (
            "article_id_overlap",
            "content_hash_overlap",
            "normalized_title_overlap",
            "canonical_url_overlap",
        ):
            self.assertEqual(report[key], 0)
        self.assertEqual(report["train_rows"], 1)
        self.assertEqual(report["test_rows"], 1)

    def test_content_hash_leak_raises(self):
        train, test = self.frames()
        test.loc[0, "content_hash"] = "hash-t"
        with self.assertRaises(RuntimeError):
            leakage_report(train, test)

    def test_title_leak_raises(self):
        train, test = self.frames()
        test.loc[0, "title"] = "TRAIN HEADLINE"
        with self.assertRaises(RuntimeError):
            leakage_report(train, test)

    def test_url_leak_raises(self):
        train, test = self.frames()
        test.loc[0, "article_url"] = "https://e.com/t?utm_campaign=test"
        with self.assertRaises(RuntimeError):
            leakage_report(train, test)

    def test_article_id_leak_raises(self):
        train, test = self.frames()
        test.loc[0, "article_id"] = "t1"
        with self.assertRaises(RuntimeError):
            leakage_report(train, test)


class MetricTests(unittest.TestCase):
    def test_perfect_predictions(self):
        labels = ["A", "B"]
        metrics, per_class, confusion = compute_classification_metrics(
            labels, [(0, 0), (1, 1)]
        )
        self.assertEqual(metrics["accuracy"], 1.0)
        self.assertEqual(metrics["f1_macro"], 1.0)
        self.assertEqual(metrics["f1_weighted"], 1.0)
        self.assertEqual(confusion.tolist(), [[1, 0], [0, 1]])
        self.assertEqual(per_class["A"]["support"], 1)

    def test_known_confusion_matrix(self):
        labels = ["A", "B"]
        metrics, per_class, confusion = compute_classification_metrics(
            labels, [(0, 0), (0, 1), (1, 1), (1, 1)]
        )
        self.assertEqual(confusion.tolist(), [[1, 0], [1, 2]])
        self.assertEqual(metrics["accuracy"], 0.75)
        self.assertAlmostEqual(per_class["A"]["precision"], 0.5)
        self.assertAlmostEqual(per_class["A"]["recall"], 1.0)
        self.assertAlmostEqual(per_class["A"]["f1"], 0.6667, places=4)
        self.assertAlmostEqual(per_class["B"]["precision"], 1.0)
        self.assertAlmostEqual(per_class["B"]["recall"], 0.6667, places=4)
        self.assertAlmostEqual(metrics["precision_macro"], 0.75)
        self.assertAlmostEqual(metrics["recall_macro"], 0.8334, places=4)
        self.assertAlmostEqual(metrics["f1_macro"], 0.7334, places=3)

    def test_empty_pairs_return_zeros(self):
        metrics, per_class, confusion = compute_classification_metrics(["A"], [])
        self.assertEqual(metrics["accuracy"], 0.0)
        self.assertEqual(metrics["f1_weighted"], 0.0)
        self.assertEqual(per_class["A"]["support"], 0)
        self.assertEqual(confusion.tolist(), [[0]])


class CorpusLoaderTests(unittest.TestCase):
    def test_supported_labels_drop_rare_classes(self):
        frame = make_frame(
            [row(f"a{i}", "A", f"A {i}", f"ha-{i}") for i in range(5)]
            + [row("b0", "B", "B 0", "hb-0")]
        )
        filtered = filter_supported_labels(frame, min_support=3)
        self.assertEqual(sorted(filtered["category"].unique()), ["A"])

    def test_missing_columns_raise(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "corpus.parquet")
            pd.DataFrame({"article_id": ["a"]}).to_parquet(path, index=False)
            with self.assertRaises(ValueError) as context:
                load_corpus(path)
            self.assertIn("missing columns", str(context.exception))


class CommittedEvidenceTests(unittest.TestCase):
    """Pin the committed Phase 2 artifacts to the verified Reuters result."""

    @classmethod
    def setUpClass(cls):
        cls.eval_path = os.path.join(ROOT, "data", "phase2_evaluation.json")
        cls.manifest_path = os.path.join(ROOT, "data", "phase2_split_manifest.json")
        with open(cls.eval_path, encoding="utf-8") as handle:
            cls.document = json.load(handle)
        with open(cls.manifest_path, encoding="utf-8") as handle:
            cls.manifest = json.load(handle)

    def test_reuters_is_evaluated(self):
        reuters = self.document["corpora"]["reuters"]
        self.assertEqual(reuters["evaluation_status"], "evaluated")
        self.assertEqual(reuters["num_classes"], 17)
        self.assertEqual(reuters["leakage_assertion_passed"], True)
        for value in (
            reuters["leakage"]["article_id_overlap"],
            reuters["leakage"]["content_hash_overlap"],
            reuters["leakage"]["normalized_title_overlap"],
            reuters["leakage"]["canonical_url_overlap"],
        ):
            self.assertEqual(value, 0)

    def test_synthetic_is_not_evaluable(self):
        synthetic = self.document["corpora"]["synthetic"]
        self.assertEqual(synthetic["evaluation_status"], "not_evaluable")
        self.assertIsNone(synthetic["metrics"])
        self.assertTrue(
            synthetic["split"]["classes_absent_from_test"]
            or synthetic["split"]["classes_absent_from_train"]
        )

    def test_metrics_are_bounded_and_consistent(self):
        reuters = self.document["corpora"]["reuters"]
        metrics = reuters["metrics"]
        for key, value in metrics.items():
            self.assertGreaterEqual(value, 0.0, key)
            self.assertLessEqual(value, 1.0, key)
        self.assertEqual(metrics["accuracy"], metrics["recall_weighted"])
        self.assertAlmostEqual(
            reuters["split"]["train_rows"] + reuters["split"]["test_rows"],
            reuters["total_rows"],
        )
        matrix = np.array(reuters["confusion_matrix"]["matrix"])
        self.assertEqual(matrix.shape, (17, 17))
        self.assertEqual(int(matrix.sum()), reuters["split"]["test_rows"])
        self.assertEqual(
            sum(item["support"] for item in reuters["per_class"].values()),
            reuters["split"]["test_rows"],
        )

    def test_split_manifest_matches_evaluation(self):
        for corpus in ("reuters", "synthetic"):
            self.assertEqual(
                self.manifest["corpora"][corpus]["train_rows"],
                self.document["corpora"][corpus]["split"]["train_rows"],
            )
            self.assertEqual(
                self.manifest["corpora"][corpus]["test_rows"],
                self.document["corpora"][corpus]["split"]["test_rows"],
            )
            self.assertEqual(
                self.manifest["corpora"][corpus]["groups_crossing_split"], 0
            )

    def test_headline_metrics_match_verified_run(self):
        metrics = self.document["corpora"]["reuters"]["metrics"]
        self.assertAlmostEqual(metrics["accuracy"], 0.9269, places=4)
        self.assertAlmostEqual(metrics["f1_macro"], 0.8356, places=4)
        self.assertAlmostEqual(metrics["f1_weighted"], 0.9262, places=4)

    def test_model_evidence_payload_and_exact_shap_additivity(self):
        reuters = self.document["corpora"]["reuters"]
        evidence = reuters.get("model_evidence")
        self.assertIsInstance(evidence, dict)

        val_rows = evidence.get("validation_comparison", [])
        self.assertGreaterEqual(len(val_rows), 5)
        self.assertTrue(any(row.get("is_primary") for row in val_rows))
        compared_models = {row["model"] for row in val_rows}
        self.assertTrue(any("LogisticRegression" in name for name in compared_models))
        self.assertTrue(any("Naive Bayes" in name for name in compared_models))
        for row in val_rows:
            self.assertGreaterEqual(row["test_accuracy"], 0.0)
            self.assertLessEqual(row["test_accuracy"], 1.0)
            self.assertGreaterEqual(row["test_roc_auc_ovr"], 0.5)

        final = evidence["final_test_performance"]
        self.assertEqual(final["correct_count"] + final["misclassified_count"], final["test_rows"])
        self.assertEqual(final["test_rows"], reuters["split"]["test_rows"])
        for key in (
            "accuracy",
            "precision_macro",
            "recall_macro",
            "f1_macro",
            "precision_weighted",
            "recall_weighted",
            "f1_weighted",
        ):
            self.assertIn(key, final)
            self.assertGreaterEqual(final[key], 0.0, key)
            self.assertLessEqual(final[key], 1.0, key)

        exp = evidence["explainability_evidence"]
        self.assertLess(exp["max_shap_additivity_error"], 1e-6)
        self.assertGreaterEqual(len(exp["global_shap"]), 15)
        self.assertEqual(len(exp["length_signal"]), 4)
        self.assertGreaterEqual(len(exp["local_shap"]), 5)
        for sample in exp["local_shap"]:
            self.assertLess(sample["shap_sum_error"], 1e-6)
            self.assertTrue(sample["top_positive"])

        tuning = evidence["tuning_and_reliability"]
        self.assertEqual(tuning["selected_hyperparameters"]["best_reg_param"], reuters["cross_validation"]["best_reg_param"])
        self.assertGreaterEqual(len(tuning["time_shift_check"]["frozen_model_slices"]), 4)
        self.assertIsNotNone(tuning["time_shift_check"]["topic_drift_jsd"]["max_jsd_vs_baseline"])


if __name__ == "__main__":
    unittest.main()
