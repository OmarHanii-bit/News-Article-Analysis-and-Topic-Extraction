"""
Unit Tests: Growth, Momentum and Provenance Analytics
======================================================
Component: Phase 3 Dataset & Growth analytics

Covers src/growth_analytics.py: monthly aggregation, month-over-month growth,
trailing Z-scores, publication-versus-ingestion lag, source activity and the
verified-corpus KPI projection.
"""

import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import pandas as pd

from src.growth_analytics import (
    MIN_BASELINE_MONTHS,
    dataset_kpis,
    growth_table,
    latest_momentum,
    monthly_counts,
    publication_ingestion_lag,
    source_activity,
)


def dated_frame(rows):
    return pd.DataFrame(rows)


class MonthlyCountTests(unittest.TestCase):
    def test_counts_are_grouped_and_sorted(self):
        frame = dated_frame([
            {"date": "2026-03-01"}, {"date": "2026-01-15"},
            {"date": "2026-01-20"}, {"date": "2026-03-31"},
            {"date": "2026-03-05"},
        ])
        counts = monthly_counts(frame)
        self.assertEqual(list(counts.index), ["2026-01", "2026-03"])
        self.assertEqual(list(counts.values), [2, 3])
        self.assertEqual(counts.name, "articles")

    def test_invalid_and_missing_dates_are_dropped(self):
        frame = dated_frame([
            {"date": "2026-01-01"}, {"date": "not-a-date"}, {"date": None}
        ])
        counts = monthly_counts(frame)
        self.assertEqual(counts.tolist(), [1])

    def test_empty_input_returns_empty_series(self):
        self.assertTrue(monthly_counts(None).empty)
        self.assertTrue(monthly_counts(pd.DataFrame()).empty)
        self.assertTrue(monthly_counts(pd.DataFrame({"other": [1]})).empty)


class GrowthTableTests(unittest.TestCase):
    def series(self):
        return pd.Series(
            [100, 110, 121, 133.1],
            index=["2026-01", "2026-02", "2026-03", "2026-04"],
            name="articles",
        )

    def test_month_over_month_percentages(self):
        table = growth_table(self.series())
        self.assertTrue(pd.isna(table.loc[0, "mom_growth_pct"]))
        self.assertAlmostEqual(table.loc[1, "mom_growth_pct"], 10.0)
        self.assertAlmostEqual(table.loc[3, "mom_growth_pct"], 10.0)

    def test_zscore_uses_only_prior_months(self):
        table = growth_table(self.series())
        for position in range(MIN_BASELINE_MONTHS):
            self.assertTrue(pd.isna(table.loc[position, "zscore"]))
        self.assertAlmostEqual(table.loc[3, "zscore"], 2.6549, places=3)

    def test_baseline_window_caps_history(self):
        series = pd.Series(
            [1, 2, 100, 3, 4],
            index=["2026-01", "2026-02", "2026-03", "2026-04", "2026-05"],
        )
        capped = growth_table(series, baseline_window=2)
        expanded = growth_table(series)
        self.assertNotAlmostEqual(capped.loc[4, "zscore"], expanded.loc[4, "zscore"])

    def test_zero_variance_baseline_returns_zero(self):
        series = pd.Series([5, 5, 5, 5], index=["a", "b", "c", "d"])
        table = growth_table(series)
        self.assertEqual(table.loc[3, "zscore"], 0.0)

    def test_empty_series_returns_empty_table(self):
        table = growth_table(pd.Series(dtype="int64"))
        self.assertTrue(table.empty)
        self.assertIn("zscore", table.columns)


class MomentumTests(unittest.TestCase):
    def test_latest_momentum_summary(self):
        series = pd.Series(
            [100, 110, 121, 133],
            index=["2026-01", "2026-02", "2026-03", "2026-04"],
        )
        summary = latest_momentum(series)
        self.assertEqual(summary["months"], 4)
        self.assertEqual(summary["latest_month"], "2026-04")
        self.assertEqual(summary["latest_articles"], 133)
        self.assertAlmostEqual(summary["mom_growth_pct"], 9.92)
        self.assertEqual(summary["peak_month"], "2026-04")
        self.assertEqual(summary["peak_articles"], 133)

    def test_empty_momentum_is_null_safe(self):
        summary = latest_momentum(pd.Series(dtype="int64"))
        self.assertEqual(summary["months"], 0)
        self.assertIsNone(summary["mom_growth_pct"])
        self.assertIsNone(summary["zscore"])


class LagTests(unittest.TestCase):
    def test_publication_ingestion_gap(self):
        frame = dated_frame([
            {"date": "2026-12-01", "collected_at": "2026-12-01T10:00:00Z"},
            {"date": "2026-12-03", "collected_at": "2026-12-05T09:00:00Z"},
            {"date": "2026-12-05", "collected_at": "2026-12-04T09:00:00Z"},
        ])
        summary = publication_ingestion_lag(frame)
        self.assertEqual(summary["rows"], 3)
        self.assertEqual(summary["valid_rows"], 3)
        self.assertEqual(summary["median_lag_days"], 0.0)
        self.assertAlmostEqual(summary["p90_lag_days"], 1.6)
        self.assertAlmostEqual(summary["same_day_pct"], 33.33)
        self.assertEqual(summary["negative_lag_rows"], 1)
        self.assertEqual(summary["max_lag_days"], 2)

    def test_lag_requires_both_columns(self):
        summary = publication_ingestion_lag(pd.DataFrame({"date": ["2026-01-01"]}))
        self.assertEqual(summary["valid_rows"], 0)
        self.assertIsNone(summary["median_lag_days"])

    def test_lag_with_empty_frame(self):
        summary = publication_ingestion_lag(pd.DataFrame())
        self.assertEqual(summary["rows"], 0)


class SourceActivityTests(unittest.TestCase):
    def frame(self):
        return dated_frame([
            {"collection_source": "reuters", "publisher": "Reuters", "date": "2026-01-01"},
            {"collection_source": "reuters", "publisher": "Reuters", "date": "2026-02-01"},
            {"collection_source": "reuters", "publisher": "AP", "date": "2026-03-01"},
            {"collection_source": "live_rss", "publisher": "BBC News", "date": "2026-03-05"},
        ])

    def test_source_shares_and_reach(self):
        table = source_activity(self.frame())
        self.assertEqual(list(table["source"]), ["reuters", "live_rss"])
        reuters = table.iloc[0]
        self.assertEqual(reuters["articles"], 3)
        self.assertAlmostEqual(reuters["share_pct"], 75.0)
        self.assertEqual(reuters["publishers"], 2)
        self.assertEqual(reuters["active_months"], 3)
        self.assertAlmostEqual(reuters["mom_growth_pct"], 0.0)

    def test_empty_source_activity_is_null_safe(self):
        table = source_activity(pd.DataFrame())
        self.assertTrue(table.empty)
        self.assertIn("share_pct", table.columns)


class DatasetKpiTests(unittest.TestCase):
    def test_manifest_projection(self):
        manifest = {
            "unified": {
                "rows": 17058, "genuine_rows": 11111, "synthetic_rows": 5947,
                "publisher_count": 10, "category_count": 86, "mean_words": 109.29,
                "date_min": "2024-01-01", "date_max": "2026-12-05",
            },
            "cap": {
                "max_records": 500000, "cap_utilization_pct": 3.4116,
                "genuine_cap_utilization_pct": 2.2222, "within_cap": True,
            },
            "deduplication": {"rows_in": 17233, "total_dropped": 175},
            "performance": {"wall_seconds": 23.1, "rows_per_second": 738.4},
        }
        kpis = dataset_kpis(manifest)
        self.assertEqual(kpis["rows"], 17058)
        self.assertEqual(kpis["genuine_rows"], 11111)
        self.assertEqual(kpis["duplicates_removed"], 175)
        self.assertEqual(kpis["rows_in"], 17233)
        self.assertAlmostEqual(kpis["cap_utilization_pct"], 3.4116)
        self.assertTrue(kpis["within_cap"])
        self.assertAlmostEqual(kpis["rows_per_second"], 738.4)

    def test_empty_manifest_is_null_safe(self):
        kpis = dataset_kpis({})
        self.assertEqual(kpis["rows"], 0)
        self.assertFalse(kpis["within_cap"])


if __name__ == "__main__":
    unittest.main()
