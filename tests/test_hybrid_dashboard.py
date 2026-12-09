"""
Verification Tests: Hybrid Historical / Live / Combined Dashboard
=================================================================
Component: 10-section Streamlit workspace (18 preserved views), mode-aware
           merges, live status, auto-refresh controls and empty/error states.

The tests use Streamlit's headless AppTest. They never mutate committed data;
the empty-state test points the dashboard at a temporary directory through the
documented environment overrides.
"""

import os
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

try:
    from streamlit.testing.v1 import AppTest
except ImportError:  # pragma: no cover - optional test dependency
    AppTest = None

DASHBOARD = os.path.join(ROOT, "src", "dashboard.py")
MAIN_SECTIONS = [
    "Overview", "News Explorer", "Topic Intelligence", "Sentiment Analysis",
    "News Trends", "Source Intelligence", "Dataset & Growth",
    "Model Performance", "Data Quality", "Live Monitoring",
]


def _metric(app, label):
    for metric in app.metric:
        if metric.label == label:
            return metric.value
    raise AssertionError(f"metric not found: {label}; "
                         f"available={[m.label for m in app.metric]}")


class HybridDashboardTestCase(unittest.TestCase):
    def setUp(self):
        if AppTest is None:
            self.skipTest("streamlit.testing is unavailable")
        self._cwd = os.getcwd()
        os.chdir(ROOT)
        self._env = {}
        for key in ("NEWS_LIVE_PARQUET", "NEWS_LIVE_STATUS",
                    "NEWS_LIVE_COLLECTION_STATUS", "NEWS_LIVE_ALERTS",
                    "NEWS_LIVE_PROVENANCE"):
            self._env[key] = os.environ.pop(key, None)

    def tearDown(self):
        os.chdir(self._cwd)
        for key, value in self._env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value

    def _app(self):
        app = AppTest.from_file(DASHBOARD, default_timeout=300)
        app.run()
        return app

    def _select_mode(self, app, mode):
        next(w for w in app.sidebar.selectbox if w.label == "Data Mode").set_value(mode).run()
        return app

    def _select_section(self, app, section, view=None):
        app.sidebar.radio[0].set_value(section).run()
        if view is not None:
            sub = next(
                (widget for widget in app.sidebar.radio
                 if widget.label == "Section View"),
                None,
            )
            if sub is not None:
                sub.set_value(view).run()
        return app


class TestSixSections(HybridDashboardTestCase):
    def test_all_ten_main_sections_render_in_each_data_mode(self):
        app = self._app()
        self.assertEqual(list(app.sidebar.radio[0].options), MAIN_SECTIONS)
        for mode in ("Historical", "Live", "Combined"):
            self._select_mode(app, mode)
            self.assertEqual(len(app.exception), 0,
                             msg=f"{mode} mode: {[str(e.value) for e in app.exception]}")
            for section in MAIN_SECTIONS:
                self._select_section(app, section)
                self.assertEqual(
                    len(app.exception), 0,
                    msg=f"{mode}/{section}: {[str(e.value) for e in app.exception]}",
                )
                self.assertGreaterEqual(len(app.title), 1,
                                        msg=f"{mode}/{section} rendered no title")
            # Hero chips carry intentional <b> markup; it must render as HTML,
            # not as escaped literal tags.
            self.assertFalse(
                any("&lt;b&gt;" in markdown.value for markdown in app.markdown),
                msg=f"{mode} mode rendered escaped hero markup",
            )

    def test_model_performance_reports_the_authoritative_metrics(self):
        app = self._app()
        self._select_section(app, "Model Performance")
        self.assertEqual(len(app.exception), 0,
                         msg=[str(e.value) for e in app.exception])
        self.assertEqual(_metric(app, "Reuters macro-F1"), "0.8411")
        self.assertEqual(_metric(app, "Reuters accuracy"), "0.9257")
        markdowns = "\n".join(m.value for m in app.markdown)
        self.assertIn("VALIDATION COMPARISON", markdowns)
        self.assertIn("FINAL TEST PERFORMANCE", markdowns)
        self.assertIn("GLOBAL FEATURE IMPORTANCE", markdowns)
        self.assertIn("EXPLAINABILITY EVIDENCE", markdowns)
        self.assertIn("TUNING AND RELIABILITY", markdowns)

    def test_news_explorer_empty_filter_state(self):
        app = self._app()
        self._select_section(app, "News Explorer")
        app.text_input[0].set_value("zzzz-no-such-article-zzzz").run()
        self.assertEqual(len(app.exception), 0,
                         msg=[str(e.value) for e in app.exception])
        self.assertTrue(any("No articles match these filters" in markdown.value
                            for markdown in app.markdown))


class TestDatasetSections(HybridDashboardTestCase):
    def test_dataset_growth_reports_verified_counts(self):
        app = self._app()
        self._select_section(app, "Dataset & Growth")
        self.assertEqual(len(app.exception), 0,
                         msg=[str(e.value) for e in app.exception])
        self.assertEqual(_metric(app, "Unique articles"), "17,058")
        self.assertEqual(_metric(app, "Genuine articles"), "11,111")
        self.assertEqual(_metric(app, "Synthetic benchmark"), "5,947")
        self.assertEqual(_metric(app, "Cap utilisation"), "3.41%")
        self.assertEqual(_metric(app, "Duplicates removed"), "175")

    def test_data_quality_reports_verification(self):
        app = self._app()
        self._select_section(app, "Data Quality")
        self.assertEqual(len(app.exception), 0,
                         msg=[str(e.value) for e in app.exception])
        self.assertEqual(_metric(app, "Unique rows"), "17,058")
        self.assertEqual(_metric(app, "Duplicates removed"), "175")
        self.assertEqual(_metric(app, "Cross-source overlaps"), "0")
        self.assertEqual(_metric(app, "Invalid dates"), "0")


class TestDataModes(HybridDashboardTestCase):
    def test_historical_mode_is_the_authoritative_batch_view(self):
        app = self._app()
        self._select_mode(app, "Historical")
        self._select_section(app, "Overview")
        self.assertEqual(_metric(app, "Articles"), "10,712")
        self.assertTrue(any("Historical mode" in markdown.value for markdown in app.markdown))

    def test_live_mode_labels_genuine_rss_and_exposes_status(self):
        app = self._app()
        self._select_mode(app, "Live")
        self._select_section(app, "Overview")
        self.assertEqual(_metric(app, "Articles"), "521")
        self.assertTrue(any("Live mode" in markdown.value for markdown in app.markdown))
        overview_text = " ".join(markdown.value.lower() for markdown in app.markdown)
        self.assertIn("term-overlap", overview_text)
        self.assertIn("feed-category", overview_text)
        self.assertIn("19 term-overlap", overview_text)
        self.assertIn("502 feed-category", overview_text)
        self.assertNotIn("unassigned", overview_text)

        self._select_section(app, "Live Monitoring")
        self.assertEqual(_metric(app, "Live articles"), "521")
        self.assertEqual(_metric(app, "Alerts"), "172")
        self.assertEqual(_metric(app, "Feed errors"), "0")
        self.assertTrue(any("BBC · NYT · NPR" in markdown.value for markdown in app.markdown))
        self.assertEqual(len(app.exception), 0,
                         msg=[str(e.value) for e in app.exception])

        # Configurable auto-refresh must be present and must not raise.
        toggle = next(w for w in app.toggle if w.label == "Auto-refresh live status")
        toggle.set_value(True).run()
        self.assertEqual(len(app.exception), 0,
                         msg=[str(e.value) for e in app.exception])
        interval = next(w for w in app.selectbox if w.label == "Refresh interval")
        self.assertFalse(interval.disabled)

    def test_combined_mode_adds_live_without_double_counting(self):
        app = self._app()
        self._select_mode(app, "Combined")
        self._select_section(app, "Overview")
        self.assertEqual(_metric(app, "Articles"), "11,233")
        hero = "\n".join(markdown.value for markdown in app.markdown)
        self.assertIn("10,712", hero)
        self.assertIn("521", hero)

        # The merged contract must keep the two id spaces disjoint.
        import pandas as pd
        historical = pd.read_parquet(os.path.join(ROOT, "data", "real_news",
                                                  "processed_parquet"))
        live = pd.read_parquet(os.path.join(ROOT, "data", "live",
                                            "processed_parquet"))
        merged_ids = list(historical["article_id"]) + list(live["article_id"])
        self.assertEqual(len(merged_ids), len(set(merged_ids)))
        self.assertEqual(len(merged_ids), 11233)


class TestEmptyLiveState(HybridDashboardTestCase):
    def test_missing_live_evidence_renders_an_actionable_empty_state(self):
        with tempfile.TemporaryDirectory() as empty_dir:
            os.environ["NEWS_LIVE_PARQUET"] = empty_dir
            os.environ["NEWS_LIVE_STATUS"] = os.path.join(empty_dir, "missing.json")
            os.environ["NEWS_LIVE_COLLECTION_STATUS"] = os.path.join(empty_dir, "missing.json")
            os.environ["NEWS_LIVE_ALERTS"] = os.path.join(empty_dir, "missing.jsonl")
            os.environ["NEWS_LIVE_PROVENANCE"] = os.path.join(empty_dir, "missing.json")

            app = self._app()
            self._select_mode(app, "Live")
            self._select_section(app, "Live Monitoring")
            self.assertEqual(len(app.exception), 0,
                             msg=[str(e.value) for e in app.exception])
            self.assertTrue(any("No live evidence found" in markdown.value
                                for markdown in app.markdown))
            self.assertTrue(any("python src/ingest_live_rss.py" in markdown.value
                                for markdown in app.markdown))


if __name__ == "__main__":
    unittest.main(verbosity=2)
