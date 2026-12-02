"""
Verification Tests: Interactive Dashboards
==========================================
Component: Visualization & UI Regression Suite
Author: Mazen Salem (QA, Benchmarking & Presentation Lead)
         Mohamed Magdi (Visualization, Streamlit & Offline HTML Lead)

Covers the live Streamlit application (src/dashboard.py) and the corpus-aware
offline Plotly HTML dashboard builder (src/build_interactive_dashboard.py).
"""

import json
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from src.build_interactive_dashboard import CORPORA, build_ecosystem_panel, build_figures

SYNTHETIC_SUMMARY = os.path.join(ROOT, "data", "pipeline_analytics_summary.json")
REAL_SUMMARY = os.path.join(ROOT, "data", "real_news", "pipeline_analytics_summary.json")
ECO_SUMMARY = os.path.join(ROOT, "data", "hadoop_ecosystem", "hadoop_ecosystem_summary.json")
INTELLIGENCE = {
    "synthetic": os.path.join(ROOT, "data", "analytics_intelligence.json"),
    "reuters": os.path.join(ROOT, "data", "real_news", "analytics_intelligence.json"),
}


class TestAnalyticsIntelligence(unittest.TestCase):
    """Contracts of the computed analytics-intelligence payloads."""

    @classmethod
    def setUpClass(cls):
        cls.payloads = {}
        for name, path in INTELLIGENCE.items():
            with open(path, "r", encoding="utf-8") as handle:
                cls.payloads[name] = json.load(handle)

    def test_payloads_cover_both_corpora(self):
        """Both corpora must emit the full intelligence contract."""
        for name, payload in self.payloads.items():
            for key in ("source", "topic_specificity", "publisher_profiles", "trending",
                        "patterns", "statistics", "resource_optimization",
                        "analytics_framework", "insights"):
                self.assertIn(key, payload, f"{name}: missing {key}")
            self.assertGreater(payload["source"]["articles"], 0)

    def test_topic_specificity_is_bounded_and_reconciles(self):
        """Topic shares must sum to 100% and specificity scores must lie in [0, 1]."""
        for name, payload in self.payloads.items():
            rows = payload["topic_specificity"]
            self.assertAlmostEqual(sum(row["share_pct"] for row in rows), 100.0, places=1,
                                   msg=f"{name}: topic shares do not reconcile")
            for row in rows:
                if row["specificity_index"] is not None:
                    self.assertGreaterEqual(row["specificity_index"], 0.0)
                    self.assertLessEqual(row["specificity_index"], 1.0)
                self.assertGreaterEqual(row["articles"], 0)

    def test_trending_and_patterns_are_complete(self):
        """Trend windows, monthly series and pattern payloads must be coherent."""
        for name, payload in self.payloads.items():
            trend = payload["trending"]
            self.assertEqual(len(trend["recent_months"]), 3)
            self.assertEqual(len(trend["topics"]), len(trend["monthly_by_topic"]))
            for topic, series in trend["monthly_by_topic"].items():
                self.assertEqual(len(series), trend["window_months"], f"{name}:{topic}")
            self.assertTrue(payload["patterns"]["topic_correlations"])
            self.assertTrue(payload["patterns"]["method"])

    def test_statistical_evidence_is_bounded(self):
        """p-values, effect sizes and confidence intervals must be valid."""
        for name, payload in self.payloads.items():
            stats_data = payload["statistics"]
            overall = stats_data["overall_sentiment"]
            self.assertLessEqual(overall["ci95_low"], overall["ci95_high"])
            self.assertGreaterEqual(overall["mean"], -1.0)
            self.assertLessEqual(overall["mean"], 1.0)
            kruskal = stats_data["sentiment_kruskal"]
            if kruskal.get("available"):
                self.assertGreaterEqual(kruskal["p_value"], 0.0)
                self.assertLessEqual(kruskal["p_value"], 1.0)
                self.assertGreaterEqual(kruskal["epsilon_squared"], 0.0)
            association = stats_data["source_topic_association"]
            if association.get("available"):
                self.assertGreaterEqual(association["cramers_v"], 0.0)
                self.assertLessEqual(association["p_value"], 1.0)

    def test_resource_allocation_and_framework(self):
        """Allocation must respect capacity/constraints; the framework must be complete."""
        for name, payload in self.payloads.items():
            resources = payload["resource_optimization"]
            allocation = resources["allocation"]
            self.assertAlmostEqual(sum(row["recommended_hours"] for row in allocation),
                                   resources["capacity_hours_per_week"], places=1)
            for row in allocation:
                self.assertGreaterEqual(row["recommended_hours"],
                                        resources["constraints"]["min_hours_per_topic"] - 1e-6)
                self.assertLessEqual(row["recommended_hours"],
                                     resources["constraints"]["max_hours_per_topic"] + 1e-6)
            framework = payload["analytics_framework"]
            for layer in ("descriptive", "diagnostic", "predictive", "prescriptive"):
                self.assertTrue(framework[layer]["items"], f"{name}: empty {layer}")
            for insight in payload["insights"]:
                for field in ("title", "finding", "evidence", "action", "confidence"):
                    self.assertIn(field, insight)


class TestOfflineDashboardBuilder(unittest.TestCase):
    """Contracts of the corpus-aware offline HTML dashboard builder."""

    def setUp(self):
        # The builder resolves its corpus paths relative to the project root.
        self._cwd = os.getcwd()
        os.chdir(ROOT)

    def tearDown(self):
        os.chdir(self._cwd)

    def test_registry_covers_both_corpora(self):
        """The builder must mirror the dashboard's dual-corpus registry."""
        self.assertEqual(set(CORPORA.keys()), {"synthetic", "real"})

    def test_corpora_map_to_distinct_artifacts(self):
        """Each corpus must resolve to its own Parquet lake, summary and HTML file."""
        for field in ("parquet", "summary", "output"):
            values = {cfg[field] for cfg in CORPORA.values()}
            self.assertEqual(len(values), 2, f"corpora share the same '{field}' path")

    @unittest.skipUnless(os.path.exists(SYNTHETIC_SUMMARY), "synthetic analytics summary absent")
    def test_builder_emits_ten_figures_for_synthetic(self):
        """The builder renders the seven core charts plus three intelligence charts."""
        frame, summary, figures = build_figures(
            CORPORA["synthetic"]["parquet"], CORPORA["synthetic"]["summary"],
            CORPORA["synthetic"]["intelligence"])
        self.assertEqual(len(figures), 10)
        self.assertEqual(summary["metadata"]["label_mode"], "majority-category")
        self.assertIn("topic_label", frame.columns)
        self.assertIn("sentiment_polarity", frame.columns)

    @unittest.skipUnless(os.path.exists(REAL_SUMMARY), "real-corpus analytics summary absent")
    def test_builder_handles_noisy_real_corpus(self):
        """The real Reuters corpus (90 categories, 1 publisher) must render without special-casing."""
        frame, summary, figures = build_figures(
            CORPORA["real"]["parquet"], CORPORA["real"]["summary"],
            CORPORA["real"]["intelligence"])
        self.assertEqual(len(figures), 10)
        self.assertEqual(summary["metadata"]["label_mode"], "auto")
        self.assertGreater(len(frame), 10000)

    @unittest.skipUnless(os.path.exists(ECO_SUMMARY), "Hadoop ecosystem summary absent")
    def test_ecosystem_panel_publishes_hdfs_invariant(self):
        """The corpus-independent stack panel must be produced from the ecosystem evidence."""
        cards, table = build_ecosystem_panel()
        self.assertIsNotNone(cards)
        self.assertIsNotNone(table)
        self.assertIn("Replication Factor", cards)
        services = list(table.data[0].cells.values[0])
        self.assertIn("HDFS", services)
        self.assertIn("Oozie", services)


class TestOfflineDashboardArtifacts(unittest.TestCase):
    """The generated HTML artifacts must be self-contained and corpus-specific."""

    def _read(self, key):
        path = os.path.join(ROOT, CORPORA[key]["output"])
        if not os.path.exists(path):
            self.skipTest(f"{path} not built yet")
        with open(path, "r", encoding="utf-8") as handle:
            return handle.read()

    def test_synthetic_html_is_self_contained(self):
        """The offline dashboard must inline Plotly so it works with no server or internet."""
        html = self._read("synthetic")
        self.assertIn("plotly", html.lower())
        self.assertIn("Hadoop Ecosystem Stack Execution Evidence", html)
        self.assertIn("Synthetic Benchmark", html)

    def test_real_html_is_corpus_specific(self):
        """The real-corpus dashboard must not silently fall back to synthetic data."""
        html = self._read("real")
        self.assertIn("Reuters", html)
        self.assertNotIn("Synthetic Benchmark", html)

    def test_both_html_artifacts_publish_decision_panel(self):
        """Both corpora must surface the Key Takeaways & Decisions / What next panel."""
        for key in ("synthetic", "real"):
            with self.subTest(corpus=key):
                html = self._read(key)
                self.assertIn("Key Takeaways & Decisions", html)
                self.assertIn("What next", html)
                self.assertIn("Metric / numeric trigger", html)
                self.assertIn("Owner", html)
                self.assertIn("Horizon", html)

    def test_both_html_titles_name_the_active_corpus(self):
        """The two dashboard files must be distinguishable from their <title> alone."""
        for key in ("synthetic", "real"):
            with self.subTest(corpus=key):
                html = self._read(key)
                title = html.split("<title>", 1)[1].split("</title>", 1)[0]
                self.assertIn(CORPORA[key]["label"], title)
        self.assertNotIn(
            self._read("synthetic").split("<title>", 1)[1].split("</title>", 1)[0],
            self._read("real").split("<title>", 1)[1].split("</title>", 1)[0],
        )

    def test_both_html_artifacts_carry_sampling_and_confidence_captions(self):
        """Sampling and confidence-calibration caveats must travel with the artifacts."""
        for key in ("synthetic", "real"):
            with self.subTest(corpus=key):
                html = self._read(key)
                self.assertIn("n=1,500 random sample (seed 42)", html)
                self.assertIn("0.991–0.993", html)
                self.assertIn("0.684–0.892", html)


class TestStreamlitApplication(unittest.TestCase):
    """Headless smoke test of the live Streamlit application."""

    def setUp(self):
        self._cwd = os.getcwd()
        os.chdir(ROOT)

    def tearDown(self):
        os.chdir(self._cwd)

    def test_app_renders_all_views_and_filters_without_exception(self):
        """Every view and the main filters must execute with no runtime error."""
        try:
            from streamlit.testing.v1 import AppTest
        except ImportError:
            self.skipTest("streamlit.testing is unavailable")

        app = AppTest.from_file(os.path.join(ROOT, "src", "dashboard.py"), default_timeout=300)
        app.run()
        self.assertEqual(len(app.exception), 0, msg=[str(e.value) for e in app.exception])
        self.assertGreaterEqual(len(app.title), 1)
        self.assertGreaterEqual(len(app.metric), 4)

        # The Intelligence Command Center is the default landing view; every
        # visible article card must carry a real brief summary, not the old
        # "No summary available." placeholder caused by a field-name mismatch.
        summaries = [m.value for m in app.markdown if "Brief Summary" in m.value]
        self.assertGreaterEqual(len(summaries), 12)
        for block in summaries:
            self.assertNotIn("No summary available", block)
            self.assertNotIn("Click here for full terms", block)

        # The synthetic corpus is the fastest fixture; render all twelve views.
        app.sidebar.selectbox[0].set_value("Synthetic Benchmark (6,000 articles)").run()
        views = [
            "Intelligence Command Center", "Executive Overview", "Topic Modeling & Keywords",
            "Publisher Editorial Analysis", "Temporal Trajectory", "Analytics Intelligence",
            "Article Explorer", "Hadoop Ecosystem Stack", "Architecture & 7-Member Team",
            "Supervised ML & Drift Monitoring", "Cross-Corpus Benchmark", "Insights & What Next",
        ]
        for view in views:
            app.sidebar.radio[0].set_value(view).run()
            self.assertEqual(
                len(app.exception), 0,
                msg=f"{view}: {[str(e.value) for e in app.exception]}",
            )

        # Regression for the topic selector: the formatter must accept the
        # formatted label that AppTest can echo back, not only the raw key.
        app.sidebar.radio[0].set_value("Topic Modeling & Keywords").run()
        self.assertGreaterEqual(len(app.selectbox), 1)
        app.selectbox[0].select_index(1).run()
        self.assertEqual(len(app.exception), 0, msg=[str(e.value) for e in app.exception])
        self.assertGreaterEqual(len(app.dataframe), 1)

        # Article Explorer: exercise the topic multi-select.
        app.sidebar.radio[0].set_value("Article Explorer").run()
        for widget in app.multiselect:
            if widget.label == "Filter Topic" and len(list(widget.options)) > 1:
                widget.set_value(list(widget.options)[:2]).run()
                break
        self.assertEqual(len(app.exception), 0, msg=[str(e.value) for e in app.exception])

    def test_command_center_corpus_filter_cross_filters_every_kpi(self):
        """The explicit Corpus filter must isolate each corpus and drive KPIs."""
        try:
            from streamlit.testing.v1 import AppTest
        except ImportError:
            self.skipTest("streamlit.testing is unavailable")

        app = AppTest.from_file(os.path.join(ROOT, "src", "dashboard.py"), default_timeout=300)
        app.run()
        app.sidebar.radio[0].set_value("Intelligence Command Center").run()
        self.assertEqual(len(app.exception), 0, msg=[str(e.value) for e in app.exception])

        corpus = next(w for w in app.selectbox if w.label == "🗂️ Corpus")
        corpus.set_value("Synthetic benchmark").run()
        self.assertEqual(app.metric[0].value, "2,750")

        corpus = next(w for w in app.selectbox if w.label == "🗂️ Corpus")
        corpus.set_value("Real Reuters wire").run()
        self.assertEqual(app.metric[0].value, "360")

        app.text_input[0].set_value("trade").run()
        self.assertLessEqual(
            int(app.metric[0].value.replace(",", "")), 360,
            "search must stay inside the selected corpus",
        )
        self.assertEqual(len(app.exception), 0, msg=[str(e.value) for e in app.exception])


if __name__ == "__main__":
    unittest.main(verbosity=2)
