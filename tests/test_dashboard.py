"""
Verification Tests: Interactive Dashboards
==========================================
Component: Visualization & UI Regression Suite
Author: Mazen Salem (QA, Benchmarking & Presentation Lead)
         Mohamed Magdi (Visualization, Streamlit & Offline HTML Lead)

Covers the computed analytics-intelligence payloads and the live Streamlit
application (src/dashboard.py). The legacy per-corpus Plotly exports were
consolidated into the single Intelligence Command Center; their old URLs are
kept alive by lightweight redirect pages.
"""

import json
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

INTELLIGENCE = {
    "synthetic": os.path.join(ROOT, "data", "analytics_intelligence.json"),
    "reuters": os.path.join(ROOT, "data", "real_news", "analytics_intelligence.json"),
}

# The 10 main sections map onto the 18 preserved views. Each tuple is
# (main section, section view); a one-view section needs no second selector.
VIEWS = [
    ("Overview", "Overview"),
    ("News Explorer", "News Explorer"),
    ("Topic Intelligence", "Topic Analysis"),
    ("Sentiment Analysis", None),
    ("Model Performance", None),
    ("Live Monitoring", None),
    ("Topic Intelligence", "Intelligence Command Center"),
    ("Overview", "Executive Overview"),
    ("Topic Intelligence", "Topic Modeling & Keywords"),
    ("Source Intelligence", "Publisher Editorial Analysis"),
    ("News Trends", "Temporal Trajectory"),
    ("News Trends", "Analytics Intelligence"),
    ("News Explorer", "Article Explorer"),
    ("Dataset & Growth", "Hadoop Ecosystem Stack"),
    ("Overview", "Architecture & 7-Member Team"),
    ("Model Performance", "Supervised ML & Drift Monitoring"),
    ("Source Intelligence", "Cross-Corpus Benchmark"),
    ("Overview", "Insights & What Next"),
]


def select_view(app, main, sub=None):
    """Select a main section, then its section view when one exists."""
    app.sidebar.radio[0].set_value(main).run()
    if sub is not None:
        widget = next(
            (candidate for candidate in app.sidebar.radio
             if candidate.label == "Section View"),
            None,
        )
        if widget is not None:
            widget.set_value(sub).run()
    return app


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


class TestConsolidatedDashboardRedirects(unittest.TestCase):
    """The two legacy Plotly URLs must stay alive as lightweight redirects."""

    def test_legacy_exports_are_redirect_pages(self):
        for name in ("interactive_dashboard.html", "interactive_dashboard_real.html"):
            path = os.path.join(ROOT, "dashboard", name)
            self.assertTrue(os.path.exists(path), f"missing redirect page: {name}")
            self.assertLess(os.path.getsize(path), 10_000, f"{name} should be a small redirect")
            with open(path, "r", encoding="utf-8") as handle:
                html = handle.read()
            self.assertIn("command_center.html", html)
            self.assertIn('http-equiv="refresh"', html)

    def test_command_center_is_the_single_offline_artifact(self):
        path = os.path.join(ROOT, "dashboard", "command_center.html")
        self.assertTrue(os.path.exists(path))
        self.assertGreater(os.path.getsize(path), 500_000)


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

        # The hybrid workspace lands on the mode-aware Overview; the Command
        # Center remains the batch deep-dive with the real brief summaries.
        select_view(app, "Topic Intelligence", "Intelligence Command Center")
        self.assertEqual(len(app.exception), 0, msg=[str(e.value) for e in app.exception])
        summaries = [m.value for m in app.markdown if "Brief Summary" in m.value]
        self.assertGreaterEqual(len(summaries), 12)
        for block in summaries:
            self.assertNotIn("No summary available", block)
            self.assertNotIn("Click here for full terms", block)

        # The synthetic corpus is the fastest fixture; render the ten main
        # sections and every retained batch deep-dive view.
        app.sidebar.selectbox[0].set_value("Synthetic Benchmark (6,000 articles)").run()
        for main, sub in VIEWS:
            select_view(app, main, sub)
            self.assertEqual(
                len(app.exception), 0,
                msg=f"{main}/{sub}: {[str(e.value) for e in app.exception]}",
            )

        # Regression for the topic selector: the formatter must accept the
        # formatted label that AppTest can echo back, not only the raw key.
        select_view(app, "Topic Intelligence", "Topic Modeling & Keywords")
        self.assertGreaterEqual(len(app.selectbox), 1)
        topic_selector = next(w for w in app.selectbox
                              if w.label == "Select Discovered Topic to Inspect:")
        topic_selector.select_index(1).run()
        self.assertEqual(len(app.exception), 0, msg=[str(e.value) for e in app.exception])
        self.assertGreaterEqual(len(app.dataframe), 1)

        # Article Explorer: exercise the topic multi-select.
        select_view(app, "News Explorer", "Article Explorer")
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
        select_view(app, "Topic Intelligence", "Intelligence Command Center")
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
