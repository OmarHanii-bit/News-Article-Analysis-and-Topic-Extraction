"""
Unit & Regression Tests for Supervised Classification
=====================================================
Author: Shehab Osama (NLP, Sentiment & Machine Learning Scientist)
Collaborator: Mazen Salem (QA, Benchmarking & Presentation Lead)
"""

import os
import json
import unittest

import pandas as pd


class TestSupervisedClassifier(unittest.TestCase):
    """Validates supervised classification outputs and performance metrics."""

    def setUp(self):
        self.metrics_path = "data/supervised_classification_metrics.json"
        self.cm_path = "visualizations/supervised_confusion_matrix.png"
        self.comp_path = "visualizations/supervised_model_comparison.png"

    def test_metrics_file_exists_and_valid(self):
        """Metrics payload must exist and contain required benchmark keys."""
        self.assertTrue(os.path.exists(self.metrics_path), f"Missing {self.metrics_path}")
        with open(self.metrics_path, "r", encoding="utf-8") as f:
            data = json.load(f)

        self.assertIn("best_model", data)
        self.assertIn("best_test_macro_f1", data)
        self.assertIn("models_benchmarked", data)
        self.assertGreater(data["best_test_macro_f1"], 0.75, "Best model Macro-F1 should exceed 0.75")
        self.assertGreaterEqual(data["total_articles_evaluated"], 9000)

        # Regression: pandas' Arrow-backed strings (default in pandas 3) must
        # split without the sklearn/pyarrow TypeError that broke the CI build.
        from src.supervised_classifier import split_corpus
        frame = pd.DataFrame({
            "content": pd.Series(["a b", "c d", "e f", "g h"], dtype="string[pyarrow]"),
            "category": pd.Series(["A", "B", "A", "B"], dtype="string[pyarrow]"),
        })
        X_train, X_test, y_train, y_test = split_corpus(frame, test_size=0.5, random_state=42)
        self.assertEqual(len(X_train) + len(X_test), 4)
        self.assertEqual(set(y_test), {"A", "B"})

    def test_confusion_matrix_png_exists(self):
        """Publication-grade confusion matrix PNG must be generated."""
        self.assertTrue(os.path.exists(self.cm_path), f"Missing {self.cm_path}")
        self.assertGreater(os.path.getsize(self.cm_path), 50000, "Confusion matrix file too small")

    def test_model_comparison_png_exists(self):
        """Model benchmark comparison chart must be generated."""
        self.assertTrue(os.path.exists(self.comp_path), f"Missing {self.comp_path}")
        self.assertGreater(os.path.getsize(self.comp_path), 50000, "Comparison chart too small")


class TestSparkMLPipeline(unittest.TestCase):
    """Validates the required Spark MLlib Pipeline and its committed evidence."""

    REQUIRED_STAGES = (
        "StringIndexer", "OneHotEncoder", "StandardScaler",
        "VectorAssembler", "LogisticRegression",
    )

    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        from src.spark_pipeline import init_spark_session
        cls.spark = init_spark_session("SparkMLTestSuite")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_spark_ml_metrics_payload_valid(self):
        """Both corpora must be benchmarked by the same explicit ML pipeline."""
        path = "data/spark_ml_pipeline_metrics.json"
        self.assertTrue(os.path.exists(path), f"Missing {path}")
        with open(path, "r", encoding="utf-8") as handle:
            data = json.load(handle)

        for stage in self.REQUIRED_STAGES:
            self.assertIn(stage, data["pipeline_stages"],
                          f"Pipeline is missing required stage {stage}")
        self.assertIn("synthetic_6000", data["corpora"])
        self.assertIn("reuters_10712", data["corpora"])

        synthetic = data["corpora"]["synthetic_6000"]
        reuters = data["corpora"]["reuters_10712"]
        self.assertEqual(synthetic["total_articles_evaluated"], 6000)
        self.assertGreaterEqual(reuters["total_articles_evaluated"], 9000)
        self.assertGreaterEqual(synthetic["metrics"]["accuracy"], 0.99,
                                "Synthetic pipeline-correctness check should pass")
        self.assertGreaterEqual(reuters["metrics"]["accuracy"], 0.85,
                                "Reuters accuracy should remain above 0.85")
        self.assertGreaterEqual(reuters["metrics"]["macro_f1"], 0.70,
                                "Reuters macro-F1 should remain above 0.70")

    def test_spark_ml_cross_validation_payload_valid(self):
        """Cross-validation must be recorded for both corpora with bounded scores."""
        path = "data/spark_ml_pipeline_metrics.json"
        with open(path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
        for corpus in ("synthetic_6000", "reuters_10712"):
            cv = data["corpora"][corpus]["cross_validation"]
            self.assertTrue(cv["enabled"], f"{corpus}: cross-validation not enabled")
            self.assertGreaterEqual(cv["num_folds"], 2)
            self.assertEqual(len(cv["avg_validation_f1"]), len(cv["param_grid"]))
            self.assertTrue(0.0 <= cv["best_validation_f1"] <= 1.0)
            grid = {item["regParam"] for item in cv["param_grid"]}
            self.assertIn(cv["best_reg_param"], grid)
            self.assertEqual(cv["selected_model"], "CrossValidator best model")

        # The companion unsupervised LDA CV is emitted by Stage 4b of the
        # production pipeline and surfaced next to the supervised CV.
        lda_all = data.get("lda_cross_validation", {})
        for corpus in ("synthetic_6000", "reuters_10712"):
            lda_cv = lda_all.get(corpus, {})
            self.assertTrue(lda_cv.get("enabled"),
                            f"{corpus}: LDA cross-validation not recorded")
            self.assertGreaterEqual(lda_cv.get("folds", 0), 2)
            self.assertEqual(len(lda_cv.get("fold_scores", [])), lda_cv["folds"])
            self.assertTrue(0.0 < lda_cv.get("mean", 0.0) < 20.0)
            self.assertIn("Stage 4b", lda_cv.get("pipeline_stage", ""))

        with open("data/pipeline_analytics_summary.json", "r", encoding="utf-8") as handle:
            production = json.load(handle)
        stage_cv = production["model_selection"]["unsupervised_cross_validation"]
        self.assertTrue(stage_cv.get("enabled"))
        self.assertEqual(stage_cv.get("k"), production["metadata"]["num_topics"])
        self.assertEqual(stage_cv.get("folds"), production["metadata"]["cv_folds"])

    def test_spark_ml_predictions_sample_valid(self):
        """Prediction evidence must cover both corpora with bounded confidence."""
        path = "data/spark_ml_predictions_sample.csv"
        self.assertTrue(os.path.exists(path), f"Missing {path}")
        frame = pd.read_csv(path)

        self.assertGreaterEqual(len(frame), 100)
        self.assertEqual(set(frame["corpus"]), {"synthetic_6000", "reuters_10712"})
        for column in ("article_id", "actual_category", "predicted_category",
                       "confidence", "correct"):
            self.assertIn(column, frame.columns)
        self.assertTrue(frame["confidence"].between(0.0, 1.0).all(),
                        "Probabilities must lie in [0, 1]")
        self.assertTrue(frame["correct"].isin([True, False]).all())

    def test_spark_ml_pipeline_required_stages(self):
        """The instantiated Pipeline must contain and order the required stages."""
        from src.supervised_classifier import build_spark_ml_pipeline

        pipeline = build_spark_ml_pipeline(vocab_size=500, max_iter=5)
        names = [type(stage).__name__ for stage in pipeline.getStages()]
        for stage in self.REQUIRED_STAGES:
            self.assertIn(stage, names)
        self.assertLess(names.index("StringIndexer"), names.index("OneHotEncoder"))
        # Numeric VectorAssembler -> StandardScaler -> final VectorAssembler -> LR
        self.assertLess(names.index("VectorAssembler"), names.index("StandardScaler"))
        self.assertEqual(names[-2], "VectorAssembler")
        self.assertEqual(names[-1], "LogisticRegression")

    def test_spark_ml_pipeline_fit_and_predict(self):
        """The pipeline must fit and emit prediction/probability columns."""
        from pyspark.sql import functions as F

        from src.supervised_classifier import build_spark_ml_pipeline

        templates = {
            "Technology": "cloud cluster latency inference gpu model data compute",
            "Business": "capital markets earnings revenue dividend investor trading",
            "Politics": "senate policy regulation vote committee government bill",
        }
        rows = []
        for index in range(300):
            category = list(templates)[index % 3]
            rows.append((
                category, f"Publisher {index % 4}", templates[category],
                8, 55, 2025, (index % 12) + 1,
            ))
        frame = self.spark.createDataFrame(rows, [
            "category", "publication", "clean_content",
            "word_count", "content_length", "year", "month",
        ])

        pipeline = build_spark_ml_pipeline(vocab_size=200, max_iter=10,
                                           reg_param=0.01)
        predictions = pipeline.fit(frame).transform(frame)
        self.assertIn("prediction", predictions.columns)
        self.assertIn("probability", predictions.columns)
        accuracy = (predictions.filter(F.col("label") == F.col("prediction")).count()
                    / predictions.count())
        self.assertGreater(accuracy, 0.80,
                           "Separable synthetic templates should fit above 0.80")


if __name__ == "__main__":
    unittest.main()
