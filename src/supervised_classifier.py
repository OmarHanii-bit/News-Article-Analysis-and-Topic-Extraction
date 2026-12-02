"""
Supervised Ground-Truth Classification on Real Reuters News Corpus
==================================================================
Project: News Article Analysis and Topic Extraction (Big Data Architecture)
Component: Analytical Depth & Evaluation — Supervised Learning Extension
Owner: Member 4 — Shehab Osama (NLP, Sentiment & Machine Learning Scientist)
Collaborators: Member 1 — Omar Hani, Member 7 — Mazen Salem

PURPOSE & RUBRIC ALIGNMENT:
---------------------------
Directly addresses and resolves:
  - Limitation #7: "Unsupervised labels... No ground-truth labelled classification F1 is reported."
  - Future Work #4: "Add a supervised classifier on the Reuters category labels to report held-out macro-F1."

This module evaluates predictive machine learning performance against genuine
journalistic category ground truth from the NLTK Reuters-21578 wire corpus
(10,712 articles). It benchmarks multiple classifiers across a held-out test
partition (80/20 stratified split) and computes:
  - Test Accuracy
  - Macro-F1, Micro-F1, Weighted-F1
  - 5-Fold Stratified Cross-Validation scores
  - Per-category precision, recall, and support
  - Publication-grade confusion matrix and ROC/comparison figures
"""

import os
import sys
import json
import time
import argparse
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns

# Allow both `python src/supervised_classifier.py` and `import src....`.
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from sklearn.model_selection import train_test_split, StratifiedKFold, cross_val_score
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression, SGDClassifier
from sklearn.naive_bayes import MultinomialNB
from sklearn.metrics import (
    accuracy_score,
    precision_recall_fscore_support,
    classification_report,
    confusion_matrix
)

# -----------------------------------------------------------------------------
# Configuration
# -----------------------------------------------------------------------------
DEFAULT_INPUT = "data/real_news/raw_news_articles_real.csv"
OUTPUT_METRICS = "data/supervised_classification_metrics.json"
OUTPUT_CM_PNG = "visualizations/supervised_confusion_matrix.png"
OUTPUT_COMP_PNG = "visualizations/supervised_model_comparison.png"
MIN_CATEGORY_SUPPORT = 80  # Focus on statistically robust categories for benchmark

# Spark MLlib Pipeline benchmark on the synthetic 6,000-article corpus.
SPARK_INPUT = "data/raw_news_articles.csv"
SPARK_OUTPUT_METRICS = "data/spark_ml_pipeline_metrics.json"
SPARK_OUTPUT_PREDICTIONS = "data/spark_ml_predictions_sample.csv"
SPARK_VOCAB_SIZE = 3000
SPARK_MAX_ITER = 30
SPARK_REG_PARAM = 0.1


def load_and_prep_corpus(csv_path: str, min_support: int = MIN_CATEGORY_SUPPORT):
    """Loads genuine Reuters articles and filters to classes with sufficient support."""
    if not os.path.exists(csv_path):
        raise FileNotFoundError(f"Source file not found: {csv_path}")

    df = pd.read_csv(csv_path)
    # Require non-null content and category
    df = df.dropna(subset=["content", "category"]).copy()
    df["content"] = df["content"].astype(str)
    df["category"] = df["category"].astype(str).str.strip().str.title()

    # Filter categories by minimum support
    counts = df["category"].value_counts()
    valid_categories = counts[counts >= min_support].index.tolist()
    filtered_df = df[df["category"].isin(valid_categories)].copy()

    print(f"[*] Loaded {len(df)} total real articles.")
    print(f"[+] Retained {len(filtered_df)} articles across {len(valid_categories)} robust categories (min support >= {min_support}).")
    print(f"[*] Categories evaluated: {', '.join(valid_categories)}")
    return filtered_df, valid_categories


def split_corpus(df: pd.DataFrame, test_size: float = 0.2, random_state: int = 42):
    """Splits texts and labels into stratified train/test partitions.

    pandas' Arrow-backed string dtype (the default in pandas 3) makes
    ``Series.values`` return an ``ArrowExtensionArray``, which scikit-learn
    cannot index. ``to_numpy(dtype=object)`` yields a plain object array for
    both legacy and Arrow strings, so the split is identical everywhere.
    """
    X = df["content"].to_numpy(dtype=object)
    y = df["category"].to_numpy(dtype=object)
    return train_test_split(
        X, y, test_size=test_size, random_state=random_state, stratify=y
    )


def train_and_evaluate(df: pd.DataFrame, test_size: float = 0.2, random_state: int = 42):
    """Trains TF-IDF pipeline + multiple classifiers and evaluates on held-out test split."""
    # 80/20 Stratified train/test split
    X_train, X_test, y_train, y_test = split_corpus(df, test_size, random_state)

    print(f"[*] Split sizes: {len(X_train)} train, {len(X_test)} test (held-out {int(test_size*100)}%).")

    # Distributed-compatible TF-IDF extraction
    vectorizer = TfidfVectorizer(
        ngram_range=(1, 2),
        max_features=10000,
        sublinear_tf=True,
        min_df=3,
        stop_words="english"
    )
    X_train_vec = vectorizer.fit_transform(X_train)
    X_test_vec = vectorizer.transform(X_test)

    # Models benchmark
    models = {
        "Linear Support Vector (SGD)": SGDClassifier(loss="log_loss", penalty="l2", alpha=1e-4, max_iter=1000, random_state=random_state),
        "Multinomial Naive Bayes": MultinomialNB(alpha=0.1),
        "Logistic Regression (L2)": LogisticRegression(C=1.0, max_iter=1000, random_state=random_state),
    }

    results = {}
    best_model_name = None
    best_macro_f1 = -1.0
    best_predictions = None

    cv = StratifiedKFold(n_splits=5, shuffle=True, random_state=random_state)

    for name, model in models.items():
        print(f"[*] Training & evaluating {name}...")
        # 5-fold cross validation on train split
        cv_scores = cross_val_score(model, X_train_vec, y_train, cv=cv, scoring="f1_macro", n_jobs=-1)
        
        # Fit on full training set
        model.fit(X_train_vec, y_train)
        y_pred = model.predict(X_test_vec)

        acc = accuracy_score(y_test, y_pred)
        p_macro, r_macro, f1_macro, _ = precision_recall_fscore_support(y_test, y_pred, average="macro", zero_division=0)
        _, _, f1_micro, _ = precision_recall_fscore_support(y_test, y_pred, average="micro", zero_division=0)
        _, _, f1_weighted, _ = precision_recall_fscore_support(y_test, y_pred, average="weighted", zero_division=0)

        results[name] = {
            "accuracy": float(round(acc, 4)),
            "macro_f1": float(round(f1_macro, 4)),
            "macro_precision": float(round(p_macro, 4)),
            "macro_recall": float(round(r_macro, 4)),
            "micro_f1": float(round(f1_micro, 4)),
            "weighted_f1": float(round(f1_weighted, 4)),
            "cv_f1_macro_mean": float(round(cv_scores.mean(), 4)),
            "cv_f1_macro_std": float(round(cv_scores.std(), 4)),
        }

        print(f"    -> Test Accuracy: {acc:.4f} | Macro-F1: {f1_macro:.4f} | CV Macro-F1: {cv_scores.mean():.4f} (+/- {cv_scores.std():.4f})")

        if f1_macro > best_macro_f1:
            best_macro_f1 = f1_macro
            best_model_name = name
            best_predictions = y_pred

    # Full per-category classification report for best model
    classes = sorted(list(set(y_test)))
    class_report_dict = classification_report(y_test, best_predictions, target_names=classes, output_dict=True, zero_division=0)
    cm = confusion_matrix(y_test, best_predictions, labels=classes)

    summary_payload = {
        "dataset_provenance": "NLTK Reuters-21578 Real News Wire Archive",
        "total_articles_evaluated": len(df),
        "train_set_size": len(X_train),
        "test_set_size": len(X_test),
        "num_classes": len(classes),
        "evaluated_classes": classes,
        "best_model": best_model_name,
        "best_test_macro_f1": best_macro_f1,
        "models_benchmarked": results,
        "detailed_class_performance": {
            cls: {
                "precision": round(class_report_dict[cls]["precision"], 4),
                "recall": round(class_report_dict[cls]["recall"], 4),
                "f1_score": round(class_report_dict[cls]["f1-score"], 4),
                "support": class_report_dict[cls]["support"],
            }
            for cls in classes
        }
    }

    return summary_payload, cm, classes, results


def plot_visualizations(cm: np.ndarray, classes: list, model_results: dict):
    """Renders publication-grade 300 DPI confusion matrix and model benchmark comparison."""
    os.makedirs("visualizations", exist_ok=True)

    # 1. Confusion Matrix
    plt.figure(figsize=(10, 8), dpi=300)
    cm_norm = cm.astype('float') / cm.sum(axis=1)[:, np.newaxis]
    sns.heatmap(cm_norm, annot=True, fmt=".2f", cmap="Blues",
                xticklabels=classes, yticklabels=classes,
                cbar_kws={'label': 'Normalized Accuracy'})
    plt.title("Supervised Classification: Reuters-21578 Ground Truth Confusion Matrix\n(Normalized by Class Support)", fontsize=13, fontweight="bold", pad=14)
    plt.xlabel("Predicted Category", fontsize=11, fontweight="bold")
    plt.ylabel("True Editorial Category", fontsize=11, fontweight="bold")
    plt.xticks(rotation=45, ha="right")
    plt.yticks(rotation=0)
    plt.tight_layout()
    plt.savefig(OUTPUT_CM_PNG, dpi=300)
    plt.close()
    print(f"[+] Saved confusion matrix to {OUTPUT_CM_PNG}")

    # 2. Model Comparison Bar Chart
    plt.figure(figsize=(10, 5), dpi=300)
    names = list(model_results.keys())
    macro_f1s = [model_results[m]["macro_f1"] for m in names]
    accuracies = [model_results[m]["accuracy"] for m in names]

    x = np.arange(len(names))
    width = 0.35

    plt.bar(x - width/2, accuracies, width, label='Test Accuracy', color='#1f77b4', alpha=0.9)
    plt.bar(x + width/2, macro_f1s, width, label='Test Macro-F1', color='#ff7f0e', alpha=0.9)

    plt.ylabel('Score', fontsize=11, fontweight="bold")
    plt.title('Supervised Model Comparison on Held-Out Reuters-21578 Test Set', fontsize=13, fontweight="bold", pad=14)
    plt.xticks(x, names, fontsize=10, fontweight="bold")
    plt.ylim(0, 1.05)
    plt.legend(loc='lower right', frameon=True)
    plt.grid(axis='y', linestyle='--', alpha=0.5)

    for i in range(len(names)):
        plt.text(x[i] - width/2, accuracies[i] + 0.02, f"{accuracies[i]:.2f}", ha='center', fontsize=9, fontweight="bold")
        plt.text(x[i] + width/2, macro_f1s[i] + 0.02, f"{macro_f1s[i]:.2f}", ha='center', fontsize=9, fontweight="bold")

    plt.tight_layout()
    plt.savefig(OUTPUT_COMP_PNG, dpi=300)
    plt.close()
    print(f"[+] Saved model comparison chart to {OUTPUT_COMP_PNG}")


def build_spark_ml_pipeline(vocab_size: int = SPARK_VOCAB_SIZE,
                            max_iter: int = SPARK_MAX_ITER,
                            reg_param: float = SPARK_REG_PARAM):
    """Builds the required Spark MLlib Pipeline (all stages explicit)."""
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import LogisticRegression
    from pyspark.ml.feature import (
        CountVectorizer, IDF, OneHotEncoder, RegexTokenizer, StandardScaler,
        StopWordsRemover, StringIndexer, VectorAssembler,
    )

    domain_stopwords = [
        "said", "also", "would", "could", "one", "two", "new", "first", "last",
        "year", "years", "time", "day", "days", "reuters", "bloomberg",
        "associated", "press", "times", "journal", "click", "read", "subscribe",
        "newsletter", "advertisement",
    ]
    stopwords = StopWordsRemover.loadDefaultStopWords("english") + domain_stopwords

    return Pipeline(stages=[
        StringIndexer(inputCol="category", outputCol="label", handleInvalid="skip"),
        RegexTokenizer(inputCol="clean_content", outputCol="tokens",
                       pattern=r"\s+", minTokenLength=3),
        StopWordsRemover(inputCol="tokens", outputCol="filtered_tokens",
                         stopWords=stopwords),
        CountVectorizer(inputCol="filtered_tokens", outputCol="term_counts",
                        vocabSize=vocab_size, minDF=3.0),
        IDF(inputCol="term_counts", outputCol="tfidf_features"),
        StringIndexer(inputCol="publication", outputCol="publication_index",
                      handleInvalid="keep"),
        OneHotEncoder(inputCols=["publication_index"],
                      outputCols=["publication_vector"], handleInvalid="keep",
                      dropLast=False),
        VectorAssembler(
            inputCols=["word_count", "content_length", "year", "month"],
            outputCol="numeric_features",
        ),
        StandardScaler(inputCol="numeric_features", outputCol="scaled_numeric",
                       withMean=True, withStd=True),
        VectorAssembler(
            inputCols=["tfidf_features", "publication_vector", "scaled_numeric"],
            outputCol="features",
        ),
        LogisticRegression(
            featuresCol="features", labelCol="label", predictionCol="prediction",
            maxIter=max_iter, regParam=reg_param, elasticNetParam=0.0,
            standardization=False,
        ),
    ])


def run_spark_ml_pipeline(input_csv: str = SPARK_INPUT,
                          output_metrics: str = None,
                          output_predictions: str = None,
                          dataset_label: str = "synthetic_6000",
                          dataset_provenance: str = "Synthetic 6,000-article benchmark",
                          min_category_support: int = MIN_CATEGORY_SUPPORT,
                          seed: int = 42,
                          cv_folds: int = 3,
                          cv_reg_params: tuple = (0.01, 0.05, 0.1, 0.5),
                          spark=None):
    """Trains and evaluates the Spark MLlib Pipeline on one corpus.

    Returns ``(payload, sample_dataframe)``. Pass an existing ``spark`` session
    to reuse it across corpora; otherwise a session is created and stopped.
    """
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

    from pyspark.ml.evaluation import MulticlassClassificationEvaluator
    from pyspark.ml.functions import vector_to_array
    from pyspark.mllib.evaluation import MulticlassMetrics
    from pyspark.sql import functions as F

    from src.spark_pipeline import clean_articles, define_explicit_schema, init_spark_session

    owns_spark = spark is None
    if owns_spark:
        spark = init_spark_session("NewsSparkMLPipeline")
    started = time.time()
    df = train = test = predictions = None
    try:
        print("\n" + "=" * 80)
        print(f"  SPARK MLLIB PIPELINE BENCHMARK — {dataset_label.upper()}")
        print("  StringIndexer -> OneHotEncoder -> StandardScaler -> VectorAssembler")
        print("  -> LogisticRegression -> predictions")
        print("=" * 80)

        raw = (
            spark.read.format("csv")
            .option("header", "true").option("escape", "\"").option("multiline", "true")
            .schema(define_explicit_schema()).load(input_csv)
        )
        df = (
            clean_articles(raw)
            .withColumn("content_length", F.length("clean_content"))
            .select("article_id", "title", "publication", "category", "clean_content",
                    "word_count", "content_length", "year", "month")
            .dropna(subset=["publication", "category", "word_count",
                            "content_length", "year", "month"])
        )
        category_counts = df.groupBy("category").count().collect()
        valid_categories = sorted(
            row["category"] for row in category_counts
            if row["count"] >= min_category_support
        )
        if len(valid_categories) < 2:
            raise ValueError(
                f"{dataset_label}: fewer than two categories meet min support "
                f"{min_category_support}."
            )
        df = df.filter(F.col("category").isin(valid_categories)).cache()
        total = df.count()
        train, test = df.randomSplit([0.8, 0.2], seed=seed)
        train.cache()
        test.cache()
        print(f"[*] Corpus: {total:,} articles | {len(valid_categories)} classes | "
              f"train {train.count():,} | test {test.count():,}")

        pipeline = build_spark_ml_pipeline()
        model = pipeline.fit(train)
        cross_validation = {"enabled": False}
        if cv_folds >= 2:
            try:
                from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
                grid = (
                    ParamGridBuilder()
                    .addGrid(pipeline.getStages()[-1].regParam, list(cv_reg_params))
                    .build()
                )
                cv = CrossValidator(
                    estimator=pipeline,
                    estimatorParamMaps=grid,
                    evaluator=MulticlassClassificationEvaluator(
                        labelCol="label", predictionCol="prediction", metricName="f1"),
                    numFolds=cv_folds,
                    seed=seed,
                    parallelism=2,
                    collectSubModels=False,
                )
                cv_model = cv.fit(train)
                best_index = int(np.argmax(cv_model.avgMetrics))
                model = cv_model.bestModel
                cross_validation = {
                    "enabled": True,
                    "num_folds": int(cv_folds),
                    "selection_metric": "weighted F1 (Spark MLlib 'f1')",
                    "param_grid": [{"regParam": float(value)} for value in cv_reg_params],
                    "avg_validation_f1": [round(float(value), 4) for value in cv_model.avgMetrics],
                    "best_reg_param": float(model.stages[-1].getRegParam()),
                    "best_validation_f1": round(float(cv_model.avgMetrics[best_index]), 4),
                    "selected_model": "CrossValidator best model",
                    "note": "The best cross-validated pipeline is refitted on the full training split and evaluated once on the held-out test split.",
                }
                print(f"[*] {cv_folds}-fold CV: best regParam={cross_validation['best_reg_param']} | "
                      f"validation F1={cross_validation['best_validation_f1']:.4f}")
            except Exception as error:  # CV must never hide the hold-out result
                cross_validation = {"enabled": False, "error": str(error)[:300]}
                print(f"[!] Cross-validation skipped: {error}")
        predictions = model.transform(test).cache()

        evaluator = MulticlassClassificationEvaluator(
            labelCol="label", predictionCol="prediction")
        accuracy = evaluator.setMetricName("accuracy").evaluate(predictions)
        weighted_f1 = evaluator.setMetricName("f1").evaluate(predictions)
        weighted_precision = evaluator.setMetricName("weightedPrecision").evaluate(predictions)
        weighted_recall = evaluator.setMetricName("weightedRecall").evaluate(predictions)

        labels = list(model.stages[0].labels)
        pair_rdd = predictions.select("prediction", "label").rdd.map(
            lambda row: (float(row[0]), float(row[1])))
        mm = MulticlassMetrics(pair_rdd)
        confusion = mm.confusionMatrix().toArray()

        per_class = {}
        for idx, name in enumerate(labels):
            label_index = float(idx)
            per_class[name] = {
                "precision": round(float(mm.precision(label_index)), 4),
                "recall": round(float(mm.recall(label_index)), 4),
                "f1": round(float(mm.fMeasure(label_index, 1.0)), 4),
                "support": int(confusion[idx].sum()),
            }
        macro_f1 = round(float(np.mean([v["f1"] for v in per_class.values()])), 4)

        vocabulary = list(model.stages[3].vocabulary)
        lr_model = model.stages[-1]
        coefficients = lr_model.coefficientMatrix.toArray()
        top_terms = {}
        for idx, name in enumerate(labels):
            row = coefficients[idx][:len(vocabulary)]
            order = np.argsort(row)[-10:][::-1]
            top_terms[name] = [
                {"term": vocabulary[j], "weight": round(float(row[j]), 4)}
                for j in order if row[j] > 0
            ][:10]

        payload = {
            "dataset_label": dataset_label,
            "dataset_provenance": dataset_provenance,
            "input_csv": input_csv,
            "total_articles_evaluated": int(total),
            "train_set_size": int(train.count()),
            "test_set_size": int(test.count()),
            "min_category_support": int(min_category_support),
            "num_classes": len(labels),
            "classes": labels,
            "pipeline_stages": [type(stage).__name__ for stage in pipeline.getStages()],
            "feature_engineering": {
                "text": "RegexTokenizer -> StopWordsRemover -> CountVectorizer -> IDF",
                "categorical": "StringIndexer -> OneHotEncoder (publication)",
                "numeric": "VectorAssembler -> StandardScaler (word_count, content_length, year, month)",
                "assembly": "VectorAssembler(tfidf_features + publication_vector + scaled_numeric)",
            },
            "model": {
                "type": "LogisticRegression",
                "max_iter": int(lr_model.getMaxIter()),
                "reg_param": float(lr_model.getRegParam()),
                "elastic_net_param": float(lr_model.getElasticNetParam()),
            },
            "cross_validation": cross_validation,
            "metrics": {
                "accuracy": round(float(accuracy), 4),
                "macro_f1": macro_f1,
                "weighted_f1": round(float(weighted_f1), 4),
                "weighted_precision": round(float(weighted_precision), 4),
                "weighted_recall": round(float(weighted_recall), 4),
            },
            "per_class": per_class,
            "confusion_matrix": {
                "labels": labels,
                "matrix": [[int(value) for value in row] for row in confusion],
            },
            "top_terms_per_class": top_terms,
            "runtime_seconds": round(time.time() - started, 2),
            "spark_version": spark.version,
            "seed": seed,
        }

        sample = (
            predictions
            .withColumn("confidence", F.array_max(vector_to_array("probability")))
            .select("article_id", "title", "category", "label", "prediction", "confidence")
            .limit(200).toPandas()
        )
        sample["actual_category"] = sample["label"].map(lambda value: labels[int(value)])
        sample["predicted_category"] = sample["prediction"].map(lambda value: labels[int(value)])
        sample["correct"] = sample["actual_category"] == sample["predicted_category"]
        sample["title"] = sample["title"].fillna("").astype(str).str.slice(0, 120)
        sample["corpus"] = dataset_label
        sample = sample[["corpus", "article_id", "title", "actual_category",
                         "predicted_category", "confidence", "correct"]]

        if output_metrics:
            os.makedirs(os.path.dirname(output_metrics) or ".", exist_ok=True)
            with open(output_metrics, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, indent=2, ensure_ascii=False)
        if output_predictions:
            os.makedirs(os.path.dirname(output_predictions) or ".", exist_ok=True)
            sample.to_csv(output_predictions, index=False)

        print(f"[+] Accuracy: {accuracy:.4f} | Macro-F1: {macro_f1:.4f} | "
              f"Weighted-F1: {weighted_f1:.4f}")
        return payload, sample
    finally:
        for frame in (predictions, train, test, df):
            if frame is not None:
                try:
                    frame.unpersist()
                except Exception:
                    pass
        if owns_spark:
            spark.stop()


def load_lda_cross_validation(
    summary_path: str = "data/pipeline_analytics_summary.json",
    sweep_path: str = "data/lda_k_sweep.json",
):
    """Returns the production LDA CV block emitted by Stage 4b.

    The supervised pipeline artifact is the natural place to expose both
    model-selection tracks side by side: 3-fold logistic-regression
    ``CrossValidator`` (per corpus, below) and 3-fold unsupervised LDA CV
    (topic model). The production summary is preferred because it records the
    exact run that produced the Parquet lakehouse; the standalone k-sweep is a
    fallback for a fresh checkout before the pipeline is re-run.
    """
    import json
    candidates = (
        (summary_path, ("model_selection", "unsupervised_cross_validation")),
        (sweep_path, ("unsupervised_cross_validation",)),
    )
    for path, keys in candidates:
        if not os.path.exists(path):
            continue
        try:
            with open(path, "r", encoding="utf-8") as handle:
                payload = json.load(handle)
            block = payload
            for key in keys:
                block = block[key]
            if not isinstance(block, dict) or not block.get("enabled"):
                continue
            result = dict(block)
            result["source_artifact"] = path
            result["pipeline_stage"] = "src/spark_pipeline.py Stage 4b"
            result["model"] = "Latent Dirichlet Allocation (k=%s)" % result.get("k", "?")
            return result
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return {"enabled": False, "reason": "no production LDA CV artifact found"}


def load_lda_cross_validation_all():
    """Returns Stage-4b LDA CV for each production corpus."""
    return {
        "synthetic_6000": load_lda_cross_validation(),
        "reuters_10712": load_lda_cross_validation(
            summary_path="data/real_news/pipeline_analytics_summary.json",
            sweep_path="",
        ),
    }


def run_spark_ml_benchmarks(output_metrics: str = SPARK_OUTPUT_METRICS,
                            output_predictions: str = SPARK_OUTPUT_PREDICTIONS,
                            seed: int = 42):
    """Runs the same Spark MLlib Pipeline on synthetic and real Reuters corpora."""
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from src.spark_pipeline import init_spark_session

    spark = init_spark_session("NewsSparkMLBenchmarks")
    try:
        synthetic, synthetic_sample = run_spark_ml_pipeline(
            input_csv=SPARK_INPUT,
            dataset_label="synthetic_6000",
            dataset_provenance="Synthetic 6,000-article benchmark (12-column canonical schema)",
            min_category_support=MIN_CATEGORY_SUPPORT,
            seed=seed,
            spark=spark,
        )
        reuters, reuters_sample = run_spark_ml_pipeline(
            input_csv=DEFAULT_INPUT,
            dataset_label="reuters_10712",
            dataset_provenance="NLTK Reuters-21578 real newswire archive "
                               "(robust categories, min support >= 80)",
            min_category_support=MIN_CATEGORY_SUPPORT,
            seed=seed,
            spark=spark,
        )
    finally:
        spark.stop()

    combined = {
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "pipeline_stages": synthetic["pipeline_stages"],
        "feature_engineering": synthetic["feature_engineering"],
        "model": synthetic["model"],
        "corpora": {
            "synthetic_6000": synthetic,
            "reuters_10712": reuters,
        },
        "lda_cross_validation": load_lda_cross_validation_all(),
    }
    os.makedirs(os.path.dirname(output_metrics) or ".", exist_ok=True)
    with open(output_metrics, "w", encoding="utf-8") as fh:
        json.dump(combined, fh, indent=2, ensure_ascii=False)

    samples = pd.concat([synthetic_sample, reuters_sample], ignore_index=True)
    os.makedirs(os.path.dirname(output_predictions) or ".", exist_ok=True)
    samples.to_csv(output_predictions, index=False)

    print("\n" + "=" * 80)
    print("  SPARK MLLIB PIPELINE — CROSS-CORPUS COMPARISON")
    print("=" * 80)
    for key, payload in combined["corpora"].items():
        m = payload["metrics"]
        print(f"  {key:16s} | classes {payload['num_classes']:2d} | "
              f"accuracy {m['accuracy']:.4f} | macro-F1 {m['macro_f1']:.4f}")
    print(f"[+] Saved combined metrics to {output_metrics}")
    print(f"[+] Saved {len(samples)} prediction samples to {output_predictions}")
    return combined


def run_reuters_benchmark(input_path: str, min_support: int):
    """Runs the scikit-learn Reuters-21578 benchmark and writes its evidence."""
    print("=" * 80)
    print("  SUPERVISED GROUND-TRUTH CLASSIFIER (REUTERS-21578)")
    print("  Resolves Limitation #7: Ground-Truth Classification Macro-F1 Evaluation")
    print("=" * 80)

    df, categories = load_and_prep_corpus(input_path, min_support)
    summary_payload, cm, classes, model_results = train_and_evaluate(df)

    os.makedirs(os.path.dirname(OUTPUT_METRICS) or ".", exist_ok=True)
    with open(OUTPUT_METRICS, "w", encoding="utf-8") as f:
        json.dump(summary_payload, f, indent=2)
    print(f"[+] Saved metrics payload to {OUTPUT_METRICS}")

    plot_visualizations(cm, classes, model_results)
    print("\n✅ Supervised classification evaluation completed successfully!")
    print(f"[*] Best Model: {summary_payload['best_model']} | "
          f"Test Macro-F1: {summary_payload['best_test_macro_f1']:.4f}")
    return summary_payload


def main():
    parser = argparse.ArgumentParser(
        description="Supervised benchmarks: Reuters-21578 (scikit-learn) and "
                    "Spark MLlib Pipeline (synthetic corpus).")
    parser.add_argument("--input", default=DEFAULT_INPUT, help="Path to normalized Reuters CSV.")
    parser.add_argument("--min-support", type=int, default=MIN_CATEGORY_SUPPORT,
                        help="Minimum category support.")
    parser.add_argument("--spark-ml", action="store_true",
                        help="Run only the Spark MLlib Pipeline benchmark.")
    parser.add_argument("--all", action="store_true",
                        help="Run both the Reuters and Spark MLlib benchmarks.")
    args = parser.parse_args()

    if args.spark_ml:
        run_spark_ml_benchmarks()
    elif args.all:
        run_reuters_benchmark(args.input, args.min_support)
        run_spark_ml_benchmarks()
    else:
        run_reuters_benchmark(args.input, args.min_support)


if __name__ == "__main__":
    main()
