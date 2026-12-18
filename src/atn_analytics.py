"""Analytics, model evidence, explainability and temporal robustness for All the News.

The full 2.69M-row corpus is used for EDA and full-corpus aggregation.  VADER,
NMF and the supervised section classifier run on a deterministic stratified
sample whose article text is resolved from the immutable raw Parquet layer.
The processed layer stores metadata and hashes only, so the project never
creates a second multi-gigabyte text lake.

Outputs
-------
data/analytical/atn_sample.parquet             deterministic stratified sample
data/analytical/atn_sentiment.parquet          sampled VADER scores
data/analytical/atn_topics.parquet             sampled topic assignments
data/analytical/atn_section_predictions.parquet untouched-test predictions
data/analytical/atn_trending_articles.json     one trending article per section
data/evidence/atn_model_evidence.json          model comparison, metrics, SHAP, temporal checks
data/evidence/atn_topics_summary.json          topic terms and distributions
data/evidence/atn_sentiment_summary.json       sentiment aggregates
data/evidence/atn_patterns.json                automated pattern/anomaly detection

Run:
    python src/atn_analytics.py --rebuild-sample
    python src/atn_analytics.py --quick
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import tempfile
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import SGDClassifier
from sklearn.svm import LinearSVC
from sklearn.naive_bayes import ComplementNB
from sklearn.metrics import (
    accuracy_score,
    confusion_matrix,
    f1_score,
    log_loss,
    precision_recall_fscore_support,
)
from sklearn.model_selection import GroupShuffleSplit, StratifiedGroupKFold

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

PROCESSED_DIR = PROJECT_ROOT / "data" / "processed" / "atn_corpus"
ANALYTICAL_DIR = PROJECT_ROOT / "data" / "analytical"
EVIDENCE_DIR = PROJECT_ROOT / "data" / "evidence"
EDA_PATH = ANALYTICAL_DIR / "atn_eda.json"
SAMPLE_PATH = ANALYTICAL_DIR / "atn_sample.parquet"
SAMPLE_MANIFEST_PATH = ANALYTICAL_DIR / "atn_sample_manifest.json"
SENTIMENT_PATH = ANALYTICAL_DIR / "atn_sentiment.parquet"
TOPICS_PATH = ANALYTICAL_DIR / "atn_topics.parquet"
PREDICTIONS_PATH = ANALYTICAL_DIR / "atn_section_predictions.parquet"
TRENDING_PATH = ANALYTICAL_DIR / "atn_trending_articles.json"
MODEL_EVIDENCE_PATH = EVIDENCE_DIR / "atn_model_evidence.json"
TOPICS_SUMMARY_PATH = EVIDENCE_DIR / "atn_topics_summary.json"
SENTIMENT_SUMMARY_PATH = EVIDENCE_DIR / "atn_sentiment_summary.json"
PATTERNS_PATH = EVIDENCE_DIR / "atn_patterns.json"
RUN_PATH = EVIDENCE_DIR / "atn_analytics_run.json"

SEED = 42
MODEL_SECTIONS = (
    "Politics",
    "Business",
    "World",
    "Technology",
    "Sports",
    "Entertainment",
    "Health",
    "Science",
    "Lifestyle",
)
SAMPLE_COLUMNS = [
    "article_id",
    "source_record_id",
    "publisher",
    "publication_date",
    "publication_year",
    "publication_month",
    "section",
    "section_raw",
    "word_count",
    "title_content_hash",
    "dedup_key",
    "source_file",
]


# ---------------------------------------------------------------------------
# I/O helpers
# ---------------------------------------------------------------------------
def _read_json(path: Path, default: Any = None) -> Any:
    if not path.exists():
        return default
    return json.loads(path.read_text(encoding="utf-8"))


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")


def processed_dataset() -> ds.Dataset:
    if not PROCESSED_DIR.exists():
        raise FileNotFoundError(
            f"Processed index not found: {PROCESSED_DIR}. "
            "Run `python src/atn_integration.py` first."
        )
    return ds.dataset(str(PROCESSED_DIR), format="parquet")


def iter_processed(batch_size: int = 50_000, columns: list[str] | None = None):
    dataset = processed_dataset()
    for batch in dataset.to_batches(columns=columns or SAMPLE_COLUMNS, batch_size=batch_size):
        yield batch.to_pandas()


# ---------------------------------------------------------------------------
# Sampling and raw-text resolution
# ---------------------------------------------------------------------------
def _resolve_sample_text(selected: pd.DataFrame, max_text_chars: int) -> pd.DataFrame:
    """Join selected hashes to raw text with Spark, reading the corpus once."""
    from pyspark.sql import functions as F

    from src.atn_integration import (
        _clean_expr,
        _hash_expr,
        _title_norm_expr,
        raw_files,
        spark_session,
    )

    spark = spark_session("AllTheNewsSampleText")
    try:
        selected_files = [
            PROJECT_ROOT / str(name)
            for name in sorted(selected["source_file"].dropna().unique())
            if (PROJECT_ROOT / str(name)).exists()
        ]
        source_files = selected_files or raw_files()
        raw = spark.read.parquet(*[str(path) for path in source_files])
        hash_expr = _hash_expr(
            F.concat_ws("\x1f", _title_norm_expr("title"), _hash_expr(_clean_expr("article")))
        )
        text = raw.select(
            hash_expr.alias("title_content_hash"),
            _clean_expr("title").alias("title"),
            F.substring(_clean_expr("article"), 1, max_text_chars).alias("article_text"),
            F.trim(F.coalesce(F.col("url").cast("string"), F.lit(""))).alias("article_url"),
            F.trim(F.coalesce(F.col("author").cast("string"), F.lit(""))).alias("author"),
        )
        keys = spark.createDataFrame(
            selected[["title_content_hash"]].drop_duplicates().astype(str)
        )
        joined = (
            text.join(F.broadcast(keys), on="title_content_hash", how="inner")
            .dropDuplicates(["title_content_hash"])
        )
        temp_root = Path(tempfile.gettempdir()) / "opencode"
        temp_root.mkdir(parents=True, exist_ok=True)
        temp_dir = Path(tempfile.mkdtemp(prefix="atn-sample-text-", dir=temp_root))
        out = temp_dir / "out"
        joined.coalesce(8).write.mode("overwrite").option(
            "compression", "zstd"
        ).parquet(str(out))
        result = pq.read_table(out).to_pandas()
    finally:
        spark.stop()
        __import__("shutil").rmtree(temp_dir, ignore_errors=True)

    if result.empty:
        raise RuntimeError("Spark resolved zero sample texts; check the processed hashes.")
    return result


def build_sample(
    *,
    model_cap_per_class: int = 5_000,
    topic_target: int = 45_000,
    max_text_chars: int = 1_500,
    total_cap: int = 80_000,
    quick: bool = False,
) -> pd.DataFrame:
    """Build one deterministic, documented sample covering models and topics."""
    eda = _read_json(EDA_PATH, {})
    if not eda:
        raise FileNotFoundError(f"Missing {EDA_PATH}. Run `python src/atn_integration.py` first.")
    section_counts = eda.get("section_counts", {})
    total_rows = int(eda.get("rows_kept") or eda.get("layers", {}).get("processed_rows") or 0)
    if not total_rows:
        total_rows = processed_dataset().count_rows()
    if quick:
        model_cap_per_class = min(model_cap_per_class, 800)
        topic_target = min(topic_target, 3_000)
        total_cap = min(total_cap, 6_000)

    topic_step = max(1, total_rows // max(topic_target, 1))
    section_steps = {
        section: max(1, int(section_counts.get(section, 0)) // max(model_cap_per_class, 1))
        for section in MODEL_SECTIONS
    }
    section_seen: Counter = Counter()
    topic_counter = 0
    rows: list[pd.DataFrame] = []
    for frame in iter_processed():
        word_counts = frame["word_count"].fillna(0).to_numpy(dtype=np.int64)
        sections = frame["section"].fillna("Unknown").astype(str).to_numpy()
        usable = (word_counts >= 50) & np.isin(sections, MODEL_SECTIONS)
        keep = np.zeros(len(frame), dtype=bool)

        topic_positions = topic_counter + np.cumsum(usable)
        keep |= usable & ((topic_positions - 1) % topic_step == 0)
        topic_counter += int(usable.sum())

        for section, step in section_steps.items():
            mask = usable & (sections == section)
            if not mask.any():
                continue
            positions = section_seen[section] + np.cumsum(mask)
            keep |= mask & ((positions - 1) % step == 0)
            section_seen[section] += int(mask.sum())

        if keep.any():
            rows.append(frame.loc[keep].copy())
    if not rows:
        raise RuntimeError("No rows selected for the analytical sample.")
    selected = pd.concat(rows, ignore_index=True)
    selected = selected.drop_duplicates(subset=["title_content_hash"]).reset_index(drop=True)
    if len(selected) > total_cap:
        selected = selected.sample(n=total_cap, random_state=SEED).reset_index(drop=True)

    print(f"[analytics] resolving raw text for {len(selected):,} sampled rows", flush=True)
    text = _resolve_sample_text(selected, max_text_chars)
    sample = selected.merge(text, on="title_content_hash", how="inner")
    sample["author"] = sample["author"].fillna("").replace("", "Unknown Author")
    sample["article_url"] = sample["article_url"].fillna("")
    sample = sample.drop_duplicates(subset=["title_content_hash"]).reset_index(drop=True)
    sample = sample.sample(frac=1.0, random_state=SEED).reset_index(drop=True)

    columns = [
        "article_id",
        "title",
        "article_text",
        "author",
        "publisher",
        "publication_date",
        "publication_year",
        "publication_month",
        "section",
        "section_raw",
        "article_url",
        "title_content_hash",
        "dedup_key",
        "word_count",
        "source_file",
    ]
    sample = sample[columns]
    sample.to_parquet(SAMPLE_PATH, index=False, compression="zstd")
    manifest = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "seed": SEED,
        "quick": bool(quick),
        "corpus_rows": int(total_rows),
        "sample_rows": int(len(sample)),
        "model_cap_per_class": int(model_cap_per_class),
        "topic_target": int(topic_target),
        "max_text_chars": int(max_text_chars),
        "total_cap": int(total_cap),
        "rule": (
            "Deterministic systematic sampling over the complete deduplicated metadata "
            "index: every k-th usable row for the topic sample plus every k-th row per "
            "canonical section for the supervised sample. Article text is then resolved "
            "from the raw Parquet layer and capped. Full-corpus aggregates remain in "
            "data/analytical/atn_eda.json; the sample is used only for VADER, NMF and "
            "the linear classifier."
        ),
        "section_counts": {
            str(key): int(value)
            for key, value in sample["section"].value_counts().sort_index().items()
        },
        "publisher_count": int(sample["publisher"].nunique()),
        "year_counts": {
            str(key): int(value)
            for key, value in sample["publication_year"].fillna(0).astype(int).value_counts().sort_index().items()
        },
        "text_chars_total": int(sample["article_text"].str.len().sum()),
        "source": "raw text resolved on demand; processed layer stores no article text",
    }
    _write_json(SAMPLE_MANIFEST_PATH, manifest)
    print(f"[analytics] sample rows={len(sample):,} -> {SAMPLE_PATH}", flush=True)
    return sample


def _sample_is_current(eda: dict[str, Any]) -> bool:
    if not SAMPLE_PATH.exists():
        return False
    manifest = _read_json(SAMPLE_MANIFEST_PATH, {})
    if manifest.get("quick"):
        return False
    corpus_rows = int(manifest.get("corpus_rows") or 0)
    expected = int(eda.get("rows_kept") or eda.get("layers", {}).get("processed_rows") or 0)
    return bool(corpus_rows and expected and corpus_rows == expected)


# ---------------------------------------------------------------------------
# Sentiment
# ---------------------------------------------------------------------------
def compute_sentiment(sample: pd.DataFrame, limit: int | None = None) -> tuple[pd.DataFrame, dict[str, Any]]:
    from nltk.sentiment.vader import SentimentIntensityAnalyzer

    analyzer = SentimentIntensityAnalyzer()
    frame = sample.head(limit).copy() if limit else sample.copy()
    compounds: list[float] = []
    positives: list[float] = []
    negatives: list[float] = []
    neutrals: list[float] = []
    started = time.perf_counter()
    for i, (title, body) in enumerate(zip(frame["title"].fillna(""), frame["article_text"].fillna(""))):
        text = f"{title}. {str(body)[:1200]}"
        scores = analyzer.polarity_scores(text)
        compounds.append(scores["compound"])
        positives.append(scores["pos"])
        negatives.append(scores["neg"])
        neutrals.append(scores["neu"])
        if (i + 1) % 10000 == 0:
            print(f"[analytics] sentiment {i + 1:,}/{len(frame):,}", flush=True)
    frame["sentiment_compound"] = compounds
    frame["sentiment_positive"] = positives
    frame["sentiment_negative"] = negatives
    frame["sentiment_neutral"] = neutrals
    frame["sentiment_label"] = np.where(
        frame["sentiment_compound"] >= 0.05,
        "positive",
        np.where(frame["sentiment_compound"] <= -0.05, "negative", "neutral"),
    )
    frame[
        [
            "article_id",
            "title",
            "publisher",
            "publication_date",
            "publication_year",
            "section",
            "word_count",
            "article_url",
            "sentiment_compound",
            "sentiment_positive",
            "sentiment_negative",
            "sentiment_neutral",
            "sentiment_label",
        ]
    ].to_parquet(SENTIMENT_PATH, index=False, compression="zstd")

    def aggregate(group: str) -> list[dict[str, Any]]:
        output = []
        for key, part in frame.groupby(group, dropna=False):
            values = part["sentiment_compound"].astype(float)
            n = len(values)
            mean = float(values.mean())
            std = float(values.std(ddof=1)) if n > 1 else 0.0
            ci = 1.96 * std / math.sqrt(n) if n > 1 else 0.0
            output.append(
                {
                    group: str(key),
                    "articles": int(n),
                    "mean_compound": round(mean, 4),
                    "ci95_low": round(mean - ci, 4),
                    "ci95_high": round(mean + ci, 4),
                    "positive_share_pct": round(float((part["sentiment_label"] == "positive").mean() * 100), 2),
                    "neutral_share_pct": round(float((part["sentiment_label"] == "neutral").mean() * 100), 2),
                    "negative_share_pct": round(float((part["sentiment_label"] == "negative").mean() * 100), 2),
                }
            )
        return sorted(output, key=lambda row: -row["articles"])

    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "method": "NLTK VADER compound score on title + first 1,200 characters of the article body.",
        "sample_rows": int(len(frame)),
        "corpus_rows_eda": int(_read_json(EDA_PATH, {}).get("rows_kept", 0) or 0),
        "sample_rule": (
            f"All {len(frame):,} rows of the deterministic stratified sample; "
            "the sample is spread across the complete processed corpus."
        ),
        "runtime_seconds": round(time.perf_counter() - started, 2),
        "overall": {
            "mean_compound": round(float(frame["sentiment_compound"].mean()), 4),
            "positive_share_pct": round(float((frame["sentiment_label"] == "positive").mean() * 100), 2),
            "neutral_share_pct": round(float((frame["sentiment_label"] == "neutral").mean() * 100), 2),
            "negative_share_pct": round(float((frame["sentiment_label"] == "negative").mean() * 100), 2),
        },
        "by_year": aggregate("publication_year"),
        "by_publication": aggregate("publisher")[:30],
        "by_section": aggregate("section"),
    }
    _write_json(SENTIMENT_SUMMARY_PATH, summary)
    print(f"[analytics] sentiment summary -> {SENTIMENT_SUMMARY_PATH}", flush=True)
    return frame, summary


# ---------------------------------------------------------------------------
# Topic modelling
# ---------------------------------------------------------------------------
def compute_topics(sample: pd.DataFrame, n_topics: int = 10, quick: bool = False) -> tuple[pd.DataFrame, dict[str, Any]]:
    from sklearn.decomposition import MiniBatchNMF

    frame = sample.copy()
    frame["_text"] = (
        frame["title"].fillna("").astype(str)
        + ". "
        + frame["article_text"].fillna("").astype(str).str.slice(0, 1800)
    )
    vectorizer = TfidfVectorizer(
        max_features=15_000 if quick else 30_000,
        min_df=3 if quick else 5,
        max_df=0.6,
        stop_words="english",
        ngram_range=(1, 1),
        sublinear_tf=True,
        strip_accents="unicode",
        dtype=np.float32,
    )
    started = time.perf_counter()
    matrix = vectorizer.fit_transform(frame["_text"])
    print(f"[analytics] topic tf-idf shape={matrix.shape} nnz={matrix.nnz:,}", flush=True)
    model = MiniBatchNMF(
        n_components=n_topics,
        batch_size=4096,
        max_iter=60 if quick else 140,
        random_state=SEED,
        init="nndsvda",
        beta_loss="frobenius",
    )
    model.fit(matrix)
    weights = model.transform(matrix)
    assignments = weights.argmax(axis=1)
    terms = np.array(vectorizer.get_feature_names_out())
    components = model.components_
    topic_terms = []
    for topic_id in range(n_topics):
        top_idx = np.argsort(-components[topic_id])[:15]
        topic_terms.append(
            {
                "topic_id": topic_id,
                "top_terms": [str(terms[i]) for i in top_idx],
                "weights": [round(float(components[topic_id, i]), 5) for i in top_idx],
                "label": " / ".join(str(terms[i]) for i in top_idx[:3]).title(),
            }
        )
    frame["topic_id"] = assignments.astype(int)
    frame["topic_prob"] = weights.max(axis=1).astype(float)
    frame["topic_label"] = frame["topic_id"].map({item["topic_id"]: item["label"] for item in topic_terms})
    output = frame[
        [
            "article_id",
            "title",
            "publisher",
            "publication_date",
            "publication_year",
            "section",
            "word_count",
            "topic_id",
            "topic_label",
            "topic_prob",
        ]
    ].copy()
    output.to_parquet(TOPICS_PATH, index=False, compression="zstd")

    def distribution(group: str, limit: int | None = None) -> list[dict[str, Any]]:
        table = (
            output.groupby(group)
            .size()
            .reset_index(name="articles")
            .sort_values(["articles"], ascending=False)
        )
        rows = []
        for _, row in table.iterrows():
            key = str(row[group])
            if group == "topic_id":
                key_int = int(row[group])
                label = next(item["label"] for item in topic_terms if item["topic_id"] == key_int)
                rows.append(
                    {
                        "topic_id": key_int,
                        "topic_label": label,
                        "articles": int(row["articles"]),
                        "share_pct": round(int(row["articles"]) / len(output) * 100, 2),
                    }
                )
            else:
                rows.append(
                    {
                        group: key,
                        "articles": int(row["articles"]),
                        "share_pct": round(int(row["articles"]) / len(output) * 100, 2),
                    }
                )
        if limit:
            return rows[:limit]
        return rows

    section_topic = (
        output.groupby(["section", "topic_id"])
        .size()
        .reset_index(name="articles")
    )
    section_topic["topic_id"] = section_topic["topic_id"].astype(int)
    section_topic["articles"] = section_topic["articles"].astype(int)
    section_topic["topic_label"] = section_topic["topic_id"].map(
        {item["topic_id"]: item["label"] for item in topic_terms}
    )
    section_topic["share_pct"] = (
        section_topic["articles"] / len(output) * 100
    ).round(2)

    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "method": "TF-IDF (unigrams, sublinear tf) + MiniBatchNMF",
        "n_topics": n_topics,
        "sample_rows": int(len(output)),
        "corpus_rows_eda": int(_read_json(EDA_PATH, {}).get("rows_kept", 0) or 0),
        "sample_rule": (
            "Deterministic stratified analytical sample drawn from the complete processed corpus; "
            "the full corpus is used for EDA and aggregation."
        ),
        "vocabulary_size": int(matrix.shape[1]),
        "runtime_seconds": round(time.perf_counter() - started, 2),
        "topics": topic_terms,
        "topic_distribution": distribution("topic_id"),
        "by_year": distribution("publication_year"),
        "by_publication": distribution("publisher", limit=200),
        "by_section": section_topic.sort_values(
            ["section", "articles"], ascending=[True, False]
        ).to_dict(orient="records"),
        "dominant_topic_share": [
            {
                "topic_id": int(k),
                "topic_label": next(item["label"] for item in topic_terms if item["topic_id"] == int(k)),
                "articles": int(v),
                "share_pct": round(int(v) / len(output) * 100, 2),
            }
            for k, v in output["topic_id"].value_counts().sort_index().items()
        ],
    }
    _write_json(TOPICS_SUMMARY_PATH, summary)
    print(f"[analytics] topics summary -> {TOPICS_SUMMARY_PATH}", flush=True)
    return output, summary


# ---------------------------------------------------------------------------
# Section classifier
# ---------------------------------------------------------------------------
def _texts(frame: pd.DataFrame, limit_chars: int = 1500) -> list[str]:
    return (
        frame["title"].fillna("").astype(str)
        + ". "
        + frame["article_text"].fillna("").astype(str).str.slice(0, limit_chars)
    ).tolist()


def _group_keys(frame: pd.DataFrame) -> np.ndarray:
    return frame["dedup_key"].fillna("").astype(str).to_numpy()


def _metrics(y_true, y_pred, labels: list[str]) -> dict[str, Any]:
    precision, recall, f1, support = precision_recall_fscore_support(
        y_true, y_pred, labels=labels, zero_division=0
    )
    return {
        "accuracy": round(float(accuracy_score(y_true, y_pred)), 4),
        "macro_precision": round(float(np.mean(precision)), 4),
        "macro_recall": round(float(np.mean(recall)), 4),
        "macro_f1": round(float(np.mean(f1)), 4),
        "weighted_precision": round(float(precision_recall_fscore_support(
            y_true, y_pred, labels=labels, average="weighted", zero_division=0
        )[0]), 4),
        "weighted_recall": round(float(precision_recall_fscore_support(
            y_true, y_pred, labels=labels, average="weighted", zero_division=0
        )[1]), 4),
        "weighted_f1": round(float(f1_score(y_true, y_pred, labels=labels, average="weighted", zero_division=0)), 4),
        "test_rows": int(len(y_true)),
        "per_class": {
            label: {
                "precision": round(float(precision[i]), 4),
                "recall": round(float(recall[i]), 4),
                "f1": round(float(f1[i]), 4),
                "support": int(support[i]),
            }
            for i, label in enumerate(labels)
        },
    }


def _fit_tfidf(train_texts, test_texts, quick: bool) -> tuple[TfidfVectorizer, Any, Any]:
    vectorizer = TfidfVectorizer(
        max_features=12_000 if quick else 40_000,
        ngram_range=(1, 2),
        min_df=2 if quick else 4,
        max_df=0.7,
        sublinear_tf=True,
        strip_accents="unicode",
        stop_words="english",
        dtype=np.float32,
    )
    train_matrix = vectorizer.fit_transform(train_texts)
    test_matrix = vectorizer.transform(test_texts)
    return vectorizer, train_matrix, test_matrix


def _feature_importance(vectorizer: TfidfVectorizer, model, labels: list[str], top_n: int = 20) -> dict[str, Any]:
    terms = vectorizer.get_feature_names_out()
    coef = model.coef_
    if coef.shape[0] == 1 and len(labels) == 2:
        coef = np.vstack([-coef[0], coef[0]])
    result = {}
    for class_index, label in enumerate(labels):
        weights = coef[class_index]
        positive = np.argsort(-weights)[:top_n]
        negative = np.argsort(weights)[:top_n]
        result[label] = {
            "positive": [
                {"term": str(terms[i]), "weight": round(float(weights[i]), 5)} for i in positive
            ],
            "negative": [
                {"term": str(terms[i]), "weight": round(float(weights[i]), 5)} for i in negative
            ],
        }
    return result


def _linear_shap(
    vectorizer: TfidfVectorizer,
    model,
    train_matrix,
    test_matrix,
    test_labels: list[str],
    predictions: np.ndarray,
    probabilities: np.ndarray,
    frame: pd.DataFrame,
    max_samples: int = 300,
    local_examples: int = 5,
) -> dict[str, Any]:
    n = min(max_samples, test_matrix.shape[0])
    X = test_matrix[:n].toarray().astype(np.float64)
    mean_train = np.asarray(train_matrix.mean(axis=0)).ravel()
    coef = np.asarray(model.coef_, dtype=np.float64)
    intercept = np.asarray(model.intercept_, dtype=np.float64)
    terms = vectorizer.get_feature_names_out()
    classes = list(getattr(model, "classes_", test_labels))
    class_index = {label: index for index, label in enumerate(classes)}
    pred = np.array([class_index.get(str(label), 0) for label in predictions[:n]], dtype=int)
    if coef.shape[0] == 1:
        coef = np.vstack([-coef[0], coef[0]])
    if intercept.shape[0] == 1:
        intercept = np.array([-intercept[0], intercept[0]])
    phi = coef[pred] * (X - mean_train[None, :])
    base = intercept[pred] + coef[pred] @ mean_train
    actual = np.asarray(model.decision_function(X), dtype=np.float64)
    actual = actual[np.arange(n), pred] if actual.ndim > 1 else actual
    additivity = np.abs(base + phi.sum(axis=1) - actual)
    mean_abs = np.mean(np.abs(phi), axis=0)
    top_idx = np.argsort(-mean_abs)[:25]
    global_features = [
        {
            "term": str(terms[i]),
            "mean_abs_shap": round(float(mean_abs[i]), 6),
            "coefficient": round(float(np.mean(coef[:, i])), 6),
        }
        for i in top_idx
    ]

    examples = []
    for i in range(min(local_examples, n)):
        row_phi = phi[i]
        pos = [int(k) for k in np.argsort(-row_phi) if row_phi[k] > 0][:8]
        neg = [int(k) for k in np.argsort(row_phi) if row_phi[k] < 0][:5]
        row = frame.iloc[i]
        examples.append(
            {
                "article_id": str(row["article_id"]),
                "title": str(row["title"]),
                "true_section": test_labels[i],
                "predicted_section": str(classes[int(pred[i])]),
                "correct": bool(str(pred[i]) == test_labels[i]),
                "confidence": round(float(probabilities[i].max()), 4),
                "base_value": round(float(base[i]), 4),
                "predicted_score": round(float(actual[i]), 4),
                "shap_sum_error": round(float(additivity[i]), 8),
                "top_positive": [
                    {"term": str(terms[k]), "shap_value": round(float(row_phi[k]), 5), "tfidf": round(float(X[i, k]), 4)}
                    for k in pos
                ],
                "top_negative": [
                    {"term": str(terms[k]), "shap_value": round(float(row_phi[k]), 5), "tfidf": round(float(X[i, k]), 4)}
                    for k in neg
                ],
            }
        )
    return {
        "method": "Exact interventional Linear SHAP for the fitted linear classifier (no surrogate).",
        "explained_samples": int(n),
        "mean_abs_additivity_error": round(float(additivity.mean()), 10),
        "max_abs_additivity_error": round(float(additivity.max()), 10),
        "global_top_features": global_features,
        "local_examples": examples,
    }


def train_section_model(sample: pd.DataFrame, quick: bool = False) -> dict[str, Any]:
    frame = sample[sample["section"].isin(MODEL_SECTIONS)].copy()
    frame = frame[frame["word_count"] >= 50].copy()
    if quick:
        frame = frame.groupby("section", group_keys=False).head(700)
    counts = frame["section"].value_counts()
    labels = [label for label in MODEL_SECTIONS if counts.get(label, 0) >= (50 if quick else 300)]
    frame = frame[frame["section"].isin(labels)].reset_index(drop=True)
    groups = _group_keys(frame)
    splitter = GroupShuffleSplit(n_splits=1, test_size=0.2, random_state=SEED)
    train_idx, test_idx = next(splitter.split(frame, groups=groups))
    train, test = frame.iloc[train_idx].reset_index(drop=True), frame.iloc[test_idx].reset_index(drop=True)
    overlap = set(groups[train_idx]) & set(groups[test_idx])
    if overlap:
        raise RuntimeError(f"Group leakage detected: {len(overlap)} groups cross the split")

    # Keep the test split untouched until the single final evaluation. Candidate
    # selection uses a group-disjoint validation slice carved out of train only.
    train_groups = _group_keys(train)
    validation_splitter = GroupShuffleSplit(
        n_splits=1, test_size=0.2, random_state=SEED + 100
    )
    fit_idx, validation_idx = next(
        validation_splitter.split(train, groups=train_groups)
    )
    validation_overlap = set(train_groups[fit_idx]) & set(train_groups[validation_idx])
    if validation_overlap:
        raise RuntimeError(
            f"Group leakage detected: {len(validation_overlap)} groups cross the "
            "fit/validation split"
        )
    train_fit = train.iloc[fit_idx].reset_index(drop=True)
    validation = train.iloc[validation_idx].reset_index(drop=True)

    def candidate_models() -> dict[str, Any]:
        return {
            "SGD logistic (log-loss)": SGDClassifier(
                loss="log_loss", alpha=1e-5, max_iter=30 if not quick else 15,
                tol=1e-4, random_state=SEED, average=False,
            ),
            "Linear SVM": LinearSVC(
                C=1.0, max_iter=4000 if not quick else 1000, random_state=SEED
            ),
            "Complement Naive Bayes": ComplementNB(alpha=0.3),
        }

    started = time.perf_counter()
    fit_texts, validation_texts = _texts(train_fit), _texts(validation)
    selection_vectorizer, X_fit, X_validation = _fit_tfidf(
        fit_texts, validation_texts, quick
    )
    y_fit = train_fit["section"].to_numpy()
    y_validation = validation["section"].to_numpy()

    comparison = []
    for name, model in candidate_models().items():
        fit_start = time.perf_counter()
        model.fit(X_fit, y_fit)
        prediction = model.predict(X_validation)
        metrics = _metrics(y_validation, prediction, labels)
        comparison.append(
            {
                "model": name,
                "fit_seconds": round(time.perf_counter() - fit_start, 2),
                "validation_accuracy": metrics["accuracy"],
                "validation_macro_f1": metrics["macro_f1"],
                "validation_weighted_f1": metrics["weighted_f1"],
                "validation_rows": int(len(validation)),
            }
        )
    # The final model must be linear so that exact Linear SHAP is available.
    # ComplementNB remains in the comparison table but cannot be the final
    # explainable model because it has no coefficient matrix.
    explainable = [
        row for row in comparison
        if row["model"] in {"SGD logistic (log-loss)", "Linear SVM"}
    ]
    final_name = max(
        explainable,
        key=lambda row: (row["validation_macro_f1"], row["validation_accuracy"]),
    )["model"]

    # Refit the selected model on the full training split, then evaluate once on
    # the untouched test split.
    train_texts, test_texts = _texts(train), _texts(test)
    vectorizer, X_train, X_test = _fit_tfidf(train_texts, test_texts, quick)
    y_train, y_test = train["section"].to_numpy(), test["section"].to_numpy()
    final_model = candidate_models()[final_name]
    final_model.fit(X_train, y_train)
    y_pred = final_model.predict(X_test)
    final_metrics = _metrics(y_test, y_pred, labels)
    if hasattr(final_model, "predict_proba"):
        raw_probabilities = final_model.predict_proba(X_test)
    else:
        decision = np.asarray(final_model.decision_function(X_test), dtype=np.float64)
        if decision.ndim == 1:
            decision = np.column_stack([-decision, decision])
        raw_probabilities = np.exp(decision - decision.max(axis=1, keepdims=True))
        raw_probabilities = raw_probabilities / raw_probabilities.sum(axis=1, keepdims=True)
    model_classes = list(getattr(final_model, "classes_", labels))
    if hasattr(final_model, "predict_proba"):
        final_metrics["log_loss"] = round(
            float(log_loss(y_test, raw_probabilities, labels=model_classes)), 4
        )
    probabilities = raw_probabilities[:, [model_classes.index(label) for label in labels]]
    final_metrics["mean_confidence"] = round(float(probabilities.max(axis=1).mean()), 4)

    cm = confusion_matrix(y_test, y_pred, labels=labels)
    top_confusions = []
    for i, true_label in enumerate(labels):
        for j, pred_label in enumerate(labels):
            if i != j and cm[i, j] > 0:
                top_confusions.append(
                    {"true": true_label, "predicted": pred_label, "count": int(cm[i, j])}
                )
    top_confusions = sorted(top_confusions, key=lambda row: -row["count"])[:10]

    test_output = test[
        [
            "article_id", "title", "publisher", "publication_date", "publication_year",
            "section", "word_count", "article_url",
        ]
    ].copy()
    test_output["predicted_section"] = y_pred
    test_output["confidence"] = probabilities.max(axis=1)
    test_output["correct"] = (test_output["section"] == test_output["predicted_section"]).astype(int)
    test_output.to_parquet(PREDICTIONS_PATH, index=False, compression="zstd")

    importance = _feature_importance(vectorizer, final_model, labels)
    shap = _linear_shap(
        vectorizer, final_model, X_train, X_test, y_test.tolist(), y_pred,
        probabilities, test.reset_index(drop=True),
        max_samples=150 if quick else 300,
    )

    cv_rows = []
    cv_frame = frame.groupby("section", group_keys=False).head(5000 if not quick else 500)
    cv_groups = _group_keys(cv_frame)
    n_splits = 3 if len(cv_frame) >= 300 else 2
    cv = StratifiedGroupKFold(n_splits=n_splits, shuffle=True, random_state=SEED)
    cv_scores = {"SGD logistic (log-loss)": [], "Linear SVM": []}
    for fold, (tr, te) in enumerate(cv.split(cv_frame, cv_frame["section"], cv_groups)):
        cv_vec, cv_train, cv_test = _fit_tfidf(_texts(cv_frame.iloc[tr]), _texts(cv_frame.iloc[te]), quick)
        for name, model in (
            ("SGD logistic (log-loss)", SGDClassifier(loss="log_loss", alpha=1e-5, max_iter=20, random_state=SEED)),
            ("Linear SVM", LinearSVC(C=1.0, max_iter=2000, random_state=SEED)),
        ):
            model.fit(cv_train, cv_frame.iloc[tr]["section"].to_numpy())
            prediction = model.predict(cv_test)
            cv_scores[name].append(float(f1_score(
                cv_frame.iloc[te]["section"], prediction, average="weighted", zero_division=0
            )))
        print(f"[analytics] CV fold {fold + 1}/{n_splits} complete", flush=True)
    for name, scores in cv_scores.items():
        cv_rows.append(
            {
                "model": name,
                "cv_folds": n_splits,
                "cv_weighted_f1_mean": round(float(np.mean(scores)), 4),
                "cv_weighted_f1_std": round(float(np.std(scores)), 4),
            }
        )

    temporal = {}
    temporal_train = frame[frame["publication_year"].isin([2016, 2017, 2018])]
    temporal_test = frame[frame["publication_year"].isin([2019, 2020])]
    if len(temporal_train) >= 200 and len(temporal_test) >= 100:
        temp_vec, temp_train, temp_test = _fit_tfidf(_texts(temporal_train), _texts(temporal_test), quick)
        temp_model = SGDClassifier(loss="log_loss", alpha=1e-5, max_iter=25, random_state=SEED)
        temp_model.fit(temp_train, temporal_train["section"].to_numpy())
        temp_pred = temp_model.predict(temp_test)
        temp_metrics = _metrics(temporal_test["section"].to_numpy(), temp_pred, labels)
        temporal = {
            "train_years": [2016, 2017, 2018],
            "test_years": [2019, 2020],
            "train_rows": int(len(temporal_train)),
            "test_rows": int(len(temporal_test)),
            "accuracy": temp_metrics["accuracy"],
            "macro_f1": temp_metrics["macro_f1"],
            "weighted_f1": temp_metrics["weighted_f1"],
            "accuracy_delta_vs_random_split": round(temp_metrics["accuracy"] - final_metrics["accuracy"], 4),
            "macro_f1_delta_vs_random_split": round(temp_metrics["macro_f1"] - final_metrics["macro_f1"], 4),
        }

    if not quick:
        model_dir = ANALYTICAL_DIR / "atn_section_model"
        model_dir.mkdir(parents=True, exist_ok=True)
        joblib.dump(final_model, model_dir / "model.joblib", compress=3)
        joblib.dump(vectorizer, model_dir / "vectorizer.joblib", compress=3)

    eda = _read_json(EDA_PATH, {})
    evidence = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "generated_by": "src/atn_analytics.py",
        "dataset": "All the News 2.1",
        "task": "Canonical section classification",
        "corpus_rows_eda": int(eda.get("rows_kept", 0) or 0),
        "labels": labels,
        "model_card": {
            "final_model": final_name,
            "feature_space": "TF-IDF word unigrams+bigrams",
            "max_features": int(X_train.shape[1]),
            "train_rows": int(len(train)),
            "fit_rows": int(len(train_fit)),
            "validation_rows": int(len(validation)),
            "test_rows": int(len(test)),
            "train_groups": int(len(set(groups[train_idx]))),
            "fit_groups": int(len(set(train_groups[fit_idx]))),
            "validation_groups": int(len(set(train_groups[validation_idx]))),
            "test_groups": int(len(set(groups[test_idx]))),
            "group_overlap": int(len(overlap)),
            "validation_group_overlap": int(len(validation_overlap)),
            "selection_metric": "validation macro-F1 (tie-break: validation accuracy)",
            "split": (
                "GroupShuffleSplit on dedup_key. Candidate models are fitted on a "
                "fit slice and compared on a group-disjoint validation slice; the "
                "test split stays untouched until the single final evaluation."
            ),
            "text_used": "Title + first 1,500 characters of article body.",
            "sampling_note": (
                f"The classifier is trained and tested on a deterministic stratified sample "
                f"of {len(frame):,} rows (cap per section). The complete "
                f"{int(eda.get('rows_kept', 0) or 0):,}-row deduplicated corpus is used for "
                "EDA/aggregation and remains on disk."
            ),
            "runtime_seconds": round(time.perf_counter() - started, 2),
        },
        "validation_comparison": comparison,
        "cross_validation": cv_rows,
        "final_test_performance": final_metrics,
        "confusion_matrix": {"labels": labels, "matrix": cm.astype(int).tolist()},
        "top_confusions": top_confusions,
        "global_feature_importance": importance,
        "shap": shap,
        "temporal_robustness": temporal,
        "caveats": [
            "Sections are publisher-provided and noisy; most All the News rows have no section and are excluded from supervised training.",
            "The sample is stratified by section and capped, so class balance in the sample is not the corpus class balance.",
            "Temporal holdout uses publication year; All the News spans 2016-2020 and the 2019-2020 slice is smaller.",
        ],
    }
    _write_json(MODEL_EVIDENCE_PATH, evidence)
    print(f"[analytics] model evidence -> {MODEL_EVIDENCE_PATH}", flush=True)
    return evidence


# ---------------------------------------------------------------------------
# Trending and patterns
# ---------------------------------------------------------------------------
def trending_articles(sentiment: pd.DataFrame, topics: pd.DataFrame) -> dict[str, Any]:
    frame = sentiment.merge(
        topics[["article_id", "topic_id", "topic_label"]], on="article_id", how="left"
    )
    frame["date"] = pd.to_datetime(frame["publication_date"], errors="coerce")
    frame["recency_rank"] = frame["date"].rank(pct=True, method="average")
    frame["length_rank"] = frame["word_count"].rank(pct=True, method="average")
    frame["trend_score"] = (
        0.50 * frame["recency_rank"].fillna(0)
        + 0.30 * frame["sentiment_compound"].abs()
        + 0.20 * frame["length_rank"].fillna(0)
    )
    selected = []
    for section, part in frame.groupby("section"):
        row = part.sort_values("trend_score", ascending=False).iloc[0]
        selected.append(
            {
                "section": str(section),
                "article_id": str(row["article_id"]),
                "title": str(row["title"]),
                "publisher": str(row["publisher"]),
                "publication_date": str(row["publication_date"]),
                "article_url": str(row.get("article_url", "")),
                "word_count": int(row["word_count"]),
                "sentiment_compound": round(float(row["sentiment_compound"]), 4),
                "topic_label": str(row.get("topic_label", "")),
                "trend_score": round(float(row["trend_score"]), 4),
            }
        )
    selected = sorted(selected, key=lambda row: -row["trend_score"])
    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "method": (
            "Transparent trending proxy: 0.50 * recency percentile + 0.30 * |VADER compound| "
            "+ 0.20 * article-length percentile. No engagement data exists in the corpus."
        ),
        "one_per_section": selected,
    }
    _write_json(TRENDING_PATH, payload)
    return payload


def detect_patterns(eda: dict[str, Any], sentiment: dict[str, Any], topics: dict[str, Any]) -> dict[str, Any]:
    month_counts = eda.get("month_counts", {})
    monthly = sorted(
        (key, int(value)) for key, value in month_counts.items() if key != "(missing)"
    )
    values = np.array([value for _, value in monthly], dtype=float)
    z_scores = []
    for i, (month, value) in enumerate(monthly):
        history = values[max(0, i - 6) : i]
        if len(history) >= 3 and history.std() > 0:
            z = (value - history.mean()) / history.std()
            z_scores.append({"month": month, "articles": int(value), "trailing_z": round(float(z), 3)})
    spikes = sorted(z_scores, key=lambda row: -abs(row["trailing_z"]))[:10]

    publication_counts = eda.get("publication_counts", {})
    total = sum(publication_counts.values()) or 1
    hhi = sum((count / total) ** 2 for count in publication_counts.values())
    top_publications = sorted(publication_counts.items(), key=lambda kv: -kv[1])[:5]

    year_section = eda.get("year_section_counts", {})
    section_by_year: dict[str, Counter] = defaultdict(Counter)
    for key, value in year_section.items():
        year, _, section = key.partition("||")
        section_by_year[year][section] += int(value)
    years = sorted(section_by_year)
    shifts = []
    if len(years) >= 2:
        first, last = years[0], years[-1]
        first_total, last_total = sum(section_by_year[first].values()) or 1, sum(section_by_year[last].values()) or 1
        for section in set(section_by_year[first]) | set(section_by_year[last]):
            first_share = section_by_year[first][section] / first_total * 100
            last_share = section_by_year[last][section] / last_total * 100
            shifts.append(
                {
                    "section": section,
                    "first_year": first,
                    "last_year": last,
                    "first_share_pct": round(first_share, 2),
                    "last_share_pct": round(last_share, 2),
                    "delta_pp": round(last_share - first_share, 2),
                }
            )

    sentiment_years = {row["publication_year"]: row for row in sentiment.get("by_year", [])}
    sent_rows = [
        {
            "year": year,
            "mean_compound": row["mean_compound"],
            "positive_share_pct": row["positive_share_pct"],
            "articles": row["articles"],
        }
        for year, row in sorted(sentiment_years.items())
    ]

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "method": "Transparent statistical scans over full-corpus EDA aggregates and sampled sentiment/topic outputs.",
        "monthly_volume_spikes": spikes,
        "publication_concentration": {
            "hhi": round(hhi, 5),
            "interpretation": (
                "HHI near 1 means one publisher dominates; lower values mean a more distributed corpus."
            ),
            "top_publications": [
                {"publisher": name, "articles": int(count), "share_pct": round(count / total * 100, 2)}
                for name, count in top_publications
            ],
        },
        "section_share_shifts": sorted(shifts, key=lambda row: -abs(row["delta_pp"]))[:12],
        "sentiment_by_year": sent_rows,
        "duplicate_rate_by_publication": {
            name: round(count / max(publication_counts.get(name, 0), 1) * 100, 2)
            for name, count in sorted(
                eda.get("duplicate_by_publication", {}).items(), key=lambda kv: -kv[1]
            )[:15]
        },
        "topic_headline": topics.get("dominant_topic_share", [])[:5],
    }


# ---------------------------------------------------------------------------
# Storage manifest refresh
# ---------------------------------------------------------------------------
MANIFEST_PATH = EVIDENCE_DIR / "atn_integration_manifest.json"


def _directory_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(item.stat().st_size for item in path.rglob("*") if item.is_file())


def refresh_storage_manifest() -> dict[str, int]:
    """Record final layer sizes after analytical/evidence outputs are written."""
    manifest = _read_json(MANIFEST_PATH, {})
    if not manifest:
        return {}
    raw_bytes = int(
        (manifest.get("layers", {}).get("raw", {}) or {}).get("bytes", 0)
        or _directory_bytes(PROJECT_ROOT / "data" / "raw" / "all_the_news_hf" / "data")
    )
    interim_bytes = _directory_bytes(PROJECT_ROOT / "data" / "interim" / "atn_audit")
    processed_bytes = _directory_bytes(
        PROJECT_ROOT / "data" / "processed" / "atn_corpus"
    ) + _directory_bytes(PROJECT_ROOT / "data" / "processed" / "integrated_corpus")
    analytical_bytes = _directory_bytes(ANALYTICAL_DIR)
    evidence_bytes = _directory_bytes(EVIDENCE_DIR)
    storage = {
        "raw_bytes": raw_bytes,
        "interim_bytes": interim_bytes,
        "processed_bytes": processed_bytes,
        "analytical_bytes": analytical_bytes,
        "evidence_bytes": evidence_bytes,
        "project_data_bytes": _directory_bytes(PROJECT_ROOT / "data"),
        "full_text_copies": 1,
        "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    manifest["storage"] = storage
    layers = manifest.setdefault("layers", {})
    layers.setdefault("analytical", {})["bytes"] = analytical_bytes
    layers.setdefault("evidence", {})["bytes"] = evidence_bytes
    _write_json(MANIFEST_PATH, manifest)
    print(f"[analytics] storage manifest refreshed -> {MANIFEST_PATH}", flush=True)
    return storage


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def run(quick: bool = False, rebuild_sample: bool = False) -> dict[str, Any]:
    started = time.perf_counter()
    for directory in (ANALYTICAL_DIR, EVIDENCE_DIR):
        directory.mkdir(parents=True, exist_ok=True)
    eda = _read_json(EDA_PATH)
    if not eda:
        raise FileNotFoundError(
            f"Missing {EDA_PATH}. Run `python src/atn_integration.py` first."
        )
    if rebuild_sample or quick or not _sample_is_current(eda):
        sample = build_sample(quick=quick)
    else:
        sample = pd.read_parquet(SAMPLE_PATH)
        print(f"[analytics] reusing sample {len(sample):,} rows", flush=True)
    sentiment_frame, sentiment_summary = compute_sentiment(sample)
    topics_frame, topics_summary = compute_topics(
        sample, n_topics=6 if quick else 10, quick=quick
    )
    model_evidence = train_section_model(sample, quick=quick)
    trending = trending_articles(sentiment_frame, topics_frame)
    patterns = detect_patterns(eda, sentiment_summary, topics_summary)
    _write_json(PATTERNS_PATH, patterns)
    result = {
        "runtime_seconds": round(time.perf_counter() - started, 2),
        "corpus_rows_eda": int(eda.get("rows_kept", 0) or 0),
        "sample_rows": int(len(sample)),
        "sentiment_rows": int(len(sentiment_frame)),
        "topic_rows": int(len(topics_frame)),
        "model_test_accuracy": model_evidence["final_test_performance"]["accuracy"],
        "model_test_macro_f1": model_evidence["final_test_performance"]["macro_f1"],
        "trending_sections": len(trending["one_per_section"]),
        "files": {
            "model_evidence": str(MODEL_EVIDENCE_PATH.relative_to(PROJECT_ROOT)).replace("\\", "/"),
            "topics": str(TOPICS_SUMMARY_PATH.relative_to(PROJECT_ROOT)).replace("\\", "/"),
            "sentiment": str(SENTIMENT_SUMMARY_PATH.relative_to(PROJECT_ROOT)).replace("\\", "/"),
            "patterns": str(PATTERNS_PATH.relative_to(PROJECT_ROOT)).replace("\\", "/"),
            "trending": str(TRENDING_PATH.relative_to(PROJECT_ROOT)).replace("\\", "/"),
        },
    }
    _write_json(RUN_PATH, result)
    refresh_storage_manifest()
    print(json.dumps(result, indent=2), flush=True)
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run All the News analytics and model evidence.")
    parser.add_argument("--quick", action="store_true", help="Small smoke-test samples.")
    parser.add_argument("--rebuild-sample", action="store_true", help="Rebuild the analytical sample.")
    args = parser.parse_args(argv)
    run(quick=args.quick, rebuild_sample=args.rebuild_sample)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
