"""
Genuine PySpark Structured Streaming News Pipeline
==================================================
Project: News Article Analysis and Topic Extraction (Big Data Architecture)
Component: Velocity layer — file-source Structured Streaming, checkpointing,
           real-time cleaning, sentiment and topic inference.

DESIGN
------
    RSS collector -> compact JSONL files -> Spark file source
        -> schema enforcement -> HTML/whitespace cleaning
        -> event-time watermark + dropDuplicates(article_id)
        -> VADER sentiment (reused, never retrained)
        -> topic inference from the fitted LDA terms (reused, never retrained)
           with the publisher's feed section as a transparent fallback
        -> idempotent Parquet merge + batch audit + live status

The historical batch pipeline is untouched. This stream writes only to
`data/live/processed_parquet` and can be replayed safely: the `foreachBatch`
merge anti-joins existing article ids, so a restart cannot double-count.

WHY A FILE SOURCE
-----------------
The assignment requires Spark Structured Streaming, not a specific message
broker. A file source keeps the project runnable on a laptop and in CI with no
Kafka/ZooKeeper infrastructure while still exercising genuine streaming
semantics: checkpoints, micro-batches, watermarks, stateful deduplication and
exactly-once sink logic.

USAGE
-----
    python src/streaming_news_pipeline.py --available-now
    python src/streaming_news_pipeline.py --continuous --interval 30
    python src/streaming_news_pipeline.py --status

The default input paths are the committed seed drop (`data/live/seed/stream_input`)
and the collector's runtime drop (`data/live/stream_input`).
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import shutil
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType,
    TimestampType,
)

# -----------------------------------------------------------------------------
# Configuration
# -----------------------------------------------------------------------------
SEED_INPUT_DIR = "data/live/seed/stream_input"
STREAM_INPUT_DIR = "data/live/stream_input"
RUNTIME_INPUT_DIR = STREAM_INPUT_DIR  # collector writes here; kept as an alias
SINK_DIR = "data/live/processed_parquet"
CHECKPOINT_DIR = "data/live/checkpoint"
ALERTS_PATH = "data/live/alerts.jsonl"
BATCH_LOG_PATH = "data/live/stream_batches.jsonl"
STATUS_PATH = "data/live/live_status.json"
SUMMARY_PATH = "data/pipeline_analytics_summary.json"

INPUT_SCHEMA = StructType([
    StructField("article_id", StringType(), True),
    StructField("title", StringType(), True),
    StructField("author", StringType(), True),
    StructField("date", StringType(), True),
    StructField("year", IntegerType(), True),
    StructField("month", IntegerType(), True),
    StructField("publication", StringType(), True),
    StructField("category", StringType(), True),
    StructField("sub_topic", StringType(), True),
    StructField("content", StringType(), True),
    StructField("word_count", IntegerType(), True),
    StructField("url", StringType(), True),
    StructField("collected_at", StringType(), True),
    StructField("source_feed", StringType(), True),
    StructField("source_type", StringType(), True),
    StructField("date_source", StringType(), True),
])

OUTPUT_COLUMNS = [
    "article_id", "title", "author", "date", "year", "month",
    "publication", "category", "sub_topic", "content", "word_count", "url",
    "collected_at", "source_feed", "source_type", "date_source",
    "sentiment_compound", "sentiment_polarity",
    "topic_id", "topic_label", "topic_confidence", "topic_method",
    "processed_at", "stream_batch_id",
]

TOPIC_RESULT_SCHEMA = StructType([
    StructField("topic_id", IntegerType(), False),
    StructField("topic_label", StringType(), False),
    StructField("topic_confidence", DoubleType(), False),
    StructField("topic_method", StringType(), False),
])

NEGATIVE_ALERT_THRESHOLD = -0.35
CRITICAL_ALERT_THRESHOLD = -0.60
WATERMARK = "7 days"

# Live topic assignment is deliberately conservative. The fitted LDA taxonomy
# describes the synthetic/Reuters batch corpora; a general RSS article is only
# mapped to it when at least two discriminative terms genuinely overlap. Every
# other live row keeps the publisher's own section label (World/Business/
# Technology), so no article is left in an opaque "Unassigned" bucket.
LIVE_TOPIC_MIN_SCORE = 0.07
LIVE_TOPIC_MIN_MATCHES = 2

# These words occur in the LDA top-term lists but are too generic to identify a
# topic on their own. Excluding them prevents false matches such as
# "record high" -> Quantum Physics.
GENERIC_TOPIC_TERMS = {
    "across", "high", "record", "data", "report", "reports", "model", "models",
    "benchmark", "empirical", "capital", "capacity", "trade", "offs", "iii",
    "past", "indicate", "indicates", "surged", "surge", "new", "news", "article",
    "according", "said", "say", "says", "one", "two", "three", "year", "years",
    "month", "months", "week", "weeks", "day", "days", "time", "times",
    "people", "percent", "pct", "representing", "supported", "integrated",
    "modern", "industrial", "multi",
}

TOPIC_STOPWORDS = {
    "a", "an", "the", "and", "or", "but", "if", "while", "of", "to", "in", "on",
    "for", "with", "without", "from", "by", "as", "at", "is", "are", "was",
    "were", "be", "been", "being", "this", "that", "these", "those", "it", "its",
    "their", "his", "her", "our", "your", "they", "we", "you", "he", "she", "i",
    "not", "no", "nor", "so", "than", "then", "there", "here", "what", "which",
    "who", "whom", "whose", "when", "where", "why", "how", "all", "any", "both",
    "each", "few", "more", "most", "other", "some", "such", "only", "own",
    "same", "too", "very", "can", "will", "just", "should", "now", "also",
    "into", "over", "after", "before", "under", "above", "between", "during",
    "about", "against", "among", "around", "because", "below", "beneath",
    "beside", "besides", "beyond", "despite", "down", "except", "inside", "like",
    "near", "off", "onto", "out", "outside", "since", "through", "throughout",
    "till", "toward", "underneath", "until", "up", "upon", "within", "would",
    "could", "may", "might", "must", "much", "many", "even", "still", "yet",
    "however", "s", "t", "don", "should", "have", "has", "had", "do", "does",
    "did", "them", "my", "me", "us", "him", "am", "were", "been",
}

CATEGORY_LABELS = {
    "world": "World",
    "business": "Business",
    "technology": "Technology",
    "general": "General News",
    "unknown": "General News",
    "unassigned": "General News",
}


# -----------------------------------------------------------------------------
# Spark session and model reuse
# -----------------------------------------------------------------------------
def _configure_windows_hadoop() -> None:
    """Point Spark at the bundled winutils shim and loopback on Windows.

    Hadoop's NativeIO calls `access0` while listing local files. Without
    `hadoop.dll`/`winutils.exe` that call raises UnsatisfiedLinkError. Spark is
    pinned to `127.0.0.1` because Windows hostname resolution can prefer a
    VMware/Hyper-V adapter, causing local Python workers to time out when
    connecting back to the driver. Linux (including GitHub Actions) never
    enters this branch.
    """
    if os.name != "nt":
        return
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    root = Path(__file__).resolve().parent.parent / "tools" / "winutils" / "hadoop-3.3.6"
    winutils = root / "bin" / "winutils.exe"
    if not winutils.exists():
        return
    os.environ.setdefault("HADOOP_HOME", str(root))
    os.environ.setdefault("hadoop.home.dir", str(root))
    bin_dir = str(root / "bin")
    if bin_dir.lower() not in os.environ.get("PATH", "").lower():
        os.environ["PATH"] = bin_dir + os.pathsep + os.environ.get("PATH", "")


def init_spark_session(app_name: str = "LiveNewsStructuredStreaming") -> SparkSession:
    """Create a local Spark session tuned for small, frequent micro-batches."""
    _configure_windows_hadoop()
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config("spark.default.parallelism", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_topic_model(summary_path: str | Path = SUMMARY_PATH) -> dict:
    """Load the fitted LDA terms and labels from the historical summary.

    No model is trained here. Live articles are scored by weighted term overlap
    against the existing topic terms, which is explicitly labelled in the output
    as `term-overlap`, not a new LDA posterior. The synthetic summary reserves
    one topic for "no dominant assignments"; that placeholder is not a real
    label and is excluded from live inference.
    """
    path = Path(summary_path)
    if not path.exists():
        raise FileNotFoundError(f"Topic summary not found: {path}")
    payload = json.loads(path.read_text(encoding="utf-8"))
    metadata = payload.get("metadata", {})
    raw_labels = metadata.get("topic_labels", {})
    labels = {int(key): value for key, value in raw_labels.items()}

    topics: dict[int, list[tuple[str, float]]] = {}
    for key, topic in payload.get("topics", {}).items():
        topic_id = int(topic.get("topic_id", str(key).split("_")[-1]))
        if labels.get(topic_id, "").lower().startswith("unused topic"):
            continue
        terms = topic.get("terms", []) or []
        weights = topic.get("weights", []) or []
        if len(weights) < len(terms):
            weights = list(weights) + [1.0] * (len(terms) - len(weights))
        topics[topic_id] = [
            (str(term).lower(), float(weight) if weight else 1.0)
            for term, weight in zip(terms, weights)
        ]
    if not topics:
        raise ValueError(f"No topics found in {path}")

    # Down-weight terms that occur in several topics (e.g. "trade") and remove
    # generic news words entirely. The remaining terms carry topic identity.
    document_frequency: dict[str, int] = {}
    for weighted_terms in topics.values():
        for term, _ in weighted_terms:
            document_frequency[term] = document_frequency.get(term, 0) + 1
    topic_count = len(topics)
    idf = {
        term: math.log((1 + topic_count) / (1 + count)) + 1.0
        for term, count in document_frequency.items()
    }
    return {
        "labels": labels,
        "terms": topics,
        "idf": idf,
        "source": str(path),
        "num_topics": len(topics),
    }


# -----------------------------------------------------------------------------
# UDFs (reused lexicon and reused LDA terms; no per-article training)
# -----------------------------------------------------------------------------
_VADER = None


def _sentiment_compound(text: str) -> float:
    global _VADER
    if _VADER is None:
        from nltk.sentiment.vader import SentimentIntensityAnalyzer
        _VADER = SentimentIntensityAnalyzer()
    try:
        return float(_VADER.polarity_scores(text or "")["compound"])
    except Exception:
        return 0.0


_STEMMER = None


def _stem(token: str) -> str:
    """Light stemming so 'markets' matches 'market' and 'policies' matches 'policy'."""
    global _STEMMER
    if _STEMMER is None:
        from nltk.stem import PorterStemmer
        _STEMMER = PorterStemmer()
    return _STEMMER.stem(token)


def _topic_tokens(text: str) -> list[str]:
    raw = re.findall(r"[a-z][a-z0-9']+", (text or "").lower())
    return [_stem(token) for token in raw
            if token not in TOPIC_STOPWORDS and len(token) > 2]


def _make_topic_udf(topic_model: dict):
    labels = topic_model["labels"]
    terms = topic_model["terms"]
    idf = topic_model.get("idf", {})

    def infer(text: str, category: str):
        counts: dict[str, int] = {}
        for token in _topic_tokens(text):
            counts[token] = min(counts.get(token, 0) + 1, 2)

        best_id, best_score, best_matches = -1, 0.0, 0
        for topic_id, weighted_terms in terms.items():
            denominator = 0.0
            numerator = 0.0
            matched = 0
            for term, weight in weighted_terms:
                if term in GENERIC_TOPIC_TERMS:
                    continue
                effective = weight * idf.get(term, 1.0)
                denominator += effective
                count = counts.get(_stem(term), 0)
                if count:
                    matched += 1
                    numerator += effective * count
            score = numerator / denominator if denominator else 0.0
            if score > best_score or (score == best_score and matched > best_matches):
                best_id, best_score, best_matches = topic_id, score, matched

        if (best_id >= 0 and best_score >= LIVE_TOPIC_MIN_SCORE
                and best_matches >= LIVE_TOPIC_MIN_MATCHES):
            return (best_id, labels.get(best_id, f"Topic {best_id}"),
                    round(float(best_score), 4), "term-overlap")

        # The historical LDA vocabulary is intentionally specialised. When it
        # does not confidently describe a general RSS article, retain the
        # publisher's own section label instead of inventing a topic.
        raw_category = (category or "").strip()
        fallback = CATEGORY_LABELS.get(
            raw_category.lower(),
            raw_category.title() if raw_category else "General News",
        )
        return (-2, fallback, 0.0, "feed-category")

    return F.udf(infer, TOPIC_RESULT_SCHEMA)


def sentiment_polarity(column):
    return (
        F.when(column >= 0.05, F.lit("positive"))
        .when(column <= -0.05, F.lit("negative"))
        .otherwise(F.lit("neutral"))
    )


# -----------------------------------------------------------------------------
# Transformations
# -----------------------------------------------------------------------------
def clean_stream(raw: DataFrame) -> DataFrame:
    """Enforce the live contract and drop unusable records.

    Cleaning is deliberately identical in spirit to the batch pipeline: strip
    markup, collapse whitespace, require a real title/content/url and at least
    eight words. Malformed JSON records produce nulls and are filtered here.
    """
    cleaned = (
        raw
        .withColumn("article_id", F.trim(F.col("article_id")))
        .withColumn("title", F.trim(F.regexp_replace(F.col("title"), r"<[^>]+>", " ")))
        .withColumn("content", F.trim(F.regexp_replace(F.col("content"), r"<[^>]+>", " ")))
        .withColumn("content", F.regexp_replace(F.col("content"), r"\s+", " "))
        .withColumn("title", F.regexp_replace(F.col("title"), r"\s+", " "))
        .withColumn("publication", F.trim(F.col("publication")))
        .withColumn("category", F.trim(F.col("category")))
        .withColumn("url", F.trim(F.col("url")))
        .withColumn("word_count", F.size(F.split(F.col("content"), r"\s+")))
        .withColumn(
            "collected_at_ts",
            F.to_timestamp(
                F.substring(F.regexp_replace(F.col("collected_at"), "T", " "), 1, 19)
            ),
        )
        .filter(F.col("article_id").isNotNull() & (F.length("article_id") > 0))
        .filter(F.col("title").isNotNull() & (F.length("title") > 0))
        .filter(F.col("url").isNotNull() & (F.length("url") > 0))
        .filter(F.col("content").isNotNull())
        .filter(F.col("word_count") >= 8)
    )
    return cleaned


def enrich_stream(cleaned: DataFrame, topic_model: dict) -> DataFrame:
    """Attach sentiment, topic inference and processing metadata."""
    topic_udf = _make_topic_udf(topic_model)
    sentiment_udf = F.udf(_sentiment_compound, DoubleType())
    enriched = (
        cleaned
        .withColumn("sentiment_compound", F.round(sentiment_udf(F.col("content")), 4))
        .withColumn("sentiment_polarity", sentiment_polarity(F.col("sentiment_compound")))
        .withColumn(
            "topic",
            topic_udf(F.concat_ws(" ", F.col("title"), F.col("content")),
                      F.col("category")),
        )
        .withColumn("topic_id", F.col("topic.topic_id"))
        .withColumn("topic_label", F.col("topic.topic_label"))
        .withColumn("topic_confidence", F.col("topic.topic_confidence"))
        .withColumn("topic_method", F.col("topic.topic_method"))
        .withColumn("processed_at", F.current_timestamp())
        .drop("topic", "collected_at_ts")
    )
    return enriched


def deduplicate_stream(cleaned: DataFrame) -> DataFrame:
    """Stateful dedup on article id, bounded by a generous event-time watermark.

    `collected_at` is collection time (all rows from one collector run share it),
    so a 7-day watermark tolerates delayed/replayed files without unbounded state.
    """
    return (
        cleaned
        .withWatermark("collected_at_ts", WATERMARK)
        .dropDuplicates(["article_id"])
    )


# -----------------------------------------------------------------------------
# Idempotent sink
# -----------------------------------------------------------------------------
def _parquet_files(directory: Path) -> list[Path]:
    if not directory.exists():
        return []
    return [path for path in directory.rglob("*.parquet") if path.is_file()]


def read_sink(spark: SparkSession, sink_dir: str | Path) -> DataFrame | None:
    """Read the committed sink, falling back to PyArrow on native-lib failures."""
    path = Path(sink_dir)
    if not _parquet_files(path):
        return None
    try:
        return spark.read.parquet(str(path))
    except Exception as exc:  # pragma: no cover - Windows native-lib fallback
        print(f"[*] Spark sink read failed ({type(exc).__name__}: {exc}); using PyArrow.")
        import pandas as pd
        frames = [pd.read_parquet(file) for file in _parquet_files(path)]
        if not frames:
            return None
        return spark.createDataFrame(pd.concat(frames, ignore_index=True))


def write_sink(spark: SparkSession, frame: DataFrame, sink_dir: str | Path) -> str:
    """Atomically replace the sink with a deduplicated snapshot.

    The live layer is intentionally small (hundreds to thousands of rows). A
    snapshot merge is simpler and safer than attempting transactional upserts
    across many small Parquet parts, and it makes restart idempotence trivial.
    """
    path = Path(sink_dir)
    parent = path.parent
    parent.mkdir(parents=True, exist_ok=True)
    token = uuid.uuid4().hex[:10]
    tmp_dir = parent / f".{path.name}.tmp-{token}"
    old_dir = parent / f".{path.name}.old-{token}"

    try:
        try:
            (frame.coalesce(1).write.mode("overwrite").parquet(str(tmp_dir)))
            method = "spark"
        except Exception as exc:  # pragma: no cover - Windows native-lib fallback
            print(f"[*] Spark sink write failed ({type(exc).__name__}: {exc}); using PyArrow.")
            import pandas as pd
            tmp_dir.mkdir(parents=True, exist_ok=True)
            pdf = frame.limit(50_000).toPandas()
            pdf.to_parquet(tmp_dir / "part-00000.parquet", index=False)
            method = "pyarrow"

        if path.exists():
            os.replace(path, old_dir)
        os.replace(tmp_dir, path)
        shutil.rmtree(old_dir, ignore_errors=True)
        return method
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        shutil.rmtree(old_dir, ignore_errors=True)


def _append_jsonl(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")


def _update_status(status_path: Path, payload: dict) -> None:
    status_path.parent.mkdir(parents=True, exist_ok=True)
    status_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n",
                           encoding="utf-8")


def merge_batch(batch_df: DataFrame, batch_id: int, *, sink_dir: str = SINK_DIR,
                alerts_path: str = ALERTS_PATH, batch_log_path: str = BATCH_LOG_PATH,
                status_path: str = STATUS_PATH, input_paths: list[str] | None = None,
                checkpoint_dir: str = CHECKPOINT_DIR,
                topic_model_source: str = SUMMARY_PATH) -> dict:
    """Idempotently merge one micro-batch into the live Parquet sink.

    This function runs on the driver inside `foreachBatch`. It anti-joins
    existing ids, rewrites a deduplicated snapshot, appends alerts and records
    a batch audit entry. It is safe to call twice with the same data.
    """
    spark = batch_df.sparkSession
    batch_df = batch_df.persist()
    try:
        incoming = batch_df.count()
        existing = read_sink(spark, sink_dir)
        if existing is not None and "article_id" in existing.columns:
            new_rows = batch_df.join(
                existing.select("article_id").distinct(), on="article_id", how="left_anti"
            )
        else:
            new_rows = batch_df

        new_rows = new_rows.withColumn("stream_batch_id", F.lit(batch_id).cast(LongType()))
        new_count = new_rows.count()
        method = None
        if new_count:
            # Collect alerts BEFORE the atomic sink swap: `new_rows` still
            # references the old sink through the anti-join, so any action
            # after the swap would read a deleted file.
            alerts = [
                {
                    "alert_id": f"ALT_{row['article_id']}",
                    "severity": ("CRITICAL" if float(row["sentiment_compound"]) <= CRITICAL_ALERT_THRESHOLD
                                 else "WARNING"),
                    "trigger": "NEGATIVE_SENTIMENT_SPIKE",
                    "article_id": row["article_id"],
                    "publication": row["publication"],
                    "title": row["title"],
                    "compound_score": float(row["sentiment_compound"]),
                    "timestamp": str(row["processed_at"]),
                }
                for row in new_rows.filter(
                    F.col("sentiment_compound") <= NEGATIVE_ALERT_THRESHOLD
                ).select("article_id", "publication", "title",
                         "sentiment_compound", "processed_at").collect()
            ]

            combined = new_rows if existing is None else existing.unionByName(
                new_rows, allowMissingColumns=True)
            combined = combined.dropDuplicates(["article_id"])
            method = write_sink(spark, combined, sink_dir)
            _append_jsonl(Path(alerts_path), alerts)
        else:
            alerts = []

        total_rows = 0
        try:
            committed = read_sink(spark, sink_dir)
            total_rows = committed.count() if committed is not None else 0
        except Exception:
            total_rows = 0

        finished_at = datetime.now(timezone.utc).isoformat()
        batch_record = {
            "batch_id": batch_id,
            "finished_at": finished_at,
            "incoming_rows": incoming,
            "new_rows": new_count,
            "duplicates": incoming - new_count,
            "alerts": len(alerts),
            "write_method": method,
            "total_rows": total_rows,
        }
        _append_jsonl(Path(batch_log_path), [batch_record])

        previous = {}
        status_file = Path(status_path)
        if status_file.exists():
            try:
                previous = json.loads(status_file.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, OSError):
                previous = {}
        batches = list(previous.get("recent_batches", []))
        batches.append(batch_record)
        nonempty_at = previous.get("last_nonempty_batch_at")
        nonempty_new = previous.get("last_nonempty_new_rows", 0)
        nonempty_id = previous.get("last_nonempty_batch_id")
        if new_count:
            nonempty_at, nonempty_new, nonempty_id = finished_at, new_count, batch_id
        status = {
            "schema_version": "3.0",
            "mode": "structured-streaming",
            "last_batch_at": finished_at,
            "last_batch_id": batch_id,
            "last_batch_incoming_rows": incoming,
            "last_batch_new_rows": new_count,
            "last_batch_duplicates": incoming - new_count,
            "last_batch_alerts": len(alerts),
            "last_nonempty_batch_at": nonempty_at,
            "last_nonempty_batch_id": nonempty_id,
            "last_nonempty_new_rows": nonempty_new,
            "total_live_rows": total_rows,
            "sink": str(sink_dir),
            "checkpoint": str(checkpoint_dir),
            "input_paths": input_paths or [],
            "topic_model_source": str(topic_model_source),
            "recent_batches": batches[-20:],
        }
        _update_status(status_file, status)
        return batch_record
    finally:
        batch_df.unpersist()


# -----------------------------------------------------------------------------
# Query orchestration
# -----------------------------------------------------------------------------
def ensure_stream_input(stream_dir: str | Path = STREAM_INPUT_DIR,
                        seed_dir: str | Path = SEED_INPUT_DIR) -> Path:
    """Create the unified drop directory and seed it with the committed sample.

    Seed files are copied only when their filename is absent, so a runtime
    collection never overwrites a seed file and a restart never duplicates one.
    """
    target = Path(stream_dir)
    target.mkdir(parents=True, exist_ok=True)
    seed = Path(seed_dir)
    if seed.exists():
        for source in seed.glob("*.jsonl"):
            destination = target / source.name
            if not destination.exists():
                shutil.copy2(source, destination)
    return target


def existing_input_paths(input_paths: list[str] | None = None) -> list[str]:
    if input_paths:
        return [path for path in input_paths if Path(path).exists()]
    return [str(ensure_stream_input())]


def start_stream(spark: SparkSession, *, input_paths: list[str] | None = None,
                 sink_dir: str = SINK_DIR, checkpoint_dir: str = CHECKPOINT_DIR,
                 alerts_path: str = ALERTS_PATH, batch_log_path: str = BATCH_LOG_PATH,
                 status_path: str = STATUS_PATH, summary_path: str = SUMMARY_PATH,
                 available_now: bool = True, interval: str = "30 seconds",
                 query_name: str = "live_news_stream"):
    """Build and start the Structured Streaming query."""
    paths = existing_input_paths(input_paths)
    if not paths:
        raise FileNotFoundError(
            "No streaming input directories exist. Run "
            "`python src/ingest_live_rss.py` first or restore data/live/seed/stream_input."
        )

    topic_model = load_topic_model(summary_path)
    # DataStreamReader accepts one path; brace expansion covers multi-directory
    # inputs without requiring a metastore or a second source.
    source = paths[0] if len(paths) == 1 else "{" + ",".join(paths) + "}"
    raw = spark.readStream.schema(INPUT_SCHEMA).json(source)
    cleaned = clean_stream(raw)
    deduplicated = deduplicate_stream(cleaned)
    enriched = enrich_stream(deduplicated, topic_model)

    def _foreach(batch_df: DataFrame, batch_id: int):
        merge_batch(
            batch_df, batch_id,
            sink_dir=sink_dir, alerts_path=alerts_path,
            batch_log_path=batch_log_path, status_path=status_path,
            input_paths=paths, checkpoint_dir=checkpoint_dir,
            topic_model_source=summary_path,
        )

    writer = (
        enriched.writeStream
        .foreachBatch(_foreach)
        .option("checkpointLocation", checkpoint_dir)
        .queryName(query_name)
        .outputMode("append")
    )
    if available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=interval)
    return writer.start()


def run_available_now(spark: SparkSession, **kwargs) -> dict:
    """Run one availableNow stream and return the final status payload."""
    query = start_stream(spark, available_now=True, **kwargs)
    query.awaitTermination()
    status_path = Path(kwargs.get("status_path", STATUS_PATH))
    if status_path.exists():
        return json.loads(status_path.read_text(encoding="utf-8"))
    return {}


def print_status(status_path: str = STATUS_PATH) -> int:
    path = Path(status_path)
    if not path.exists():
        print(f"[!] No live status at {path}. Run the stream first.")
        return 1
    print(json.dumps(json.loads(path.read_text(encoding="utf-8")), indent=2,
                     ensure_ascii=False))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Genuine PySpark Structured Streaming for live RSS news.")
    parser.add_argument("--input", action="append", default=None,
                        help="Input drop directory (repeatable). Defaults to seed + runtime.")
    parser.add_argument("--sink", default=SINK_DIR)
    parser.add_argument("--checkpoint", default=CHECKPOINT_DIR)
    parser.add_argument("--alerts", default=ALERTS_PATH)
    parser.add_argument("--batch-log", default=BATCH_LOG_PATH)
    parser.add_argument("--status-path", default=STATUS_PATH)
    parser.add_argument("--summary", default=SUMMARY_PATH)
    parser.add_argument("--available-now", action="store_true",
                        help="Process all pending files once and stop (default).")
    parser.add_argument("--continuous", action="store_true",
                        help="Keep the query running with a processing-time trigger.")
    parser.add_argument("--interval", default="30 seconds")
    parser.add_argument("--query-name", default="live_news_stream")
    parser.add_argument("--status", action="store_true",
                        help="Print the last live status and exit.")
    args = parser.parse_args(argv)

    if args.status:
        return print_status(args.status_path)

    print("=" * 80)
    print("  GENUINE PYSPARK STRUCTURED STREAMING — LIVE NEWS")
    print("  File source · watermark dedup · VADER · reused LDA terms · checkpointed sink")
    print("=" * 80)

    spark = init_spark_session()
    try:
        query = start_stream(
            spark,
            input_paths=args.input,
            sink_dir=args.sink,
            checkpoint_dir=args.checkpoint,
            alerts_path=args.alerts,
            batch_log_path=args.batch_log,
            status_path=args.status_path,
            summary_path=args.summary,
            available_now=not args.continuous,
            interval=args.interval,
            query_name=args.query_name,
        )
        if args.continuous:
            print(f"[*] Streaming continuously every {args.interval}. Press Ctrl+C to stop.")
            query.awaitTermination()
        else:
            query.awaitTermination()
            status = Path(args.status_path)
            if status.exists():
                payload = json.loads(status.read_text(encoding="utf-8"))
                print(f"[+] Last batch: {payload.get('last_batch_new_rows', 0)} new rows, "
                      f"{payload.get('last_batch_duplicates', 0)} duplicates, "
                      f"{payload.get('last_batch_alerts', 0)} alerts.")
                print(f"[+] Total live rows: {payload.get('total_live_rows', 0)}")
            print(f"[+] Sink: {args.sink}")
    except KeyboardInterrupt:
        print("\n[*] Stopping stream...")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
