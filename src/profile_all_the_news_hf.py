"""Profile the All the News 2.1 Hugging Face mirror without retaining article text."""

import argparse
import json
import sqlite3
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.build_unified_corpus import canonical_url, normalize_for_hash, sha256_text
from src.spark_env import configure_windows_hadoop
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# Must run before the first SparkSession starts the JVM: Hadoop native file
# listing needs winutils.exe/hadoop.dll on Windows.
configure_windows_hadoop()


DATASET_ID = "Tooaaan/all-the-news-2-1-Component-one"
DATASET_URL = f"https://huggingface.co/datasets/{DATASET_ID}"
ORIGINAL_PUBLISHER = "Andrew Thompson / Components.one"
ORIGINAL_ARCHIVE_PAGE = (
    "https://web.archive.org/web/20210416001405/"
    "https://components.one/datasets/all-the-news-2-news-articles-dataset/"
)
EXPECTED_ROWS = 2_688_878
LOCAL_RAW_DIR = PROJECT_ROOT / "data" / "raw" / "all_the_news_hf"
BATCH_FIELDS = ("date", "title", "publication", "section", "article", "url")
PROFILE_SCHEMA = StructType(
    [StructField(field, StringType(), True) for field in BATCH_FIELDS]
)
NULLABLE_FIELDS = ("date", "title", "publication", "section", "article", "url")
REQUIRED_SOURCE_FIELDS = ("date", "title", "publication", "article")


def normalize_record(record: dict[str, Any]) -> dict[str, str | None]:
    """Keep only the fields needed for aggregate profiling."""
    normalized = {}
    for field in BATCH_FIELDS:
        value = record.get(field)
        normalized[field] = None if value is None else str(value)
    return normalized


def _duplicate_signatures(record: dict[str, str | None]) -> dict[str, str | None]:
    """Return one-way hashes only; never place article text in the duplicate index."""
    title = normalize_for_hash(record["title"] or "")
    body = normalize_for_hash(record["article"] or "")
    url = canonical_url(record["url"] or "")
    row_values = [
        normalize_for_hash(record[field] or "")
        for field in BATCH_FIELDS
        if field != "url"
    ]
    row_values.append(url)
    return {
        "url": sha256_text(url) if url else None,
        "title_body": (
            sha256_text(f"{title}\x1f{body}") if title or body else None
        ),
        "row": sha256_text("\x1f".join(row_values)) if any(row_values) else None,
    }


class DuplicateTracker:
    """Count global duplicate signatures using a temporary SQLite hash index."""

    def __init__(self, path: str | Path):
        self._connection = sqlite3.connect(str(path))
        self._connection.execute(
            "CREATE TABLE seen (kind TEXT NOT NULL, digest TEXT NOT NULL, "
            "PRIMARY KEY (kind, digest)) WITHOUT ROWID"
        )

    def add_batch(self, rows: list[dict[str, str | None]]) -> dict[str, int]:
        keys: dict[str, list[str]] = {
            "duplicate_url_rows": [],
            "duplicate_title_body_rows": [],
            "duplicate_exact_rows": [],
        }
        signature_names = {
            "url": "duplicate_url_rows",
            "title_body": "duplicate_title_body_rows",
            "row": "duplicate_exact_rows",
        }
        for record in rows:
            for kind, digest in _duplicate_signatures(record).items():
                if digest:
                    keys[signature_names[kind]].append(digest)

        duplicates = {}
        with self._connection:
            for metric, digests in keys.items():
                if not digests:
                    duplicates[metric] = 0
                    continue
                before = self._connection.total_changes
                kind = next(name for name, value in signature_names.items() if value == metric)
                self._connection.executemany(
                    "INSERT OR IGNORE INTO seen (kind, digest) VALUES (?, ?)",
                    ((kind, digest) for digest in digests),
                )
                inserted = self._connection.total_changes - before
                duplicates[metric] = len(digests) - inserted
        return duplicates

    def close(self) -> None:
        self._connection.close()


def _spark_profile_frame(spark: SparkSession, rows: list[dict[str, str | None]]) -> DataFrame:
    frame = spark.createDataFrame(rows, schema=PROFILE_SCHEMA)
    body = F.trim(
        F.regexp_replace(
            F.regexp_replace(F.coalesce(F.col("article"), F.lit("")), r"<[^>]*>", " "),
            r"\s+",
            " ",
        )
    )
    word_count = F.when(
        F.length(body) > 0, F.size(F.split(body, " "))
    ).otherwise(F.lit(0))
    return (
        frame.withColumn("_body", body)
        .withColumn("_word_count", word_count)
        .withColumn(
            "_published_day",
            F.coalesce(
                F.to_date(
                    F.try_to_timestamp(
                        F.col("date"), F.lit("yyyy-MM-dd HH:mm:ss")
                    )
                ),
                F.to_date(F.try_to_timestamp(F.col("date"), F.lit("yyyy-MM-dd"))),
                F.to_date(F.try_to_timestamp(F.col("date"), F.lit("M/d/yyyy"))),
            ),
        )
        .withColumn(
            "_year",
            F.coalesce(F.date_format(F.col("_published_day"), "yyyy"), F.lit("(missing)")),
        )
        .withColumn(
            "_word_count_bucket",
            F.when(F.col("_word_count") == 0, F.lit("0"))
            .when(F.col("_word_count") < 50, F.lit("1-49"))
            .when(F.col("_word_count") < 200, F.lit("50-199"))
            .when(F.col("_word_count") < 500, F.lit("200-499"))
            .when(F.col("_word_count") < 1000, F.lit("500-999"))
            .otherwise(F.lit("1000+")),
        )
    )


def aggregate_batch(
    spark: SparkSession, rows: list[dict[str, str | None]]
) -> dict[str, Any]:
    """Use Spark to summarize one bounded batch; never return source text."""
    if not rows:
        return {
            "source_rows": 0,
            "nonempty_articles": 0,
            "empty_articles": 0,
            "date_min": None,
            "date_max": None,
            "invalid_date_count": 0,
            "invalid_record_count": 0,
            "total_word_count": 0,
            "min_article_word_count": None,
            "max_article_word_count": None,
            "null_or_blank_counts": {field: 0 for field in NULLABLE_FIELDS},
            "publication_counts": {},
            "section_counts": {},
            "year_counts": {},
            "word_count_buckets": {},
            "year_publication_section_counts": {},
        }

    frame = _spark_profile_frame(spark, rows)
    article_present = F.length(F.col("_body")) > 0
    title_present = F.length(F.trim(F.coalesce(F.col("title"), F.lit("")))) > 0
    publication_present = F.length(
        F.trim(F.coalesce(F.col("publication"), F.lit("")))
    ) > 0
    date_missing = F.col("date").isNull() | (F.length(F.trim(F.col("date"))) == 0)
    expressions = [
        F.count(F.lit(1)).alias("source_rows"),
        F.sum(F.when(article_present, 1).otherwise(0)).alias("nonempty_articles"),
        F.min(F.when(article_present, F.col("_word_count"))).alias(
            "min_article_word_count"
        ),
        F.max(F.when(article_present, F.col("_word_count"))).alias(
            "max_article_word_count"
        ),
        F.sum(F.when(article_present, F.col("_word_count")).otherwise(0)).alias(
            "total_word_count"
        ),
        F.min(F.col("_published_day")).alias("date_min"),
        F.max(F.col("_published_day")).alias("date_max"),
        F.sum(
            F.when(
                F.col("date").isNotNull()
                & (F.length(F.trim(F.col("date"))) > 0)
                & F.col("_published_day").isNull(),
                1,
            ).otherwise(0)
        ).alias("invalid_date_count"),
        F.sum(
            F.when(
                (~article_present)
                | (~title_present)
                | (~publication_present)
                | date_missing
                | F.col("_published_day").isNull(),
                1,
            ).otherwise(0)
        ).alias("invalid_record_count"),
    ]
    for field in NULLABLE_FIELDS:
        expressions.append(
            F.sum(
                F.when(
                    F.col(field).isNull() | (F.length(F.trim(F.col(field))) == 0),
                    1,
                ).otherwise(0)
            ).alias(f"missing_{field}")
        )

    summary_rows = frame.agg(*expressions).collect()
    if not summary_rows:
        raise RuntimeError("Spark returned no aggregate row for a non-empty batch")
    summary = summary_rows[0].asDict()
    (
        publication_counts,
        section_counts,
        year_counts,
        word_count_buckets,
        year_publication_section_counts,
    ) = _group_distributions(frame)
    source_rows = int(summary["source_rows"] or 0)
    nonempty_articles = int(summary["nonempty_articles"] or 0)

    return {
        "source_rows": source_rows,
        "nonempty_articles": nonempty_articles,
        "empty_articles": source_rows - nonempty_articles,
        "date_min": str(summary["date_min"]) if summary["date_min"] else None,
        "date_max": str(summary["date_max"]) if summary["date_max"] else None,
        "invalid_date_count": int(summary["invalid_date_count"] or 0),
        "invalid_record_count": int(summary["invalid_record_count"] or 0),
        "total_word_count": int(summary["total_word_count"] or 0),
        "min_article_word_count": (
            int(summary["min_article_word_count"])
            if summary["min_article_word_count"] is not None
            else None
        ),
        "max_article_word_count": (
            int(summary["max_article_word_count"])
            if summary["max_article_word_count"] is not None
            else None
        ),
        "null_or_blank_counts": {
            field: int(summary[f"missing_{field}"] or 0)
            for field in NULLABLE_FIELDS
        },
        "publication_counts": publication_counts,
        "section_counts": section_counts,
        "year_counts": year_counts,
        "word_count_buckets": word_count_buckets,
        "year_publication_section_counts": year_publication_section_counts,
    }


def _group_distributions(
    frame: DataFrame,
) -> tuple[
    dict[str, int],
    dict[str, int],
    dict[str, int],
    dict[str, int],
    dict[tuple[str, str, str], int],
]:
    def label(field: str):
        return F.coalesce(
            F.when(F.length(F.trim(F.col(field))) > 0, F.trim(F.col(field))),
            F.lit("(missing)"),
        )

    rows = (
        frame.select(
            label("publication").alias("_publication"),
            label("section").alias("_section"),
            F.col("_year"),
            F.col("_word_count_bucket"),
        )
        .groupBy("_publication", "_section", "_year", "_word_count_bucket")
        .count()
        .collect()
    )
    publication_counts = Counter()
    section_counts = Counter()
    year_counts = Counter()
    word_count_buckets = Counter()
    year_publication_section_counts = Counter()
    for row in rows:
        count = int(row["count"])
        publication = str(row["_publication"])
        section = str(row["_section"])
        year = str(row["_year"])
        bucket = str(row["_word_count_bucket"])
        publication_counts[publication] += count
        section_counts[section] += count
        year_counts[year] += count
        word_count_buckets[bucket] += count
        year_publication_section_counts[(year, publication, section)] += count
    return (
        dict(publication_counts),
        dict(section_counts),
        dict(year_counts),
        dict(word_count_buckets),
        dict(year_publication_section_counts),
    )


def _merge_totals(
    total: dict[str, Any],
    batch: dict[str, Any],
    duplicate_counts: dict[str, int],
) -> None:
    for key in (
        "source_rows",
        "nonempty_articles",
        "empty_articles",
        "invalid_date_count",
        "invalid_record_count",
        "total_word_count",
    ):
        total[key] += batch[key]

    for key in ("date_min", "min_article_word_count"):
        value = batch[key]
        if value is not None and (total[key] is None or value < total[key]):
            total[key] = value
    for key in ("date_max", "max_article_word_count"):
        value = batch[key]
        if value is not None and (total[key] is None or value > total[key]):
            total[key] = value

    for field, count in batch["null_or_blank_counts"].items():
        total["null_or_blank_counts"][field] += count
    for key in (
        "publication_counts",
        "section_counts",
        "year_counts",
        "word_count_buckets",
        "year_publication_section_counts",
    ):
        total[key].update(batch[key])

    for key, count in duplicate_counts.items():
        total["duplicate_counts"][key] += count


def _new_totals() -> dict[str, Any]:
    return {
        "source_rows": 0,
        "nonempty_articles": 0,
        "empty_articles": 0,
        "date_min": None,
        "date_max": None,
        "invalid_date_count": 0,
        "invalid_record_count": 0,
        "total_word_count": 0,
        "min_article_word_count": None,
        "max_article_word_count": None,
        "null_or_blank_counts": {field: 0 for field in NULLABLE_FIELDS},
        "publication_counts": Counter(),
        "section_counts": Counter(),
        "year_counts": Counter(),
        "word_count_buckets": Counter(),
        "year_publication_section_counts": Counter(),
        "duplicate_counts": Counter(
            {
                "duplicate_url_rows": 0,
                "duplicate_title_body_rows": 0,
                "duplicate_exact_rows": 0,
            }
        ),
    }


def _load_huggingface_stream():
    try:
        from datasets import load_dataset
    except ImportError as exc:
        raise RuntimeError(
            "The Hugging Face datasets package is required. Install project "
            "requirements with: python -m pip install -r requirements.txt"
        ) from exc

    return load_dataset(DATASET_ID, split="train", streaming=True)


def _profile_output_path(path: str | Path) -> Path:
    output = Path(path).expanduser().resolve()
    protected_paths = (
        PROJECT_ROOT / "data" / "raw_news_articles.csv",
        PROJECT_ROOT / "data" / "unified" / "corpus.parquet",
    )
    if any(output == protected.resolve() for protected in protected_paths):
        raise ValueError(f"Refusing to overwrite protected project data: {output}")
    return output


def profile_dataset(
    *,
    output_path: str | Path = "data/all_the_news_2_1_profile.json",
    batch_size: int = 10_000,
    limit: int | None = None,
) -> dict[str, Any]:
    """Stream the mirror and persist aggregate-only provenance and quality metrics."""
    if batch_size < 1:
        raise ValueError("batch_size must be greater than zero")
    if limit is not None and limit < 1:
        raise ValueError("limit must be greater than zero when provided")

    output = _profile_output_path(output_path)
    configure_windows_hadoop()
    spark = (
        SparkSession.builder.appName("AllTheNews20AggregateProfile")
        .master("local[*]")
        .getOrCreate()
    )
    totals = _new_totals()
    processed_rows = 0
    batch: list[dict[str, str | None]] = []
    source_schema: dict[str, str] = {}
    source_columns: list[str] = []

    try:
        with TemporaryDirectory(prefix="all-the-news-profile-") as temp_dir:
            duplicate_tracker = DuplicateTracker(Path(temp_dir) / "duplicate-hashes.sqlite")
            try:
                stream = _load_huggingface_stream()
                features = getattr(stream, "features", None)
                if features:
                    source_schema = {
                        str(name): str(feature) for name, feature in features.items()
                    }
                    source_columns = list(source_schema)

                for record in stream:
                    if not source_columns:
                        source_columns = sorted(str(name) for name in record)
                        source_schema = {
                            str(name): type(value).__name__
                            for name, value in record.items()
                        }
                    batch.append(normalize_record(record))
                    processed_rows += 1
                    if len(batch) >= batch_size:
                        batch_profile = aggregate_batch(spark, batch)
                        duplicate_counts = duplicate_tracker.add_batch(batch)
                        _merge_totals(totals, batch_profile, duplicate_counts)
                        batch.clear()
                        if processed_rows % (batch_size * 10) == 0:
                            print(
                                f"Profiled {processed_rows:,} streamed rows",
                                flush=True,
                            )
                    if limit is not None and processed_rows >= limit:
                        break

                if batch:
                    batch_profile = aggregate_batch(spark, batch)
                    duplicate_counts = duplicate_tracker.add_batch(batch)
                    _merge_totals(totals, batch_profile, duplicate_counts)
            finally:
                duplicate_tracker.close()
    finally:
        spark.stop()

    missing_required_fields = sorted(
        set(REQUIRED_SOURCE_FIELDS) - set(source_columns)
    )
    complete_stream = limit is None
    profile = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "dataset": "All the News 2.1",
        "original_publisher": ORIGINAL_PUBLISHER,
        "original_source_page_archived": ORIGINAL_ARCHIVE_PAGE,
        "redistribution_source": DATASET_URL,
        "expected_rows_reference": EXPECTED_ROWS,
        "processed_rows": processed_rows,
        "complete_stream": complete_stream,
        "row_count_matches_reference": (
            processed_rows == EXPECTED_ROWS if complete_stream else None
        ),
        "source_columns": source_columns,
        "source_schema": source_schema,
        "missing_required_source_fields": missing_required_fields,
        "batch_size": batch_size,
        "processing": (
            "Streamed in bounded batches; Spark cleaned article markup and "
            "computed aggregate quality, date, word-count, publication, and "
            "section statistics. Temporary SQLite indexes stored only SHA-256 "
            "duplicate signatures and were removed after processing."
        ),
        "article_text_persisted": False,
        "synthetic_corpus_modified": False,
        "profile": {
            **totals,
            "publication_counts": dict(sorted(totals["publication_counts"].items())),
            "section_counts": dict(sorted(totals["section_counts"].items())),
            "year_counts": dict(sorted(totals["year_counts"].items())),
            "word_count_buckets": dict(
                sorted(totals["word_count_buckets"].items())
            ),
            "year_publication_section_counts": [
                {
                    "year": year,
                    "publication": publication,
                    "section": section,
                    "articles": count,
                }
                for (year, publication, section), count in sorted(
                    totals["year_publication_section_counts"].items()
                )
            ],
            "duplicate_counts": dict(sorted(totals["duplicate_counts"].items())),
            "missing_required_source_fields": missing_required_fields,
            "mean_article_word_count": (
                round(totals["total_word_count"] / totals["nonempty_articles"], 2)
                if totals["nonempty_articles"]
                else None
            ),
        },
    }

    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(profile, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return profile


def _local_parquet_files(raw_dir: Path = LOCAL_RAW_DIR) -> list[Path]:
    """Return the complete local Parquet mirror sorted by filename."""
    return sorted((raw_dir / "data").glob("*.parquet"))


def _local_profile_spark() -> SparkSession:
    """Create a bounded-memory Spark session for the 2.69M-row profile."""
    configure_windows_hadoop()
    builder = (
        SparkSession.builder.appName("AllTheNews21LocalProfile")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.files.maxPartitionBytes", "64m")
    )
    return builder.getOrCreate()


def _local_profile_frame(spark: SparkSession, files: list[Path]) -> DataFrame:
    """Read the raw mirror and add the derived profiling columns."""
    frame = spark.read.parquet(*[str(path) for path in files])
    body = F.trim(
        F.regexp_replace(
            F.regexp_replace(F.coalesce(F.col("article"), F.lit("")), r"<[^>]*>", " "),
            r"\s+",
            " ",
        )
    )
    word_count = F.when(F.length(body) > 0, F.size(F.split(body, " "))).otherwise(F.lit(0))
    date_text = F.trim(F.coalesce(F.col("date").cast("string"), F.lit("")))
    parsed = F.coalesce(
        F.to_date(F.try_to_timestamp(date_text, F.lit("yyyy-MM-dd HH:mm:ss"))),
        F.to_date(F.try_to_timestamp(date_text, F.lit("yyyy-MM-dd"))),
        F.to_date(F.try_to_timestamp(date_text, F.lit("M/d/yyyy"))),
        F.when(
            F.col("year").cast("int").between(1900, 2030)
            & F.col("month").cast("int").between(1, 12)
            & F.col("day").cast("int").between(1, 31),
            F.make_date(
                F.col("year").cast("int"),
                F.col("month").cast("int"),
                F.col("day").cast("int"),
            ),
        ),
    )
    return (
        frame.withColumn("_body", body)
        .withColumn("_word_count", word_count)
        .withColumn("_published_day", parsed)
        .withColumn(
            "_year",
            F.coalesce(F.date_format(F.col("_published_day"), "yyyy"), F.lit("(missing)")),
        )
        .withColumn(
            "_word_count_bucket",
            F.when(F.col("_word_count") == 0, F.lit("0"))
            .when(F.col("_word_count") < 50, F.lit("1-49"))
            .when(F.col("_word_count") < 200, F.lit("50-199"))
            .when(F.col("_word_count") < 500, F.lit("200-499"))
            .when(F.col("_word_count") < 1000, F.lit("500-999"))
            .otherwise(F.lit("1000+")),
        )
    )


def _aggregate_profile_frame(frame: DataFrame) -> dict[str, Any]:
    """Compute full-corpus quality aggregates in one Spark pass."""
    article_present = F.length(F.col("_body")) > 0
    title_present = F.length(F.trim(F.coalesce(F.col("title"), F.lit("")))) > 0
    publication_present = F.length(F.trim(F.coalesce(F.col("publication"), F.lit("")))) > 0
    date_missing = F.length(F.trim(F.coalesce(F.col("date").cast("string"), F.lit("")))) == 0
    expressions = [
        F.count(F.lit(1)).alias("source_rows"),
        F.sum(F.when(article_present, 1).otherwise(0)).alias("nonempty_articles"),
        F.min(F.when(article_present, F.col("_word_count"))).alias("min_article_word_count"),
        F.max(F.when(article_present, F.col("_word_count"))).alias("max_article_word_count"),
        F.sum(F.when(article_present, F.col("_word_count")).otherwise(0)).alias("total_word_count"),
        F.min(F.col("_published_day")).alias("date_min"),
        F.max(F.col("_published_day")).alias("date_max"),
        F.sum(
            F.when(
                (F.length(F.trim(F.coalesce(F.col("date").cast("string"), F.lit("")))) > 0)
                & F.col("_published_day").isNull(),
                1,
            ).otherwise(0)
        ).alias("invalid_date_count"),
        F.sum(
            F.when(
                (~article_present)
                | (~title_present)
                | (~publication_present)
                | date_missing
                | F.col("_published_day").isNull(),
                1,
            ).otherwise(0)
        ).alias("invalid_record_count"),
    ]
    for field in NULLABLE_FIELDS:
        expressions.append(
            F.sum(
                F.when(
                    F.col(field).isNull()
                    | (F.length(F.trim(F.col(field).cast("string"))) == 0),
                    1,
                ).otherwise(0)
            ).alias(f"missing_{field}")
        )
    summary = frame.agg(*expressions).collect()[0].asDict()
    source_rows = int(summary["source_rows"] or 0)
    nonempty = int(summary["nonempty_articles"] or 0)
    return {
        "source_rows": source_rows,
        "nonempty_articles": nonempty,
        "empty_articles": source_rows - nonempty,
        "date_min": str(summary["date_min"]) if summary["date_min"] else None,
        "date_max": str(summary["date_max"]) if summary["date_max"] else None,
        "invalid_date_count": int(summary["invalid_date_count"] or 0),
        "invalid_record_count": int(summary["invalid_record_count"] or 0),
        "total_word_count": int(summary["total_word_count"] or 0),
        "min_article_word_count": (
            int(summary["min_article_word_count"])
            if summary["min_article_word_count"] is not None
            else None
        ),
        "max_article_word_count": (
            int(summary["max_article_word_count"])
            if summary["max_article_word_count"] is not None
            else None
        ),
        "null_or_blank_counts": {
            field: int(summary[f"missing_{field}"] or 0) for field in NULLABLE_FIELDS
        },
    }


def _duplicate_counts_from_eda() -> dict[str, int]:
    """Reuse the full-corpus duplicate audit produced by the integration run."""
    eda_path = PROJECT_ROOT / "data" / "analytical" / "atn_eda.json"
    if not eda_path.exists():
        return {"duplicate_url_rows": 0, "duplicate_title_body_rows": 0, "duplicate_exact_rows": 0}
    eda = json.loads(eda_path.read_text(encoding="utf-8"))
    return {
        "duplicate_url_rows": int(eda.get("duplicate_url_rows", 0)),
        "duplicate_title_body_rows": int(eda.get("duplicate_title_content_rows", 0)),
        "duplicate_exact_rows": int(eda.get("content_duplicate_rows", 0)),
    }


def profile_local_parquet(
    *,
    output_path: str | Path = "data/all_the_news_2_1_profile.json",
) -> dict[str, Any]:
    """Profile the complete local Parquet mirror with Spark aggregates."""
    files = _local_parquet_files()
    if not files:
        raise FileNotFoundError(
            f"No Parquet files found in {LOCAL_RAW_DIR / 'data'}. "
            "Run: python src/profile_all_the_news_hf.py --download"
        )
    output = _profile_output_path(output_path)
    spark = _local_profile_spark()
    try:
        frame = _local_profile_frame(spark, files)
        totals = _aggregate_profile_frame(frame)
        (
            publication_counts,
            section_counts,
            year_counts,
            word_count_buckets,
            year_publication_section_counts,
        ) = _group_distributions(frame)
        source_schema = {name: dtype for name, dtype in frame.dtypes}
    finally:
        spark.stop()

    missing_required = sorted(set(REQUIRED_SOURCE_FIELDS) - set(source_schema))
    duplicate_counts = _duplicate_counts_from_eda()
    integration_manifest_path = PROJECT_ROOT / "data" / "evidence" / "atn_integration_manifest.json"
    integration_manifest = (
        json.loads(integration_manifest_path.read_text(encoding="utf-8"))
        if integration_manifest_path.exists()
        else {}
    )
    processed_rows = int(totals["source_rows"])
    profile = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "dataset": "All the News 2.1",
        "original_publisher": ORIGINAL_PUBLISHER,
        "original_source_page_archived": ORIGINAL_ARCHIVE_PAGE,
        "redistribution_source": DATASET_URL,
        "dataset_revision": integration_manifest.get("dataset_revision"),
        "expected_rows_reference": EXPECTED_ROWS,
        "processed_rows": processed_rows,
        "complete_stream": True,
        "row_count_matches_reference": processed_rows == EXPECTED_ROWS,
        "source_columns": list(source_schema),
        "source_schema": source_schema,
        "missing_required_source_fields": missing_required,
        "batch_size": None,
        "processing": (
            f"Complete local Parquet mirror ({len(files)} files) profiled with PySpark "
            "in one bounded-memory aggregation. Article text is cleaned inside Spark "
            "but never persisted; only aggregates are written."
        ),
        "article_text_persisted": False,
        "synthetic_corpus_modified": False,
        "profile": {
            **totals,
            "publication_counts": dict(sorted(publication_counts.items())),
            "section_counts": dict(sorted(section_counts.items())),
            "year_counts": dict(sorted(year_counts.items())),
            "word_count_buckets": dict(sorted(word_count_buckets.items())),
            "year_publication_section_counts": [
                {
                    "year": year,
                    "publication": publication,
                    "section": section,
                    "articles": count,
                }
                for (year, publication, section), count in sorted(
                    year_publication_section_counts.items()
                )
            ],
            "duplicate_counts": dict(sorted(duplicate_counts.items())),
            "missing_required_source_fields": missing_required,
            "mean_article_word_count": (
                round(totals["total_word_count"] / totals["nonempty_articles"], 2)
                if totals["nonempty_articles"]
                else None
            ),
        },
        "layers": integration_manifest.get("layers", {}),
        "deduplication": integration_manifest.get("deduplication", {}),
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(profile, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return profile


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Profile the complete All the News 2.1 corpus with PySpark aggregates."
    )
    parser.add_argument(
        "--output",
        default="data/all_the_news_2_1_profile.json",
        help="Aggregate-only JSON output path.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=10_000,
        help="Maximum rows passed to Spark per batch in streaming mode.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        help="Optional row limit for a small connectivity/profile test.",
    )
    parser.add_argument(
        "--from-parquet",
        action="store_true",
        help="Profile the complete local Parquet mirror (recommended full-corpus run).",
    )
    parser.add_argument(
        "--download",
        action="store_true",
        help="Download the complete Hugging Face Parquet mirror into data/raw.",
    )
    args = parser.parse_args()

    if args.download:
        from src.atn_integration import download_raw_corpus

        destination = download_raw_corpus()
        print(f"Downloaded All the News Parquet mirror to {destination}")
        return

    if args.from_parquet:
        profile = profile_local_parquet(output_path=args.output)
    else:
        profile = profile_dataset(
            output_path=args.output,
            batch_size=args.batch_size,
            limit=args.limit,
        )
    print(
        f"Profiled {profile['processed_rows']:,} articles; "
        f"aggregate report: {_profile_output_path(args.output)}"
    )


if __name__ == "__main__":
    main()
