"""Five-layer All the News integration pipeline.

The complete All the News 2.1 mirror (36 Parquet files, 2,688,878 rows,
~5.3 GB) is the immutable raw layer.  Earlier versions wrote two full-text
copies of every article (interim + processed), which pushed the project above
8.5 GB without adding analytical value.  This version keeps the raw text as
the single source of truth and writes:

raw/        data/raw/all_the_news_hf/          untouched Parquet mirror
interim/    data/interim/atn_audit/            compact all-row dedup/quality audit
processed/  data/processed/atn_corpus/         compact deduplicated metadata index
analytical/ data/analytical/                   sample text + EDA/model outputs
evidence/   data/evidence/                     manifests, metrics, explainability

The compact processed index deliberately excludes article bodies, titles and
URLs.  They are resolved from the raw Parquet layer on demand (see
``src/atn_analytics.py``), so a 2.69M-row corpus does not create a second
multi-gigabyte text lake.  PySpark performs the full-corpus normalization,
hashing, window-based deduplication and aggregation in bounded-memory stages.

Run:
    python src/atn_integration.py
    python src/atn_integration.py --limit-files 2   # smoke test
"""

from __future__ import annotations

import argparse
import gc
import hashlib
import html
import json
import math
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

try:  # Optional: record the true process peak instead of estimating it.
    import psutil
except ImportError:  # pragma: no cover - psutil is present on the project host
    psutil = None  # type: ignore[assignment]

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

DATASET_ID = "Tooaaan/all-the-news-2-1-Component-one"
DATASET_URL = f"https://huggingface.co/datasets/{DATASET_ID}"
DATASET_REVISION = "76fb9dd75fec97f5fe90175c1496996c86e79b19"
EXPECTED_ROWS = 2_688_878
RAW_DIR = PROJECT_ROOT / "data" / "raw" / "all_the_news_hf"
RAW_DATA_DIR = RAW_DIR / "data"
INTERIM_DIR = PROJECT_ROOT / "data" / "interim" / "atn_audit"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed" / "atn_corpus"
OTHER_PROCESSED_DIR = PROJECT_ROOT / "data" / "processed" / "integrated_corpus"
ANALYTICAL_DIR = PROJECT_ROOT / "data" / "analytical"
EVIDENCE_DIR = PROJECT_ROOT / "data" / "evidence"
MANIFEST_PATH = EVIDENCE_DIR / "atn_integration_manifest.json"
EDA_PATH = ANALYTICAL_DIR / "atn_eda.json"
TEMP_ROOT = Path(tempfile.gettempdir()) / "opencode" / "atn-spark"
HADOOP_HOME = PROJECT_ROOT / "tools" / "winutils" / "hadoop-3.3.6"

BATCH_SIZE = 20_000
MIN_WORDS = 5
HASH_CHARS = 32  # 128-bit prefix of SHA-256; collision-safe at this scale.

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WHITESPACE_RE = re.compile(r"\s+")
_URL_RE = re.compile(r"https?://\S+|www\.\S+")
_NON_ALNUM_RE = re.compile(r"[^a-z0-9 ]")

# Canonical sections used by the All the News model.  The raw section labels
# are preserved in ``section_raw``; the mapping is deterministic and auditable.
SECTION_RULES: tuple[tuple[str, str], ...] = (
    ("politics", "Politics"),
    ("election", "Politics"),
    ("congress", "Politics"),
    ("senate", "Politics"),
    ("white house", "Politics"),
    ("business", "Business"),
    ("financial", "Business"),
    ("market", "Business"),
    ("company news", "Business"),
    ("deals", "Business"),
    ("bonds", "Business"),
    ("commodit", "Business"),
    ("econom", "Business"),
    ("energy", "Business"),
    ("world", "World"),
    ("international", "World"),
    ("global", "World"),
    ("brexit", "World"),
    ("tech", "Technology"),
    ("technology", "Technology"),
    ("sport", "Sports"),
    ("entertain", "Entertainment"),
    ("celebrity", "Entertainment"),
    ("music", "Entertainment"),
    ("noisey", "Entertainment"),
    ("arts", "Entertainment"),
    ("hyperallergic", "Entertainment"),
    ("health", "Health"),
    ("wellness", "Health"),
    ("science", "Science"),
    ("environment", "Science"),
    ("climate", "Science"),
    ("space", "Science"),
    ("food", "Lifestyle"),
    ("travel", "Lifestyle"),
    ("identity", "Lifestyle"),
    ("drug", "Lifestyle"),
    ("games", "Lifestyle"),
    ("astro", "Lifestyle"),
    ("guide to right now", "Lifestyle"),
)
CANONICAL_SECTIONS = (
    "Politics",
    "Business",
    "World",
    "Technology",
    "Sports",
    "Entertainment",
    "Health",
    "Science",
    "Lifestyle",
    "Other",
    "Unknown",
)

OUTPUT_COLUMNS = [
    "article_id",
    "source_record_id",
    "title",
    "article_text",
    "author",
    "publisher",
    "publication_date",
    "publication_year",
    "publication_month",
    "article_url",
    "section",
    "section_raw",
    "category",
    "collection_source",
    "is_synthetic",
    "ingestion_timestamp",
    "content_hash",
    "title_hash",
    "url_hash",
    "title_content_hash",
    "dedup_key",
    "word_count",
    "date_is_derived",
    "provenance",
    "source_file",
    "source_row",
    "source_dataset",
    "source_revision",
]
OUTPUT_SCHEMA = pa.schema(
    [
        ("article_id", pa.string()),
        ("source_record_id", pa.string()),
        ("title", pa.string()),
        ("article_text", pa.string()),
        ("author", pa.string()),
        ("publisher", pa.string()),
        ("publication_date", pa.string()),
        ("publication_year", pa.int32()),
        ("publication_month", pa.int32()),
        ("article_url", pa.string()),
        ("section", pa.string()),
        ("section_raw", pa.string()),
        ("category", pa.string()),
        ("collection_source", pa.string()),
        ("is_synthetic", pa.bool_()),
        ("ingestion_timestamp", pa.string()),
        ("content_hash", pa.string()),
        ("title_hash", pa.string()),
        ("url_hash", pa.string()),
        ("title_content_hash", pa.string()),
        ("dedup_key", pa.string()),
        ("word_count", pa.int32()),
        ("date_is_derived", pa.bool_()),
        ("provenance", pa.string()),
        ("source_file", pa.string()),
        ("source_row", pa.int64()),
        ("source_dataset", pa.string()),
        ("source_revision", pa.string()),
    ]
)

# Compact schemas for the text-lean layers.
AUDIT_COLUMNS = [
    "article_id",
    "source_file",
    "url_hash",
    "content_hash",
    "title_content_hash",
    "is_duplicate",
    "duplicate_reason",
    "content_duplicate",
    "publisher",
    "section",
    "publication_year",
    "word_count",
]
PROCESSED_COLUMNS = [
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
    "collection_source",
    "is_synthetic",
    "source_dataset",
    "source_revision",
]


# ---------------------------------------------------------------------------
# Text helpers (also used by the bounded-memory legacy path and unit tests)
# ---------------------------------------------------------------------------
def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def sha256_file(path: str | Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def clean_text(value: Any) -> str:
    """Strip HTML tags/entities and collapse whitespace while keeping text."""
    if value is None:
        return ""
    if isinstance(value, float) and math.isnan(value):
        return ""
    text = str(value)
    if "&" in text:
        text = html.unescape(text)
    if "<" in text:
        text = _HTML_TAG_RE.sub(" ", text)
    if "\n" in text or "\r" in text or "\t" in text or "  " in text:
        text = _WHITESPACE_RE.sub(" ", text)
    return text.strip()


def normalize_for_hash(value: Any) -> str:
    """Lowercase, remove URLs/punctuation and collapse whitespace."""
    text = clean_text(value).lower()
    text = _URL_RE.sub(" ", text)
    text = _NON_ALNUM_RE.sub(" ", text)
    return _WHITESPACE_RE.sub(" ", text).strip()


def canonical_url(value: Any) -> str:
    text = clean_text(value).strip().lower()
    if not text:
        return ""
    text = re.sub(r"#.*$", "", text)
    text = re.sub(r"\?.*$", "", text)
    text = re.sub(r"^https?://", "", text)
    text = re.sub(r"^www\.", "", text)
    return text.rstrip("/")


def normalize_section(value: Any) -> tuple[str, str]:
    raw = clean_text(value)
    if not raw or raw.lower() in {"none", "null", "nan", "(missing)"}:
        return "Unknown", raw
    lowered = raw.lower()
    for needle, label in SECTION_RULES:
        if needle in lowered:
            return label, raw
    return "Other", raw


def normalize_publisher(value: Any) -> str:
    publisher = clean_text(value)
    if not publisher or publisher.lower() in {"none", "null", "nan"}:
        return "Unknown Publisher"
    return re.sub(r"\s+", " ", publisher)


def parse_dates(frame: pd.DataFrame) -> tuple[pd.Series, pd.Series, pd.Series]:
    """Return (ISO date series, derived flag series, parsed datetime series)."""
    text = frame.get("date", pd.Series([""] * len(frame), index=frame.index))
    text = text.fillna("").astype(str).str.strip()
    parsed = pd.to_datetime(text.replace("", pd.NA), errors="coerce", format="mixed")

    year = pd.to_numeric(frame.get("year", pd.Series(index=frame.index, dtype=object)), errors="coerce")
    month = pd.to_numeric(frame.get("month", pd.Series(index=frame.index, dtype=object)), errors="coerce")
    day = pd.to_numeric(frame.get("day", pd.Series(index=frame.index, dtype=object)), errors="coerce")
    derived = parsed.isna()
    if derived.any():
        fallback = pd.to_datetime(
            pd.DataFrame({"year": year, "month": month, "day": day}), errors="coerce"
        )
        parsed = parsed.fillna(fallback)
    iso = parsed.dt.strftime("%Y-%m-%d")
    return iso.fillna(""), derived, parsed


def word_count_series(text: pd.Series) -> pd.Series:
    cleaned = text.fillna("").astype(str)
    counts = cleaned.apply(str.count, args=(" ",)) + 1
    counts = counts.where(cleaned.str.len() > 0, 0)
    return counts.fillna(0).astype("int32")


# ---------------------------------------------------------------------------
# Deduplication index (legacy bounded path and cross-check helper)
# ---------------------------------------------------------------------------
class DedupIndex:
    """Incremental duplicate index keyed by URL and normalized title+content."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.exists():
            self.path.unlink()
        self.connection = sqlite3.connect(str(self.path))
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=NORMAL")
        self.connection.execute("PRAGMA temp_store=MEMORY")
        self.connection.execute("PRAGMA cache_size=-65536")
        self.connection.execute(
            "CREATE TABLE seen (kind TEXT NOT NULL, key TEXT NOT NULL, "
            "first_article_id TEXT, PRIMARY KEY (kind, key)) WITHOUT ROWID"
        )

    def _existing(self, kind: str, keys: list[str]) -> set[str]:
        found: set[str] = set()
        unique = list(dict.fromkeys(keys))
        for start in range(0, len(unique), 500):
            chunk = unique[start : start + 500]
            placeholders = ",".join("?" for _ in chunk)
            rows = self.connection.execute(
                f"SELECT key FROM seen WHERE kind=? AND key IN ({placeholders})",
                [kind, *chunk],
            ).fetchall()
            found.update(row[0] for row in rows)
        return found

    def mark_hashes(
        self,
        article_ids: list[str],
        url_keys: list[str],
        title_content_keys: list[str],
        content_keys: list[str],
    ) -> list[dict[str, Any]]:
        known = {
            "url": self._existing("url", url_keys),
            "title_content": self._existing("title_content", title_content_keys),
            "content": self._existing("content", content_keys),
        }
        local = {"url": set(), "title_content": set(), "content": set()}
        results: list[dict[str, Any]] = []
        new_keys: list[tuple[str, str, str]] = []
        for article_id, url_key, tc_key, content_key in zip(
            article_ids, url_keys, title_content_keys, content_keys
        ):
            reasons: list[str] = []
            for kind, key in (("url", url_key), ("title_content", tc_key)):
                if not key:
                    continue
                if key in known[kind] or key in local[kind]:
                    reasons.append("duplicate_url" if kind == "url" else "duplicate_title_content")
                else:
                    local[kind].add(key)
                    new_keys.append((kind, key, article_id))
            content_duplicate = False
            if content_key:
                if content_key in known["content"] or content_key in local["content"]:
                    content_duplicate = True
                else:
                    local["content"].add(content_key)
                    new_keys.append(("content", content_key, article_id))
            results.append(
                {
                    "article_id": article_id,
                    "is_duplicate": bool(reasons),
                    "duplicate_reason": "+".join(reasons) if reasons else "",
                    "content_duplicate": bool(content_duplicate),
                }
            )
        if new_keys:
            with self.connection:
                self.connection.executemany(
                    "INSERT OR IGNORE INTO seen (kind, key, first_article_id) VALUES (?, ?, ?)",
                    new_keys,
                )
        return results

    def mark_batch(self, records: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
        rows = list(records)
        return self.mark_hashes(
            [row["article_id"] for row in rows],
            [row.get("url_hash", "") for row in rows],
            [row.get("title_content_hash", "") for row in rows],
            [row.get("content_hash", "") for row in rows],
        )

    def close(self) -> None:
        self.connection.close()


# ---------------------------------------------------------------------------
# Legacy bounded batch normalization (kept for tests and small fallback runs)
# ---------------------------------------------------------------------------
def normalize_atn_batch(
    frame: pd.DataFrame,
    *,
    source_file: str,
    file_index: int,
    start_row: int,
    retrieved_at: str,
) -> pd.DataFrame:
    """Normalize one bounded batch of All the News rows into the unified schema."""
    frame = frame.reset_index(drop=True)
    title = frame.get("title", pd.Series([""] * len(frame))).fillna("").astype(str).map(clean_text)
    body = frame.get("article", pd.Series([""] * len(frame))).fillna("").astype(str).map(clean_text)
    author = frame.get("author", pd.Series([""] * len(frame))).fillna("").astype(str).map(clean_text)
    publisher = frame.get("publication", pd.Series([""] * len(frame))).map(normalize_publisher)
    raw_section = frame.get("section", pd.Series([""] * len(frame)))
    section_pairs = raw_section.map(normalize_section)
    section = section_pairs.map(lambda pair: pair[0])
    section_raw = section_pairs.map(lambda pair: pair[1])
    url = frame.get("url", pd.Series([""] * len(frame))).fillna("").astype(str).str.strip()
    dates, derived, parsed = parse_dates(frame)

    title_norm = title.map(normalize_for_hash)
    content_hash = body.map(sha256_text)
    title_hash = title_norm.map(sha256_text)
    url_hash = url.map(canonical_url).map(lambda value: sha256_text(value) if value else "")
    title_content_hash = (title_norm + "\x1f" + content_hash).map(sha256_text)
    dedup_key = url_hash.where(url_hash != "", title_content_hash)

    row_numbers = np.arange(start_row, start_row + len(frame), dtype=np.int64)
    article_ids = [f"ATN-{file_index:02d}-{row:07d}" for row in row_numbers]
    idx_values = frame.get("idx", pd.Series([""] * len(frame))).astype(str).tolist()
    article_idx_values = frame.get("article_idx", pd.Series([""] * len(frame))).astype(str).tolist()
    publication_values = frame.get("publication", pd.Series([""] * len(frame))).map(clean_text).tolist()
    section_raw_values = section_raw.tolist()
    url_values = url.tolist()
    source_ids = []
    for offset, original in enumerate(idx_values):
        if not original or original.lower() in {"none", "nan"}:
            original = article_idx_values[offset]
        try:
            original = str(int(float(original)))
        except (TypeError, ValueError):
            original = str(start_row + offset)
        source_ids.append(f"{Path(source_file).stem}:{original}")

    provenance = [
        json.dumps(
            {
                "dataset": "All the News 2.1",
                "dataset_id": DATASET_ID,
                "dataset_revision": DATASET_REVISION,
                "source_url": DATASET_URL,
                "source_file": source_file,
                "source_row": int(row_numbers[i]),
                "original_idx": idx_values[i],
                "original_article_idx": article_idx_values[i],
                "original_publication": publication_values[i],
                "original_section": section_raw_values[i],
                "original_url": url_values[i],
                "retrieved_at": retrieved_at,
                "licence": "Publisher copyright remains with the original outlet; research use.",
            },
            ensure_ascii=False,
            sort_keys=True,
        )
        for i in range(len(frame))
    ]

    return pd.DataFrame(
        {
            "article_id": article_ids,
            "source_record_id": source_ids,
            "title": title,
            "article_text": body,
            "author": author.where(author != "", "Unknown Author"),
            "publisher": publisher,
            "publication_date": dates,
            "publication_year": parsed.dt.year.astype("Int32"),
            "publication_month": parsed.dt.month.astype("Int32"),
            "article_url": url,
            "section": section,
            "section_raw": section_raw,
            "category": section,
            "collection_source": "all_the_news",
            "is_synthetic": False,
            "ingestion_timestamp": "",
            "content_hash": content_hash,
            "title_hash": title_hash,
            "url_hash": url_hash,
            "title_content_hash": title_content_hash,
            "dedup_key": dedup_key,
            "word_count": word_count_series(body),
            "date_is_derived": derived.astype(bool),
            "provenance": provenance,
            "source_file": source_file,
            "source_row": row_numbers,
            "source_dataset": "All the News 2.1 (Hugging Face mirror)",
            "source_revision": DATASET_REVISION,
        }
    )[OUTPUT_COLUMNS]


def dataframe_to_table(frame: pd.DataFrame) -> pa.Table:
    table = pa.Table.from_pandas(frame, preserve_index=False)
    arrays = []
    for field in OUTPUT_SCHEMA:
        column = table.column(field.name)
        if field.type == pa.int32():
            column = column.cast(pa.int32())
        elif field.type == pa.int64():
            column = column.cast(pa.int64())
        elif field.type == pa.bool_():
            column = column.cast(pa.bool_())
        else:
            column = column.cast(pa.string())
        arrays.append(column)
    return pa.Table.from_arrays(arrays, schema=OUTPUT_SCHEMA)


# ---------------------------------------------------------------------------
# Raw provenance
# ---------------------------------------------------------------------------
def download_raw_corpus() -> Path:
    """Download the complete Hugging Face Parquet mirror without modifying it."""
    try:
        from huggingface_hub import snapshot_download
    except ImportError as exc:  # pragma: no cover - dependency guard
        raise RuntimeError(
            "huggingface_hub is required to download the corpus. "
            "Install it with: python -m pip install huggingface_hub"
        ) from exc
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    snapshot_download(
        repo_id=DATASET_ID,
        repo_type="dataset",
        local_dir=str(RAW_DIR),
        allow_patterns=["data/*.parquet", "README.md", "dataset_infos.json"],
        max_workers=4,
    )
    return RAW_DIR


def raw_files() -> list[Path]:
    return sorted(RAW_DATA_DIR.glob("*.parquet"))


def verify_raw(files: list[Path] | None = None) -> dict[str, Any]:
    files = list(files or raw_files())
    if not files:
        raise FileNotFoundError(
            f"No All the News parquet files found in {RAW_DATA_DIR}. "
            "Run: python src/profile_all_the_news_hf.py --download"
        )
    metadata = []
    total_rows = 0
    total_bytes = 0
    for path in files:
        parquet = pq.ParquetFile(path)
        rows = parquet.metadata.num_rows
        total_rows += rows
        total_bytes += path.stat().st_size
        metadata.append(
            {
                "file": path.name,
                "rows": int(rows),
                "bytes": path.stat().st_size,
                "schema": [field.name for field in parquet.schema_arrow],
            }
        )
    return {
        "dataset": "All the News 2.1",
        "dataset_id": DATASET_ID,
        "dataset_url": DATASET_URL,
        "revision": DATASET_REVISION,
        "raw_dir": str(RAW_DIR.relative_to(PROJECT_ROOT)).replace("\\", "/"),
        "files": metadata,
        "file_count": len(files),
        "rows": int(total_rows),
        "bytes": int(total_bytes),
        "expected_rows": EXPECTED_ROWS,
        "matches_expected_rows": total_rows == EXPECTED_ROWS,
        "sha256": {path.name: sha256_file(path) for path in files},
        "columns": metadata[0]["schema"] if metadata else [],
        "verified_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "article_text_modified": False,
    }


# ---------------------------------------------------------------------------
# Existing source normalization (small sources keep full text)
# ---------------------------------------------------------------------------
OTHER_SOURCES = {
    "reuters": {
        "path": PROJECT_ROOT / "data" / "real_news" / "raw_news_articles_real.csv",
        "display_name": "Reuters-21578 via NLTK",
        "is_synthetic": False,
        "licence": "Reuters Ltd.; free distribution for research use only",
    },
    "live_rss": {
        "path": PROJECT_ROOT / "data" / "real_news" / "live_rss_articles.csv",
        "display_name": "Live RSS snapshot (BBC / NYT / NPR / CBS)",
        "is_synthetic": False,
        "licence": "Publisher copyright; RSS syndication; descriptive research use",
    },
    "synthetic": {
        "path": PROJECT_ROOT / "data" / "raw_news_articles.csv",
        "display_name": "Synthetic benchmark (template-generated)",
        "is_synthetic": True,
        "licence": "Project code MIT; generated text, no third-party article text",
    },
}
OTHER_PREFIX = {"reuters": "RTR", "live_rss": "RSS", "synthetic": "SYN"}


def normalize_other_source(source: str, config: dict[str, Any], retrieved_at: str) -> pd.DataFrame:
    path = Path(config["path"])
    if not path.exists():
        raise FileNotFoundError(path)
    frame = pd.read_csv(path, low_memory=False)
    title = frame.get("title", pd.Series([""] * len(frame))).fillna("").astype(str).map(clean_text)
    body = frame.get("content", pd.Series([""] * len(frame))).fillna("").astype(str).map(clean_text)
    author = frame.get("author", pd.Series([""] * len(frame))).fillna("").astype(str).map(clean_text)
    publisher = frame.get("publication", pd.Series([""] * len(frame))).map(normalize_publisher)
    category = frame.get("category", pd.Series([""] * len(frame))).fillna("").astype(str).map(clean_text)
    section = category.map(lambda value: normalize_section(value)[0])
    url = frame.get("url", pd.Series([""] * len(frame))).fillna("").astype(str).str.strip()
    date_text = frame.get("date", pd.Series([""] * len(frame))).fillna("").astype(str).str.strip()
    parsed = pd.to_datetime(date_text.replace("", pd.NA), errors="coerce")
    dates = parsed.dt.strftime("%Y-%m-%d").fillna("")
    original_ids = frame.get("article_id", pd.Series([""] * len(frame))).fillna("").astype(str)
    article_ids = [
        f"{OTHER_PREFIX[source]}-{value}" if value else f"{OTHER_PREFIX[source]}-{i:07d}"
        for i, value in enumerate(original_ids)
    ]
    title_norm = title.map(normalize_for_hash)
    body_norm = body.map(normalize_for_hash)
    content_hash = body_norm.map(sha256_text)
    title_hash = title_norm.map(sha256_text)
    url_hash = url.map(canonical_url).map(lambda value: sha256_text(value) if value else "")
    title_content_hash = (title_norm + "\x1f" + content_hash).map(sha256_text)
    dedup_key = url_hash.where(url_hash != "", title_content_hash)
    provenance = [
        json.dumps(
            {
                "source_name": source,
                "source_file": str(path.relative_to(PROJECT_ROOT)).replace("\\", "/"),
                "original_article_id": original_ids.iat[i],
                "original_publication": publisher.iat[i],
                "original_category": category.iat[i],
                "retrieved_at": retrieved_at,
                "licence": config["licence"],
            },
            ensure_ascii=False,
            sort_keys=True,
        )
        for i in range(len(frame))
    ]
    return pd.DataFrame(
        {
            "article_id": article_ids,
            "source_record_id": original_ids,
            "title": title,
            "article_text": body,
            "author": author.where(author != "", "Unknown Author"),
            "publisher": publisher,
            "publication_date": dates,
            "publication_year": parsed.dt.year.astype("Int32"),
            "publication_month": parsed.dt.month.astype("Int32"),
            "article_url": url,
            "section": section,
            "section_raw": category,
            "category": category,
            "collection_source": source,
            "is_synthetic": bool(config["is_synthetic"]),
            "ingestion_timestamp": frame.get("collected_at", "").astype(str) if "collected_at" in frame else "",
            "content_hash": content_hash,
            "title_hash": title_hash,
            "url_hash": url_hash,
            "title_content_hash": title_content_hash,
            "dedup_key": dedup_key,
            "word_count": word_count_series(body),
            "date_is_derived": source == "reuters",
            "provenance": provenance,
            "source_file": str(path.relative_to(PROJECT_ROOT)).replace("\\", "/"),
            "source_row": np.arange(len(frame), dtype=np.int64),
            "source_dataset": config["display_name"],
            "source_revision": "",
        }
    )[OUTPUT_COLUMNS]


# ---------------------------------------------------------------------------
# Spark full-corpus pipeline
# ---------------------------------------------------------------------------
def _ensure_windows_spark_env() -> None:
    """Make winutils/Hadoop native libraries discoverable on Windows."""
    if os.name != "nt" or not HADOOP_HOME.exists():
        return
    os.environ.setdefault("HADOOP_HOME", str(HADOOP_HOME))
    hadoop_bin = str(HADOOP_HOME / "bin")
    current_path = os.environ.get("PATH", "")
    if hadoop_bin.lower() not in current_path.lower():
        os.environ["PATH"] = hadoop_bin + os.pathsep + current_path


def spark_session(app_name: str = "AllTheNewsIntegration"):
    """Create a bounded-memory local Spark session for the 2.69M-row corpus."""
    _ensure_windows_spark_env()
    TEMP_ROOT.mkdir(parents=True, exist_ok=True)
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[6]"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "48"))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.files.maxPartitionBytes", "64m")
        .config("spark.ui.enabled", "false")
        .config("spark.local.dir", str(TEMP_ROOT / "scratch"))
        .config("spark.sql.warehouse.dir", str(TEMP_ROOT / "warehouse"))
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def _clean_expr(column: str):
    from pyspark.sql import functions as F

    text = F.coalesce(F.col(column).cast("string"), F.lit(""))
    text = F.regexp_replace(text, r"<[^>]*>", " ")
    for entity, replacement in (
        ("&nbsp;", " "),
        ("&amp;", "&"),
        ("&quot;", '"'),
        ("&#39;", "'"),
        ("&lt;", "<"),
        ("&gt;", ">"),
    ):
        text = F.regexp_replace(text, re.escape(entity), replacement)
    return F.trim(F.regexp_replace(text, r"\s+", " "))


def _title_norm_expr(column: str):
    from pyspark.sql import functions as F

    text = F.lower(_clean_expr(column))
    text = F.regexp_replace(text, r"https?://\S+|www\.\S+", " ")
    text = F.regexp_replace(text, r"[^a-z0-9 ]", " ")
    return F.trim(F.regexp_replace(text, r"\s+", " "))


def _canonical_url_expr(column: str):
    from pyspark.sql import functions as F

    text = F.lower(F.trim(F.coalesce(F.col(column).cast("string"), F.lit(""))))
    text = F.regexp_replace(text, r"#.*$", "")
    text = F.regexp_replace(text, r"\?.*$", "")
    text = F.regexp_replace(text, r"^https?://", "")
    text = F.regexp_replace(text, r"^www\.", "")
    return F.regexp_replace(text, r"/+$", "")


def _section_expr():
    from pyspark.sql import functions as F

    raw = F.trim(F.coalesce(F.col("section").cast("string"), F.lit("")))
    lowered = F.lower(raw)
    expr = F.when(
        (F.length(raw) == 0) | lowered.isin("none", "null", "nan", "(missing)"),
        F.lit("Unknown"),
    )
    for needle, label in SECTION_RULES:
        expr = expr.when(lowered.contains(needle), F.lit(label))
    return raw, expr.otherwise(F.lit("Other"))


def _date_exprs():
    from pyspark.sql import functions as F

    date_text = F.trim(F.coalesce(F.col("date").cast("string"), F.lit("")))
    primary = F.coalesce(
        F.to_date(F.try_to_timestamp(date_text, F.lit("yyyy-MM-dd HH:mm:ss"))),
        F.to_date(F.try_to_timestamp(date_text, F.lit("yyyy-MM-dd"))),
        F.to_date(F.try_to_timestamp(date_text, F.lit("M/d/yyyy"))),
    )
    fallback = F.when(
        F.col("year").cast("int").between(1900, 2030)
        & F.col("month").cast("int").between(1, 12)
        & F.col("day").cast("int").between(1, 31),
        F.make_date(
            F.col("year").cast("int"),
            F.col("month").cast("int"),
            F.col("day").cast("int"),
        ),
    )
    return primary, F.coalesce(primary, fallback)


def _hash_expr(expr, chars: int = HASH_CHARS):
    from pyspark.sql import functions as F

    return F.substring(F.sha2(expr, 256), 1, chars)


def _prepare_frame(raw):
    """Add cleaned text, hashes, dates, sections and quality flags."""
    from pyspark.sql import functions as F

    filename = F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1)
    source_file = F.concat(F.lit("data/raw/all_the_news_hf/data/"), filename)
    body = _clean_expr("article")
    title_clean = _clean_expr("title")
    title_norm = _title_norm_expr("title")
    content_hash = _hash_expr(body)
    title_hash = _hash_expr(title_norm)
    url_clean = F.trim(F.coalesce(F.col("url").cast("string"), F.lit("")))
    canonical = _canonical_url_expr("url")
    url_hash = F.when(F.length(canonical) > 0, _hash_expr(canonical)).otherwise(
        F.lit(None).cast("string")
    )
    title_content_hash = _hash_expr(F.concat_ws("\x1f", title_norm, content_hash))
    raw_section, section = _section_expr()
    primary_date, publication_date = _date_exprs()
    word_count = F.when(F.length(body) > 0, F.size(F.split(body, " "))).otherwise(F.lit(0))
    publisher = F.trim(F.coalesce(F.col("publication").cast("string"), F.lit("")))
    publisher = F.when(
        (F.length(publisher) == 0)
        | F.lower(publisher).isin("none", "null", "nan"),
        F.lit("Unknown Publisher"),
    ).otherwise(publisher)
    author = F.trim(F.coalesce(F.col("author").cast("string"), F.lit("")))
    missing_author = (F.length(author) == 0) | F.lower(author).isin("none", "null", "nan")
    article_id = F.concat(F.lit("ATN-"), F.substring(title_content_hash, 1, 20))
    idx_text = F.coalesce(F.col("idx").cast("string"), F.col("article_idx").cast("string"), F.lit(""))
    source_record_id = F.concat(
        F.regexp_extract(filename, r"^(.*)\.parquet$", 1), F.lit(":"), idx_text
    )
    order_key = F.struct(
        source_file,
        F.col("idx").cast("int"),
        F.col("article_idx").cast("int"),
        F.col("_title_content_hash"),
    )
    return (
        raw.withColumn("source_file", source_file)
        .withColumn("_body", body)
        .withColumn("_title_clean", title_clean)
        .withColumn("_title_norm", title_norm)
        .withColumn("_content_hash", content_hash)
        .withColumn("_title_hash", title_hash)
        .withColumn("_url_clean", url_clean)
        .withColumn("_url_hash", url_hash)
        .withColumn("_title_content_hash", title_content_hash)
        .withColumn("_section_raw", raw_section)
        .withColumn("_section", section)
        .withColumn("_primary_date", primary_date)
        .withColumn("_publication_date", publication_date)
        .withColumn("_publication_year", F.year(publication_date).cast("int"))
        .withColumn("_publication_month", F.month(publication_date).cast("int"))
        .withColumn("_word_count", word_count)
        .withColumn("_publisher", publisher)
        .withColumn("_author", F.when(missing_author, F.lit("Unknown Author")).otherwise(author))
        .withColumn("_missing_author", missing_author)
        .withColumn("_article_id", article_id)
        .withColumn("_source_record_id", source_record_id)
        .withColumn("_order_key", order_key)
        .withColumn("_empty_article", F.length(body) == 0)
        .withColumn("_empty_title", F.length(title_clean) == 0)
        .withColumn("_missing_url", F.length(url_clean) == 0)
        .withColumn("_unknown_section", section == "Unknown")
        .withColumn("_invalid_date", publication_date.isNull())
        .withColumn("_derived_date", primary_date.isNull())
        .withColumn("_below_min_words", word_count < MIN_WORDS)
    )


def _flag_duplicates(prepared):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    order = F.col("_order_key").asc_nulls_last()
    url_window = Window.partitionBy("_url_hash").orderBy(order)
    tc_window = Window.partitionBy("_title_content_hash").orderBy(order)
    content_window = Window.partitionBy("_content_hash").orderBy(order)
    url_duplicate = F.col("_url_hash").isNotNull() & (
        F.row_number().over(url_window) > 1
    )
    tc_duplicate = F.row_number().over(tc_window) > 1
    content_duplicate = F.row_number().over(content_window) > 1
    return (
        prepared.withColumn("_url_duplicate", url_duplicate)
        .withColumn("_tc_duplicate", tc_duplicate)
        .withColumn("_content_duplicate", content_duplicate)
        .withColumn("_is_duplicate", F.col("_url_duplicate") | F.col("_tc_duplicate"))
        .withColumn(
            "_duplicate_reason",
            F.concat_ws(
                "+",
                F.when(F.col("_url_duplicate"), F.lit("duplicate_url")),
                F.when(F.col("_tc_duplicate"), F.lit("duplicate_title_content")),
            ),
        )
    )


def _lean_frame(flagged):
    """Drop article text before caching/aggregating."""
    from pyspark.sql import functions as F

    return flagged.select(
        F.col("_article_id").alias("article_id"),
        F.col("_source_record_id").alias("source_record_id"),
        F.col("_publisher").alias("publisher"),
        F.col("_publication_date").alias("publication_date"),
        F.col("_publication_year").alias("publication_year"),
        F.col("_publication_month").alias("publication_month"),
        F.col("_section").alias("section"),
        F.col("_section_raw").alias("section_raw"),
        F.col("_word_count").alias("word_count"),
        F.col("_title_content_hash").alias("title_content_hash"),
        F.coalesce(F.col("_url_hash"), F.col("_title_content_hash")).alias("dedup_key"),
        F.col("source_file"),
        F.col("_url_hash").alias("url_hash"),
        F.col("_content_hash").alias("content_hash"),
        F.col("_author").alias("author"),
        F.col("_is_duplicate").alias("is_duplicate"),
        F.col("_duplicate_reason").alias("duplicate_reason"),
        F.col("_content_duplicate").alias("content_duplicate"),
        F.col("_empty_article").alias("empty_article"),
        F.col("_empty_title").alias("empty_title"),
        F.col("_missing_author").alias("missing_author"),
        F.col("_missing_url").alias("missing_url"),
        F.col("_unknown_section").alias("unknown_section"),
        F.col("_invalid_date").alias("invalid_date"),
        F.col("_derived_date").alias("derived_date"),
        F.col("_below_min_words").alias("below_min_words"),
        F.lit("all_the_news").alias("collection_source"),
        F.lit(False).alias("is_synthetic"),
        F.lit("All the News 2.1 (Hugging Face mirror)").alias("source_dataset"),
        F.lit(DATASET_REVISION).alias("source_revision"),
    )


def _new_stats() -> dict[str, Any]:
    return {
        "rows_in": 0,
        "rows_kept": 0,
        "duplicate_rows": 0,
        "duplicate_url_rows": 0,
        "duplicate_title_content_rows": 0,
        "duplicate_both_rows": 0,
        "content_duplicate_rows": 0,
        "empty_article_rows": 0,
        "empty_title_rows": 0,
        "missing_author_rows": 0,
        "missing_url_rows": 0,
        "unknown_section_rows": 0,
        "invalid_date_rows": 0,
        "derived_date_rows": 0,
        "below_min_words_rows": 0,
        "word_counts": [],
        "publication_counts": Counter(),
        "section_counts": Counter(),
        "section_raw_counts": Counter(),
        "year_counts": Counter(),
        "month_counts": Counter(),
        "publisher_section_counts": Counter(),
        "year_publication_counts": Counter(),
        "year_section_counts": Counter(),
        "word_buckets": Counter(),
        "authors": Counter(),
        "duplicate_by_publication": Counter(),
    }


def _word_bucket(count: int) -> str:
    if count < 50:
        return "0-49"
    if count < 200:
        return "50-199"
    if count < 500:
        return "200-499"
    if count < 1000:
        return "500-999"
    return "1000+"


def _merge_case_counts(counter: Counter) -> dict[str, int]:
    """Merge labels that differ only by case (e.g. COLOMBIA / Colombia)."""
    groups: dict[str, list[tuple[str, int]]] = {}
    for key, value in counter.items():
        groups.setdefault(str(key).casefold(), []).append((str(key), int(value)))
    merged: dict[str, int] = {}
    for items in groups.values():
        total = sum(value for _, value in items)
        display = max(items, key=lambda item: (item[1], item[0]))[0]
        merged[display] = total
    return dict(sorted(merged.items()))


def _publisher_display_map(counter: Counter) -> dict[str, str]:
    groups: dict[str, list[tuple[str, int]]] = {}
    for key, value in counter.items():
        groups.setdefault(str(key).casefold(), []).append((str(key), int(value)))
    return {
        key.casefold(): max(items, key=lambda item: (item[1], item[0]))[0]
        for key, items in groups.items()
    }


def _canonical_composite(counter: Counter, publisher_map: dict[str, str]) -> dict[str, int]:
    merged: Counter = Counter()
    for key, value in counter.items():
        parts = str(key).split("||")
        if parts:
            parts[0] = publisher_map.get(parts[0].casefold(), parts[0])
        merged["||".join(parts)] += int(value)
    return dict(sorted(merged.items()))


def _collect_eda(lean, started: float) -> dict[str, Any]:
    from pyspark.sql import functions as F

    stats = _new_stats()
    total = lean.count()
    stats["rows_in"] = int(total)
    rows = lean.agg(
        F.sum(F.when(~F.col("is_duplicate"), 1).otherwise(0)).alias("kept"),
        F.sum(F.when(F.col("is_duplicate"), 1).otherwise(0)).alias("duplicates"),
        F.sum(F.when(F.col("duplicate_reason").contains("duplicate_url"), 1).otherwise(0)).alias("url_dups"),
        F.sum(F.when(F.col("duplicate_reason").contains("duplicate_title_content"), 1).otherwise(0)).alias("tc_dups"),
        F.sum(F.when(F.col("duplicate_reason") == "duplicate_url+duplicate_title_content", 1).otherwise(0)).alias("both_dups"),
        F.sum(F.when(F.col("content_duplicate"), 1).otherwise(0)).alias("content_dups"),
        F.sum(F.when(F.col("empty_article"), 1).otherwise(0)).alias("empty_articles"),
        F.sum(F.when(F.col("empty_title"), 1).otherwise(0)).alias("empty_titles"),
        F.sum(F.when(F.col("missing_author"), 1).otherwise(0)).alias("missing_authors"),
        F.sum(F.when(F.col("missing_url"), 1).otherwise(0)).alias("missing_urls"),
        F.sum(F.when(F.col("unknown_section"), 1).otherwise(0)).alias("unknown_sections"),
        F.sum(F.when(F.col("invalid_date"), 1).otherwise(0)).alias("invalid_dates"),
        F.sum(F.when(F.col("derived_date"), 1).otherwise(0)).alias("derived_dates"),
        F.sum(F.when(F.col("below_min_words"), 1).otherwise(0)).alias("below_min_words"),
        F.sum("word_count").alias("word_total"),
        F.avg("word_count").alias("word_mean"),
        F.min("word_count").alias("word_min"),
        F.max("word_count").alias("word_max"),
        F.expr("percentile_approx(word_count, 0.5)").alias("word_median"),
        F.expr("percentile_approx(word_count, 0.95)").alias("word_p95"),
        F.expr("percentile_approx(word_count, 0.99)").alias("word_p99"),
    ).collect()[0].asDict()
    stats["rows_kept"] = int(rows["kept"] or 0)
    stats["duplicate_rows"] = int(rows["duplicates"] or 0)
    stats["duplicate_url_rows"] = int(rows["url_dups"] or 0)
    stats["duplicate_title_content_rows"] = int(rows["tc_dups"] or 0)
    stats["duplicate_both_rows"] = int(rows["both_dups"] or 0)
    stats["content_duplicate_rows"] = int(rows["content_dups"] or 0)
    stats["empty_article_rows"] = int(rows["empty_articles"] or 0)
    stats["empty_title_rows"] = int(rows["empty_titles"] or 0)
    stats["missing_author_rows"] = int(rows["missing_authors"] or 0)
    stats["missing_url_rows"] = int(rows["missing_urls"] or 0)
    stats["unknown_section_rows"] = int(rows["unknown_sections"] or 0)
    stats["invalid_date_rows"] = int(rows["invalid_dates"] or 0)
    stats["derived_date_rows"] = int(rows["derived_dates"] or 0)
    stats["below_min_words_rows"] = int(rows["below_min_words"] or 0)
    stats["word_count_total"] = int(rows["word_total"] or 0)
    stats["word_count_mean"] = round(float(rows["word_mean"] or 0), 3)
    stats["word_count_median"] = int(rows["word_median"] or 0)
    stats["word_count_p95"] = int(rows["word_p95"] or 0)
    stats["word_count_p99"] = int(rows["word_p99"] or 0)
    stats["word_count_min"] = int(rows["word_min"] or 0)
    stats["word_count_max"] = int(rows["word_max"] or 0)

    def collect_counter(column: str) -> Counter:
        return Counter(
            {str(row[column]): int(row["count"]) for row in lean.groupBy(column).count().collect()}
        )

    publication_counts = collect_counter("publisher")
    publisher_map = _publisher_display_map(publication_counts)
    stats["publication_counts"] = Counter(_merge_case_counts(publication_counts))
    stats["section_counts"] = Counter(collect_counter("section"))
    stats["section_raw_counts"] = Counter(collect_counter("section_raw"))
    stats["year_counts"] = Counter(
        {str(row["publication_year"]) if row["publication_year"] is not None else "(missing)": int(row["count"])
         for row in lean.groupBy("publication_year").count().collect()}
    )
    stats["month_counts"] = Counter(
        {str(row["month"]): int(row["count"])
         for row in lean.select(
             F.coalesce(F.substring("publication_date", 1, 7), F.lit("(missing)")).alias("month")
         ).groupBy("month").count().collect()}
    )
    stats["publisher_section_counts"] = Counter(
        _canonical_composite(
            Counter({f"{row['publisher']}||{row['section']}": int(row["count"])
                     for row in lean.groupBy("publisher", "section").count().collect()}),
            publisher_map,
        )
    )
    stats["year_publication_counts"] = Counter(
        _canonical_composite(
            Counter({f"{row['publication_year'] if row['publication_year'] is not None else '(missing)'}||{row['publisher']}": int(row["count"])
                     for row in lean.groupBy("publication_year", "publisher").count().collect()}),
            publisher_map,
        )
    )
    stats["year_section_counts"] = Counter(
        {f"{row['publication_year'] if row['publication_year'] is not None else '(missing)'}||{row['section']}": int(row["count"])
         for row in lean.groupBy("publication_year", "section").count().collect()}
    )
    stats["word_buckets"] = Counter(
        {str(row["bucket"]): int(row["count"])
         for row in lean.select(
             F.when(F.col("word_count") < 50, "0-49")
             .when(F.col("word_count") < 200, "50-199")
             .when(F.col("word_count") < 500, "200-499")
             .when(F.col("word_count") < 1000, "500-999")
             .otherwise("1000+").alias("bucket")
         ).groupBy("bucket").count().collect()}
    )
    stats["authors"] = Counter(
        {str(row["author"]): int(row["count"])
         for row in lean.groupBy("author").count().orderBy(F.desc("count")).limit(100).collect()}
    )
    stats["duplicate_by_publication"] = Counter(
        {str(row["publisher"]): int(row["count"])
         for row in lean.filter(F.col("is_duplicate")).groupBy("publisher").count().collect()}
    )

    result = {key: value for key, value in stats.items() if key != "word_counts"}
    result["authors"] = _merge_case_counts(stats["authors"])
    result["authors"] = dict(sorted(result["authors"].items(), key=lambda item: -item[1])[:100])
    result["duplicate_by_publication"] = dict(
        sorted(
            Counter(
                {
                    publisher_map.get(str(k).casefold(), str(k)): int(v)
                    for k, v in stats["duplicate_by_publication"].items()
                }
            ).items()
        )
    )
    rows_in = stats["rows_in"] or 1
    result.update(
        {
            "aggregation_scope": (
                "All audited raw rows (duplicates included); duplicate flags and the "
                "deduplicated kept count are reported separately."
            ),
            "empty_article_pct": round(stats["empty_article_rows"] / rows_in * 100, 4),
            "missing_author_pct": round(stats["missing_author_rows"] / rows_in * 100, 4),
            "unknown_section_pct": round(stats["unknown_section_rows"] / rows_in * 100, 4),
            "derived_date_pct": round(stats["derived_date_rows"] / rows_in * 100, 4),
            "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "runtime_seconds": round(time.perf_counter() - started, 2),
        }
    )
    for key in (
        "publication_counts",
        "section_counts",
        "section_raw_counts",
        "year_counts",
        "month_counts",
        "publisher_section_counts",
        "year_publication_counts",
        "year_section_counts",
        "word_buckets",
    ):
        result[key] = dict(sorted(dict(result[key]).items()))
    return result


def _write_spark_parquet(frame, target: Path, partitions: int = 8) -> None:
    """Write through a space-free temp path, then move into the project."""
    target.parent.mkdir(parents=True, exist_ok=True)
    temp_dir = Path(tempfile.mkdtemp(prefix=f"atn-{target.name}-", dir=TEMP_ROOT))
    out = temp_dir / "out"
    try:
        frame.coalesce(partitions).write.mode("overwrite").option(
            "compression", "zstd"
        ).parquet(str(out))
        if target.exists():
            shutil.rmtree(target, ignore_errors=True)
        shutil.move(str(out), str(target))
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def _dir_size(path: Path) -> int:
    if not path.exists():
        return 0
    return int(sum(item.stat().st_size for item in path.rglob("*") if item.is_file()))


def run_integration(
    *,
    limit_files: int | None = None,
    include_other_sources: bool = True,
    batch_size: int = BATCH_SIZE,
) -> dict[str, Any]:
    """Run the complete five-layer integration with PySpark."""
    started = time.perf_counter()
    files = raw_files()
    if limit_files:
        files = files[:limit_files]
    if not files:
        raise FileNotFoundError(f"No raw parquet files in {RAW_DATA_DIR}")
    complete_corpus = limit_files is None and len(files) == len(raw_files())

    for directory in (ANALYTICAL_DIR, EVIDENCE_DIR):
        directory.mkdir(parents=True, exist_ok=True)

    raw_verification = verify_raw(files)
    print(
        f"[atn] raw={raw_verification['rows']:,} rows in "
        f"{raw_verification['file_count']} files ({raw_verification['bytes']/1e9:.2f} GB)",
        flush=True,
    )

    spark = spark_session()
    try:
        raw = spark.read.parquet(*[str(path) for path in files])
        prepared = _prepare_frame(raw)
        flagged = _flag_duplicates(prepared)
        lean = _lean_frame(flagged).cache()
        lean.count()  # materialize the compact frame once
        eda = _collect_eda(lean, started)

        audit = lean.select(*AUDIT_COLUMNS)
        processed = lean.filter(~lean["is_duplicate"]).select(*PROCESSED_COLUMNS)
        print(f"[atn] rows={eda['rows_in']:,} kept={eda['rows_kept']:,} duplicates={eda['duplicate_rows']:,}", flush=True)
        _write_spark_parquet(audit, INTERIM_DIR)
        _write_spark_parquet(processed, PROCESSED_DIR)

        other_manifest: dict[str, Any] = {}
        other_paths: list[Path] = []
        if include_other_sources:
            if OTHER_PROCESSED_DIR.exists():
                shutil.rmtree(OTHER_PROCESSED_DIR, ignore_errors=True)
            for source, config in OTHER_SOURCES.items():
                path = Path(config["path"])
                if not path.exists():
                    other_manifest[source] = {"available": False, "path": str(path)}
                    continue
                frame = normalize_other_source(
                    source, config, datetime.now(timezone.utc).isoformat(timespec="seconds")
                )
                output = OTHER_PROCESSED_DIR / f"source={source}" / "part-000.parquet"
                output.parent.mkdir(parents=True, exist_ok=True)
                pq.write_table(dataframe_to_table(frame), output, compression="zstd")
                other_paths.append(output)
                other_manifest[source] = {
                    "available": True,
                    "path": str(path.relative_to(PROJECT_ROOT)).replace("\\", "/"),
                    "raw_rows": int(len(frame)),
                    "kept_rows": int(len(frame)),
                    "dropped_duplicates": 0,
                    "is_synthetic": bool(config["is_synthetic"]),
                    "bytes": output.stat().st_size,
                }
                print(f"[atn] {source}: raw={len(frame):,} rows -> {output}", flush=True)

        eda["layers"] = {
            "raw_rows": int(raw_verification["rows"]),
            "interim_rows": int(eda["rows_in"]),
            "processed_rows": int(eda["rows_kept"]),
            "duplicate_rows": int(eda["duplicate_rows"]),
        }
        EDA_PATH.write_text(json.dumps(eda, indent=2, ensure_ascii=False), encoding="utf-8")
    finally:
        try:
            lean.unpersist()
        except Exception:
            pass
        spark.stop()
        gc.collect()

    interim_bytes = _dir_size(INTERIM_DIR)
    processed_bytes = _dir_size(PROCESSED_DIR)
    other_bytes = sum(item.get("bytes", 0) for item in other_manifest.values() if item.get("available"))
    analytical_bytes = _dir_size(ANALYTICAL_DIR)
    evidence_bytes = _dir_size(EVIDENCE_DIR)
    total_project_data = _dir_size(PROJECT_ROOT / "data")

    integration_manifest = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "dataset": "All the News 2.1",
        "dataset_id": DATASET_ID,
        "dataset_url": DATASET_URL,
        "dataset_revision": DATASET_REVISION,
        "expected_rows_reference": EXPECTED_ROWS,
        "complete_corpus": bool(complete_corpus),
        "files_processed": len(files),
        "raw_verification": raw_verification,
        "storage_design": {
            "principle": "One immutable text lake; text-lean metadata layers; sample text only for modelling.",
            "raw_text_copies": 1,
            "full_text_duplicated_in_interim_or_processed": False,
            "interim_layer": "All-row dedup/quality audit (hashes, flags, lightweight dimensions).",
            "processed_layer": "Deduplicated metadata index; article text/title/URL resolved from raw on demand.",
            "analytical_layer": "Deterministic stratified sample with capped article text for VADER/NMF/classifier.",
            "estimated_full_text_copies_avoided": 2,
        },
        "layers": {
            "raw": {
                "description": "Unmodified All the News parquet files exactly as acquired.",
                "path": str(RAW_DIR.relative_to(PROJECT_ROOT)).replace("\\", "/"),
                "rows": int(raw_verification["rows"]),
                "bytes": int(raw_verification["bytes"]),
                "files": len(files),
                "article_text_modified": False,
            },
            "interim": {
                "description": "All-row dedup/quality audit; duplicates retained; no article text.",
                "path": str(INTERIM_DIR.relative_to(PROJECT_ROOT)).replace("\\", "/"),
                "rows": int(eda["rows_in"]),
                "bytes": int(interim_bytes),
                "files": len(list(INTERIM_DIR.glob('*.parquet'))) if INTERIM_DIR.exists() else 0,
                "columns": AUDIT_COLUMNS,
            },
            "processed": {
                "description": "Deduplicated analytical metadata index; article text resolved from raw.",
                "path": str(PROCESSED_DIR.relative_to(PROJECT_ROOT)).replace("\\", "/"),
                "rows": int(eda["rows_kept"] + sum(item.get("kept_rows", 0) for item in other_manifest.values() if item.get("available"))),
                "bytes": int(processed_bytes + other_bytes),
                "all_the_news_rows": int(eda["rows_kept"]),
                "all_the_news_bytes": int(processed_bytes),
                "columns": PROCESSED_COLUMNS,
                "other_sources": other_manifest,
                "other_sources_path": str(OTHER_PROCESSED_DIR.relative_to(PROJECT_ROOT)).replace("\\", "/"),
            },
            "analytical": {
                "description": "Model-ready sample, EDA tables and analytical outputs.",
                "path": str(ANALYTICAL_DIR.relative_to(PROJECT_ROOT)).replace("\\", "/"),
                "bytes": int(analytical_bytes),
            },
            "evidence": {
                "description": "Actual model metrics, explainability, temporal robustness and validation artifacts.",
                "path": str(EVIDENCE_DIR.relative_to(PROJECT_ROOT)).replace("\\", "/"),
                "bytes": int(evidence_bytes),
            },
        },
        "normalization": {
            "text": "HTML tags/common entities removed, whitespace collapsed for hashing and word counts; raw text untouched.",
            "dates": "ISO date parsed from source date; year/month/day fallback; derived flag stored.",
            "publishers": "Original publication retained; blanks mapped to Unknown Publisher; EDA merges labels differing only by case.",
            "sections": "Raw section retained in section_raw; deterministic canonical mapping in section.",
        },
        "deduplication": {
            "policy": "Drop a row when its canonical URL or its normalized-title + cleaned-content hash was already seen in source-file order; exact cleaned-content duplicates are counted separately.",
            "rows_in": int(eda["rows_in"]),
            "duplicate_rows": int(eda["duplicate_rows"]),
            "duplicate_url_rows": int(eda["duplicate_url_rows"]),
            "duplicate_title_content_rows": int(eda["duplicate_title_content_rows"]),
            "duplicate_both_rows": int(eda["duplicate_both_rows"]),
            "content_duplicate_rows": int(eda["content_duplicate_rows"]),
            "kept_rows": int(eda["rows_kept"]),
            "cross_source_dropped": {
                source: int(item.get("dropped_duplicates", 0))
                for source, item in other_manifest.items()
                if item.get("available")
            },
            "index": str(INTERIM_DIR.relative_to(PROJECT_ROOT)).replace("\\", "/"),
        },
        "performance": {
            "wall_seconds": round(time.perf_counter() - started, 2),
            "rows_per_second": round((eda["rows_in"] or 1) / (time.perf_counter() - started), 1),
            "batch_size": None,
            "engine": "PySpark local cluster",
            "spark_master": os.environ.get("SPARK_MASTER", "local[6]"),
            "writer": "Spark Parquet, zstd, coalesced compact files",
        },
        "genuine_vs_synthetic": {
            "all_the_news": "genuine",
            "reuters": "genuine",
            "live_rss": "genuine",
            "synthetic": "synthetic",
        },
        "storage": {
            "raw_bytes": int(raw_verification["bytes"]),
            "interim_bytes": int(interim_bytes),
            "processed_bytes": int(processed_bytes + other_bytes),
            "analytical_bytes": int(analytical_bytes),
            "evidence_bytes": int(evidence_bytes),
            "project_data_bytes": int(total_project_data),
            "full_text_copies": 1,
        },
        "limitations": [
            "All the News is a Hugging Face redistribution of the All the News 2.1 release; original publisher copyright remains with each outlet.",
            "Raw files are kept unchanged and excluded from Git because the corpus is multi-gigabyte.",
            "The processed layer intentionally stores metadata and hashes only; article text/title/URL are resolved from the raw Parquet layer on demand.",
            "Sentiment, topic models and the supervised section classifier use a documented deterministic stratified sample; full-corpus EDA covers every audited raw row, with kept/deduplicated counts reported separately.",
        ],
    }
    MANIFEST_PATH.write_text(
        json.dumps(integration_manifest, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    print(f"[atn] manifest -> {MANIFEST_PATH}")
    print(f"[atn] EDA      -> {EDA_PATH}")
    return integration_manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Integrate the complete All the News corpus into five layers."
    )
    parser.add_argument("--limit-files", type=int, help="Process only the first N parquet files (smoke test).")
    parser.add_argument("--skip-other-sources", action="store_true", help="Do not integrate Reuters/live/synthetic.")
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE, help="Ignored; kept for CLI compatibility.")
    args = parser.parse_args(argv)
    manifest = run_integration(
        limit_files=args.limit_files,
        include_other_sources=not args.skip_other_sources,
        batch_size=args.batch_size,
    )
    print(json.dumps(manifest["layers"], indent=2)[:4000])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
