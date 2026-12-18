"""
Phase 1 — Dataset Audit, Unified Normalization, Deduplication & Cap Validation
=============================================================================
Project: News Article Analysis and Topic Extraction (Big Data Architecture)

PURPOSE
-------
This module audits only the datasets that are ACTUALLY PRESENT in the
repository, normalizes them into one transparent analytical schema, removes
exact duplicate records, and enforces the project-wide maximum:

    0 < N_final <= 500,000

It deliberately does NOT download Kaggle All the News, HuffPost, or any other
external corpus. The repository currently contains:

  * data/raw_news_articles.csv                  (6,000 synthetic benchmark rows)
  * data/real_news/raw_news_articles_real.csv   (10,712 Reuters-21578 rows)
  * data/real_news/live_rss_articles.csv        (521 genuine RSS rows)

Kaggle All the News 1.0 / 2.0 are NOT present locally. Their published
reference volumes (~204k / ~2.69M) are not local record counts and are never
reported as such. The existing ingestion adapter can consume a user-supplied
CSV, but this phase intentionally does not fetch one. The separate complete
All the News 2.1 Hugging Face mirror is tracked by `src/atn_integration.py`
and summarized under `all_the_news_2_1_integration` when its manifest exists.

DESIGN NOTES
------------
* Source files are read-only. The audit never mutates a committed dataset.
* Deduplication uses canonical URL + normalized title/content. It does NOT
  drop distinct articles merely because they share a headline. A content-hash
  duplicate count is reported separately, and aggressive content-only
  deduplication is opt-in.
* Reuters-21578 has no timestamps; its dates are derived and flagged. Synthetic
  dates are generated and flagged. Live RSS dates are genuine RFC-822 dates.
* The 500,000 limit is a ceiling, not a target. The current corpus is far below
  it; no synthetic records are generated to inflate the count.

USAGE
-----
    python src/build_unified_corpus.py
    python src/build_unified_corpus.py --output-dir data/unified --max-records 500000
    python src/build_unified_corpus.py --no-write-parquet   # audit only
"""

from __future__ import annotations

import argparse
import hashlib
import html
import json
import math
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

# ---------------------------------------------------------------------------
# Contract
# ---------------------------------------------------------------------------
MAX_RECORDS = 500_000
MIN_WORDS = 5

UNIFIED_COLUMNS = [
    "article_id",
    "title",
    "article_text",
    "publisher",
    "author",
    "publication_date",
    "article_url",
    "category",
    "collection_source",
    "is_synthetic",
    "ingestion_timestamp",
    "content_hash",
    "date_is_derived",
    "provenance",
    "source_file",
    "original_article_id",
]

SOURCE_CONFIG: dict[str, dict[str, Any]] = {
    "synthetic": {
        "path": "data/raw_news_articles.csv",
        "display_name": "Synthetic benchmark (template-generated)",
        "licence": "Project code MIT; generated text, no third-party article text",
        "date_is_derived": True,
        "content_type": "template-generated full text",
        "is_synthetic": True,
    },
    "reuters": {
        "path": "data/real_news/raw_news_articles_real.csv",
        "display_name": "Reuters-21578 via NLTK",
        "licence": "Reuters Ltd.; free distribution for research use only",
        "date_is_derived": True,
        "content_type": "wire full text (no timestamps)",
        "is_synthetic": False,
    },
    "live_rss": {
        "path": "data/real_news/live_rss_articles.csv",
        "display_name": "Live RSS snapshot (BBC / NYT / NPR / CBS)",
        "licence": "Publisher copyright; RSS syndication; descriptive research use",
        "date_is_derived": False,
        "content_type": "RSS headline + summary",
        "is_synthetic": False,
    },
}

ALL_THE_NEWS_PATTERNS = (
    "*all*the*news*.csv",
    "*all*the*news*.parquet",
    "*all*the*news*.zip",
    "*all_news*.csv",
    "*all-news*.csv",
    "*kaggle*news*.csv",
)


# ---------------------------------------------------------------------------
# Text and file helpers
# ---------------------------------------------------------------------------
def sha256_file(path: str | Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def clean_text(value: Any) -> str:
    """Strip HTML tags/entities and collapse whitespace without dropping text."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return ""
    text = html.unescape(str(value))
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def normalize_for_hash(value: Any) -> str:
    """Lowercase, remove URLs/punctuation, collapse whitespace."""
    text = clean_text(value).lower()
    text = re.sub(r"https?://\S+|www\.\S+", " ", text)
    text = re.sub(r"[^a-z0-9 ]", " ", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def canonical_url(value: Any) -> str:
    """Normalize a URL for duplicate detection; empty/invalid URLs stay empty."""
    text = clean_text(value)
    if not text:
        return ""
    text = text.strip().lower()
    text = re.sub(r"#.*$", "", text)
    text = re.sub(r"\?.*$", "", text)
    text = re.sub(r"^https?://", "", text)
    text = re.sub(r"^www\.", "", text)
    text = text.rstrip("/")
    return text


def _safe_series(frame: pd.DataFrame, column: str) -> pd.Series:
    if column not in frame.columns:
        return pd.Series([""] * len(frame), index=frame.index, dtype="object")
    return frame[column]


def _value_counts(series: pd.Series, limit: int = 25) -> dict[str, int]:
    cleaned = series.fillna("").astype(str).str.strip()
    cleaned = cleaned[cleaned != ""]
    return {str(k): int(v) for k, v in cleaned.value_counts().head(limit).items()}


# ---------------------------------------------------------------------------
# Discovery
# ---------------------------------------------------------------------------
def discover_all_the_news(root: str | Path = ".") -> dict[str, Any]:
    """Find a user-supplied All the News file without downloading one.

    The repository has no such file as of the Phase 1 audit. This function is
    intentionally read-only and returns an explicit `available: false` record
    when nothing is found, so the audit can state the fact rather than guess.
    """
    root = Path(root)
    search_roots = [root / "data", root]
    found: list[dict[str, Any]] = []
    seen: set[str] = set()
    for base in search_roots:
        if not base.exists():
            continue
        for pattern in ALL_THE_NEWS_PATTERNS:
            for path in base.rglob(pattern):
                if ".git" in path.parts or "__pycache__" in path.parts:
                    continue
                key = str(path.resolve())
                if key in seen:
                    continue
                seen.add(key)
                found.append(
                    {
                        "path": str(path.relative_to(root)).replace("\\", "/"),
                        "bytes": path.stat().st_size,
                        "suffix": path.suffix.lower(),
                    }
                )
    return {
        "available": bool(found),
        "files": sorted(found, key=lambda item: item["path"]),
        "searched_roots": [str(p) for p in search_roots],
        "note": (
            "No Kaggle All the News 1.0/2.0 file was found in the repository. "
            "Published reference volumes are not local record counts."
            if not found
            else "User-supplied All the News file(s) found; inspect before use."
        ),
    }


# ---------------------------------------------------------------------------
# Source audit and normalization
# ---------------------------------------------------------------------------
def audit_source(path: str | Path, source_name: str, config: dict[str, Any]) -> dict[str, Any]:
    """Profile one CSV source and return an evidence dictionary."""
    path = Path(path)
    frame = pd.read_csv(path, low_memory=False)
    required = {"article_id", "title", "content", "date", "publication", "category", "url"}
    missing_columns = sorted(required - set(frame.columns))

    content = _safe_series(frame, "content").fillna("").astype(str)
    title = _safe_series(frame, "title").fillna("").astype(str)
    author = _safe_series(frame, "author").fillna("").astype(str).str.strip()
    publisher = _safe_series(frame, "publication").fillna("").astype(str).str.strip()
    category = _safe_series(frame, "category").fillna("").astype(str).str.strip()
    url = _safe_series(frame, "url").fillna("").astype(str).str.strip()
    date = _safe_series(frame, "date").fillna("").astype(str).str.strip()

    content_norm = content.map(normalize_for_hash)
    content_hashes = content_norm.map(sha256_text)
    title_norm = title.map(normalize_for_hash)
    url_norm = url.map(canonical_url)
    dedup_keys = title_norm + "\x1f" + content_hashes

    parsed_dates = pd.to_datetime(date.replace("", pd.NA), errors="coerce")
    word_counts = content.str.split().str.len()

    nonempty_urls = url_norm[url_norm != ""]
    url_duplicate_rows = int(len(nonempty_urls) - nonempty_urls.nunique())
    content_duplicate_rows = int(len(frame) - content_hashes.nunique())
    title_content_duplicate_rows = int(len(frame) - dedup_keys.nunique())
    repeated_title_rows = int(len(frame) - title_norm.nunique())

    missing = {
        column: int(frame[column].isna().sum()) if column in frame.columns else int(len(frame))
        for column in ["article_id", "title", "author", "date", "publication", "category", "content", "url"]
    }
    missing_pct = {
        column: round(count / len(frame) * 100, 3) if len(frame) else 0.0
        for column, count in missing.items()
    }

    return {
        "source_name": source_name,
        "display_name": config["display_name"],
        "path": str(path).replace("\\", "/"),
        "exists": True,
        "bytes": path.stat().st_size,
        "sha256": sha256_file(path),
        "rows": int(len(frame)),
        "columns": list(frame.columns),
        "missing_columns": missing_columns,
        "schema_ok": not missing_columns,
        "missing_values": missing,
        "missing_pct": missing_pct,
        "empty_title_rows": int((title.str.strip() == "").sum()),
        "empty_content_rows": int((content.str.strip() == "").sum()),
        "missing_author_rows": int((author == "").sum()),
        "invalid_date_rows": int(parsed_dates.isna().sum()),
        "below_min_words_rows": int((word_counts < MIN_WORDS).sum()),
        "min_words": MIN_WORDS,
        "mean_words": round(float(word_counts.mean()), 2) if len(frame) else 0.0,
        "median_words": int(word_counts.median()) if len(frame) else 0,
        "max_words": int(word_counts.max()) if len(frame) else 0,
        "unique_article_id": int(_safe_series(frame, "article_id").nunique()),
        "unique_urls": int(nonempty_urls.nunique()),
        "unique_content_hash": int(content_hashes.nunique()),
        "duplicate_url_rows": url_duplicate_rows,
        "duplicate_content_rows": content_duplicate_rows,
        "duplicate_title_content_rows": title_content_duplicate_rows,
        "repeated_title_rows": repeated_title_rows,
        "date_min": parsed_dates.min().date().isoformat() if parsed_dates.notna().any() else None,
        "date_max": parsed_dates.max().date().isoformat() if parsed_dates.notna().any() else None,
        "date_is_derived": bool(config["date_is_derived"]),
        "content_type": config["content_type"],
        "licence": config["licence"],
        "is_synthetic": bool(config["is_synthetic"]),
        "publishers": _value_counts(publisher),
        "publisher_count": int(publisher[publisher != ""].nunique()),
        "categories": _value_counts(category),
        "category_count": int(category[category != ""].nunique()),
    }


def normalize_source(
    path: str | Path,
    source_name: str,
    config: dict[str, Any],
) -> pd.DataFrame:
    """Map a source CSV into the unified analytical schema (read-only)."""
    path = Path(path)
    frame = pd.read_csv(path, low_memory=False)

    title = _safe_series(frame, "title").fillna("").astype(str).map(clean_text)
    content = _safe_series(frame, "content").fillna("").astype(str).map(clean_text)
    author = _safe_series(frame, "author").fillna("").astype(str).str.strip()
    publisher = _safe_series(frame, "publication").fillna("").astype(str).str.strip()
    category = _safe_series(frame, "category").fillna("").astype(str).str.strip()
    url = _safe_series(frame, "url").fillna("").astype(str).str.strip()
    date_text = _safe_series(frame, "date").fillna("").astype(str).str.strip()
    original_id = _safe_series(frame, "article_id").fillna("").astype(str).str.strip()

    parsed_dates = pd.to_datetime(date_text.replace("", pd.NA), errors="coerce")
    publication_date = parsed_dates.dt.strftime("%Y-%m-%d").fillna("")

    ingestion_timestamp = ""
    source_provenance: dict[str, Any] = {}
    if source_name == "live_rss" and "collected_at" in frame.columns:
        ingestion_timestamp = frame["collected_at"].fillna("").astype(str)
        source_provenance = {
            "source_feed": frame.get("source_feed", ""),
            "source_type": frame.get("source_type", ""),
            "date_source": frame.get("date_source", ""),
        }

    provenance_records: list[str] = []
    for index in range(len(frame)):
        record = {
            "source_name": source_name,
            "source_display_name": config["display_name"],
            "source_file": str(path).replace("\\", "/"),
            "source_licence": config["licence"],
            "source_content_type": config["content_type"],
            "date_is_derived": bool(config["date_is_derived"]),
            "is_synthetic": bool(config["is_synthetic"]),
            "original_article_id": original_id.iloc[index],
            "original_publication": publisher.iloc[index],
            "original_category": category.iloc[index],
        }
        if source_provenance:
            record["live"] = {
                key: ("" if isinstance(value, pd.Series) else value)
                for key, value in source_provenance.items()
            }
            if isinstance(source_provenance.get("source_feed"), pd.Series):
                record["live"]["source_feed"] = str(source_provenance["source_feed"].iloc[index])
            if isinstance(source_provenance.get("source_type"), pd.Series):
                record["live"]["source_type"] = str(source_provenance["source_type"].iloc[index])
            if isinstance(source_provenance.get("date_source"), pd.Series):
                record["live"]["date_source"] = str(source_provenance["date_source"].iloc[index])
        provenance_records.append(json.dumps(record, ensure_ascii=False, sort_keys=True))

    unified = pd.DataFrame(
        {
            "article_id": original_id,
            "title": title,
            "article_text": content,
            "publisher": publisher.where(publisher != "", "Unknown Publisher"),
            "author": author.where(author != "", "Unknown Author"),
            "publication_date": publication_date,
            "article_url": url,
            "category": category,
            "collection_source": source_name,
            "is_synthetic": bool(config["is_synthetic"]),
            "ingestion_timestamp": ingestion_timestamp,
            "content_hash": content.map(normalize_for_hash).map(sha256_text),
            "date_is_derived": bool(config["date_is_derived"]),
            "provenance": provenance_records,
            "source_file": str(path).replace("\\", "/"),
            "original_article_id": original_id,
        }
    )

    # Helper columns used by dedup/audit; removed before writing.
    unified["_title_norm"] = title.map(normalize_for_hash)
    unified["_url_norm"] = url.map(canonical_url)
    unified["_word_count"] = content.str.split().str.len()
    unified["_dedup_key"] = unified["_title_norm"] + "\x1f" + unified["content_hash"]
    return unified


# ---------------------------------------------------------------------------
# Deduplication and overlap
# ---------------------------------------------------------------------------
def deduplicate_unified(
    frame: pd.DataFrame,
    aggressive_content: bool = False,
) -> tuple[pd.DataFrame, dict[str, int]]:
    """Remove invalid/empty records and exact duplicates, conservatively.

    Policy:
      1. Drop rows with no usable title AND no usable article text.
      2. Drop rows below MIN_WORDS.
      3. Drop duplicate canonical URLs (keeping the first stable row).
      4. Drop duplicate normalized title + content-hash pairs.
      5. Optionally drop duplicate content hashes (opt-in only).

    It intentionally does NOT deduplicate by title alone, because distinct
    articles can share a headline.
    """
    rows_in = int(len(frame))
    stats: dict[str, int] = {"rows_in": rows_in}

    usable = frame[
        ~((frame["title"].str.strip() == "") & (frame["article_text"].str.strip() == ""))
    ].copy()
    stats["dropped_empty_rows"] = rows_in - len(usable)

    long_enough = usable[usable["_word_count"] >= MIN_WORDS].copy()
    stats["dropped_short_rows"] = len(usable) - len(long_enough)

    # Stable ordering makes the retained duplicate deterministic.
    ordered = long_enough.sort_values(
        by=["collection_source", "publication_date", "article_id"],
        kind="mergesort",
    ).reset_index(drop=True)

    url_present = ordered["_url_norm"] != ""
    url_unique = ordered[url_present].drop_duplicates(subset=["_url_norm"], keep="first")
    url_blank = ordered[~url_present]
    after_url = pd.concat([url_unique, url_blank], ignore_index=True)
    stats["dropped_duplicate_url"] = len(ordered) - len(after_url)

    after_title_content = after_url.drop_duplicates(subset=["_dedup_key"], keep="first")
    stats["dropped_duplicate_title_content"] = len(after_url) - len(after_title_content)

    if aggressive_content:
        after_content = after_title_content.drop_duplicates(subset=["content_hash"], keep="first")
    else:
        after_content = after_title_content
    stats["dropped_duplicate_content_hash"] = len(after_title_content) - len(after_content)

    stats["rows_out"] = len(after_content)
    stats["total_dropped"] = rows_in - stats["rows_out"]
    return after_content.reset_index(drop=True), stats


def detect_overlaps(frames: dict[str, pd.DataFrame]) -> dict[str, Any]:
    """Pairwise title/URL/content-hash overlap between source corpora."""
    names = sorted(frames)
    result: dict[str, Any] = {}
    for i, left in enumerate(names):
        for right in names[i + 1:]:
            a, b = frames[left], frames[right]
            a_titles = set(a["_title_norm"]) - {""}
            b_titles = set(b["_title_norm"]) - {""}
            a_urls = set(a["_url_norm"]) - {""}
            b_urls = set(b["_url_norm"]) - {""}
            a_hashes = set(a["content_hash"])
            b_hashes = set(b["content_hash"])
            result[f"{left}__{right}"] = {
                "title_overlap": len(a_titles & b_titles),
                "url_overlap": len(a_urls & b_urls),
                "content_hash_overlap": len(a_hashes & b_hashes),
            }
    return result


# ---------------------------------------------------------------------------
# Cap validation
# ---------------------------------------------------------------------------
def _allocate_proportional(counts: dict[str, int], capacity: int) -> dict[str, int]:
    """Largest-remainder allocation with per-group capacity limits."""
    total = sum(counts.values())
    if total <= capacity:
        return dict(counts)
    quotas: dict[str, int] = {}
    remainders: list[tuple[float, str]] = []
    for key, count in counts.items():
        raw = count / total * capacity
        base = min(int(math.floor(raw)), count)
        quotas[key] = base
        remainders.append((raw - base, key))
    assigned = sum(quotas.values())
    remaining = capacity - assigned
    for _, key in sorted(remainders, key=lambda item: (-item[0], item[1])):
        if remaining <= 0:
            break
        if quotas[key] < counts[key]:
            quotas[key] += 1
            remaining -= 1
    # If capacity is still unfilled (some groups were capacity-capped), fill
    # from any group with headroom in deterministic key order.
    if remaining > 0:
        for key in sorted(counts):
            if remaining <= 0:
                break
            headroom = counts[key] - quotas[key]
            take = min(headroom, remaining)
            quotas[key] += take
            remaining -= take
    return quotas


def enforce_cap(
    frame: pd.DataFrame,
    max_records: int = MAX_RECORDS,
    seed: str = "phase1-unified-corpus",
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Enforce 0 < N_final <= max_records without silent truncation.

    If the corpus is over the cap, select a deterministic, publisher-aware
    subset: proportional quotas by (collection_source, publisher), then a
    stable SHA-256 order inside each stratum. Every excluded row is counted in
    the report. The current Phase 1 corpus is far below the cap, so no rows are
    removed; the code path is tested with synthetic fixtures.
    """
    if len(frame) == 0:
        raise ValueError("Unified corpus is empty; cannot satisfy 0 < N_final.")
    if max_records <= 0:
        raise ValueError("max_records must be positive.")

    report: dict[str, Any] = {
        "max_records": int(max_records),
        "input_rows": int(len(frame)),
        "input_genuine_rows": int((~frame["is_synthetic"]).sum()),
        "within_cap": bool(len(frame) <= max_records),
        "selection_method": "none (corpus already within cap)",
        "seed": seed,
    }
    if len(frame) <= max_records:
        report.update(
            {
                "kept_rows": int(len(frame)),
                "dropped_rows": 0,
                "kept_genuine_rows": int((~frame["is_synthetic"]).sum()),
                "kept_synthetic_rows": int(frame["is_synthetic"].sum()),
                "cap_utilization_pct": round(len(frame) / max_records * 100, 4),
                "genuine_cap_utilization_pct": round(
                    (~frame["is_synthetic"]).sum() / max_records * 100, 4
                ),
            }
        )
        return frame.copy(), report

    ordered = frame.copy()
    ordered["_cap_hash"] = ordered["article_id"].map(
        lambda value: sha256_text(f"{seed}:{value}")
    )
    ordered["_stratum"] = (
        ordered["collection_source"].astype(str)
        + "|"
        + ordered["publisher"].astype(str)
    )
    counts = ordered["_stratum"].value_counts().to_dict()
    quotas = _allocate_proportional({str(k): int(v) for k, v in counts.items()}, max_records)

    selected_parts: list[pd.DataFrame] = []
    for stratum, quota in quotas.items():
        group = ordered[ordered["_stratum"] == stratum].sort_values("_cap_hash", kind="mergesort")
        selected_parts.append(group.head(quota))
    selected = pd.concat(selected_parts, ignore_index=True) if selected_parts else ordered.iloc[0:0]

    # Fill any shortfall deterministically from unselected rows.
    if len(selected) < max_records:
        chosen = set(selected["article_id"])
        remaining = ordered[~ordered["article_id"].isin(chosen)].sort_values(
            "_cap_hash", kind="mergesort"
        )
        selected = pd.concat(
            [selected, remaining.head(max_records - len(selected))],
            ignore_index=True,
        )
    selected = selected.sort_values("_cap_hash", kind="mergesort").head(max_records)

    report.update(
        {
            "kept_rows": int(len(selected)),
            "dropped_rows": int(len(frame) - len(selected)),
            "kept_genuine_rows": int((~selected["is_synthetic"]).sum()),
            "kept_synthetic_rows": int(selected["is_synthetic"].sum()),
            "cap_utilization_pct": round(len(selected) / max_records * 100, 4),
            "genuine_cap_utilization_pct": round(
                (~selected["is_synthetic"]).sum() / max_records * 100, 4
            ),
            "selection_method": (
                "deterministic proportional quotas by collection_source+publisher, "
                "SHA-256 order within each stratum"
            ),
            "strata": int(len(quotas)),
        }
    )
    return selected.drop(columns=["_cap_hash", "_stratum"]).reset_index(drop=True), report


# ---------------------------------------------------------------------------
# Manifest / report
# ---------------------------------------------------------------------------
def _frame_stats(frame: pd.DataFrame) -> dict[str, Any]:
    dates = pd.to_datetime(frame["publication_date"].replace("", pd.NA), errors="coerce")
    word_counts = frame["article_text"].str.split().str.len()
    return {
        "rows": int(len(frame)),
        "unique_article_id": int(frame["article_id"].nunique()),
        "unique_urls": int(frame.loc[frame["article_url"] != "", "article_url"].nunique()),
        "unique_content_hash": int(frame["content_hash"].nunique()),
        "genuine_rows": int((~frame["is_synthetic"]).sum()),
        "synthetic_rows": int(frame["is_synthetic"].sum()),
        "publisher_count": int(frame["publisher"].nunique()),
        "category_count": int(frame["category"].replace("", pd.NA).nunique()),
        "date_min": dates.min().date().isoformat() if dates.notna().any() else None,
        "date_max": dates.max().date().isoformat() if dates.notna().any() else None,
        "mean_words": round(float(word_counts.mean()), 2) if len(frame) else 0.0,
        "median_words": int(word_counts.median()) if len(frame) else 0,
        "missing_title_rows": int((frame["title"].str.strip() == "").sum()),
        "missing_author_rows": int((frame["author"] == "Unknown Author").sum()),
        "missing_date_rows": int((frame["publication_date"] == "").sum()),
        "publishers": _value_counts(frame["publisher"]),
        "categories": _value_counts(frame["category"]),
        "sources": _value_counts(frame["collection_source"]),
    }


def all_the_news_integration_summary() -> dict[str, Any]:
    """Read the optional complete-corpus manifest without mixing it into Layer A/B/C."""
    path = Path("data/evidence/atn_integration_manifest.json")
    if not path.exists():
        return {
            "available": False,
            "note": (
                "The optional complete All the News 2.1 Hugging Face integration "
                "has not been built in this checkout. Run src/atn_integration.py."
            ),
        }
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return {"available": False, "error": str(exc), "manifest": str(path)}
    layers = manifest.get("layers", {})
    return {
        "available": True,
        "manifest": str(path).replace("\\", "/"),
        "dataset": manifest.get("dataset"),
        "dataset_revision": manifest.get("dataset_revision"),
        "complete_corpus": bool(manifest.get("complete_corpus")),
        "raw_rows": int((layers.get("raw", {}) or {}).get("rows", 0) or 0),
        "kept_rows": int(
            (layers.get("processed", {}) or {}).get("all_the_news_rows", 0) or 0
        ),
        "interim_layer": (layers.get("interim", {}) or {}).get("path"),
        "processed_layer": (layers.get("processed", {}) or {}).get("path"),
        "storage_design": manifest.get("storage_design"),
        "note": (
            "This is a separate, optional production-scale corpus. It is not part "
            "of the 500,000-record Layer A/B/C baseline and is excluded from Git "
            "because the raw mirror is 5.30 GB."
        ),
    }


def build_manifest(
    source_audits: dict[str, dict[str, Any]],
    frames: dict[str, pd.DataFrame],
    unified: pd.DataFrame,
    dedup_stats: dict[str, int],
    overlap: dict[str, Any],
    cap_report: dict[str, Any],
    all_the_news: dict[str, Any],
    output_dir: Path,
    parquet_path: Path | None,
    max_records: int,
    aggressive_content: bool,
) -> dict[str, Any]:
    cleaned_stats = _frame_stats(unified)
    raw_rows_total = sum(int(audit.get("rows", 0)) for audit in source_audits.values())
    raw_bytes_total = sum(int(audit.get("bytes", 0)) for audit in source_audits.values())
    raw_genuine_rows = sum(
        int(audit.get("rows", 0))
        for audit in source_audits.values()
        if not audit.get("is_synthetic", False)
    )
    raw_synthetic_rows = sum(
        int(audit.get("rows", 0))
        for audit in source_audits.values()
        if audit.get("is_synthetic", False)
    )
    manifest: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "project": "News Article Analysis and Topic Extraction",
        "phase": "Phase 1 — dataset audit, normalization, deduplication and cap validation",
        "max_records": int(max_records),
        "cap_policy": (
            "Three-layer policy: Layer A preserves complete raw source archives without truncation; "
            "Layer B holds all cleaned and deduplicated records; Layer C applies the optional "
            "500,000-record analytical ceiling when --max-records is active (use --no-cap to keep Layer B uncapped). "
            "500,000 is never padded with synthetic or duplicate records."
        ),
        "layers": {
            "layer_a_raw": {
                "description": "Unmodified original CSV source archives on disk with SHA-256 provenance.",
                "rows": raw_rows_total,
                "genuine_rows": raw_genuine_rows,
                "synthetic_rows": raw_synthetic_rows,
                "bytes": raw_bytes_total,
                "sources": len(source_audits),
                "capped": False,
            },
            "layer_b_cleaned": {
                "description": "Normalized, quality-filtered, and conservatively deduplicated full corpus.",
                "rows": int(dedup_stats.get("rows_out", cleaned_stats["rows"])),
                "dropped_empty_rows": int(dedup_stats.get("dropped_empty_rows", 0)),
                "dropped_short_rows": int(dedup_stats.get("dropped_short_rows", 0)),
                "dropped_duplicate_url": int(dedup_stats.get("dropped_duplicate_url", 0)),
                "dropped_duplicate_title_content": int(dedup_stats.get("dropped_duplicate_title_content", 0)),
                "overlap_cross_source_title_or_url": sum(
                    int(v.get("title_overlap", 0)) + int(v.get("url_overlap", 0))
                    for v in overlap.values()
                ),
                "capped": False,
            },
            "layer_c_analytical": {
                "description": "Final analytical & ML training layer written to data/unified/corpus.parquet.",
                "rows": int(cleaned_stats["rows"]),
                "genuine_rows": int(cleaned_stats["genuine_rows"]),
                "synthetic_rows": int(cleaned_stats["synthetic_rows"]),
                "publisher_count": int(cleaned_stats["publisher_count"]),
                "category_count": int(cleaned_stats["category_count"]),
                "cap_limit": int(max_records) if max_records > 0 else None,
                "cap_utilization_pct": cap_report.get("cap_utilization_pct"),
            },
        },
        "dedup_policy": {
            "drop_empty_records": True,
            "min_words": MIN_WORDS,
            "drop_duplicate_urls": True,
            "drop_duplicate_normalized_title_and_content": True,
            "aggressive_content_only_dedup": bool(aggressive_content),
            "note": (
                "Title alone is never used for deduplication; distinct articles "
                "may share a headline. Content-hash-only duplicates are reported "
                "separately and removed only when --aggressive-content-dedup is set."
            ),
        },
        "sources": source_audits,
        "all_the_news_discovery": all_the_news,
        "all_the_news_2_1_integration": all_the_news_integration_summary(),
        "overlap": overlap,
        "deduplication": dedup_stats,
        "unified": cleaned_stats,
        "cap": cap_report,
        "files": {
            "parquet": (
                str(parquet_path).replace("\\", "/") if parquet_path is not None else None
            ),
            "manifest": "data/unified/corpus_manifest.json",
            "audit": "data/unified/dataset_audit.json",
            "quality_report": "data/unified/DATA_QUALITY_REPORT.md",
        },
        "limitations": [
            "Kaggle All the News 1.0/2.0 are not present in the repository; the "
            "published ~204k/~2.69M volumes are reference figures, not local counts. "
            "The separate complete All the News 2.1 Hugging Face mirror is optional, "
            "excluded from the Layer A/B/C cap, and tracked in its own manifest.",
            "Reuters-21578 has no timestamps; its dates are deterministically derived "
            "and must be excluded from genuine temporal-trend claims.",
            "The synthetic 6,000-row benchmark is template-generated and is not "
            "evidence of real dataset growth; it is labelled is_synthetic=true.",
            "Live RSS has no ground truth; live labels are descriptive, not accuracy "
            "claims. Publication time and ingestion time are kept separate.",
            "No HuffPost or other external corpus was ingested in this phase.",
            "The 500,000 limit is a maximum; the verified corpus is far below it and "
            "was not padded to approach it.",
        ],
    }
    if parquet_path is not None and parquet_path.exists():
        manifest["files"]["parquet_sha256"] = sha256_file(parquet_path)
        manifest["files"]["parquet_bytes"] = parquet_path.stat().st_size
    return manifest


def write_quality_report(
    manifest: dict[str, Any],
    path: Path,
) -> None:
    """Write a human-readable Markdown audit from the manifest."""
    sources = manifest["sources"]
    unified = manifest["unified"]
    cap = manifest["cap"]
    dedup = manifest["deduplication"]
    lines: list[str] = [
        "# Dataset Audit & Data Quality Report",
        "",
        f"Generated: {manifest['generated_at']}",
        "",
        "This report is produced by `src/build_unified_corpus.py`. It describes only "
        "the datasets actually present in the repository. Kaggle All the News 1.0/2.0 "
        "were **not** found locally, and no external corpus was downloaded for this phase.",
        "",
        "## Source inventory",
        "",
        "| Source | Rows | Unique title+content | Date range | Dates derived? | Content type | Licence |",
        "|---|---:|---:|---|---|---|---|",
    ]
    for name, audit in sources.items():
        unique_title_content = audit["rows"] - audit["duplicate_title_content_rows"]
        lines.append(
            f"| {audit['display_name']} | {audit['rows']:,} | {unique_title_content:,} | "
            f"{audit['date_min']} → {audit['date_max']} | "
            f"{'Yes' if audit['date_is_derived'] else 'No'} | {audit['content_type']} | "
            f"{audit['licence']} |"
        )
    lines += [
        "",
        "## Three-Layer Architecture Summary",
        "",
        "| Layer | Purpose | Rows | Genuine | Synthetic | Capped? |",
        "|---|---|---:|---:|---:|---|",
        (
            f"| Layer A — Raw Archive | Original unmodified source CSVs | "
            f"{manifest['layers']['layer_a_raw']['rows']:,} | "
            f"{manifest['layers']['layer_a_raw']['genuine_rows']:,} | "
            f"{manifest['layers']['layer_a_raw']['synthetic_rows']:,} | No |"
        ),
        (
            f"| Layer B — Cleaned & Unified | Normalized, filtered, deduplicated | "
            f"{manifest['layers']['layer_b_cleaned']['rows']:,} | "
            f"{manifest['layers']['layer_c_analytical']['genuine_rows']:,} | "
            f"{manifest['layers']['layer_c_analytical']['synthetic_rows']:,} | No |"
        ),
        (
            f"| Layer C — Final Analytical | Written to `corpus.parquet` | "
            f"{manifest['layers']['layer_c_analytical']['rows']:,} | "
            f"{manifest['layers']['layer_c_analytical']['genuine_rows']:,} | "
            f"{manifest['layers']['layer_c_analytical']['synthetic_rows']:,} | "
            f"{'Yes (<= 500k)' if cap.get('max_records', 0) > 0 else 'No (--no-cap)'} |"
        ),
        "",
        "## Unified corpus",
        "",
        f"- Rows after normalization: **{unified['rows']:,}**",
        f"- Genuine rows (`is_synthetic=false`): **{unified['genuine_rows']:,}**",
        f"- Synthetic benchmark rows: **{unified['synthetic_rows']:,}**",
        f"- Unique article IDs: **{unified['unique_article_id']:,}**",
        f"- Unique content hashes: **{unified['unique_content_hash']:,}**",
        f"- Publishers: **{unified['publisher_count']}**; categories: **{unified['category_count']}**",
        f"- Date range: **{unified['date_min']} → {unified['date_max']}**",
        f"- Mean / median words: **{unified['mean_words']} / {unified['median_words']}**",
        "",
        "## Deduplication",
        "",
        f"- Input rows: **{dedup['rows_in']:,}**",
        f"- Dropped empty: **{dedup['dropped_empty_rows']:,}**",
        f"- Dropped below {MIN_WORDS} words: **{dedup['dropped_short_rows']:,}**",
        f"- Dropped duplicate URLs: **{dedup['dropped_duplicate_url']:,}**",
        f"- Dropped duplicate normalized title+content: **{dedup['dropped_duplicate_title_content']:,}**",
        f"- Dropped duplicate content hash (opt-in): **{dedup['dropped_duplicate_content_hash']:,}**",
        f"- Final rows: **{dedup['rows_out']:,}**",
        "",
        "## Overlap between sources",
        "",
        "| Pair | Title overlap | URL overlap | Content-hash overlap |",
        "|---|---:|---:|---:|",
    ]
    for pair, values in manifest["overlap"].items():
        lines.append(
            f"| {pair} | {values['title_overlap']:,} | {values['url_overlap']:,} | "
            f"{values['content_hash_overlap']:,} |"
        )
    lines += [
        "",
        "## Cap validation",
        "",
        f"- Maximum: **{cap['max_records']:,}**",
        f"- Input rows: **{cap['input_rows']:,}**",
        f"- Kept rows: **{cap['kept_rows']:,}**",
        f"- Dropped by cap: **{cap['dropped_rows']:,}**",
        f"- Kept genuine rows: **{cap['kept_genuine_rows']:,}**",
        f"- Cap utilization: **{cap['cap_utilization_pct']}%**",
        f"- Genuine cap utilization: **{cap['genuine_cap_utilization_pct']}%**",
        f"- Selection method: {cap['selection_method']}",
        "",
        "The 500,000 limit is a strict ceiling, not a target. No records were added "
        "to approach it.",
        "",
        "## Performance",
        "",
        f"- Wall time: **{manifest['performance']['wall_seconds']} s**",
        f"- Throughput: **{manifest['performance']['rows_per_second']:,} rows/s**",
        f"- Measurement note: {manifest['performance']['measurement']}",
        "",
        "## All the News discovery",
        "",
        f"- Kaggle All the News available locally: **{manifest['all_the_news_discovery']['available']}**",
        f"- Note: {manifest['all_the_news_discovery']['note']}",
        f"- Complete All the News 2.1 integration available: "
        f"**{manifest.get('all_the_news_2_1_integration', {}).get('available', False)}**",
        f"- Integration note: "
        f"{manifest.get('all_the_news_2_1_integration', {}).get('note', '')}",
        "",
        "## Limitations",
        "",
    ]
    lines += [f"- {item}" for item in manifest["limitations"]]
    lines += [
        "",
        "## Reproduction",
        "",
        "```powershell",
        "python src/build_unified_corpus.py --output-dir data/unified",
        "python tests/run_tests.py",
        "```",
        "",
    ]
    path.write_text("\n".join(lines), encoding="utf-8")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def build(
    output_dir: str | Path = "data/unified",
    max_records: int = MAX_RECORDS,
    include_synthetic: bool = True,
    write_parquet: bool = True,
    aggressive_content: bool = False,
    uncapped: bool = False,
) -> dict[str, Any]:
    """Run the Phase 1 audit and write the manifest/report/Parquet."""
    started = time.perf_counter()
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    all_the_news = discover_all_the_news(".")
    source_audits: dict[str, dict[str, Any]] = {}
    frames: dict[str, pd.DataFrame] = {}
    missing_sources: list[str] = []

    for source_name, config in SOURCE_CONFIG.items():
        if source_name == "synthetic" and not include_synthetic:
            continue
        path = Path(config["path"])
        if not path.exists():
            missing_sources.append(config["path"])
            continue
        source_audits[source_name] = audit_source(path, source_name, config)
        frames[source_name] = normalize_source(path, source_name, config)

    if not frames:
        raise FileNotFoundError(
            "No source corpora found. Expected at least one of: "
            + ", ".join(config["path"] for config in SOURCE_CONFIG.values())
        )

    overlap = detect_overlaps(frames)
    combined = pd.concat(frames.values(), ignore_index=True)
    deduped, dedup_stats = deduplicate_unified(combined, aggressive_content=aggressive_content)
    if uncapped:
        capped = deduped.copy()
        cap_report = {
            "max_records": 0,
            "input_rows": int(len(deduped)),
            "input_genuine_rows": int((~deduped["is_synthetic"]).sum()),
            "within_cap": True,
            "selection_method": "uncapped (--no-cap): full Layer B corpus retained",
            "seed": "uncapped",
            "kept_rows": int(len(deduped)),
            "dropped_rows": 0,
            "kept_genuine_rows": int((~deduped["is_synthetic"]).sum()),
            "kept_synthetic_rows": int(deduped["is_synthetic"].sum()),
            "cap_utilization_pct": 0.0,
            "genuine_cap_utilization_pct": 0.0,
        }
    else:
        capped, cap_report = enforce_cap(deduped, max_records=max_records)
    capped = capped.drop(columns=["_title_norm", "_url_norm", "_word_count", "_dedup_key"])

    parquet_path = output_dir / "corpus.parquet" if write_parquet else None
    if parquet_path is not None:
        capped.to_parquet(parquet_path, index=False)

    manifest = build_manifest(
        source_audits=source_audits,
        frames=frames,
        unified=capped,
        dedup_stats=dedup_stats,
        overlap=overlap,
        cap_report=cap_report,
        all_the_news=all_the_news,
        output_dir=output_dir,
        parquet_path=parquet_path,
        max_records=max_records,
        aggressive_content=aggressive_content,
    )
    manifest["missing_sources"] = missing_sources
    manifest["unified_columns"] = UNIFIED_COLUMNS

    elapsed = time.perf_counter() - started
    manifest["performance"] = {
        "wall_seconds": round(elapsed, 3),
        "rows_per_second": round(len(capped) / elapsed, 1) if elapsed > 0 else None,
        "measurement": (
            "Single-process pandas run on the committed CSVs, including CSV read, "
            "normalization, deduplication, cap validation and Parquet write. Peak "
            "working set is measured externally and recorded in "
            "docs/DATASET_AUDIT.md; Spark is not used in Phase 1."
        ),
    }

    (output_dir / "corpus_manifest.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (output_dir / "dataset_audit.json").write_text(
        json.dumps(
            {
                "generated_at": manifest["generated_at"],
                "layers": manifest["layers"],
                "sources": source_audits,
                "overlap": overlap,
                "deduplication": dedup_stats,
                "unified": manifest["unified"],
                "cap": cap_report,
                "all_the_news_discovery": all_the_news,
                "all_the_news_2_1_integration": manifest["all_the_news_2_1_integration"],
                "performance": manifest["performance"],
                "limitations": manifest["limitations"],
            },
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    write_quality_report(manifest, output_dir / "DATA_QUALITY_REPORT.md")

    return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Audit, normalize, deduplicate and cap the locally present corpora."
    )
    parser.add_argument(
        "--output-dir",
        default="data/unified",
        help="Directory for corpus.parquet, corpus_manifest.json and reports.",
    )
    parser.add_argument(
        "--max-records",
        type=int,
        default=MAX_RECORDS,
        help=f"Strict maximum records (default: {MAX_RECORDS:,}).",
    )
    parser.add_argument(
        "--exclude-synthetic",
        action="store_true",
        help="Exclude the synthetic benchmark from the unified corpus.",
    )
    parser.add_argument(
        "--no-write-parquet",
        action="store_true",
        help="Skip writing corpus.parquet (audit/report only).",
    )
    parser.add_argument(
        "--aggressive-content-dedup",
        action="store_true",
        help="Also drop duplicate normalized content hashes (opt-in).",
    )
    parser.add_argument(
        "--no-cap",
        action="store_true",
        help="Retain the full deduplicated Layer B corpus without applying the 500,000 Layer C cap.",
    )
    args = parser.parse_args(argv)

    manifest = build(
        output_dir=args.output_dir,
        max_records=0 if args.no_cap else args.max_records,
        include_synthetic=not args.exclude_synthetic,
        write_parquet=not args.no_write_parquet,
        aggressive_content=args.aggressive_content_dedup,
        uncapped=args.no_cap,
    )
    unified = manifest["unified"]
    cap = manifest["cap"]
    print("\n[Phase 1] Unified corpus audit complete")
    print(f"  Sources: {', '.join(manifest['sources'])}")
    print(f"  Rows after dedup: {unified['rows']:,}")
    print(f"  Genuine rows:     {unified['genuine_rows']:,}")
    print(f"  Synthetic rows:   {unified['synthetic_rows']:,}")
    print(f"  Cap:              {cap['kept_rows']:,} / {cap['max_records']:,} "
          f"({cap['cap_utilization_pct']}%)")
    print(f"  Manifest:         {args.output_dir}/corpus_manifest.json")
    print(f"  Quality report:   {args.output_dir}/DATA_QUALITY_REPORT.md")
    return 0


if __name__ == "__main__":
    sys.exit(main())
