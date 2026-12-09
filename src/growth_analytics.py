"""
Growth, Momentum and Provenance Analytics
=========================================
Project: News Article Analysis and Topic Extraction (Big Data Architecture)

Pure, testable functions behind the Dataset & Growth and Data Quality
dashboard sections. Every metric is computed from committed evidence:

* the Phase 1 manifest (``data/unified/corpus_manifest.json``),
* the per-source audit (``data/unified/dataset_audit.json``),
* the genuine live snapshot (``data/live/processed_parquet``).

DESIGN NOTES
------------
* Z-scores are applied to **monthly article counts only** — never to raw text
  or category labels, where the statistic would be meaningless.
* Publication time and ingestion time are kept distinct. Historical Reuters
  dates are derived by construction, so growth claims use the genuine live
  window (2026) and label the batch series as derived.
* A growth rate is month-over-month percentage change. A Z-score compares a
  month against the mean and standard deviation of the months before it, so
  the baseline never includes the value being scored.
"""

from __future__ import annotations

from typing import Mapping

import numpy as np
import pandas as pd

MIN_BASELINE_MONTHS = 3


def monthly_counts(frame: pd.DataFrame | None, date_column: str = "date") -> pd.Series:
    """Return monthly article counts, sorted by month, indexed by ``YYYY-MM``."""
    if frame is None or frame.empty or date_column not in frame.columns:
        return pd.Series(dtype="int64", name="articles")
    dates = pd.to_datetime(frame[date_column], errors="coerce")
    if getattr(dates.dt, "tz", None) is not None:
        dates = dates.dt.tz_localize(None)
    dates = dates.dropna()
    if dates.empty:
        return pd.Series(dtype="int64", name="articles")
    counts = dates.dt.to_period("M").value_counts().sort_index()
    counts.index = counts.index.astype(str)
    counts.name = "articles"
    return counts.astype("int64")


def growth_table(
    series: pd.Series,
    baseline_window: int | None = None,
) -> pd.DataFrame:
    """Build month, volume, month-over-month growth and a trailing Z-score.

    ``baseline_window`` caps how many preceding months enter the baseline. When
    omitted, the baseline expands to include every earlier month.
    """
    if series is None or len(series) == 0:
        return pd.DataFrame(
            columns=["month", "articles", "mom_growth_pct", "zscore"]
        )

    frame = pd.DataFrame(
        {"month": [str(value) for value in series.index],
         "articles": [float(value) for value in series.values]}
    )
    frame["mom_growth_pct"] = frame["articles"].pct_change() * 100.0

    scores: list[float] = []
    for position in range(len(frame)):
        start = 0 if baseline_window is None else max(0, position - baseline_window)
        prior = frame["articles"].iloc[start:position]
        if len(prior) >= MIN_BASELINE_MONTHS:
            deviation = float(prior.std(ddof=0))
            scores.append(
                float((frame["articles"].iloc[position] - prior.mean()) / deviation)
                if deviation > 0
                else 0.0
            )
        else:
            scores.append(float("nan"))
    frame["zscore"] = scores
    return frame


def latest_momentum(series: pd.Series) -> dict:
    """Summarise the latest month's growth and Z-score against its history."""
    table = growth_table(series)
    if table.empty:
        return {
            "months": 0,
            "latest_month": None,
            "latest_articles": 0,
            "mom_growth_pct": None,
            "zscore": None,
            "mean_monthly": None,
            "peak_month": None,
            "peak_articles": 0,
        }
    latest = table.iloc[-1]
    peak = table.loc[table["articles"].idxmax()]
    growth = latest["mom_growth_pct"]
    zscore = latest["zscore"]
    return {
        "months": int(len(table)),
        "latest_month": str(latest["month"]),
        "latest_articles": int(latest["articles"]),
        "mom_growth_pct": None if pd.isna(growth) else round(float(growth), 2),
        "zscore": None if pd.isna(zscore) else round(float(zscore), 2),
        "mean_monthly": round(float(table["articles"].mean()), 1),
        "peak_month": str(peak["month"]),
        "peak_articles": int(peak["articles"]),
    }


def publication_ingestion_lag(
    frame: pd.DataFrame | None,
    published_column: str = "date",
    ingested_column: str = "collected_at",
) -> dict:
    """Measure the day gap between publication and collection for live rows.

    Publication dates are date-only, so the comparison is normalised to days.
    Negative gaps (collected before the stated publication date) are reported
    separately instead of being silently clipped.
    """
    empty = {
        "rows": 0,
        "valid_rows": 0,
        "median_lag_days": None,
        "p90_lag_days": None,
        "same_day_pct": None,
        "negative_lag_rows": 0,
        "max_lag_days": None,
    }
    if frame is None or frame.empty:
        return empty
    if published_column not in frame.columns or ingested_column not in frame.columns:
        return empty

    published = pd.to_datetime(frame[published_column], errors="coerce")
    ingested = pd.to_datetime(frame[ingested_column], errors="coerce", utc=True)
    ingested = ingested.dt.tz_localize(None)
    published = published.dt.normalize()
    ingested = ingested.dt.normalize()
    gaps = (ingested - published).dt.days.dropna()
    if gaps.empty:
        return empty
    return {
        "rows": int(len(frame)),
        "valid_rows": int(len(gaps)),
        "median_lag_days": round(float(gaps.median()), 2),
        "p90_lag_days": round(float(gaps.quantile(0.9)), 2),
        "same_day_pct": round(float((gaps == 0).mean() * 100), 2),
        "negative_lag_rows": int((gaps < 0).sum()),
        "max_lag_days": int(gaps.max()),
    }


def source_activity(
    frame: pd.DataFrame | None,
    source_column: str = "collection_source",
    date_column: str = "date",
) -> pd.DataFrame:
    """Return per-source volume, share, publisher reach and latest momentum."""
    columns = [
        "source", "articles", "share_pct", "publishers", "first_date",
        "last_date", "active_months", "latest_month_articles", "mom_growth_pct",
    ]
    if (
        frame is None
        or frame.empty
        or source_column not in frame.columns
        or date_column not in frame.columns
    ):
        return pd.DataFrame(columns=columns)

    total = len(frame)
    rows = []
    for source, group in frame.groupby(source_column, dropna=False):
        dated = pd.to_datetime(group[date_column], errors="coerce")
        counts = monthly_counts(group, date_column)
        latest = int(counts.iloc[-1]) if len(counts) else 0
        prior = int(counts.iloc[-2]) if len(counts) > 1 else 0
        growth = ((latest - prior) / prior * 100.0) if prior else None
        rows.append(
            {
                "source": str(source),
                "articles": int(len(group)),
                "share_pct": round(len(group) / total * 100.0, 2),
                "publishers": int(group["publisher"].nunique())
                if "publisher" in group.columns
                else 0,
                "first_date": dated.min().strftime("%Y-%m-%d")
                if not dated.dropna().empty
                else "—",
                "last_date": dated.max().strftime("%Y-%m-%d")
                if not dated.dropna().empty
                else "—",
                "active_months": int(counts.size),
                "latest_month_articles": latest,
                "mom_growth_pct": None if growth is None else round(growth, 2),
            }
        )
    return (
        pd.DataFrame(rows, columns=columns)
        .sort_values("articles", ascending=False)
        .reset_index(drop=True)
    )


def dataset_kpis(manifest: Mapping) -> dict:
    """Summarise the verified Phase 1 corpus for dashboard KPI cards."""
    unified = manifest.get("unified", {}) if manifest else {}
    cap = manifest.get("cap", {}) if manifest else {}
    dedup = manifest.get("deduplication", {}) if manifest else {}
    performance = manifest.get("performance", {}) if manifest else {}
    return {
        "rows": int(unified.get("rows", 0)),
        "genuine_rows": int(unified.get("genuine_rows", 0)),
        "synthetic_rows": int(unified.get("synthetic_rows", 0)),
        "publishers": int(unified.get("publisher_count", 0)),
        "categories": int(unified.get("category_count", 0)),
        "mean_words": float(unified.get("mean_words", 0.0)),
        "date_min": unified.get("date_min", "—"),
        "date_max": unified.get("date_max", "—"),
        "duplicates_removed": int(dedup.get("total_dropped", 0)),
        "rows_in": int(dedup.get("rows_in", 0)),
        "cap_utilization_pct": float(cap.get("cap_utilization_pct", 0.0)),
        "genuine_cap_utilization_pct": float(
            cap.get("genuine_cap_utilization_pct", 0.0)
        ),
        "max_records": int(cap.get("max_records", 0)),
        "within_cap": bool(cap.get("within_cap", False)),
        "wall_seconds": performance.get("wall_seconds"),
        "rows_per_second": performance.get("rows_per_second"),
    }
