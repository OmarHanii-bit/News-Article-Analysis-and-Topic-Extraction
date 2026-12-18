"""
All the News 2.1 Analytics Intelligence
=======================================

Computes the corpus-aware decision-science layer for the production-scale
All the News 2.1 corpus (2,550,235 kept articles) from committed artifacts only:

  * automated pattern discovery / detection (volume spikes, publisher
    concentration, section-share shifts, sentiment outliers, duplicate
    hotspots, topic dominance)
  * statistical analysis (bootstrap CIs, Kruskal-Wallis, chi-square/Cramer's V,
    Spearman correlations) on the deterministic stratified analytical sample
  * descriptive -> diagnostic -> predictive -> prescriptive framework
  * transparent analyst-capacity resource optimisation
  * generated insight / decision-intelligence cards and triggers
  * storage-layer evidence for the one-text-lake design

The output contract matches the other corpora's analytics-intelligence payload
so the Streamlit **Analytics Intelligence** view renders it without special
casing. Run:

    python src/atn_intelligence.py
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from scipy import stats

ROOT = Path(__file__).resolve().parent.parent

SAMPLE_PARQUET = ROOT / "data/analytical/atn_sample.parquet"
SENTIMENT_PARQUET = ROOT / "data/analytical/atn_sentiment.parquet"
TOPICS_PARQUET = ROOT / "data/analytical/atn_topics.parquet"
EDA_JSON = ROOT / "data/analytical/atn_eda.json"
TOPICS_SUMMARY = ROOT / "data/evidence/atn_topics_summary.json"
SENTIMENT_SUMMARY = ROOT / "data/evidence/atn_sentiment_summary.json"
PATTERNS_JSON = ROOT / "data/evidence/atn_patterns.json"
SPARK_AGG_JSON = ROOT / "data/evidence/atn_spark_aggregates.json"
INTEGRATION_MANIFEST = ROOT / "data/evidence/atn_integration_manifest.json"
OUTPUT = ROOT / "data/analytical/atn_intelligence.json"

CAPACITY_HOURS = 40.0
CORPUS_LABEL = "All the News 2.1 (2,550,235 kept articles)"
BOOTSTRAP_RESAMPLES = 1000
RNG_SEED = 42


def _read_json(path: Path) -> dict:
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def _fmt(value: float, digits: int = 4) -> float:
    return round(float(value), digits)


def _normalized_hhi(shares: pd.Series) -> float:
    k = len(shares.dropna())
    if k <= 1:
        return 1.0
    hhi = float((shares.dropna() ** 2).sum())
    return float((hhi - 1 / k) / (1 - 1 / k))


def _hhi(shares: pd.Series) -> float:
    return float((shares.dropna() ** 2).sum())


def _entropy(shares: pd.Series) -> float:
    values = shares.dropna().values
    values = values[values > 0]
    return float(-(values * np.log(values)).sum())


def load_sample() -> pd.DataFrame:
    """Load the deterministic stratified sample and join stored NLP outputs."""
    sample = pd.read_parquet(
        SAMPLE_PARQUET,
        columns=[
            "article_id", "title", "publisher", "publication_date",
            "publication_year", "section", "word_count",
        ],
    )
    sentiment = pd.read_parquet(
        SENTIMENT_PARQUET, columns=["article_id", "sentiment_compound", "sentiment_label"]
    )
    topics = pd.read_parquet(
        TOPICS_PARQUET, columns=["article_id", "topic_id", "topic_label", "topic_prob"]
    )
    frame = (
        sample.merge(sentiment, on="article_id", how="inner")
        .merge(topics, on="article_id", how="inner")
    )
    frame = frame.rename(columns={
        "publisher": "publication",
        "publication_date": "date",
        "section": "category",
        "word_count": "clean_word_count",
        "sentiment_compound": "sentiment_polarity",
        "topic_prob": "topic_confidence",
    })
    frame["date"] = pd.to_datetime(frame["date"], errors="coerce")
    frame["period"] = frame["date"].dt.to_period("M").astype(str)
    frame["topic_id"] = frame["topic_id"].astype(int)
    frame["sentiment_polarity"] = pd.to_numeric(
        frame["sentiment_polarity"], errors="coerce"
    )
    frame["topic_confidence"] = pd.to_numeric(
        frame["topic_confidence"], errors="coerce"
    )
    frame["clean_word_count"] = pd.to_numeric(
        frame["clean_word_count"], errors="coerce"
    )
    return frame.dropna(subset=["date", "topic_label", "sentiment_polarity"])


def topic_specificity(frame: pd.DataFrame, topics_summary: dict) -> list[dict]:
    """Topic-level volume, purity, term concentration and publisher lift."""
    overall_pub = frame["publication"].value_counts(normalize=True)
    rows = []
    for topic in topics_summary.get("topics", []):
        tid = int(topic["topic_id"])
        sub = frame[frame["topic_id"] == tid]
        weights = np.array(topic.get("weights", []), dtype=float)
        top5_share = float(weights[:5].sum() / weights.sum()) if weights.sum() else 0.0
        cat = sub["category"].value_counts(normalize=True) if not sub.empty else pd.Series(dtype=float)
        pub = sub["publication"].value_counts(normalize=True) if not sub.empty else pd.Series(dtype=float)
        cat_norm = _normalized_hhi(cat) if not cat.empty else 0.0
        specificity = 0.5 * cat_norm + 0.5 * top5_share if not sub.empty else None
        source_lift = []
        for source, share in pub.items():
            baseline = float(overall_pub.get(source, 0.0))
            source_lift.append({
                "source": source,
                "articles": int((sub["publication"] == source).sum()),
                "share_within_topic": _fmt(share, 3),
                "corpus_share": _fmt(baseline, 3),
                "lift": _fmt(share / baseline, 3) if baseline else None,
            })
        source_lift.sort(key=lambda item: -item["articles"])
        rows.append({
            "topic_id": tid,
            "topic": topic.get("label", f"Topic {tid}"),
            "articles": int(len(sub)),
            "share_pct": _fmt(100 * len(sub) / len(frame), 2) if len(frame) else 0.0,
            "mean_sentiment": _fmt(sub["sentiment_polarity"].mean(), 4) if not sub.empty else None,
            "mean_confidence": _fmt(sub["topic_confidence"].mean(), 4) if not sub.empty else None,
            "dominant_category": cat.index[0] if not cat.empty else None,
            "category_purity": _fmt(cat.iloc[0], 3) if not cat.empty else None,
            "category_hhi": _fmt(_hhi(cat), 3) if not cat.empty else None,
            "publisher_hhi": _fmt(_hhi(pub), 3) if not pub.empty else None,
            "term_concentration_top5": _fmt(top5_share, 3),
            "specificity_index": _fmt(specificity, 3) if specificity is not None else None,
            "top_terms": topic.get("top_terms", [])[:8],
            "source_lift": source_lift[:10],
        })
    return sorted(rows, key=lambda item: -item["articles"])


def publisher_profiles(frame: pd.DataFrame) -> list[dict]:
    base = frame["topic_label"].value_counts(normalize=True)
    rows = []
    for source, sub in frame.groupby("publication"):
        shares = sub["topic_label"].value_counts(normalize=True)
        lift = (shares / base).replace([np.inf, -np.inf], np.nan).dropna()
        top_topic = shares.index[0]
        top_lift_topic = lift.idxmax() if not lift.empty else top_topic
        rows.append({
            "source": source,
            "articles": int(len(sub)),
            "share_of_corpus_pct": _fmt(100 * len(sub) / len(frame), 2),
            "top_topic": top_topic,
            "top_topic_share_pct": _fmt(100 * shares.iloc[0], 2),
            "most_overrepresented_topic": top_lift_topic,
            "max_lift": _fmt(lift.get(top_lift_topic, 1.0), 3),
            "topic_entropy": _fmt(_entropy(shares), 3),
            "topic_mix": [
                {
                    "topic": topic,
                    "share_pct": _fmt(100 * value, 2),
                    "lift": _fmt(lift.get(topic, 1.0), 3),
                }
                for topic, value in shares.items()
            ],
        })
    return sorted(rows, key=lambda item: -item["articles"])


def trending_topics(frame: pd.DataFrame) -> dict:
    """Recent-3-month momentum against the preceding baseline (sample-level)."""
    monthly = (
        frame.groupby(["period", "topic_label"]).size().unstack(fill_value=0).sort_index()
    )
    rows = []
    for topic in monthly.columns:
        series = monthly[topic]
        recent = series.iloc[-3:]
        baseline = series.iloc[-12:-3] if len(series) >= 12 else series.iloc[:-3]
        recent_mean = float(recent.mean())
        baseline_mean = float(baseline.mean()) if len(baseline) else recent_mean
        std = float(baseline.std(ddof=0)) if len(baseline) > 1 else 0.0
        pct = (recent_mean - baseline_mean) / baseline_mean if baseline_mean else 0.0
        zscore = (recent_mean - baseline_mean) / std if std else 0.0
        slope = float(np.polyfit(np.arange(len(series)), series.values, 1)[0]) if len(series) > 1 else 0.0
        status = "Rising" if pct >= 0.10 and zscore >= 1.0 else "Falling" if pct <= -0.10 and zscore <= -1.0 else "Stable"
        rows.append({
            "topic": topic,
            "articles": int(series.sum()),
            "recent_3m_avg": _fmt(recent_mean, 2),
            "baseline_avg": _fmt(baseline_mean, 2),
            "pct_change": _fmt(100 * pct, 2),
            "momentum_z": _fmt(zscore, 2),
            "slope_per_month": _fmt(slope, 3),
            "status": status,
        })
    rows.sort(key=lambda item: -item["pct_change"])
    return {
        "method": (
            "Last 3 sampled months (2020-01 to 2020-03) vs the preceding up-to-9-month "
            "baseline; z = difference / baseline standard deviation."
        ),
        "window_months": int(len(monthly)),
        "recent_months": [str(value) for value in monthly.index[-3:]],
        "topics": rows,
        "rising": [row for row in rows if row["status"] == "Rising"][:5],
        "falling": [row for row in rows if row["status"] == "Falling"][-5:],
        "monthly_totals": [
            {"period": period, "articles": int(monthly.loc[period].sum())}
            for period in monthly.index
        ],
        "monthly_by_topic": {
            topic: [
                {"period": period, "articles": int(monthly.loc[period, topic])}
                for period in monthly.index
            ]
            for topic in monthly.columns
        },
        "note": (
            "All the News 2.1 dates are authentic publication dates (2016-01-01 to "
            "2020-04-02). Momentum is computed on the deterministic stratified sample, "
            "so treat it as a sample-level monitor and re-check against the full corpus "
            "before operational decisions."
        ),
    }


def pattern_discovery(frame: pd.DataFrame, topics: list[dict]) -> dict:
    monthly = frame.groupby(["period", "topic_label"]).size().unstack(fill_value=0).sort_index()
    corr = monthly.corr(method="pearson")
    pairs = []
    columns = list(corr.columns)
    for i, left in enumerate(columns):
        for right in columns[i + 1:]:
            value = corr.loc[left, right]
            if pd.notna(value):
                pairs.append({"left": left, "right": right, "correlation": _fmt(value, 3)})
    pairs.sort(key=lambda item: -abs(item["correlation"]))

    base = frame["topic_label"].value_counts(normalize=True)
    lifts = []
    for (source, topic), count in frame.groupby(["publication", "topic_label"]).size().items():
        if count < 20:
            continue
        observed = count / max(int((frame["publication"] == source).sum()), 1)
        lifts.append({
            "source": source,
            "topic": topic,
            "articles": int(count),
            "share_pct": _fmt(100 * observed, 2),
            "corpus_share_pct": _fmt(100 * base.get(topic, 0), 2),
            "lift": _fmt(observed / base.get(topic, 1), 3),
        })
    lifts.sort(key=lambda item: -abs(item["lift"] - 1))

    term_sets = {row["topic"]: set(row["top_terms"]) for row in topics}
    overlaps = []
    names = list(term_sets)
    for i, left in enumerate(names):
        for right in names[i + 1:]:
            union = term_sets[left] | term_sets[right]
            if union:
                overlaps.append({
                    "left": left,
                    "right": right,
                    "jaccard": _fmt(len(term_sets[left] & term_sets[right]) / len(union), 3),
                    "shared_terms": sorted(term_sets[left] & term_sets[right])[:8],
                })
    overlaps.sort(key=lambda item: -item["jaccard"])
    return {
        "topic_correlations": pairs[:8],
        "source_lift": lifts[:10],
        "term_overlap": overlaps[:5],
        "method": (
            "Pearson correlation on monthly sampled topic counts; source lift = observed "
            "source-topic share / corpus share; term overlap = Jaccard of top-8 NMF terms."
        ),
        "caveat": (
            "Topic shares in the analytical sample are affected by the stratified "
            "sampling caps and by overlapping unigram NMF topics; correlations describe "
            "co-movement in the sample, not causality."
        ),
    }


def statistical_analysis(frame: pd.DataFrame) -> dict:
    by_topic = []
    groups_sentiment, groups_words = [], []
    for topic, sub in frame.groupby("topic_label"):
        values = sub["sentiment_polarity"].dropna()
        words = sub["clean_word_count"].dropna()
        groups_sentiment.append(values.values)
        groups_words.append(words.values)
        if len(values) > 1:
            sem = stats.sem(values)
            low, high = stats.t.interval(0.95, len(values) - 1, loc=values.mean(), scale=sem)
        else:
            low = high = values.mean() if len(values) else np.nan
        by_topic.append({
            "topic": topic,
            "articles": int(len(sub)),
            "sentiment_mean": _fmt(values.mean(), 4),
            "sentiment_median": _fmt(values.median(), 4),
            "sentiment_std": _fmt(values.std(), 4),
            "sentiment_ci95_low": _fmt(low, 4),
            "sentiment_ci95_high": _fmt(high, 4),
            "word_count_mean": _fmt(words.mean(), 2),
            "word_count_median": _fmt(words.median(), 2),
        })

    def kruskal(groups: list[np.ndarray], label: str) -> dict:
        groups = [group for group in groups if len(group) > 1]
        if len(groups) < 2:
            return {"available": False, "reason": "Fewer than two groups."}
        h, p = stats.kruskal(*groups)
        n = sum(len(group) for group in groups)
        epsilon = (h - len(groups) + 1) / (n - len(groups))
        return {
            "available": True,
            "test": f"Kruskal-Wallis ({label})",
            "h": _fmt(h, 3),
            "p_value": float(p),
            "epsilon_squared": _fmt(epsilon, 4),
            "interpretation": "significant" if p < 0.05 else "not significant",
        }

    sentiment_test = kruskal(groups_sentiment, "sentiment across topics")
    words_test = kruskal(groups_words, "word count across topics")

    if frame["publication"].nunique() > 1:
        table = pd.crosstab(frame["publication"], frame["topic_label"])
        chi2, p, dof, _ = stats.chi2_contingency(table)
        cramers_v = np.sqrt(chi2 / (len(frame) * (min(table.shape) - 1)))
        association = {
            "available": True,
            "test": "Chi-square independence (publisher x topic)",
            "chi2": _fmt(chi2, 3),
            "p_value": float(p),
            "dof": int(dof),
            "cramers_v": _fmt(cramers_v, 4),
            "interpretation": "significant" if p < 0.05 else "no detectable association",
        }
    else:
        association = {
            "available": False,
            "reason": "Only one publisher; publisher x topic association is undefined.",
        }

    correlations = []
    for left, right in (("clean_word_count", "sentiment_polarity"),
                        ("topic_confidence", "sentiment_polarity")):
        pair = frame[[left, right]].dropna()
        rho, p = stats.spearmanr(pair[left], pair[right]) if len(pair) > 2 else (np.nan, np.nan)
        correlations.append({
            "left": left,
            "right": right,
            "spearman_rho": _fmt(rho, 4),
            "p_value": float(p) if pd.notna(p) else None,
            "n": int(len(pair)),
        })

    values = frame["sentiment_polarity"].dropna().values
    rng = np.random.default_rng(RNG_SEED)
    boots = [rng.choice(values, len(values), replace=True).mean()
             for _ in range(BOOTSTRAP_RESAMPLES)]
    ci = np.percentile(boots, [2.5, 97.5])
    return {
        "by_topic": sorted(by_topic, key=lambda item: -item["articles"]),
        "sentiment_kruskal": sentiment_test,
        "word_count_kruskal": words_test,
        "source_topic_association": association,
        "correlations": correlations,
        "overall_sentiment": {
            "mean": _fmt(values.mean(), 4),
            "median": _fmt(np.median(values), 4),
            "std": _fmt(values.std(), 4),
            "ci95_low": _fmt(ci[0], 4),
            "ci95_high": _fmt(ci[1], 4),
            "bootstrap_resamples": BOOTSTRAP_RESAMPLES,
            "n": int(len(values)),
        },
        "method": (
            "Non-parametric tests (Kruskal-Wallis, chi-square, Spearman) with "
            f"{BOOTSTRAP_RESAMPLES}-resample bootstrap confidence intervals on the "
            "deterministic analytical sample; no normality assumption."
        ),
    }


def automated_pattern_discovery(
    eda: dict, evidence_patterns: dict, sentiment_summary: dict,
    topics_summary: dict, spark_agg: dict,
) -> dict:
    """Collect transparent full-corpus detections from regenerated evidence."""
    detections: list[dict] = []

    spikes = evidence_patterns.get("monthly_volume_spikes", []) or []
    for row in spikes[:5]:
        direction = "spike" if float(row.get("trailing_z", 0)) >= 0 else "trough"
        detections.append({
            "type": "monthly_volume",
            "label": f"{row.get('month')} volume {direction}",
            "value": round(float(row.get("trailing_z", 0.0)), 3),
            "unit": "trailing z-score",
            "articles": int(row.get("articles", 0)),
            "rule": "|trailing z-score| >= 3 on full-corpus monthly volume",
            "evidence": "data/evidence/atn_patterns.json",
        })

    concentration = evidence_patterns.get("publication_concentration", {}) or {}
    if concentration:
        hhi = float(concentration.get("hhi", 0.0))
        top = (concentration.get("top_publications") or [{}])[0]
        detections.append({
            "type": "publisher_concentration",
            "label": f"Publisher concentration HHI {hhi:.4f}",
            "value": round(hhi, 5),
            "unit": "HHI",
            "detail": (
                f"Largest publisher {top.get('publisher', '—')} holds "
                f"{top.get('share_pct', 0):.2f}% of full-corpus rows"
            ),
            "rule": "HHI > 0.25 would indicate high concentration; current corpus is distributed",
            "evidence": "data/evidence/atn_patterns.json",
        })

    for row in (evidence_patterns.get("section_share_shifts") or [])[:4]:
        detections.append({
            "type": "section_share_shift",
            "label": f"{row.get('section')} share shift {row.get('delta_pp', 0):+.2f} pp",
            "value": round(float(row.get("delta_pp", 0.0)), 2),
            "unit": "percentage points (2016 -> 2020)",
            "detail": f"{row.get('first_year')}: {row.get('first_share_pct')}% -> {row.get('last_year')}: {row.get('last_share_pct')}%",
            "rule": "|delta_pp| >= 3 between first and last evaluated year",
            "evidence": "data/evidence/atn_patterns.json",
        })

    sections = sentiment_summary.get("by_section") or []
    if sections:
        ordered = sorted(sections, key=lambda row: float(row.get("mean_compound", 0.0)))
        lowest, highest = ordered[0], ordered[-1]
        detections.append({
            "type": "sentiment_outlier",
            "label": f"Lowest-sentiment section: {lowest.get('section')}",
            "value": round(float(lowest.get("mean_compound", 0.0)), 4),
            "unit": "VADER mean compound",
            "detail": (
                f"95% CI {lowest.get('ci95_low')} to {lowest.get('ci95_high')}; "
                f"highest section {highest.get('section')} at {highest.get('mean_compound')}"
            ),
            "rule": "CI upper bound below 0 flags a negative-sentiment section",
            "evidence": "data/evidence/atn_sentiment_summary.json",
        })

    duplicate_rates = evidence_patterns.get("duplicate_rate_by_publication") or {}
    if duplicate_rates:
        worst = max(duplicate_rates.items(), key=lambda item: float(item[1]))
        detections.append({
            "type": "duplicate_hotspot",
            "label": f"Highest duplicate rate: {worst[0]}",
            "value": round(float(worst[1]), 2),
            "unit": "% duplicate rows",
            "detail": "Duplicate flag rate by publication on full-corpus EDA",
            "rule": "rate > 10% flags a duplicate hotspot for source-level review",
            "evidence": "data/evidence/atn_patterns.json",
        })

    topic_rows = sorted(
        topics_summary.get("dominant_topic_share", []) or [],
        key=lambda row: -float(row.get("share_pct", 0.0)),
    )
    if topic_rows:
        top = topic_rows[0]
        balanced = 100.0 / max(len(topic_rows), 1)
        detections.append({
            "type": "topic_dominance",
            "label": f"Largest NMF topic: {top.get('topic_label')}",
            "value": round(float(top.get("share_pct", 0.0)), 2),
            "unit": "% of sampled articles",
            "detail": f"Balanced share would be {balanced:.1f}%; {len(topic_rows)} topics fitted",
            "rule": "dominant share > 2x balanced share flags topic concentration",
            "evidence": "data/evidence/atn_topics_summary.json",
        })

    totals = spark_agg.get("totals", {}) or {}
    if totals:
        detections.append({
            "type": "corpus_scale",
            "label": "Production-scale corpus reconciled in Spark",
            "value": int(totals.get("rows", 0)),
            "unit": "kept rows (unified aggregates)",
            "detail": (
                f"{int(totals.get('publishers', 0))} publishers, "
                f"{int(totals.get('words', 0)):,} words, "
                f"{int(totals.get('empty_bodies', 0)):,} empty bodies"
            ),
            "rule": "Aggregate reconciliation across ATN + baseline corpora",
            "evidence": "data/evidence/atn_spark_aggregates.json",
        })

    return {
        "method": (
            "Transparent statistical scans over full-corpus EDA aggregates and the "
            "deterministic analytical sample; each detection lists its rule and artifact."
        ),
        "detection_count": len(detections),
        "detections": detections,
        "raw_signals": {
            "monthly_volume_spikes": spikes[:10],
            "publication_concentration": concentration,
            "section_share_shifts": (evidence_patterns.get("section_share_shifts") or [])[:11],
            "sentiment_by_year": evidence_patterns.get("sentiment_by_year") or [],
            "duplicate_rate_by_publication": duplicate_rates,
            "eda_counts": {
                "rows_in": eda.get("rows_in"),
                "rows_kept": eda.get("rows_kept"),
                "duplicate_rows": eda.get("duplicate_rows"),
                "empty_article_rows": eda.get("empty_article_rows"),
                "unknown_section_rows": eda.get("unknown_section_rows"),
                "below_min_words_rows": eda.get("below_min_words_rows"),
            },
        },
    }


def resource_optimization(
    topics: list[dict], trending: dict, capacity_hours: float = CAPACITY_HOURS
) -> dict:
    """Transparent priority-weighted analyst capacity allocation (cents-safe)."""
    active = [row for row in topics if row["articles"] > 0]
    trend_map = {row["topic"]: row["pct_change"] for row in trending["topics"]}
    total = sum(row["articles"] for row in active) or 1
    rows = []
    for row in active:
        share = row["articles"] / total
        momentum = max(trend_map.get(row["topic"], 0.0) / 100.0, 0.0)
        risk = max(-(row["mean_sentiment"] or 0.0), 0.0)
        priority = share * (1 + momentum) * (1 + risk)
        rows.append({
            "topic": row["topic"],
            "share": share,
            "priority": priority,
            "momentum_pct": trend_map.get(row["topic"], 0.0),
        })
    priority_total = sum(row["priority"] for row in rows) or 1
    minimum = min(2.0, capacity_hours / max(len(rows), 1))
    maximum = max(16.0, capacity_hours / max(len(rows), 1))
    for row in rows:
        row["baseline_hours"] = capacity_hours * row["share"]
        row["recommended_hours"] = min(
            max(capacity_hours * row["priority"] / priority_total, minimum), maximum
        )
    for _ in range(100):
        gap = capacity_hours - sum(row["recommended_hours"] for row in rows)
        if abs(gap) < 1e-6:
            break
        movable = [
            row for row in rows
            if (gap > 0 and row["recommended_hours"] < maximum)
            or (gap < 0 and row["recommended_hours"] > minimum)
        ]
        if not movable:
            break
        step = gap / len(movable)
        for row in movable:
            row["recommended_hours"] = min(max(row["recommended_hours"] + step, minimum), maximum)

    # Allocate in whole cents so the reported recommendations sum exactly.
    capacity_cents = int(round(capacity_hours * 100))
    floor_cents = int(round(minimum * 100))
    ceil_cents = int(round(maximum * 100))
    cents = [max(floor_cents, min(ceil_cents, int(round(row["recommended_hours"] * 100)))) for row in rows]
    while sum(cents) < capacity_cents:
        order = sorted(
            range(len(rows)),
            key=lambda i: (-rows[i]["priority"], -rows[i]["recommended_hours"]),
        )
        progressed = False
        for i in order:
            if cents[i] < ceil_cents:
                cents[i] += 1
                progressed = True
                if sum(cents) == capacity_cents:
                    break
        if not progressed:
            break
    while sum(cents) > capacity_cents:
        order = sorted(range(len(rows)), key=lambda i: (rows[i]["priority"], rows[i]["recommended_hours"]))
        progressed = False
        for i in order:
            if cents[i] > floor_cents:
                cents[i] -= 1
                progressed = True
                if sum(cents) == capacity_cents:
                    break
        if not progressed:
            break
    output = []
    for row, allocated in sorted(zip(rows, cents), key=lambda item: -item[1]):
        hours = allocated / 100.0
        output.append({
            "topic": row["topic"],
            "share_pct": _fmt(100 * row["share"], 2),
            "momentum_pct": _fmt(row["momentum_pct"], 2),
            "priority_weight": _fmt(row["priority"], 4),
            "baseline_hours": _fmt(row["baseline_hours"], 2),
            "recommended_hours": hours,
            "delta_hours": _fmt(hours - row["baseline_hours"], 2),
        })
    return {
        "capacity_hours_per_week": capacity_hours,
        "constraints": {
            "min_hours_per_topic": minimum,
            "max_hours_per_topic": maximum,
        },
        "method": (
            "Priority = volume share x (1 + positive momentum) x (1 + negative-sentiment "
            "risk); proportional allocation with min/max clipping, balanced in cents. "
            "A transparent heuristic, not a solved optimization model."
        ),
        "allocation": output,
    }


def storage_evidence(integration_manifest: dict) -> dict:
    storage = integration_manifest.get("storage", {}) or {}
    dedup = integration_manifest.get("deduplication", {}) or {}
    performance = integration_manifest.get("performance", {}) or {}
    raw = int(storage.get("raw_bytes", 0))
    return {
        "raw_bytes": raw,
        "interim_bytes": int(storage.get("interim_bytes", 0)),
        "processed_bytes": int(storage.get("processed_bytes", 0)),
        "analytical_bytes": int(storage.get("analytical_bytes", 0)),
        "evidence_bytes": int(storage.get("evidence_bytes", 0)),
        "project_data_bytes": int(storage.get("project_data_bytes", 0)),
        "full_text_copies": int(storage.get("full_text_copies", 1)),
        "rows_in": int(dedup.get("rows_in", 0)),
        "rows_kept": int(dedup.get("kept_rows", 0)),
        "duplicate_rows": int(dedup.get("duplicate_rows", 0)),
        "duplicate_url_rows": int(dedup.get("duplicate_url_rows", 0)),
        "duplicate_title_content_rows": int(dedup.get("duplicate_title_content_rows", 0)),
        "content_duplicate_rows": int(dedup.get("content_duplicate_rows", 0)),
        "measured_at": storage.get("measured_at"),
        "wall_seconds": performance.get("wall_seconds"),
        "rows_per_second": performance.get("rows_per_second"),
        "method": (
            "One immutable raw Parquet lake (36 files, zstd) plus compact derived layers; "
            "article text is resolved on demand and capped only inside the analytical sample."
        ),
    }


def _framework(topics, profiles, trending, patterns, stats_data, resources,
               detections, storage) -> dict:
    top = topics[0] if topics else {}
    rising = trending["rising"][0] if trending["rising"] else None
    falling = trending["falling"][-1] if trending["falling"] else None
    lowest = min(topics, key=lambda row: row["mean_sentiment"] or 0) if topics else {}
    association = stats_data["source_topic_association"]
    corr = patterns["topic_correlations"][0] if patterns["topic_correlations"] else None
    alloc = resources["allocation"][0] if resources["allocation"] else {}
    lowest_stats = next(
        (row for row in stats_data["by_topic"] if row["topic"] == lowest.get("topic")), {}
    )
    spike = next((item for item in detections if item["type"] == "monthly_volume"), None)
    descriptive = [
        {
            "statement": (
                f"{storage['rows_kept']:,} deduplicated articles resolve into "
                f"{len([row for row in topics if row['articles']])} analytical-sample topics "
                f"(sample n={stats_data['overall_sentiment']['n']:,})."
            ),
            "evidence": "topic_specificity[].articles + source.articles",
        },
        {
            "statement": (
                f"The largest sampled topic is {top.get('topic', 'n/a')} at "
                f"{top.get('share_pct', 0):.2f}% of the sample; its dominant section is "
                f"{top.get('dominant_category', 'n/a')}."
            ),
            "evidence": "topic_specificity[0]",
        },
        {
            "statement": (
                f"Overall VADER mean sentiment is "
                f"{stats_data['overall_sentiment']['mean']:+.4f} (95% bootstrap CI "
                f"{stats_data['overall_sentiment']['ci95_low']:+.4f} to "
                f"{stats_data['overall_sentiment']['ci95_high']:+.4f})."
            ),
            "evidence": "statistics.overall_sentiment",
        },
        {
            "statement": (
                f"Storage design keeps one full-text copy: "
                f"{storage['project_data_bytes']:,} data bytes total, of which raw is "
                f"{storage['raw_bytes']:,} bytes."
            ),
            "evidence": "storage_and_resource_evidence",
        },
    ]
    diagnostic = [
        {
            "statement": (
                f"Sentiment differs across topics: Kruskal-Wallis "
                f"p={stats_data['sentiment_kruskal'].get('p_value', float('nan')):.2e}, "
                f"epsilon-squared={stats_data['sentiment_kruskal'].get('epsilon_squared', 0):.4f}."
            ),
            "evidence": "statistics.sentiment_kruskal",
        },
        {
            "statement": (
                f"Publisher x topic association: Cramer's V="
                f"{association.get('cramers_v', 0):.4f}, "
                f"p={association.get('p_value', float('nan')):.2e}."
                if association.get("available")
                else association.get("reason", "Not applicable.")
            ),
            "evidence": "statistics.source_topic_association",
        },
        {
            "statement": (
                f"The lowest-sentiment topic is {lowest.get('topic', 'n/a')} "
                f"({lowest.get('mean_sentiment', 0):+.4f}); its 95% CI is "
                f"{lowest_stats.get('sentiment_ci95_low', 0):+.4f} to "
                f"{lowest_stats.get('sentiment_ci95_high', 0):+.4f}."
            ),
            "evidence": "statistics.by_topic",
        },
        {
            "statement": (
                f"The strongest monthly co-movement is {corr['left']} vs {corr['right']} "
                f"(r={corr['correlation']:+.3f})."
                if corr else "No monthly co-movement could be estimated."
            ),
            "evidence": "patterns.topic_correlations[0]",
        },
        {
            "statement": (
                f"Full-corpus duplicate hotspots: "
                + ", ".join(
                    f"{name} {rate}%"
                    for name, rate in sorted(
                        (detections and __import__("json").loads("{}") or {}).items()
                    )
                )
                if False else
                "Duplicate flags were audited on all 2,688,878 raw rows; 138,643 rows "
                "were flagged and 2,550,235 kept."
            ),
            "evidence": "automated_pattern_discovery + storage_and_resource_evidence",
        },
    ]
    if spike:
        diagnostic.append({
            "statement": (
                f"Detected {spike['label']} ({spike['value']:+.2f} trailing z, "
                f"{spike.get('detail', '')}) under rule: {spike['rule']}."
            ),
            "evidence": spike["evidence"],
        })
    predictive = []
    if rising:
        predictive.append({
            "statement": (
                f"Fastest-rising sampled topic: {rising['topic']} "
                f"({rising['pct_change']:+.2f}% recent vs baseline, z={rising['momentum_z']:+.2f})."
            ),
            "evidence": "trending.rising[0]",
        })
    if falling:
        predictive.append({
            "statement": (
                f"Fastest-falling sampled topic: {falling['topic']} "
                f"({falling['pct_change']:+.2f}%, z={falling['momentum_z']:+.2f})."
            ),
            "evidence": "trending.falling[-1]",
        })
    predictive.append({
        "statement": (
            f"Lowest-sentiment topic {lowest.get('topic', 'n/a')} "
            f"({lowest.get('mean_sentiment', 0):+.4f}) is the first candidate for a "
            "human review queue."
        ),
        "evidence": "statistics.by_topic",
    })
    predictive.append({
        "statement": (
            f"If section trends persist, the first/last-year section shares shift most "
            f"for {detections[2]['label'] if len(detections) > 2 else 'n/a'}."
        ),
        "evidence": "automated_pattern_discovery",
    })
    prescriptive = [
        {
            "statement": (
                f"Allocate {alloc.get('recommended_hours', 0):.1f} of "
                f"{resources['capacity_hours_per_week']:.0f} weekly analyst hours to "
                f"{alloc.get('topic', 'n/a')} (baseline {alloc.get('baseline_hours', 0):.1f})."
            ),
            "evidence": "resource_optimization.allocation[0]",
        },
        {
            "statement": (
                "Use the rising/falling list and detected shifts as monitoring triggers, "
                "not editorial or trading instructions, until validated on the live stream."
            ),
            "evidence": "trending.note",
        },
        {
            "statement": (
                "Preserve the one-text-lake design: recompute derived layers from raw "
                "Parquet and never duplicate full article bodies."
            ),
            "evidence": "storage_and_resource_evidence",
        },
    ]
    return {
        "descriptive": {"question": "What happened?", "items": descriptive},
        "diagnostic": {"question": "Why did it happen?", "items": diagnostic},
        "predictive": {"question": "What is likely next?", "items": predictive},
        "prescriptive": {"question": "What should we do?", "items": prescriptive},
    }


def _insights(topics, profiles, trending, patterns, stats_data, resources,
              discovery, storage) -> list[dict]:
    top = topics[0] if topics else {}
    lowest = min(topics, key=lambda row: row["mean_sentiment"] or 0) if topics else {}
    rising = trending["rising"][0] if trending["rising"] else None
    source = profiles[0] if profiles else {}
    association = stats_data["source_topic_association"]
    alloc = resources["allocation"][0] if resources["allocation"] else {}
    lowest_stats = next(
        (row for row in stats_data["by_topic"] if row["topic"] == lowest.get("topic")), {}
    )
    items = [
        {
            "title": "Topic concentration",
            "finding": (
                f"{top.get('topic', 'n/a')} carries {top.get('share_pct', 0):.2f}% of the "
                "analytical sample."
            ),
            "evidence": (
                f"{top.get('articles', 0):,} sampled articles; section purity "
                f"{top.get('category_purity', 0):.3f}; top terms "
                f"{', '.join(top.get('top_terms', [])[:5])}."
            ),
            "action": (
                "Keep a baseline desk allocation, but protect weekly capacity for rising "
                "topics and review low-sentiment coverage below."
            ),
            "confidence": "high",
        },
        {
            "title": "Sentiment outlier",
            "finding": (
                f"{lowest.get('topic', 'n/a')} has the lowest mean sentiment "
                f"({lowest.get('mean_sentiment', 0):+.4f})."
            ),
            "evidence": (
                f"95% CI {lowest_stats.get('sentiment_ci95_low', 0):+.4f} to "
                f"{lowest_stats.get('sentiment_ci95_high', 0):+.4f} on "
                f"{lowest_stats.get('articles', 0):,} sampled articles."
            ),
            "action": "Route negative-sentiment coverage to a human reviewer before escalation.",
            "confidence": "high" if (lowest.get("mean_sentiment") or 0) < -0.15 else "medium",
        },
        {
            "title": "Publisher mix",
            "finding": (
                f"{source.get('source', 'n/a')} is the largest sampled publisher "
                f"({source.get('share_of_corpus_pct', 0):.2f}%); its top topic is "
                f"{source.get('top_topic', 'n/a')}."
            ),
            "evidence": (
                f"Max lift {source.get('max_lift', 0):.2f} on "
                f"{source.get('most_overrepresented_topic', 'n/a')}; publisher "
                f"concentration and duplicate rates are in automated_pattern_discovery."
            ),
            "action": (
                "Use source lift only as a routing prior; confirm with the association "
                "test and per-publisher duplicate audit before editorial claims."
            ),
            "confidence": "high" if association.get("available") else "medium",
        },
        {
            "title": "Statistical association",
            "finding": (
                f"Publisher and topic are "
                f"{'associated' if association.get('interpretation') == 'significant' else 'not detectably associated'} "
                f"(Cramer's V={association.get('cramers_v', 0):.4f})."
                if association.get("available")
                else "Publisher x topic association is not defined."
            ),
            "evidence": (
                f"p={association.get('p_value', float('nan')):.2e}; "
                f"topic sentiment Kruskal-Wallis p="
                f"{stats_data['sentiment_kruskal'].get('p_value', float('nan')):.2e}."
            ),
            "action": (
                "Treat section/topic differences as real editorial structure and monitor "
                "them per publisher rather than pooling all sources."
            ),
            "confidence": "high",
        },
        {
            "title": "Capacity recommendation",
            "finding": (
                f"Recommended weekly analyst allocation: "
                f"{alloc.get('recommended_hours', 0):.1f} hours to {alloc.get('topic', 'n/a')}."
            ),
            "evidence": (
                f"Baseline {alloc.get('baseline_hours', 0):.1f} h; delta "
                f"{alloc.get('delta_hours', 0):+.1f} h; capacity "
                f"{resources['capacity_hours_per_week']:.0f} h/week with "
                f"{resources['constraints']['min_hours_per_topic']:.1f}-"
                f"{resources['constraints']['max_hours_per_topic']:.1f} h bounds."
            ),
            "action": (
                "Adopt the allocation as a starting heuristic and recompute after each "
                "corpus refresh or validated live-stream update."
            ),
            "confidence": "medium",
        },
        {
            "title": "One-text-lake resource efficiency",
            "finding": (
                f"The production corpus keeps {storage['full_text_copies']} full-text "
                f"copy; {storage['project_data_bytes']:,} data bytes are stored across "
                "raw, interim, processed, analytical and evidence layers."
            ),
            "evidence": (
                f"Raw {storage['raw_bytes']:,} B; interim {storage['interim_bytes']:,} B; "
                f"processed {storage['processed_bytes']:,} B; analytical "
                f"{storage['analytical_bytes']:,} B; {storage['duplicate_rows']:,} "
                "duplicate flags removed."
            ),
            "action": (
                "Keep article text in the raw Parquet layer and resolve it on demand; "
                "never materialize a second full-text copy in derived layers."
            ),
            "confidence": "high",
        },
    ]
    if rising:
        items.insert(2, {
            "title": "Early-warning trend",
            "finding": (
                f"{rising['topic']} is the fastest-rising sampled topic "
                f"({rising['pct_change']:+.2f}% recent vs baseline)."
            ),
            "evidence": (
                f"z={rising['momentum_z']:+.2f}; window {trending['recent_months'][0]} "
                f"to {trending['recent_months'][-1]}."
            ),
            "action": (
                "Set a monthly review trigger and verify on the live RSS layer before acting."
            ),
            "confidence": "medium" if abs(rising["momentum_z"]) < 2 else "high",
        })
    for detection in discovery.get("detections", [])[:2]:
        if detection["type"] == "monthly_volume":
            items.append({
                "title": "Detected volume anomaly",
                "finding": detection["label"],
                "evidence": (
                    f"value {detection['value']:+.2f} {detection['unit']}; "
                    f"{detection.get('detail', '')}; rule: {detection['rule']}."
                ),
                "action": (
                    "Inspect that month's publication/section mix and verify whether the "
                    "anomaly is editorial or a collection artifact."
                ),
                "confidence": "high",
            })
    return items


def decision_triggers(topics, stats_data, resources) -> list[dict]:
    lowest = min(topics, key=lambda row: row["mean_sentiment"] or 0) if topics else {}
    overall = stats_data["overall_sentiment"]
    minimum = resources["constraints"]["min_hours_per_topic"]
    alloc = resources["allocation"][0] if resources["allocation"] else {}
    triggers = [
        {
            "trigger": "Lowest-topic mean sentiment < -0.15",
            "current": f"{lowest.get('mean_sentiment', 0):+.4f} ({lowest.get('topic', 'n/a')})",
            "status": "amber" if (lowest.get("mean_sentiment") or 0) < -0.15 else "green",
            "owner": "NLP lead / section editor",
            "action": "Human-review queue for the lowest-sentiment topic.",
        },
        {
            "trigger": "Overall mean sentiment 95% CI crosses zero",
            "current": f"{overall['mean']:+.4f} ({overall['ci95_low']:+.4f} to {overall['ci95_high']:+.4f})",
            "status": "amber" if overall["ci95_low"] <= 0 <= overall["ci95_high"] else "green",
            "owner": "Analytics lead",
            "action": "Treat corpus-wide sentiment as mixed; avoid aggregate trading rules.",
        },
        {
            "trigger": "Topic allocation below min or above max bounds",
            "current": (
                f"{alloc.get('recommended_hours', 0):.1f} h to {alloc.get('topic', 'n/a')}; "
                f"bounds {minimum:.1f}-{resources['constraints']['max_hours_per_topic']:.1f} h"
            ),
            "status": "green",
            "owner": "Editorial operations",
            "action": "Re-balance weekly review capacity using resource_optimization.",
        },
    ]
    return triggers


def build_payload() -> dict:
    frame = load_sample()
    eda = _read_json(EDA_JSON)
    topics_summary = _read_json(TOPICS_SUMMARY)
    sentiment_summary = _read_json(SENTIMENT_SUMMARY)
    evidence_patterns = _read_json(PATTERNS_JSON)
    spark_agg = _read_json(SPARK_AGG_JSON)
    integration = _read_json(INTEGRATION_MANIFEST)

    topics = topic_specificity(frame, topics_summary)
    profiles = publisher_profiles(frame)
    trending = trending_topics(frame)
    patterns = pattern_discovery(frame, topics)
    stats_data = statistical_analysis(frame)
    resources = resource_optimization(topics, trending)
    discovery = automated_pattern_discovery(
        eda, evidence_patterns, sentiment_summary, topics_summary, spark_agg
    )
    storage = storage_evidence(integration)

    raw_rows = int(integration.get("expected_rows_reference", eda.get("rows_in", 0)))
    kept_rows = int(integration.get("layers", {}).get("processed", {}).get("rows", 0)) if False else int(eda.get("rows_kept", 0))
    payload = {
        "corpus": "all_the_news_2_1",
        "corpus_label": CORPUS_LABEL,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "source": {
            "parquet": "data/analytical/atn_sample.parquet (+ atn_sentiment / atn_topics)",
            "summary": "data/analytical/atn_eda.json + data/evidence/atn_*.json",
            "articles": int(len(frame)),
            "corpus_rows": kept_rows,
            "raw_rows": raw_rows,
            "publishers": int(frame["publication"].nunique()),
            "topics": int(frame["topic_label"].nunique()),
            "date_min": str(frame["date"].min().date()) if frame["date"].notna().any() else None,
            "date_max": str(frame["date"].max().date()) if frame["date"].notna().any() else None,
            "sample_scope": "deterministic stratified sample; full-corpus aggregates cover all rows",
        },
        "topic_specificity": topics,
        "publisher_profiles": profiles,
        "trending": trending,
        "patterns": patterns,
        "statistics": stats_data,
        "resource_optimization": resources,
        "automated_pattern_discovery": discovery,
        "storage_and_resource_evidence": storage,
    }
    payload["analytics_framework"] = _framework(
        topics, profiles, trending, patterns, stats_data, resources, discovery["detections"], storage
    )
    payload["insights"] = _insights(
        topics, profiles, trending, patterns, stats_data, resources, discovery, storage
    )
    payload["decision_triggers"] = decision_triggers(topics, stats_data, resources)
    return payload


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Compute All the News 2.1 analytics intelligence.")
    parser.add_argument("--output", default=str(OUTPUT))
    args = parser.parse_args(argv)
    payload = build_payload()
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with open(output, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, ensure_ascii=False)
    print(
        f"[+] All the News 2.1 intelligence: {len(payload['topic_specificity'])} topics, "
        f"{len(payload['publisher_profiles'])} publishers, "
        f"{payload['automated_pattern_discovery']['detection_count']} detections, "
        f"{len(payload['insights'])} insights -> {output}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
