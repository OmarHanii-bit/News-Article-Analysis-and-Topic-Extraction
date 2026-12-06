"""
Analytics Intelligence for the News Article Big Data project.

Computes corpus-agnostic evidence for:
  * topic specificity and per-publisher (news-source) profiles
  * trending topics and monthly momentum
  * pattern discovery (topic co-movement, source lift, term overlap)
  * statistical analysis (Kruskal-Wallis, chi-square/Cramer's V, Spearman)
  * descriptive / diagnostic / predictive / prescriptive framework
  * resource allocation and generated decision insights

Outputs one JSON per corpus so the Streamlit dashboard never recomputes or
invents numbers. Run:
    python src/analytics_intelligence.py --corpus all
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone

import numpy as np
import pandas as pd
from scipy import stats

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CORPORA = {
    "synthetic": {
        "label": "Synthetic Benchmark (6,000 articles)",
        "parquet": "data/processed_parquet",
        "summary": "data/pipeline_analytics_summary.json",
        "output": "data/analytics_intelligence.json",
    },
    "reuters": {
        "label": "Real Reuters-21578 Wire (10,712 articles)",
        "parquet": "data/real_news/processed_parquet",
        "summary": "data/real_news/pipeline_analytics_summary.json",
        "output": "data/real_news/analytics_intelligence.json",
    },
}


def _read_json(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def _label_map(summary: dict) -> dict[int, str]:
    raw = summary.get("metadata", {}).get("topic_labels", {})
    return {int(key): value for key, value in raw.items()}


def _load(corpus: str) -> tuple[pd.DataFrame, dict, dict[int, str]]:
    spec = CORPORA[corpus]
    df = pd.read_parquet(os.path.join(ROOT, spec["parquet"]))
    summary = _read_json(os.path.join(ROOT, spec["summary"]))
    df = df.copy()
    df["dominant_topic"] = pd.to_numeric(df["dominant_topic"], errors="coerce")
    df = df.dropna(subset=["dominant_topic"])
    df["dominant_topic"] = df["dominant_topic"].astype(int)
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    df["period"] = df["date"].dt.to_period("M").astype(str)
    df["topic_label"] = df["dominant_topic"].map(_label_map(summary)).fillna(df["topic_label"])
    # Reuters stores auto-derived labels in the Parquet, not metadata.topic_labels.
    labels = _label_map(summary)
    labels.update(df.drop_duplicates("dominant_topic").set_index("dominant_topic")["topic_label"].to_dict())
    return df, summary, labels


def _hhi(shares: pd.Series) -> float:
    return float((shares.dropna() ** 2).sum())


def _normalized_hhi(shares: pd.Series) -> float:
    k = len(shares.dropna())
    if k <= 1:
        return 1.0
    return float((_hhi(shares) - 1 / k) / (1 - 1 / k))


def _entropy(shares: pd.Series) -> float:
    values = shares.dropna().values
    values = values[values > 0]
    return float(-(values * np.log(values)).sum())


def _fmt(value: float, digits: int = 4) -> float:
    return round(float(value), digits)


def topic_specificity(df: pd.DataFrame, summary: dict, labels: dict[int, str]) -> list[dict]:
    """Topic-level concentration, category purity and per-source lift."""
    overall_pub = df["publication"].value_counts(normalize=True)
    rows = []
    topic_items = summary.get("topics", {})
    for key in sorted(topic_items, key=lambda item: int(str(item).rsplit("_", 1)[-1])):
        tid = int(str(key).rsplit("_", 1)[-1])
        sub = df[df["dominant_topic"] == tid]
        payload = topic_items[key]
        weights = np.array(payload.get("weights", []), dtype=float)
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
        rows.append({
            "topic_id": tid,
            "topic": labels.get(tid, f"Topic {tid}"),
            "articles": int(len(sub)),
            "share_pct": _fmt(100 * len(sub) / len(df), 2) if len(df) else 0.0,
            "mean_sentiment": _fmt(sub["sentiment_polarity"].mean(), 4) if not sub.empty else None,
            "mean_confidence": _fmt(sub["topic_confidence"].mean(), 4) if not sub.empty else None,
            "dominant_category": cat.index[0] if not cat.empty else None,
            "category_purity": _fmt(cat.iloc[0], 3) if not cat.empty else None,
            "category_hhi": _fmt(_hhi(cat), 3) if not cat.empty else None,
            "publisher_hhi": _fmt(_hhi(pub), 3) if not pub.empty else None,
            "term_concentration_top5": _fmt(top5_share, 3),
            "specificity_index": _fmt(specificity, 3) if specificity is not None else None,
            "top_terms": payload.get("terms", [])[:8],
            "source_lift": sorted(source_lift, key=lambda item: item["articles"], reverse=True),
        })
    return sorted(rows, key=lambda item: item["articles"], reverse=True)


def publisher_profiles(df: pd.DataFrame) -> list[dict]:
    """Per-journal profiles: share of each topic, specialization lift and entropy."""
    base = df["topic_label"].value_counts(normalize=True)
    rows = []
    for source, sub in df.groupby("publication"):
        shares = sub["topic_label"].value_counts(normalize=True)
        lift = (shares / base).replace([np.inf, -np.inf], np.nan).dropna()
        top_topic = shares.index[0]
        top_lift_topic = lift.idxmax() if not lift.empty else top_topic
        rows.append({
            "source": source,
            "articles": int(len(sub)),
            "share_of_corpus_pct": _fmt(100 * len(sub) / len(df), 2),
            "top_topic": top_topic,
            "top_topic_share_pct": _fmt(100 * shares.iloc[0], 2),
            "most_overrepresented_topic": top_lift_topic,
            "max_lift": _fmt(lift.get(top_lift_topic, 1.0), 3),
            "topic_entropy": _fmt(_entropy(shares), 3),
            "topic_mix": [
                {"topic": topic, "share_pct": _fmt(100 * value, 2), "lift": _fmt(lift.get(topic, 1.0), 3)}
                for topic, value in shares.items()
            ],
        })
    return sorted(rows, key=lambda item: item["articles"], reverse=True)


def trending_topics(df: pd.DataFrame) -> dict:
    """Recent-3-month momentum against the preceding window."""
    monthly = (
        df.groupby(["period", "topic_label"]).size().unstack(fill_value=0).sort_index()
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
    rows.sort(key=lambda item: item["pct_change"], reverse=True)
    return {
        "method": "Last 3 months vs the preceding up-to-9-month baseline; z = difference / baseline standard deviation.",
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
            topic: [{"period": period, "articles": int(monthly.loc[period, topic])} for period in monthly.index]
            for topic in monthly.columns
        },
        "note": "Dates in the Reuters bundle are deterministic/derived; treat its trend as pipeline evidence, not historical fact.",
    }


def pattern_discovery(df: pd.DataFrame, topics: list[dict]) -> dict:
    """Topic co-movement, source lift and shared-vocabulary patterns."""
    monthly = df.groupby(["period", "topic_label"]).size().unstack(fill_value=0).sort_index()
    corr = monthly.corr(method="pearson")
    pairs = []
    columns = list(corr.columns)
    for i, left in enumerate(columns):
        for right in columns[i + 1:]:
            value = corr.loc[left, right]
            if pd.notna(value):
                pairs.append({"left": left, "right": right, "correlation": _fmt(value, 3)})
    pairs.sort(key=lambda item: abs(item["correlation"]), reverse=True)

    base = df["topic_label"].value_counts(normalize=True)
    lifts = []
    for (source, topic), count in df.groupby(["publication", "topic_label"]).size().items():
        if count < 20:
            continue
        observed = count / max(int((df["publication"] == source).sum()), 1)
        lifts.append({
            "source": source,
            "topic": topic,
            "articles": int(count),
            "share_pct": _fmt(100 * observed, 2),
            "corpus_share_pct": _fmt(100 * base.get(topic, 0), 2),
            "lift": _fmt(observed / base.get(topic, 1), 3),
        })
    lifts.sort(key=lambda item: abs(item["lift"] - 1), reverse=True)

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
    overlaps.sort(key=lambda item: item["jaccard"], reverse=True)
    return {
        "topic_correlations": pairs[:8],
        "source_lift": lifts[:10],
        "term_overlap": overlaps[:5],
        "method": "Pearson correlation on monthly topic counts; source lift = observed source-topic share / corpus share; term overlap = Jaccard of top-8 LDA terms.",
        "caveat": "Monthly totals are roughly fixed in the synthetic corpus, so negative correlations partly reflect compositional trade-offs, not causality.",
    }


def statistical_analysis(df: pd.DataFrame) -> dict:
    """Descriptive distributions plus non-parametric association tests."""
    by_topic = []
    groups_sentiment, groups_words = [], []
    for topic, sub in df.groupby("topic_label"):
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

    if df["publication"].nunique() > 1:
        table = pd.crosstab(df["publication"], df["topic_label"])
        chi2, p, dof, _ = stats.chi2_contingency(table)
        cramers_v = np.sqrt(chi2 / (len(df) * (min(table.shape) - 1)))
        association = {
            "available": True,
            "test": "Chi-square independence (source x topic)",
            "chi2": _fmt(chi2, 3),
            "p_value": float(p),
            "dof": int(dof),
            "cramers_v": _fmt(cramers_v, 4),
            "interpretation": "significant" if p < 0.05 else "no detectable association",
        }
    else:
        association = {
            "available": False,
            "reason": "Only one publisher in this corpus; source x topic association is undefined.",
        }

    correlations = []
    for left, right in [("clean_word_count", "sentiment_polarity"),
                        ("topic_confidence", "sentiment_polarity")]:
        pair = df[[left, right]].dropna()
        rho, p = stats.spearmanr(pair[left], pair[right]) if len(pair) > 2 else (np.nan, np.nan)
        correlations.append({
            "left": left,
            "right": right,
            "spearman_rho": _fmt(rho, 4),
            "p_value": float(p) if pd.notna(p) else None,
            "n": int(len(pair)),
        })

    values = df["sentiment_polarity"].dropna().values
    rng = np.random.default_rng(42)
    boots = [rng.choice(values, len(values), replace=True).mean() for _ in range(1000)]
    ci = np.percentile(boots, [2.5, 97.5])
    return {
        "by_topic": sorted(by_topic, key=lambda item: item["articles"], reverse=True),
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
            "bootstrap_resamples": 1000,
            "n": int(len(values)),
        },
        "method": "Non-parametric tests (Kruskal-Wallis, chi-square, Spearman) with bootstrap confidence intervals; no normality assumption.",
    }


def resource_optimization(topics: list[dict], trending: dict, capacity_hours: float = 40.0) -> dict:
    """Transparent priority-weighted editorial review allocation."""
    topics = [row for row in topics if row["articles"] > 0]
    trend_map = {row["topic"]: row["pct_change"] for row in trending["topics"]}
    total = sum(row["articles"] for row in topics) or 1
    rows = []
    for row in topics:
        share = row["articles"] / total
        momentum = max(trend_map.get(row["topic"], 0.0) / 100.0, 0.0)
        risk = max(-(row["mean_sentiment"] or 0.0), 0.0)
        priority = share * (1 + momentum) * (1 + risk)
        rows.append({"topic": row["topic"], "share": share, "priority": priority,
                     "momentum_pct": trend_map.get(row["topic"], 0.0)})
    priority_total = sum(row["priority"] for row in rows) or 1
    minimum = min(2.0, capacity_hours / max(len(rows), 1))
    maximum = max(16.0, capacity_hours / max(len(rows), 1))
    for row in rows:
        row["baseline_hours"] = capacity_hours * row["share"]
        row["recommended_hours"] = min(max(capacity_hours * row["priority"] / priority_total, minimum), maximum)
    # Re-balance clipped allocations until the capacity is exhausted.
    for _ in range(100):
        gap = capacity_hours - sum(row["recommended_hours"] for row in rows)
        if abs(gap) < 1e-6:
            break
        movable = [row for row in rows
                   if (gap > 0 and row["recommended_hours"] < maximum)
                   or (gap < 0 and row["recommended_hours"] > minimum)]
        if not movable:
            break
        step = gap / len(movable)
        for row in movable:
            row["recommended_hours"] = min(max(row["recommended_hours"] + step, minimum), maximum)
    output = []
    for row in sorted(rows, key=lambda item: item["recommended_hours"], reverse=True):
        output.append({
            "topic": row["topic"],
            "share_pct": _fmt(100 * row["share"], 2),
            "momentum_pct": _fmt(row["momentum_pct"], 2),
            "priority_weight": _fmt(row["priority"], 4),
            "baseline_hours": _fmt(row["baseline_hours"], 2),
            "recommended_hours": _fmt(row["recommended_hours"], 2),
            "delta_hours": _fmt(row["recommended_hours"] - row["baseline_hours"], 2),
        })
    return {
        "capacity_hours_per_week": capacity_hours,
        "constraints": {"min_hours_per_topic": minimum, "max_hours_per_topic": maximum},
        "method": "Priority = volume share x (1 + positive momentum) x (1 + negative-sentiment risk); proportional allocation with min/max clipping. A transparent heuristic, not a solved optimization model.",
        "allocation": output,
    }


def _framework(corpus: str, topics: list[dict], trending: dict, patterns: dict, stats_data: dict,
               resources: dict) -> dict:
    top = topics[0] if topics else {}
    rising = trending["rising"][0] if trending["rising"] else None
    falling = trending["falling"][-1] if trending["falling"] else None
    lowest = min(topics, key=lambda row: row["mean_sentiment"] or 0) if topics else {}
    association = stats_data["source_topic_association"]
    corr = patterns["topic_correlations"][0] if patterns["topic_correlations"] else None
    alloc = resources["allocation"][0] if resources["allocation"] else {}
    lowest_stats = next((row for row in stats_data["by_topic"]
                         if row["topic"] == lowest.get("topic")), {})
    descriptive = [
        {"statement": f"{sum(row['articles'] for row in topics):,} articles resolve into {len([row for row in topics if row['articles']])} populated topics.",
         "evidence": "topic_specificity[].articles"},
        {"statement": f"The largest topic is {top.get('topic', 'n/a')} at {top.get('share_pct', 0):.2f}% of the corpus.",
         "evidence": "topic_specificity[0]"},
        {"statement": f"Overall mean sentiment is {stats_data['overall_sentiment']['mean']:+.4f} (95% bootstrap CI {stats_data['overall_sentiment']['ci95_low']:+.4f} to {stats_data['overall_sentiment']['ci95_high']:+.4f}).",
         "evidence": "statistics.overall_sentiment"},
    ]
    diagnostic = [
        {"statement": f"Sentiment differs across topics: Kruskal-Wallis p={stats_data['sentiment_kruskal'].get('p_value', float('nan')):.2e}, epsilon-squared={stats_data['sentiment_kruskal'].get('epsilon_squared', 0):.4f}.",
         "evidence": "statistics.sentiment_kruskal"},
        {"statement": (f"Source x topic association: Cramer's V={association.get('cramers_v', 0):.4f}, p={association.get('p_value', float('nan')):.2e}."
                       if association.get("available") else association.get("reason", "Not applicable.")),
         "evidence": "statistics.source_topic_association"},
        {"statement": (f"The strongest monthly co-movement is {corr['left']} vs {corr['right']} (r={corr['correlation']:+.3f})."
                       if corr else "No monthly co-movement could be estimated."),
         "evidence": "patterns.topic_correlations[0]"},
    ]
    predictive = []
    if rising:
        predictive.append({"statement": f"Fastest-rising topic: {rising['topic']} ({rising['pct_change']:+.2f}% recent vs baseline, z={rising['momentum_z']:+.2f}).",
                           "evidence": "trending.rising[0]"})
    if falling:
        predictive.append({"statement": f"Fastest-falling topic: {falling['topic']} ({falling['pct_change']:+.2f}%, z={falling['momentum_z']:+.2f}).",
                           "evidence": "trending.falling[-1]"})
    predictive.append({"statement": f"Lowest-sentiment topic: {lowest.get('topic', 'n/a')} ({lowest.get('mean_sentiment', 0):+.4f}); route it to a human review queue.",
                       "evidence": f"95% CI {lowest_stats.get('sentiment_ci95_low', 0):+.4f} to {lowest_stats.get('sentiment_ci95_high', 0):+.4f}"})
    prescriptive = [
        {"statement": f"Allocate {alloc.get('recommended_hours', 0):.1f} of 40 weekly analyst hours to {alloc.get('topic', 'n/a')} (baseline {alloc.get('baseline_hours', 0):.1f}).",
         "evidence": "resource_optimization.allocation[0]"},
        {"statement": "Use the rising/falling list as a monitoring trigger, not as a trading or editorial instruction until it is validated on a multi-publisher corpus.",
         "evidence": "trending.note"},
        {"statement": "Re-run this analysis whenever the corpus changes; every statement is regenerated from the committed Parquet and summary files.",
         "evidence": "generated_at"},
    ]
    return {
        "descriptive": {"question": "What happened?", "items": descriptive},
        "diagnostic": {"question": "Why did it happen?", "items": diagnostic},
        "predictive": {"question": "What is likely next?", "items": predictive},
        "prescriptive": {"question": "What should we do?", "items": prescriptive},
    }


def _insights(corpus: str, topics: list[dict], profiles: list[dict], trending: dict,
              patterns: dict, stats_data: dict, resources: dict) -> list[dict]:
    top = topics[0] if topics else {}
    lowest = min(topics, key=lambda row: row["mean_sentiment"] or 0) if topics else {}
    rising = trending["rising"][0] if trending["rising"] else None
    source = profiles[0] if profiles else {}
    association = stats_data["source_topic_association"]
    alloc = resources["allocation"][0] if resources["allocation"] else {}
    lowest_stats = next((row for row in stats_data["by_topic"]
                         if row["topic"] == lowest.get("topic")), {})
    items = [
        {
            "title": "Topic concentration",
            "finding": f"{top.get('topic', 'n/a')} carries {top.get('share_pct', 0):.2f}% of the corpus.",
            "evidence": f"{top.get('articles', 0):,} articles; category purity {top.get('category_purity', 0):.3f}.",
            "action": "Keep a baseline desk allocation, but protect capacity for rising topics below.",
            "confidence": "high",
        },
        {
            "title": "Sentiment outlier",
            "finding": f"{lowest.get('topic', 'n/a')} has the lowest mean sentiment ({lowest.get('mean_sentiment', 0):+.4f}).",
            "evidence": f"95% CI {lowest_stats.get('sentiment_ci95_low', 0):+.4f} to {lowest_stats.get('sentiment_ci95_high', 0):+.4f}; per-topic CIs are in statistics.by_topic.",
            "action": "Route negative-sentiment coverage to a human reviewer before any automated escalation.",
            "confidence": "medium" if (lowest.get("mean_sentiment") or 0) > -0.15 else "high",
        },
    ]
    if rising:
        items.append({
            "title": "Early-warning trend",
            "finding": f"{rising['topic']} is the fastest-rising topic ({rising['pct_change']:+.2f}% recent vs baseline).",
            "evidence": f"z={rising['momentum_z']:+.2f}; window {trending['recent_months'][0]} to {trending['recent_months'][-1]}.",
            "action": "Set a monthly review trigger and verify the signal on the live RSS corpus before acting.",
            "confidence": "medium" if abs(rising["momentum_z"]) < 2 else "high",
        })
    if source:
        source_kind = "Synthetic publication" if corpus == "synthetic" else "Wire source"
        hhi = sum((profile.get("share_of_corpus_pct", 0) / 100) ** 2 for profile in profiles)
        effective_sources = (1 / hhi) if hhi else 0.0
        if len(profiles) == 1:
            finding = f"Single-publisher corpus: '{source['source']}' supplies 100% of articles."
            evidence = (f"Publisher HHI 1.00 (1 effective source); source x topic lift is "
                        f"undefined. Largest topic: {source['top_topic']} at "
                        f"{source['top_topic_share_pct']:.2f}% of the wire.")
            action = ("Report topic and sentiment trends only; add a second wire before making "
                      "source-lift or editorial-bias claims.")
            confidence = "high"
        else:
            finding = (f"{source_kind} '{source['source']}' is the largest source "
                       f"({source['share_of_corpus_pct']:.2f}% of articles); its top topic is {source['top_topic']}.")
            evidence = (f"Max lift {source['max_lift']:.2f} on {source['most_overrepresented_topic']}; "
                        f"publisher HHI {hhi:.3f} (~{effective_sources:.1f} effective sources).")
            action = ("Use lift only as a routing prior; confirm it against a significant source x topic "
                      "association before making editorial claims.")
            confidence = "low" if corpus == "synthetic" else "medium"
        items.append({
            "title": "Source specificity",
            "finding": finding,
            "evidence": evidence,
            "action": action,
            "confidence": confidence,
        })
    items.append({
        "title": "Association test",
        "finding": (f"Source and topic are {'associated' if association.get('interpretation') == 'significant' else 'not detectably associated'} (Cramer's V={association.get('cramers_v', 0):.4f})."
                    if association.get("available") else "Source x topic association is not defined for a single-publisher corpus."),
        "evidence": f"p={association.get('p_value', float('nan')):.2e}" if association.get("available") else "Reuters has one publisher.",
        "action": ("Treat the synthetic source mix as a null validation check, not as evidence of editorial specialization."
                   if association.get("available") else
                   "Suppress source-lift and editorial-bias claims until a second publisher is added; report topic trends only."),
        "confidence": "high",
    })
    items.append({
        "title": "Capacity recommendation",
        "finding": f"Recommended weekly review allocation: {alloc.get('recommended_hours', 0):.1f} hours to {alloc.get('topic', 'n/a')}.",
        "evidence": f"Baseline {alloc.get('baseline_hours', 0):.1f} hours; delta {alloc.get('delta_hours', 0):+.1f}.",
        "action": "Recompute after each corpus refresh; the heuristic is transparent and capped at 16 hours per topic.",
        "confidence": "medium",
    })
    return items


def build_payload(corpus: str) -> dict:
    df, summary, labels = _load(corpus)
    topics = topic_specificity(df, summary, labels)
    profiles = publisher_profiles(df)
    trending = trending_topics(df)
    patterns = pattern_discovery(df, topics)
    stats_data = statistical_analysis(df)
    resources = resource_optimization(topics, trending)
    payload = {
        "corpus": corpus,
        "corpus_label": CORPORA[corpus]["label"],
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "source": {
            "parquet": CORPORA[corpus]["parquet"],
            "summary": CORPORA[corpus]["summary"],
            "articles": int(len(df)),
            "publishers": int(df["publication"].nunique()),
            "topics": int(df["topic_label"].nunique()),
            "date_min": str(df["date"].min().date()) if df["date"].notna().any() else None,
            "date_max": str(df["date"].max().date()) if df["date"].notna().any() else None,
        },
        "topic_specificity": topics,
        "publisher_profiles": profiles,
        "trending": trending,
        "patterns": patterns,
        "statistics": stats_data,
        "resource_optimization": resources,
    }
    payload["analytics_framework"] = _framework(corpus, topics, trending, patterns, stats_data, resources)
    payload["insights"] = _insights(corpus, topics, profiles, trending, patterns, stats_data, resources)
    return payload


def main() -> int:
    parser = argparse.ArgumentParser(description="Compute analytics intelligence for one or both corpora.")
    parser.add_argument("--corpus", choices=["all", *CORPORA], default="all")
    args = parser.parse_args()
    names = list(CORPORA) if args.corpus == "all" else [args.corpus]
    for name in names:
        payload = build_payload(name)
        output = os.path.join(ROOT, CORPORA[name]["output"])
        os.makedirs(os.path.dirname(output), exist_ok=True)
        with open(output, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, ensure_ascii=False)
        print(f"[+] {name}: {len(payload['topic_specificity'])} topics, "
              f"{len(payload['publisher_profiles'])} sources, "
              f"{len(payload['insights'])} insights -> {output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
