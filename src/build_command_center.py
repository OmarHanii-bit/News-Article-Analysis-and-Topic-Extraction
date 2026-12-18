"""
Intelligence Command Center Dashboard Builder
==============================================
Project: News Article Analysis and Topic Extraction (Big Data Architecture)

Purpose
-------
Builds ``dashboard/command_center.html``: a single-file, dark-mode,
"Intelligence Command Center" dashboard that runs entirely in the browser
(no CDN, no server, no build step at view time).

Design notes
------------
- The payload is generated from **committed project artifacts only**:
  * ``data/pipeline_analytics_summary.json``            (synthetic corpus)
  * ``data/real_news/pipeline_analytics_summary.json``  (Reuters corpus)
  * ``data/hadoop_ecosystem/hbase/news_articles.json``  (article-level NLP)
  * ``data/raw_news_articles.csv``                      (full text / snippets)
  * ``data/real_news/raw_news_articles_real.csv``       (real wire sample)
- Topic volumes, sentiments, confidences and monthly series are the measured
  PySpark outputs. Nothing here is hand-typed.
- Article-level rows join the Part-5 Parquet lakehouse on ``article_id`` and
  carry the model's own ``dominant_topic`` / ``topic_confidence`` posterior for
  both corpora. The old learned-term keyword heuristic remains only as a
  documented fallback for a checkout without the lakehouse; the committed feed
  reports posterior coverage in ``provenance.article_posteriors``.
- Named entities are produced by a transparent gazetteer over titles and
  metadata (publications, bylines, countries, known organisations). No spaCy
  model is required, and the UI states the method.
- Article sentiment for the Reuters sample is VADER compound; the synthetic
  rows use the pipeline's stored ``sentiment_polarity``.

Run:
    python src/build_command_center.py
"""

import csv
import datetime as dt
import html
import json
import math
import os
import re
import sys
from collections import Counter, defaultdict

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:  # allows `python src/build_command_center.py`
    sys.path.insert(0, PROJECT_ROOT)

SYNTH_SUMMARY = os.path.join(PROJECT_ROOT, "data", "pipeline_analytics_summary.json")
REAL_SUMMARY = os.path.join(PROJECT_ROOT, "data", "real_news",
                            "pipeline_analytics_summary.json")
HBASE_ARTICLES = os.path.join(PROJECT_ROOT, "data", "hadoop_ecosystem", "hbase",
                              "news_articles.json")
SYNTH_CSV = os.path.join(PROJECT_ROOT, "data", "raw_news_articles.csv")
REAL_CSV = os.path.join(PROJECT_ROOT, "data", "real_news",
                        "raw_news_articles_real.csv")
SYNTH_PARQUET = os.path.join(PROJECT_ROOT, "data", "processed_parquet")
REAL_PARQUET = os.path.join(PROJECT_ROOT, "data", "real_news",
                            "processed_parquet")
LIVE_CSV = os.path.join(PROJECT_ROOT, "data", "real_news",
                        "live_rss_articles.csv")
ATN_SAMPLE = os.path.join(PROJECT_ROOT, "data", "analytical",
                          "atn_sample.parquet")
ATN_SENTIMENT = os.path.join(PROJECT_ROOT, "data", "analytical",
                             "atn_sentiment.parquet")
ATN_TOPICS_PARQUET = os.path.join(PROJECT_ROOT, "data", "analytical",
                                  "atn_topics.parquet")
ATN_TOPICS_SUMMARY = os.path.join(PROJECT_ROOT, "data", "evidence",
                                  "atn_topics_summary.json")
ATN_INTELLIGENCE = os.path.join(PROJECT_ROOT, "data", "analytical",
                                "atn_intelligence.json")
ATN_FEED_PER_TOPIC = 40
_ATN_CACHE = {}
TEMPLATE = os.path.join(PROJECT_ROOT, "dashboard", "command_center.template.html")
OUTPUT = os.path.join(PROJECT_ROOT, "dashboard", "command_center.html")
PAYLOAD_PATTERN = re.compile(
    r'<script id="payload" type="application/json">(.*?)</script>', re.S
)

# Editorial display names for the auto-derived Reuters topic labels. The raw
# label stays visible in the UI so nothing is hidden; the alias only makes the
# cluster map readable. Every alias is a direct paraphrase of its learned terms.
DISPLAY_ALIASES = {
    "Mln / Dlrs / Net": "Earnings & Dollar Flows",
    "Company / Shares / Stock": "Equities & Corporate",
    "Pct / Bank / Rate": "Rates & Banking",
    "Trade / Japan / Market": "Trade & Asia Markets",
    "Mln / Tonnes / Pct": "Commodities & Tonnage",
    "Nil / Prev / Usda": "USDA Crop Reports",
}

# Named-entity gazetteer. Publications and bylines are added from the data at
# runtime; these are the organisations and places that actually occur in the
# committed headlines.
ORG_GAZETTEER = [
    "Federal Reserve", "European Union", "White House", "United Nations",
    "Congress", "Pentagon", "NASA", "WHO", "OPEC", "NATO", "SEC", "FBI",
    "CIA", "OpenAI", "Google", "Apple", "Microsoft", "Amazon", "Meta",
    "Tesla", "Nvidia", "Boeing", "Goldman Sachs", "JPMorgan", "Reuters",
]
LOC_GAZETTEER = [
    "United States", "U.S.", "China", "Japan", "Germany", "France", "Britain",
    "UK", "Russia", "Ukraine", "India", "Brazil", "Canada", "Mexico",
    "Australia", "Europe", "Asia", "Africa", "Washington", "London",
    "Beijing", "Tokyo", "Moscow", "Brussels", "New York", "California",
]

SENT_POS = 0.05
SENT_NEG = -0.05


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def load_json(path):
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def load_atn_frame():
    """Load the 55,872-row All the News 2.1 stratified analytical sample.

    The frame joins the compact analytical Parquet files only (sample, VADER
    sentiment and MiniBatchNMF dominant topics). The raw 5.30 GB / 2.69M-row
    Parquet archive is never read or copied into the Command Center. Returns
    ``None`` when optional Parquet dependencies or the analytical layer are
    absent so the builder can still document a checkout without the sample.
    """
    if "frame" in _ATN_CACHE:
        return _ATN_CACHE["frame"]
    frame = None
    try:
        import pandas as pd

        paths = (ATN_SAMPLE, ATN_SENTIMENT, ATN_TOPICS_PARQUET)
        if all(os.path.exists(path) for path in paths):
            sample = pd.read_parquet(ATN_SAMPLE, columns=[
                "article_id", "title", "article_text", "author", "publisher",
                "publication_date", "article_url", "word_count",
            ])
            sentiment = pd.read_parquet(ATN_SENTIMENT, columns=[
                "article_id", "sentiment_compound",
            ])
            topics = pd.read_parquet(ATN_TOPICS_PARQUET, columns=[
                "article_id", "topic_id", "topic_label", "topic_prob",
            ])
            merged = sample.merge(sentiment, on="article_id", how="inner")
            merged = merged.merge(topics, on="article_id", how="inner")
            dates = pd.to_datetime(merged["publication_date"], errors="coerce")
            merged["date"] = dates.dt.strftime("%Y-%m-%d")
            merged["month"] = merged["date"].str[:7]
            merged = merged.dropna(subset=["date"]).copy()
            frame = merged
    except Exception:
        frame = None
    _ATN_CACHE["frame"] = frame
    return frame


def build_atn_topics(frame):
    """Build the 10 All the News 2.1 NMF topic rows from the sample frame."""
    summary = load_json(ATN_TOPICS_SUMMARY) if os.path.exists(ATN_TOPICS_SUMMARY) else {}
    intelligence = (load_json(ATN_INTELLIGENCE)
                    if os.path.exists(ATN_INTELLIGENCE) else {})
    spec_by_label = {
        row.get("topic"): row
        for row in intelligence.get("topic_specificity", [])
    }
    terms_by_label = {
        row.get("label"): row.get("top_terms", [])
        for row in summary.get("topics", [])
    }
    grouped = frame.groupby("topic_label", dropna=False)
    ordered = [
        row.get("label") for row in summary.get("topics", [])
        if row.get("label") in grouped.groups
    ]
    for label in grouped.groups:
        if label not in ordered:
            ordered.append(label)

    topics = []
    for label in ordered:
        group = grouped.get_group(label)
        label = str(label)
        spec = spec_by_label.get(label, {})
        terms = terms_by_label.get(label) or list(spec.get("top_terms", []))
        topics.append({
            "id": slug(f"atn-{label}"),
            "label": label,
            "raw_label": label,
            "corpus": "atn",
            "volume": int(len(group)),
            "sentiment": round(float(group["sentiment_compound"].mean()), 4),
            "confidence": round(float(group["topic_prob"].mean()), 4),
            "mean_length": round(float(group["word_count"].mean()), 1),
            "terms": [str(term) for term in terms[:12]],
        })
    return topics


def load_lda_posteriors(parquet_dir):
    """Reads ``article_id -> (topic_label, topic_confidence)`` from a lakehouse.

    The Spark job already writes the LDA dominant-topic posterior for every
    document into the Parquet sink. The article-feed builder historically used
    a keyword heuristic for sampled rows because it read only HBase/CSV; this
    loader restores the model's own posterior instead of inventing a score.
    Returns an empty mapping when PyArrow or the lakehouse is unavailable, in
    which case the caller falls back to the documented keyword path.
    """
    try:
        import glob
        import pyarrow.parquet as pq

        files = sorted(glob.glob(os.path.join(parquet_dir, "**", "*.parquet"),
                                 recursive=True))
        if not files:
            return {}
        table = pq.read_table(
            files,
            columns=["article_id", "topic_label", "topic_confidence"],
        )
        ids = table.column("article_id").to_pylist()
        labels = table.column("topic_label").to_pylist()
        confidences = table.column("topic_confidence").to_pylist()
        result = {}
        for article_id, label, confidence in zip(ids, labels, confidences):
            if article_id is None or label is None or confidence is None:
                continue
            result[str(article_id)] = (str(label), float(confidence))
        return result
    except Exception:
        return {}


def posterior_for(posteriors, article_id):
    """Returns ``(topic_label, confidence)`` or ``None`` for one article."""
    record = posteriors.get(str(article_id))
    if not record:
        return None
    label, confidence = record
    if not label or confidence is None:
        return None
    return label, max(0.0, min(1.0, float(confidence)))


def slug(value):
    return re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")


def clean_text(value, limit=None):
    text = re.sub(r"\s+", " ", (value or "")).strip()
    if limit and len(text) > limit:
        text = text[: limit - 1].rstrip() + "\u2026"
    return text


def brief_summary(article, max_chars=200):
    """Returns a short, faithful digest of one article for the ICC feed.

    Prefers an explicit ``summary`` field, then the stored ``snippet`` (the
    leading sentences of the article body). HTML tags and syndication
    boilerplate are stripped, and long text is cut at a sentence boundary
    rather than mid-word. Nothing is invented: if neither field carries text,
    the caller sees an honest placeholder.
    """
    for field in ("summary", "snippet"):
        raw = article.get(field)
        if not raw:
            continue
        text = re.sub(r"<[^>]+>", " ", str(raw))
        text = html.unescape(text)
        # Syndication boilerplate sits mid-snippet on some Reuters rows; drop
        # the phrase itself and keep the real sentences on either side of it.
        text = re.sub(r"Click here for full terms[^.]*\.?", " ", text, flags=re.IGNORECASE)
        text = re.sub(r"\s+", " ", text).strip()
        if not text:
            continue
        if len(text) > max_chars:
            window = text[:max_chars]
            cutoff = max(window.rfind(". "), window.rfind("! "), window.rfind("? "))
            if cutoff >= max_chars * 0.4:
                return window[:cutoff + 1].strip()
            # No usable sentence break: fall back to the last whole word so the
            # digest never ends mid-word.
            trimmed = window.rstrip(" ,;:")
            space = trimmed.rfind(" ")
            if space > 0:
                trimmed = trimmed[:space].rstrip(" ,;:")
            return trimmed + "\u2026"
        # Upstream snippets are pre-truncated with an ellipsis, often mid-word;
        # drop that dangling fragment so the card never ends mid-word.
        if text.endswith("\u2026"):
            stem = text[:-1].rstrip(" ,;:")
            space = stem.rfind(" ")
            if space > 0:
                stem = stem[:space].rstrip(" ,;:")
            text = stem + "\u2026"
        return text
    return "No summary available."


def sentiment_bucket(value):
    if value is None:
        return "neutral"
    if value > SENT_POS:
        return "positive"
    if value < SENT_NEG:
        return "negative"
    return "neutral"


def token_set(text):
    return set(re.findall(r"[a-z0-9]+", (text or "").lower()))


def term_overlap(label_tokens, terms):
    """Loose overlap so 'genomics' matches 'genomic' and 'mln' matches 'mln'."""
    score = 0
    for token in label_tokens:
        stem = token[:5]
        for term in terms:
            if term == token or term.startswith(stem) or token.startswith(term[:5]):
                score += 1
                break
    return score


# ---------------------------------------------------------------------------
# Topic catalogue
# ---------------------------------------------------------------------------
def build_topics():
    topics = []
    for corpus, path in (("synthetic", SYNTH_SUMMARY), ("reuters", REAL_SUMMARY)):
        summary = load_json(path)
        components = []
        for key, value in summary["topics"].items():
            components.append((key, value.get("terms", [])))

        for row in summary["topic_summary"]:
            raw_label = row["topic_label"]
            label_tokens = token_set(raw_label)
            best_terms = []
            best_score = -1
            for _key, terms in components:
                score = term_overlap(label_tokens, terms)
                if score > best_score:
                    best_score = score
                    best_terms = terms
            display = DISPLAY_ALIASES.get(raw_label, raw_label)
            topics.append({
                "id": slug(f"{corpus}-{raw_label}"),
                "label": display,
                "raw_label": raw_label,
                "corpus": corpus,
                "volume": int(row["total_articles"]),
                "sentiment": round(float(row["mean_sentiment"]), 4),
                "confidence": round(float(row["mean_confidence"]), 4),
                "mean_length": round(float(row["mean_length"]), 1),
                "terms": [t for t in best_terms[:12]],
            })
    atn_frame = load_atn_frame()
    if atn_frame is not None and len(atn_frame):
        topics.extend(build_atn_topics(atn_frame))
    return topics


def topic_id_for_label(topics, corpus, raw_label):
    for topic in topics:
        if topic["corpus"] == corpus and topic["raw_label"] == raw_label:
            return topic["id"]
    return None


# ---------------------------------------------------------------------------
# Monthly timeline
# ---------------------------------------------------------------------------
def build_timeline(topics):
    core_months = []
    year, month = 2024, 1
    while (year, month) <= (2025, 12):
        core_months.append(f"{year}-{month:02d}")
        month += 1
        if month == 13:
            year, month = year + 1, 1

    timeline = {ym: {"total": 0, "sentiment": 0.0, "by_topic": {}}
                for ym in core_months}

    for corpus, path in (("synthetic", SYNTH_SUMMARY), ("reuters", REAL_SUMMARY)):
        summary = load_json(path)
        for row in summary["temporal_trends"]:
            ym = f"{int(row['year'])}-{int(row['month']):02d}"
            if ym not in timeline:
                continue
            tid = topic_id_for_label(topics, corpus, row["topic_label"])
            if tid is None:
                continue
            count = int(row["article_count"])
            sentiment = float(row["avg_sentiment"])
            timeline[ym]["by_topic"][tid] = {
                "count": count,
                "sentiment": round(sentiment, 4),
            }
            timeline[ym]["total"] += count
            timeline[ym]["sentiment"] += sentiment * count

    for ym, bucket in timeline.items():
        bucket["sentiment"] = (round(bucket["sentiment"] / bucket["total"], 4)
                               if bucket["total"] else 0.0)

    # All the News 2.1 (2016-01 -> 2020-03 analytical sample): the monthly
    # topic series and sentiment come from the same 55,872 rows as the ATN
    # topic volumes, so the combined timeline reconciles to kpis.total_articles.
    atn_frame = load_atn_frame()
    if atn_frame is not None and len(atn_frame):
        atn_months = sorted({
            str(value) for value in atn_frame["month"].dropna().unique() if value
        })
        atn_timeline = {
            ym: {"total": 0, "sentiment": 0.0, "by_topic": {}}
            for ym in atn_months
        }
        grouped = atn_frame.groupby(["month", "topic_label"], dropna=False)
        for (ym, label), group in grouped:
            ym = str(ym)
            if ym not in atn_timeline:
                continue
            tid = topic_id_for_label(topics, "atn", str(label))
            if tid is None:
                continue
            count = int(len(group))
            sentiment = float(group["sentiment_compound"].mean())
            atn_timeline[ym]["by_topic"][tid] = {
                "count": count,
                "sentiment": round(sentiment, 4),
            }
            atn_timeline[ym]["total"] += count
            atn_timeline[ym]["sentiment"] += sentiment * count
        for ym, bucket in atn_timeline.items():
            bucket["sentiment"] = (
                round(bucket["sentiment"] / bucket["total"], 4)
                if bucket["total"] else 0.0
            )
            timeline[ym] = bucket
        months = sorted(set(core_months) | set(atn_months))
    else:
        months = core_months
    return months, timeline


# ---------------------------------------------------------------------------
# Articles
# ---------------------------------------------------------------------------
def best_topic_for_text(text, topics):
    lowered = (text or "").lower()
    best, best_score = None, 0
    for topic in topics:
        terms = [t.lower() for t in topic["terms"][:12]]
        score = sum(lowered.count(term) for term in terms)
        if score > best_score:
            best, best_score = topic["id"], score
    return best


def load_synth_articles(topics, per_missing_month=50):
    raw_rows = []
    with open(SYNTH_CSV, "r", encoding="utf-8", newline="") as handle:
        raw_rows = list(csv.DictReader(handle))
    raw_by_id = {row["article_id"]: row for row in raw_rows}

    posteriors = load_lda_posteriors(SYNTH_PARQUET)
    hbase = load_json(HBASE_ARTICLES)
    articles = []
    seen = set()
    month_counts = Counter()
    for key, record in hbase.items():
        article_id = key.split("_", 1)[1] if "_" in key else key
        meta = record.get("cf_meta", {})
        nlp = record.get("cf_nlp", {})
        source_row = raw_by_id.get(article_id, {})
        label = nlp.get("topic_label", "")
        confidence = nlp.get("topic_confidence")
        # Prefer the Parquet lakehouse posterior: it is the exact Stage-5
        # output for this document and covers rows HBase did not sample.
        posterior = posterior_for(posteriors, article_id)
        if posterior:
            label, confidence = posterior
        tid = topic_id_for_label(topics, "synthetic", label)
        if tid is None:
            continue
        date = meta.get("date", source_row.get("date", ""))
        articles.append({
            "id": article_id,
            "title": clean_text(meta.get("title"), 180),
            "source": meta.get("publication", source_row.get("publication", "")),
            "author": meta.get("author", source_row.get("author", "")),
            "date": date,
            "topic": tid,
            "confidence": round(float(confidence), 4) if confidence is not None else None,
            "sentiment": round(float(nlp.get("sentiment_polarity", 0.0)), 4),
            "corpus": "synthetic",
            "label_method": "lda" if confidence is not None else "keyword",
            "snippet": clean_text(source_row.get("content"), 230),
            "url": record.get("cf_raw", {}).get("url", source_row.get("url", "")),
        })
        seen.add(article_id)
        month_counts[date[:7]] += 1

    # HBase stores a 2,000-row sample, which leaves 2024-07..09 and all of 2025
    # empty. Top each thin month up from the raw CSV so timeline brushing never
    # lands on an empty feed. Supplemental rows use a learned-term topic match
    # and VADER sentiment, and are labelled as such in the drawer.
    synth_topics = [t for t in topics if t["corpus"] == "synthetic"]
    by_month = defaultdict(list)
    for row in raw_rows:
        if row["article_id"] in seen:
            continue
        by_month[row["date"][:7]].append(row)

    vader = build_vader()
    for month, rows in sorted(by_month.items()):
        need = per_missing_month - month_counts.get(month, 0)
        if need <= 0:
            continue
        step = max(1, len(rows) // need)
        for row in rows[::step][:need]:
            text = f"{row.get('title', '')} {row.get('content', '')}"
            posterior = posterior_for(posteriors, row["article_id"])
            if posterior:
                label, confidence = posterior
                tid = topic_id_for_label(topics, "synthetic", label)
                method = "lda"
                if tid is None:
                    tid = best_topic_for_text(text, synth_topics)
                    confidence = None
                    method = "keyword"
            else:
                tid = best_topic_for_text(text, synth_topics)
                confidence = None
                method = "keyword"
            if tid is None:
                continue
            sentiment = (vader.polarity_scores(text[:2000])["compound"]
                         if vader else 0.0)
            articles.append({
                "id": row["article_id"],
                "title": clean_text(row.get("title"), 180),
                "source": row.get("publication", ""),
                "author": row.get("author", ""),
                "date": row.get("date", ""),
                "topic": tid,
                "confidence": round(float(confidence), 4) if confidence is not None else None,
                "sentiment": round(float(sentiment), 4),
                "corpus": "synthetic",
                "label_method": method,
                "snippet": clean_text(row.get("content"), 230),
                "url": row.get("url", ""),
            })
    return articles


def build_vader():
    try:
        import nltk
        from nltk.sentiment.vader import SentimentIntensityAnalyzer
        try:
            return SentimentIntensityAnalyzer()
        except LookupError:
            nltk.download("vader_lexicon", quiet=True)
            return SentimentIntensityAnalyzer()
    except Exception:  # pragma: no cover - optional dependency path
        return None


def load_real_articles(topics, per_topic=50, extra=60):
    rows = []
    with open(REAL_CSV, "r", encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))

    real_topics = [t for t in topics if t["corpus"] == "reuters"]
    posteriors = load_lda_posteriors(REAL_PARQUET)

    # Resolve every row's stored LDA posterior once. The Parquet lakehouse is
    # the authoritative Stage-5 output and covers all 10,712 Reuters articles,
    # so the feed no longer needs a display-only keyword label.
    posterior_topic = {}
    for index, row in enumerate(rows):
        posterior = posterior_for(posteriors, row["article_id"])
        if not posterior:
            continue
        label, confidence = posterior
        tid = topic_id_for_label(topics, "reuters", label)
        if tid is not None:
            posterior_topic[index] = (tid, confidence)

    chosen = {}
    if posterior_topic:
        by_topic = defaultdict(list)
        for index, (tid, _confidence) in posterior_topic.items():
            by_topic[tid].append(index)
        for topic in real_topics:
            for index in by_topic.get(topic["id"], [])[-per_topic:]:
                chosen[index] = topic["id"]
        # Add recent breadth from other posterior-labelled rows.
        target = len(real_topics) * per_topic + extra
        for index in range(len(rows) - 1, -1, -1):
            if len(chosen) >= target:
                break
            if index in chosen or index not in posterior_topic:
                continue
            chosen[index] = posterior_topic[index][0]
    else:
        # Legacy fallback for a checkout without the Parquet lakehouse.
        lowered = []
        for row in rows:
            text = (row.get("title", "") + " " + row.get("content", "")).lower()
            lowered.append(text)
        for topic in real_topics:
            terms = [t.lower() for t in topic["terms"][:12]]
            scored = []
            for index, text in enumerate(lowered):
                score = sum(text.count(term) for term in terms)
                if score:
                    scored.append((score, index))
            scored.sort(reverse=True)
            for _score, index in scored[:per_topic]:
                chosen[index] = topic["id"]
        for index in range(len(rows) - 1, max(len(rows) - extra, -1), -1):
            if index in chosen:
                continue
            best_topic, best_score = None, 0
            for topic in real_topics:
                terms = [t.lower() for t in topic["terms"][:12]]
                score = sum(lowered[index].count(term) for term in terms)
                if score > best_score:
                    best_topic, best_score = topic["id"], score
            if best_topic:
                chosen[index] = best_topic

    vader = build_vader()
    articles = []
    for index, fallback_tid in sorted(chosen.items()):
        row = rows[index]
        content = row.get("content", "")
        posterior = posterior_topic.get(index)
        if posterior:
            tid, confidence = posterior
            method = "lda"
        else:
            tid, confidence, method = fallback_tid, None, "keyword"
        sentiment = (vader.polarity_scores(content[:2000])["compound"]
                     if vader else 0.0)
        articles.append({
            "id": row["article_id"],
            "title": clean_text(row.get("title"), 180),
            "source": row.get("publication", "Reuters"),
            "author": row.get("author", ""),
            "date": row.get("date", ""),
            "topic": tid,
            "confidence": round(float(confidence), 4) if confidence is not None else None,
            "sentiment": round(float(sentiment), 4),
            "corpus": "reuters",
            "label_method": method,
            "snippet": clean_text(content, 230),
            "url": row.get("url", ""),
        })
    return articles


def load_atn_articles(topics, per_topic=ATN_FEED_PER_TOPIC):
    """Embed a bounded, deterministic All the News 2.1 feed sample.

    Up to 40 rows per NMF topic (400 total) are spread evenly across the full
    date span, so the browser feed, search and source filters exercise genuine
    ATN headlines without embedding the 55,872-row sample. Topic volume and
    monthly series remain exact sample aggregates.
    """
    frame = load_atn_frame()
    if frame is None or frame.empty:
        return []
    atn_topics = [topic for topic in topics if topic["corpus"] == "atn"]
    articles = []
    for topic in atn_topics:
        group = frame[frame["topic_label"].astype(str) == topic["raw_label"]].copy()
        group = group[
            group["title"].fillna("").astype(str).str.strip().astype(bool)
            & group["article_text"].fillna("").astype(str).str.strip().astype(bool)
        ]
        if group.empty:
            continue
        group = group.sort_values(["date", "article_id"])
        if len(group) > per_topic:
            last = len(group) - 1
            indices = sorted({
                round(i * last / (per_topic - 1))
                for i in range(per_topic)
            })
            group = group.iloc[indices]
        for row in group.itertuples(index=False):
            confidence = (float(row.topic_prob)
                          if row.topic_prob is not None else None)
            if confidence is not None and math.isnan(confidence):
                confidence = None
            sentiment = (float(row.sentiment_compound)
                         if row.sentiment_compound is not None else 0.0)
            if math.isnan(sentiment):
                sentiment = 0.0
            author = str(row.author or "")
            if author.strip().lower() in {"", "unknown author", "nan"}:
                author = ""
            articles.append({
                "id": str(row.article_id),
                "title": clean_text(row.title, 180),
                "source": str(row.publisher or ""),
                "author": author,
                "date": str(row.date),
                "topic": topic["id"],
                "confidence": round(confidence, 4) if confidence is not None else None,
                "sentiment": round(sentiment, 4),
                "corpus": "atn",
                "label_method": "nmf-dominant",
                "snippet": clean_text(row.article_text, 230),
                "url": str(row.article_url or ""),
            })
    return articles


# ---------------------------------------------------------------------------
# Entities
# ---------------------------------------------------------------------------
def word_pattern(name):
    """Case-insensitive whole-token match; avoids 'CIA' inside 'special'."""
    return re.compile(r"(?<![A-Za-z0-9])" + re.escape(name) + r"(?![A-Za-z0-9])",
                      re.IGNORECASE)


ROLE_WORDS = {"staff", "correspondent", "editor", "reporter", "news", "daily",
              "times", "press", "wire", "desk", "bureau"}


def extract_entities(articles, topics):
    topic_labels = {t["id"]: t["label"] for t in topics}

    publications = Counter(a["source"] for a in articles if a["source"])
    authors = Counter(a["author"] for a in articles if a["author"])

    org_names = list(ORG_GAZETTEER)
    for name, _count in publications.most_common(12):
        if name and name not in org_names:
            org_names.append(name)

    loc_names = list(LOC_GAZETTEER)
    person_names = []
    for name, count in authors.most_common(30):
        lowered = name.lower()
        if count < 2 or len(name) < 4:
            continue
        if any(role in lowered for role in ROLE_WORDS):
            continue
        person_names.append(name)

    entities = []

    def add(name, kind, matcher):
        matched = [a for a in articles if matcher(a)]
        if not matched:
            return
        buckets = Counter(sentiment_bucket(a["sentiment"]) for a in matched)
        entities.append({
            "name": name,
            "type": kind,
            "count": len(matched),
            "positive": buckets["positive"],
            "neutral": buckets["neutral"],
            "negative": buckets["negative"],
            "topics": Counter(a["topic"] for a in matched).most_common(3),
        })

    for name in org_names:
        pattern = word_pattern(name)
        add(name, "ORG", lambda a, p=pattern: bool(
            p.search(a["title"]) or p.search(a["source"])))
    for name in person_names:
        add(name, "PERSON", lambda a, n=name: a["author"] == n)
    for name in loc_names:
        pattern = word_pattern(name)
        add(name, "LOC", lambda a, p=pattern: bool(p.search(a["title"])))

    dedup = {}
    for entity in entities:
        key = (entity["name"].lower(), entity["type"])
        if key not in dedup or entity["count"] > dedup[key]["count"]:
            dedup[key] = entity

    # Keep the panel mixed instead of letting eight publishers crowd out every
    # person and place: 8 ORG + 4 PERSON + 4 LOC, then sort for display.
    by_type = defaultdict(list)
    for entity in dedup.values():
        by_type[entity["type"]].append(entity)
    selected = []
    for kind, quota in (("ORG", 8), ("PERSON", 4), ("LOC", 4)):
        selected.extend(sorted(by_type[kind], key=lambda e: -e["count"])[:quota])
    entities = sorted(selected, key=lambda e: -e["count"])

    for entity in entities:
        entity["topics"] = [{"id": tid, "label": topic_labels.get(tid, tid)}
                            for tid, _ in entity["topics"]]

    # Attach up to four known entity names to every article for inline NER tags.
    by_name = {e["name"]: e for e in entities}
    for article in articles:
        text = f"{article['title']} {article['snippet']}"
        tags = []
        if article["source"] in by_name:
            tags.append(article["source"])
        for name, entity in by_name.items():
            if entity["type"] == "PERSON":
                if article["author"] == name:
                    tags.append(name)
            elif word_pattern(name).search(text):
                tags.append(name)
        article["entities"] = list(dict.fromkeys(tags))[:4]
    return entities


# ---------------------------------------------------------------------------
# Hybrid release metadata
# ---------------------------------------------------------------------------
def load_live_summary():
    """Reads the committed genuine-RSS snapshot for the additive live context."""
    summary = {
        "articles": 0,
        "publications": [],
        "collected_at_min": None,
        "collected_at_max": None,
    }
    if not os.path.exists(LIVE_CSV):
        return summary
    with open(LIVE_CSV, "r", encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    if not rows:
        return summary
    stamps = sorted(row.get("collected_at", "") for row in rows
                    if row.get("collected_at"))
    summary["articles"] = len(rows)
    summary["publications"] = sorted({
        row.get("publication", "") for row in rows if row.get("publication")
    })
    summary["collected_at_min"] = stamps[0] if stamps else None
    summary["collected_at_max"] = stamps[-1] if stamps else None
    return summary


# ---------------------------------------------------------------------------
# KPIs
# ---------------------------------------------------------------------------
def build_kpis(topics, months, timeline, entities, articles):
    total_articles = sum(t["volume"] for t in topics)
    weighted = sum(t["sentiment"] * t["volume"] for t in topics) / total_articles
    recent = months[-6:]
    prior = months[-12:-6]
    recent_total = sum(timeline[m]["total"] for m in recent)
    prior_total = sum(timeline[m]["total"] for m in prior)
    delta = ((recent_total - prior_total) / prior_total * 100
             if prior_total else 0.0)

    growth = {}
    for topic in topics:
        last = sum(timeline[m]["by_topic"].get(topic["id"], {}).get("count", 0)
                   for m in recent)
        before = sum(timeline[m]["by_topic"].get(topic["id"], {}).get("count", 0)
                     for m in prior)
        growth[topic["id"]] = ((last - before) / before * 100) if before else 0.0
    trending = max(topics, key=lambda t: growth[t["id"]])
    trending["growth"] = round(growth[trending["id"]], 1)

    top_entity = max(entities, key=lambda e: e["count"])
    top_topic = max(topics, key=lambda t: t["volume"])

    sparkline = [timeline[m]["total"] for m in months[-12:]]
    sentiment_spark = [round(timeline[m]["sentiment"], 3) for m in months[-12:]]
    topic_spark = [sum(1 for t in topics
                       if timeline[m]["by_topic"].get(t["id"], {}).get("count", 0))
                   for m in months[-12:]]
    entity_spark = []
    for m in months[-12:]:
        entity_spark.append(sum(
            1 for a in articles
            if a["date"][:7] == m
            and (top_entity["name"] in a.get("entities", [])
                 or a["source"] == top_entity["name"]
                 or a["author"] == top_entity["name"])))

    return {
        "total_articles": total_articles,
        "topic_count": len(topics),
        "net_sentiment": round(weighted, 3),
        "recent_total": recent_total,
        "delta_pct": round(delta, 1),
        "sparkline": sparkline,
        "sentiment_sparkline": sentiment_spark,
        "topic_sparkline": topic_spark,
        "entity_sparkline": entity_spark,
        "trending_topic": {
            "id": trending["id"],
            "label": trending["label"],
            "growth": trending["growth"],
        },
        "top_entity": {
            "name": top_entity["name"],
            "type": top_entity["type"],
            "count": top_entity["count"],
        },
        "top_topic": {"label": top_topic["label"], "volume": top_topic["volume"]},
        "embedded_articles": len(articles),
        "date_min": min(a["date"] for a in articles if a["date"]),
        "date_max": max(a["date"] for a in articles if a["date"]),
    }


# ---------------------------------------------------------------------------
# Assembly
# ---------------------------------------------------------------------------
def build_payload():
    topics = build_topics()
    months, timeline = build_timeline(topics)
    atn_articles = load_atn_articles(topics)
    articles = (load_synth_articles(topics)
                + load_real_articles(topics)
                + atn_articles)
    articles.sort(key=lambda a: a["date"], reverse=True)
    entities = extract_entities(articles, topics)
    kpis = build_kpis(topics, months, timeline, entities, articles)

    sources = sorted({a["source"] for a in articles if a["source"]})
    for topic in topics:
        topic["share"] = round(topic["volume"] / kpis["total_articles"] * 100, 1)
        topic["bucket"] = sentiment_bucket(topic["sentiment"])

    lda_count = sum(
        1 for article in articles
        if article.get("label_method") == "lda" and article.get("confidence") is not None
    )
    nmf_count = sum(
        1 for article in articles
        if article.get("label_method") == "nmf-dominant"
        and article.get("confidence") is not None
    )
    model_labelled = lda_count + nmf_count
    posterior_stats = {
        "embedded_articles": len(articles),
        "lda_posterior": lda_count,
        "nmf_dominant": nmf_count,
        "keyword_fallback": len(articles) - model_labelled,
        "coverage_pct": round(model_labelled / len(articles) * 100, 1) if articles else 0.0,
    }

    live = load_live_summary()
    atn_frame = load_atn_frame()
    atn_sample_rows = int(len(atn_frame)) if atn_frame is not None else 0
    hybrid = {
        "historical_feed": len(articles),
        "live_articles": live["articles"],
        "combined_feed": len(articles) + live["articles"],
        "committed_records": kpis["total_articles"] + live["articles"],
        "live_source": "data/real_news/live_rss_articles.csv",
        "live_publications": live["publications"],
        "live_collected_at_min": live["collected_at_min"],
        "live_collected_at_max": live["collected_at_max"],
        "atn_feed_rows": len(atn_articles),
        "atn_sample_rows": atn_sample_rows,
        "atn_corpus_rows": 2550235,
        "atn_raw_rows": 2688878,
    }

    payload = {
        "generated_at": dt.datetime.now().strftime("%Y-%m-%d %H:%M"),
        "kpis": kpis,
        "hybrid": hybrid,
        "topics": topics,
        "months": months,
        "timeline": timeline,
        "entities": entities,
        "articles": articles,
        "sources": sources,
        "provenance": {
            "corpora": [
                {
                    "name": "Synthetic benchmark",
                    "records": 6000,
                    "file": "data/pipeline_analytics_summary.json",
                },
                {
                    "name": "Reuters-21578 wire",
                    "records": 10712,
                    "file": "data/real_news/pipeline_analytics_summary.json",
                },
                {
                    "name": "All the News 2.1 (analytical sample)",
                    "records": atn_sample_rows,
                    "file": "data/analytical/atn_sample.parquet",
                },
                {
                    "name": "Live RSS snapshot",
                    "records": live["articles"],
                    "file": "data/real_news/live_rss_articles.csv",
                },
            ],
            "article_source": "data/hadoop_ecosystem/hbase/news_articles.json "
                              "+ sampled rows from the two raw CSV corpora, "
                              "joined to the Parquet lakehouses for LDA posteriors "
                              "+ a deterministic 400-row sample of the All the News "
                              "2.1 analytical Parquet (NMF dominant-topic weight)",
            "article_posteriors": posterior_stats,
            "notes": [
                "Topic volume, sentiment, confidence and monthly series are "
                "measured PySpark / NMF outputs; no values are hand-typed.",
                "Synthetic and Reuters article topic assignments use the Stage-5 "
                "LDA dominant-topic posterior stored in the Parquet lakehouse; "
                "the keyword path is only a fallback when the lakehouse is unavailable.",
                "All the News 2.1 rows use the MiniBatchNMF dominant-topic weight "
                "from the 55,872-row stratified analytical sample; the full "
                "2,550,235-row deduplicated corpus (2,688,878 raw rows) is preserved "
                "in the raw Parquet layer and is not copied into this HTML.",
                "Named entities come from a transparent gazetteer over titles, "
                "publications, bylines and places; no spaCy model is bundled.",
                "Reuters article sentiment is VADER compound; synthetic rows use "
                "the pipeline's stored sentiment polarity; ATN rows use VADER "
                "scores computed on the analytical sample.",
            ],
        },
    }
    return payload


def render(payload):
    with open(TEMPLATE, "r", encoding="utf-8") as handle:
        template = handle.read()
    data = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    data = data.replace("</", "<\\/")  # keep the JSON island safe
    html = template.replace("__PAYLOAD__", data)
    with open(OUTPUT, "w", encoding="utf-8") as handle:
        handle.write(html)
    return OUTPUT


def load_embedded_payload(path=OUTPUT):
    """Reads the JSON island from the built HTML without re-running the builder."""
    with open(path, "r", encoding="utf-8") as handle:
        match = PAYLOAD_PATTERN.search(handle.read())
    if not match:
        raise ValueError(f"payload JSON island not found in {path}")
    return json.loads(match.group(1).replace("<\\/", "</"))


def main():
    payload = build_payload()
    output = render(payload)
    size = os.path.getsize(output) / 1e6
    print(f"[OK] Wrote {os.path.relpath(output, PROJECT_ROOT)} "
          f"({size:.2f} MB, {len(payload['articles'])} articles, "
          f"{len(payload['topics'])} topics, {len(payload['entities'])} entities)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
