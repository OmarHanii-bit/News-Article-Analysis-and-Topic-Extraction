# Hybrid Historical + Live Architecture

This document describes the production hybrid layer added to the original
snapshot project. The historical batch results remain authoritative; the live
path is additive and never rewrites them.

## 1. Two independent paths, one analytical layer

```
HISTORICAL (unchanged)
  6,000 synthetic  ->  PySpark batch  ->  data/processed_parquet
  10,712 Reuters   ->  same pipeline  ->  data/real_news/processed_parquet
       ->  Historical dashboard mode (full selected lakehouse, LDA posteriors)
  Command Center separately embeds a 3,510-row model-labelled sample
  (2,750 synthetic + 360 Reuters + 400 All the News 2.1 sample), not the Historical mode.

LIVE (additive)
  BBC / NYT / NPR / CBS RSS  ->  Python collector  ->  JSONL drop folder
       ->  Spark Structured Streaming (availableNow)
       ->  clean + 7-day watermark + dropDuplicates(article_id)
       ->  reused VADER + LDA term-overlap, with publisher feed-category fallback
       ->  data/live/processed_parquet + live_status.json + alerts.jsonl
       ->  Live / Combined dashboard modes
```

No Kafka, MongoDB or HDFS is required for the live path. The streaming source
is a local file drop, which is the simplest genuine Spark Structured Streaming
input and works on Windows, macOS and Linux.

## 2. Components

| Layer | File | Responsibility |
|---|---|---|
| Collection | `src/ingest_live_rss.py` | Fetch RSS, parse RFC-822 dates, append only new rows, retry/backoff, per-feed status, provenance, JSONL emission |
| Streaming | `src/streaming_news_pipeline.py` | Spark file source, schema enforcement, cleaning, watermark dedup, VADER, topic inference, checkpoint, idempotent Parquet merge, alerts |
| Historical batch | `src/spark_pipeline.py` | Unchanged 7-stage PySpark batch pipeline and fitted LDA/VADER artifacts |
| Dashboard | `src/dashboard.py` | Six mode-aware sections + 12 retained batch deep-dives |
| Offline dashboard | `src/build_command_center.py` | Consolidated dark Command Center for GitHub Pages |
| Orchestration | `run_all.py` | Offline-by-default reproduction; `--live` opts into a real collection |

## 3. Data contracts

### Historical corpus (never modified)

`data/raw_news_articles.csv` and `data/real_news/raw_news_articles_real.csv`
keep their original 12 columns and SHA-256 hashes. Live ingestion writes only
to `data/real_news/live_rss_articles.csv`.

### Live corpus (16 columns)

The 12 historical columns plus:

| Column | Meaning |
|---|---|
| `collected_at` | UTC timestamp of the successful collection |
| `source_feed` | RSS endpoint used for this row |
| `source_type` | Always `rss` for genuine live rows |
| `date_source` | `rss_pubdate` when a real RFC-822 date was parsed |

Live article IDs use the `RSS_<hash>` prefix, so they can never collide with
historical `ART_...` IDs. The collector deduplicates on both the deterministic
ID and the normalised URL (tracking parameters, `www`, fragments removed).

### Live sink

`data/live/processed_parquet/` adds the model outputs:

`sentiment_compound`, `sentiment_polarity`, `topic_id`, `topic_label`,
`topic_confidence`, `topic_method`, `processed_at`, `stream_batch_id`.

`topic_method` is deliberate. A row is labelled `term-overlap` only when at
least two distinctive fitted LDA terms match at a weighted score of 0.07 or
more. Otherwise the genuine publisher section (`World`, `Business`,
`Technology`) is retained as `feed-category` with confidence 0.0. The
synthetic placeholder `Unused topic (no dominant assignments)` is excluded from
inference, so the sink contains no `Unassigned` or placeholder labels. This is
an explicit inference contract, not a fabricated LDA posterior. Historical rows
keep their true posterior in the batch lakehouse.

## 4. Reliability and restart behaviour

1. **Append-only CSV.** Existing rows are read into the dedup index; new rows
   are appended. A failed feed leaves the committed CSV byte-identical.
2. **Retries and rate limits.** Each feed gets bounded retries with exponential
   backoff. HTTP 429 is reported as `rate_limited`; other failures as `error`.
3. **Malformed records.** Missing link, empty title or a body below the minimum
   word count is counted as `malformed` and skipped without aborting the run.
4. **Streaming checkpoint.** Spark stores offsets in
   `data/live/checkpoint/`; a restart resumes from the last committed batch.
5. **Watermark + dropDuplicates.** A 7-day event-time watermark and
   `dropDuplicates("article_id")` suppress replayed events.
6. **Idempotent sink merge.** `foreachBatch` merges the batch into the existing
   snapshot by `article_id` before the atomic Parquet directory swap. Replaying
   the same file cannot double-count.
7. **Audit evidence.** `data/live/live_status.json` records total rows, the last
   batch, recent batch history, checkpoint and topic-model source.
   `data/live/alerts.jsonl` records negative-sentiment triggers.

The verified snapshot contains **521** genuine RSS rows, **0** duplicate IDs,
and **172** alerts. A second run with the same checkpoint stayed at 521 rows.

## 5. Model reuse

- **VADER** is the same NLTK analyzer used by the batch pipeline.
- **LDA** is loaded from `data/pipeline_analytics_summary.json`; the fitted
  topic terms are reused. No model is retrained per article.
- **Supervised benchmark** (`0.9257` accuracy, `0.8411` macro-F1) remains a
  historical hold-out result. No live ground truth exists, so no live accuracy
  is claimed.

## 6. Dashboard modes

| Mode | Rows | Purpose |
|---|---|---|
| Historical | 6,000 synthetic **or** 10,712 Reuters | Full selected batch lakehouse, authoritative LDA posteriors, all original KPIs and all 21 configured views |
| Live | 521 | Only the streaming sink; collection status, alerts, provenance, `term-overlap`/`feed-category` labels |
| Combined | 6,521 synthetic **or** 11,233 Reuters | Unified view with disjoint `ART_`/`RSS_` IDs and explicit source labels |

The 3,510-row Command Center feed and its 4,031-row "sample + live" count are
separate from these Streamlit modes. Every article carries a `source` / corpus
label: Synthetic benchmark, Reuters wire, All the News 2.1 sample, or Live RSS. The sidebar exposes Data Mode, Active Corpus, search,
publisher, topic, sentiment and date filters. Live Monitoring adds a manual
refresh button and an auto-refresh interval (15/30/60/120 s) using
`st.fragment(run_every=...)`.

All twelve legacy views remain in the same navigation radio as "batch
deep-dive" entries. The Command Center and the two old Plotly URLs remain
available; the old URLs are lightweight redirects to the consolidated page.

## 7. Collection interval and latency

RSS polling is periodic, not instantaneous. The documented operating point is:

- 3 publishers, 9 feed endpoints;
- poll every 5-10 minutes in a demo, or once per run;
- Spark `availableNow` micro-batch, typically seconds after the JSONL lands;
- dashboard auto-refresh is a display concern, not ingestion.

This is described as near-real-time periodic collection, never as a continuous
event stream.

## 8. Portability

- Python code uses `pathlib` / `os.path`; no hard-coded drive letters.
- The Windows `winutils.exe` / `hadoop.dll` shim is gated by `os.name == "nt"`.
  macOS and Linux use their normal Spark/Hadoop native libraries.
- `run_all.py` invokes `sys.executable`; no PowerShell or `cmd.exe` is required.
- Streamlit and the offline pages declare responsive viewports. The workspace
  has 900 px and 640 px breakpoints so iOS Safari and Android Chrome stack
  columns, shrink the hero and keep KPI cards readable.
- The offline Command Center uses only static HTML/CSS/JS and works on mobile
  browsers without a server.

## 9. Verification matrix

| # | Requirement | Evidence |
|---|---|---|
| 1 | Historical batch still works | `tests/test_spark_schema.py`, committed Parquet, `run_all.py` steps 2-4 |
| 2 | Genuine live sources | `tests/test_live_collector.py::test_committed_live_csv_is_genuine_and_unique` |
| 3 | Validation and cleaning | `tests/test_live_streaming.py::test_cleaning_inference_checkpoint_restart_and_idempotence` |
| 4 | Duplicate detection | collector ID/URL tests; `dropDuplicates`; 0 duplicate sink IDs |
| 5 | Structured Streaming | real local Spark `availableNow` query in `test_live_streaming.py` |
| 6 | NLP on new articles | VADER + topic columns asserted on the live sink |
| 7 | Persistence | `data/live/processed_parquet/`, `live_status.json`, `alerts.jsonl` |
| 8 | Dashboard updates | `tests/test_hybrid_dashboard.py`, auto-refresh toggle |
| 9 | Combined merge | 6,000 + 521 = 6,521 (synthetic) or 10,712 + 521 = 11,233 (Reuters), with disjoint IDs |
| 10 | History unchanged | SHA-256 guards in `test_live_collector.py` |
| 11 | Restart without duplicates | checkpoint replay test stays at 3 rows after replay |
| 12 | Outage/malformed handling | mocked feed outage and malformed-record tests |

Run the complete gate with:

```bash
python tests/run_tests.py
```

Expected: **250/250 tests**, 0 failures, 0 errors, 0 skipped.

## 10. Attribution and limitations

- BBC, The New York Times and NPR public RSS feeds; 30 CBS rows are retained
  from the original seed snapshot. Headlines and short RSS summaries only, with
  the canonical source URL and publisher copyright.
- The live corpus is unbalanced across publishers; live sentiment is
  descriptive, not a representative population estimate.
- Live topic assignment is term-overlap against the fitted LDA topics only
  when at least two distinctive terms match at score ≥ 0.07; otherwise the
  publisher feed section is kept as `feed-category`. Neither is a new
  posterior, and both are labelled as such in the dashboard and report.
- No live labelled ground truth exists; supervised metrics remain historical.
