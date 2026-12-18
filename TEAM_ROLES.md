# Team Roles & Final Ownership Map

**Project:** News Article Analysis & Topic Extraction — hybrid historical + live platform  
**Team:** The Distributed Insights Collective · **Term:** Fall 2026  
**Status:** Read-only coordination document. It records what each member owns, what changed in the hybrid release, and what each member must verify before the defense. Student IDs are intentionally omitted here; they live in `README.md`, `PROJECT_REPORT.md/.docx`, `SUBMISSION_MANIFEST.md` and the PowerPoint.

---

## 1. Ownership at a glance

| # | Member | Role | Hybrid deliverable | Primary files | Final verification |
|---|---|---|---|---|---|
| 1 | Omar Hani | Project Lead & Solutions Architect | Scope, history/live boundary, complete All the News five-layer contract, docs, deck, public delivery | `README.md`, `PROJECT_REPORT.md`, `SUBMISSION_MANIFEST.md`, `EXECUTION_GUIDE.md`, `src/atn_integration.py`, `docs/ALL_THE_NEWS_INTEGRATION.md`, `presentation/` | SHA-256 guards, 4 public URLs, CI/Pages, doc consistency |
| 2 | Mohammed Hossam | Hadoop Ecosystem & MapReduce | Batch HDFS/MapReduce stays authoritative; live file source is explicitly not HDFS | `src/hadoop/`, `src/mapreduce/`, `data/hadoop_ecosystem/` | 9-module stack, 77 `hdfs dfs` commands, no false live-HDFS claim |
| 3 | Yasmine Mohamed | PySpark Distributed Computing | Genuine Spark Structured Streaming plus full-corpus Spark profile/aggregates over the integrated Parquet store | `src/streaming_news_pipeline.py`, `src/spark_pipeline.py`, `src/profile_all_the_news_hf.py` | Restart 521 → 521, 0 duplicate IDs, historical pipeline unchanged; ATN profile/aggregate counts agree with the manifest |
| 4 | Shehab Osama | NLP, Sentiment & Machine Learning | Reused live scoring plus ATN sentiment, NMF topics, section classifier, exact linear SHAP and temporal holdout | `src/supervised_classifier.py`, `src/lda_topic_selection.py`, `src/atn_analytics.py`, `data/real_news/live_rss_sentiment.json` | Method labels, 245/196/80 counts, baseline metrics unchanged; ATN evidence regenerated from the full corpus |
| 5 | Mohamed Ibrahim | NoSQL & MongoDB | MongoDB remains the historical serving layer; live rows are Parquet-only by design | `src/mongo_loader.py`, `data/mongodb_offline_collections/` | No claim that live data is in MongoDB; historical collections intact |
| 6 | Mohamed Magdi | Visualization & Dashboards | 10-section Historical/Live/Combined workspace (21 configured views across 10 sections), ATN profile/evidence tabs, consolidated Command Center | `src/dashboard.py`, `src/build_command_center.py`, `dashboard/` | 30/30 section × mode, 21/21 views, 12/12 filters, mobile |
| 7 | Mazen Salem | QA, Benchmarking & Defense | 250-test suite (24 modules), Cloudflare Tunnel launcher, 12-scenario matrix, restart/idempotence evidence, CI/Pages, deck/report export | `tests/`, `scripts/start_cloudflare_tunnel.py`, `run_all.py`, `.github/workflows/ci.yml`, `presentation/` | 250/250 pass, <50 MB, CI green, Pages + HTTPS live |

---

## 2. Member-by-member brief

### Member 1 — Omar Hani · Project Lead & Solutions Architect

**Owns the contract between the two worlds.** The historical 3,510-row model-labelled dataset (2,750 synthetic + 360 Reuters + 400 All the News 2.1 sample) is authoritative and must never be rewritten by the live path. The live layer is additive: `RSS_...` IDs, a separate Parquet sink, and a separate provenance chain. The dashboard exposes Historical, Live and Combined modes precisely so the boundary is visible.

**Must do / revise**
- Own the complete All the News contract: raw files never modified, 500,000 cap not applied, five layers, per-row provenance and regenerated manifest.
- Keep the 10-section navigation (21 configured views across 10 sections) and the mode-aware labels consistent across README, report, deck and manifest.
- Confirm the four public URLs: landing, `command_center.html`, and the two legacy redirects.
- Re-check the two historical SHA-256 guards and the live CSV hash after any data touch.
- Ensure no student IDs appear in Streamlit or static dashboards.
- Present slides 1, 2, 3, 11 and 18; open with the data journey and close with the rubric/Q&A handoff.

**Do not change without team sign-off:** historical Parquet/CSV content, `ART_...` ID semantics, root-level public URLs, the 7-member roster.

### Member 2 — Mohammed Hossam · Hadoop Ecosystem & MapReduce

**Owns the batch foundation.** The Hadoop stack demonstrates HDFS blocks/replication, YARN capacity planning, MapReduce shuffle/sort, and the wider ecosystem (Hive, HBase, Pig, Sqoop, Flume, Oozie, ZooKeeper). The live path intentionally uses a local file-drop source, **not HDFS**, so the demo must not imply that RSS rows are written to HDFS.

**Must do / revise**
- Verify `python src/hadoop/run_hadoop_ecosystem.py` still reports 9/9 modules, 0 failures, and 77 production-equivalent `hdfs dfs` commands.
- Verify `python src/mapreduce/run_mapreduce_local.py` still emits token/bigram counts.
- In slides 4-6 and Q&A, describe the live file source as a deliberate local Structured Streaming input; HDFS remains the batch storage layer.
- Keep the Hadoop claims simulation-scoped; do not claim a physical multi-node cluster.

**Evidence:** `data/hadoop_ecosystem/hadoop_ecosystem_summary.json`, `data/hadoop_ecosystem/hadoop_cli_commands.md`, `data/mapreduce_term_counts.tsv`.

### Member 3 — Yasmine Mohamed · PySpark Distributed Computing

**Owns the streaming engine and the historical Spark pipeline.** `src/streaming_news_pipeline.py` runs a genuine Spark `availableNow` file-source query: schema enforcement, cleaning, 7-day watermark, `dropDuplicates` on `article_id`, VADER UDF, fitted-LDA `term-overlap`/`feed-category` topic UDF, alert emission, checkpointing, batch audit and an idempotent snapshot merge into `data/live/processed_parquet`.

**Must do / revise**
- Re-run the streaming job twice and confirm the sink stays at 521 rows with 0 duplicate IDs; the second batch must add 0 rows.
- Re-run `src/profile_all_the_news_hf.py --from-parquet` and `src/spark_pipeline.py --integrated-corpus`; confirm the Spark totals agree with the integration manifest.
- Confirm `data/live/live_status.json` records `total_live_rows = 521`, `last_nonempty_new_rows = 521`, and the batch audit.
- Keep the historical `src/spark_pipeline.py` behavior and metrics unchanged; the live layer must not retrain LDA.
- Explain the 7-day watermark and why `dropDuplicates` is safe for append-only RSS.
- Present slides 7-8 and answer Q5, Q7, Q8, Q10 and Q15.

**Evidence:** `data/live/processed_parquet/`, `data/live/live_status.json`, `data/live/checkpoint/`, `tests/test_live_streaming.py`.

### Member 4 — Shehab Osama · NLP, Sentiment & Machine Learning

**Owns model reuse and the live scoring contract.** Live articles are scored with the already-fitted VADER analyzer and the already-fitted LDA vocabulary/term weights. Live topic assignment is **`term-overlap`** only when at least two distinctive terms match at score ≥ 0.07; otherwise the publisher's feed section is retained as **`feed-category`**. Neither is a new posterior, and no per-article or per-batch retraining occurs.

**Must do / revise**
- Confirm every live row carries a `topic_label` and `topic_method` of `term-overlap` or `feed-category`; do not present either as an LDA posterior.
- Explain that All the News model metrics come from the documented deterministic sample (`atn_sample_manifest.json`), while full-corpus EDA, publisher/section counts and temporal aggregates cover every row.
- Reconcile `data/real_news/live_rss_sentiment.json`: mean **−0.1058**, 95% CI **−0.1528 to −0.0573**, 245 negative / 196 positive / 80 neutral.
- Keep the historical supervised/unsupervised metrics unchanged: Reuters **0.9257** accuracy, **0.8411** macro-F1, LDA CV **4.9332 ± 0.0058** / **7.2349 ± 0.0306**.
- Present slides 9-10 and answer Q2, Q3, Q9, Q13 and Q14.
- If the live topic method changes, update the dashboard label, report, deck and tests together.

**Evidence:** `data/real_news/live_rss_sentiment.json`, `data/live/processed_parquet/`, `data/spark_ml_pipeline_metrics.json`, `tests/test_live_collector.py`.

### Member 5 — Mohamed Ibrahim · NoSQL & MongoDB

**Owns the historical document-serving layer.** MongoDB stores the enriched historical articles, topic definitions and publisher rollups. The live path deliberately writes Parquet, not MongoDB, so a live refresh cannot mutate the graded NoSQL collections.

**Must do / revise**
- Verify `python src/mongo_loader.py` still loads the historical collections and runs the aggregation demo.
- In slides 12-13 and Q&A, state clearly that MongoDB is the historical serving layer and live rows are Parquet-only by design.
- Do not add live rows to `articles` without a schema, index and test plan; that would blur the historical/live boundary.
- Answer Q6 and the NoSQL-vs-relational defense.

**Evidence:** `data/mongodb_offline_collections/`, `src/mongo_loader.py`, MongoDB section of `EXECUTION_GUIDE.md`.

### Member 6 — Mohamed Magdi · Visualization & Dashboards

**Owns the user-facing hybrid workspace.** `src/dashboard.py` renders ten main sections — Overview, News Explorer, Topic Intelligence, Sentiment Analysis, News Trends, Source Intelligence, Dataset & Growth, Model Performance, Data Quality and Live Monitoring — in Historical, Live and Combined modes. Sections with more than one view expose a Section View selector that preserves all 21 configured views. Live Monitoring shows per-feed status, last successful collection, checkpoint/batch audit, duplicate integrity and alerts, with 15/30/60/120 s auto-refresh. Dataset & Growth adds composition, MoM growth, trailing Z-scores, publication→ingestion lag and cap evidence, plus the complete All the News layer inventory when the corpus is present; Data Quality adds missing-value, dedup, overlap, text-integrity and provenance evidence. **All the News 2.1 is the default Active Corpus**; its Profile page adds Model Evidence, Sentiment, Topics and Patterns & Trending tabs backed only by regenerated JSON. The consolidated `dashboard/command_center.html` carries the 3,510-row model-labelled feed (21 topics); the two old Plotly URLs are now redirects.

**Must do / revise**
- Re-run the 30 main-section × mode checks and the 21 configured-view ATN + synthetic passes; confirm 0 exceptions.
- Render the All the News profile page with the corpus artifacts present and absent; confirm the four evidence tabs and the empty state both work.
- Re-run the 12 filter/interaction checks, including the corpus and topic selectors.
- Verify the 640 px mobile breakpoint on iOS Safari and Android Chrome; check loading, empty and error states.
- Keep student IDs out of every dashboard surface.
- Present slides 14-15 and demo the mode switch plus Live Monitoring.

**Evidence:** `docs/DASHBOARD_VERIFICATION.md`, `docs/screenshots/`, `tests/test_hybrid_dashboard.py`, `tests/test_dashboard.py`, `tests/test_portability.py`.

### Member 7 — Mazen Salem · QA, Benchmarking & Defense

**Owns the evidence that the hybrid claim is true.** The suite is **250 tests across 24 modules**, including 12 collector tests, 4 real-Spark streaming tests, 21 dashboard/hybrid tests, 25 Phase 2 evaluation + exact SHAP tests, 6 Cloudflare Tunnel tests, 10 All the News integration tests, growth-analytics tests, portability tests and committed-evidence checks. The runner fails below `MIN_EXPECTED_TESTS = 250`.

**Must do / revise**
- Run `python tests/run_tests.py` and confirm **250/250**, 0 skipped/failures/errors.
- Verify the All the News raw files are unchanged, the processed count matches the manifest, and the sample manifest exists before quoting any model metric.
- Re-run the 12-scenario matrix in `docs/HYBRID_ARCHITECTURE.md`; record any environment-specific deviation.
- Verify restart idempotence, 0 duplicate IDs, 172 alerts, and that historical hashes are unchanged.
- Verify CI and GitHub Pages, all four URLs (including redirects), and the 38.8 MB repository size (under the 50 MB limit).
- Regenerate the PPTX and DOCX only from committed sources; keep the deck at 18 slides.
- Present slides 16-17 and lead the performance/Q&A defense.

**Evidence:** `tests/run_tests.py`, `docs/HYBRID_ARCHITECTURE.md` §7, `.github/workflows/ci.yml`, `presentation/`, `PROJECT_REPORT.docx`.

---

## 3. Shared rules (all members)

1. **Historical results are authoritative.** Never rewrite the 6,000/10,712-row historical lakehouses, the 3,510-row Command Center sample, the two historical SHA-256 guards, the `ART_...` ID semantics, or the byte-for-byte All the News raw files to make a demo look better. The 500,000-record cap applies to the committed baseline only; the complete corpus is preserved without truncation.
2. **Live is additive.** Live IDs are `RSS_...`; live rows go to `data/live/processed_parquet`; historical Parquet and MongoDB stay separate.
3. **No retraining per article.** Reuse the fitted VADER and LDA artifacts; label live topics `term-overlap` when the overlap is specific, otherwise `feed-category`.
4. **No invented numbers.** Every dashboard/report/deck figure must trace to a committed JSON, Parquet, CSV or test log.
5. **No student IDs in dashboards.** They belong only in the written deliverables and the PowerPoint.
6. **Keep public URLs alive.** Root-level landing, `command_center.html`, and both legacy redirects must return HTTP 200.
7. **Fix only your owned files.** If a cross-cutting change is needed, raise it with Member 1 (scope) and Member 7 (verification) before editing shared docs.

---

## 4. Final sign-off sequence

| Order | Owner | Check | Pass condition |
|---:|---|---|---|
| 1 | Member 3 | Streaming rerun | 521 → 521 rows, 0 new rows on restart |
| 2 | Member 4 | Live scoring contract | `term-overlap`/`feed-category` labels present, 0 Unassigned; sentiment counts match artifact |
| 3 | Member 6 | Dashboard matrix | 18/18 + 24/24 + 12/12, 0 exceptions |
| 4 | Member 2 | Hadoop/MapReduce | 9/9 modules, 0 failures; batch claims simulation-scoped |
| 5 | Member 5 | MongoDB | Historical collections load; live-Parquet boundary stated |
| 6 | Mazen Salem | Full suite + CI/Pages | 250/250, green CI, 4 URLs HTTP 200, Cloudflare HTTPS, <50 MB |
| 7 | Member 1 | Submission review | README/report/deck/manifest consistent; IDs policy respected |

*This document is read-only for the team: update it only through Member 1 and re-verify through Member 7.*
