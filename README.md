# 📰 News Article Analysis and Topic Extraction
## Complete Big Data Architecture & Machine Learning Pipeline

[![Big Data Pipeline CI](https://github.com/OmarHanii-bit/News-Article-Analysis-and-Topic-Extraction/actions/workflows/ci.yml/badge.svg)](https://github.com/OmarHanii-bit/News-Article-Analysis-and-Topic-Extraction/actions/workflows/ci.yml)
[![Python 3.11](https://img.shields.io/badge/python-3.11-blue.svg)](https://www.python.org/downloads/release/python-3110/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

**Course:** Big Data Analytics & Distributed Systems  
**Ecosystem:** Hadoop Ecosystem — 9 orchestrated modules covering 10 named technologies (HDFS · YARN · MapReduce · Hive · HBase · Pig · Sqoop · Flume · Oozie · ZooKeeper) · Apache Spark (PySpark MLlib) · MongoDB NoSQL · Parquet · Streamlit  
**Status:** Unified Master Deliverable (Baseline Core + Advanced Production Extensions Consolidated)

---

## 📄 Submission Entry Points (start here)

| Deliverable | File / URL | What it is |
|---|---|---|
| **Submission report (recommended for grading)** | [`PROJECT_REPORT.md`](PROJECT_REPORT.md) · [`PROJECT_REPORT.docx`](PROJECT_REPORT.docx) | Concise, assignment-aligned report (Sections 1–10, ~3,000 words) |
| **Presentation** | [`presentation/News_Article_Analysis_Presentation.pptx`](presentation/News_Article_Analysis_Presentation.pptx) | 18-slide, 7-speaker defense deck |
| **Live dashboards** | [Public site](https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/) · `streamlit run src/dashboard.py` | 10 main sections · 21 configured views · All the News 2.1 default Active Corpus, plus one consolidated offline Command Center |
| **Reproduction** | [`EXECUTION_GUIDE.md`](EXECUTION_GUIDE.md) | Copy-paste runbook for every stage |
| **Submission manifest** | [`SUBMISSION_MANIFEST.md`](SUBMISSION_MANIFEST.md) | PDF deliverable map and final compliance checklist |
| **Final checklist & file status** | [`docs/SUBMISSION_CHECKLIST.md`](docs/SUBMISSION_CHECKLIST.md) | Progress checklist, scale ranking, file-by-file status and ZIP contents |
| **Requirements PDF audit & scale rating** | [`docs/REQUIREMENTS_COMPLIANCE.md`](docs/REQUIREMENTS_COMPLIANCE.md) | Internal self-assessment: 9/9 requirement groups, 100/100 weighted coverage, Level 5/5 scale rating — **not an official grade** |
| **Verified dataset audit & 500k cap** | [`docs/DATASET_AUDIT.md`](docs/DATASET_AUDIT.md) · [`data/unified/corpus_manifest.json`](data/unified/corpus_manifest.json) | Actual local counts, dedup, overlap, missing values, provenance and cap utilization |
| **Complete All the News 2.1 integration** | [`docs/ALL_THE_NEWS_INTEGRATION.md`](docs/ALL_THE_NEWS_INTEGRATION.md) · [`data/evidence/atn_integration_manifest.json`](data/evidence/atn_integration_manifest.json) | 36 Parquet files, **2,688,878 rows**, five layers, dedup audit, full-corpus EDA and model evidence |

> **Authenticity:** the Reuters-21578 corpus is genuine wire text (10,712 raw rows; 10,590 after deduplication); the synthetic benchmark is labelled as such everywhere (6,000 raw rows; 5,947 after deduplication); the 521 live RSS rows are genuine headlines/summaries. The **complete All the News 2.1 corpus is now integrated**: 36 Parquet files, **2,688,878 raw rows** (5.30 GB), preserved byte-for-byte, normalized into five layers and deduplicated without applying the legacy 500,000-record cap. Raw All the News files are excluded from Git because of their size and are re-acquirable with one command; all counts and SHA-256 digests are recorded in `data/evidence/atn_integration_manifest.json`. Full integration evidence: [`docs/ALL_THE_NEWS_INTEGRATION.md`](docs/ALL_THE_NEWS_INTEGRATION.md).

---

## 📋 Project Summary

This directory represents the **single, unified, and complete Big Data project deliverable**. It integrates all foundational baseline implementations (data synthesis, Hadoop MapReduce, PySpark distributed engine, MongoDB NoSQL, Snappy Parquet lakehouse) together with all advanced production capabilities: the **complete 2,688,878-row All the News 2.1 corpus** preserved byte-for-byte through five auditable layers without the legacy 500,000-record cap, the **9-module Hadoop ecosystem stack** (HDFS, YARN, MapReduce, Hive, HBase, Pig, Sqoop, Flume, Oozie, ZooKeeper), a **dual-corpus baseline** (5,947 unique synthetic benchmark rows + 10,590 unique Reuters wire rows after deduplication), a **leakage-safe Phase 2 evaluation** (0.9269 accuracy / 0.8356 macro-F1 on 1,887 group-disjoint Reuters test rows), **both supervised and unsupervised cross-validation inside the production Spark MLlib workflows**, probabilistic LDA-posterior article labels in every historical dashboard, an automated **250-test** suite (24 modules), exact Spark Linear SHAP model evidence (`data/phase2_evaluation.json`), Cloudflare Tunnel HTTPS launcher (`scripts/start_cloudflare_tunnel.py`), an 18-slide PowerPoint deck, a held-out temporal forecast evaluation (`src/temporal_forecast_eval.py`), a measured 50,000-article scale benchmark (`src/scale_benchmark.py`), and a **genuine RSS → PySpark Structured Streaming hybrid layer** that adds 521 deduplicated live BBC / NYT / NPR / CBS articles without retraining the fitted models or overwriting historical data.

---

## 🌐 Public Dashboards (no server required)

The static dashboard is published from `dashboard/` by the
**Publish Dashboards** GitHub Actions workflow:

| Dashboard | Public link | What it shows |
|---|---|---|
| **Intelligence Command Center** | [command_center.html](https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/command_center.html) | Dark-mode topic clusters, brushable velocity timeline, entity sentiment, cross-filtered feed and slide-over article inspector; built-in All the News 2.1 / Synthetic / Reuters corpus filter |
| **Legacy synthetic URL** | [interactive_dashboard.html](https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/interactive_dashboard.html) | Lightweight redirect kept alive for the old submission link; opens the consolidated Command Center |
| **Legacy Reuters URL** | [interactive_dashboard_real.html](https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/interactive_dashboard_real.html) | Lightweight redirect kept alive for the old submission link; opens the consolidated Command Center |

Landing page: **https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/**

If the link is not live yet, set **Settings → Pages → Source: GitHub Actions** once
and re-run the workflow. Full instructions for Pages, Cloudflare Tunnel HTTPS (`scripts/start_cloudflare_tunnel.py`), Streamlit Community Cloud,
Docker and LAN sharing are in [`docs/SHARING.md`](docs/SHARING.md).

---

## 👥 7-Member Collaborative Engineering Team

| Member | Name | Student ID | Role | Primary Responsibility & File Ownership |
| :---: | :--- | :---: | :--- | :--- |
| **1** | **Omar Hani** | **692400470** | **Project Lead & Solutions Architect** | End-to-end architecture blueprint, 5Vs scoping, complete All the News integration contract (`src/atn_integration.py`, `docs/ALL_THE_NEWS_INTEGRATION.md`), optional Kaggle adapter (`src/ingest_kaggle_real.py`), `README.md`, `PROJECT_REPORT.md` |
| **2** | **Mohammed Hossam** | **692400713** | **Hadoop Ecosystem & MapReduce Specialist** | HDFS storage design ($128\text{ MB}$ blocks, $3\times$ replication), full Hadoop ecosystem layer (`src/hadoop/`), Hadoop Streaming mapper & reducer (`src/mapreduce/`) |
| **3** | **Yasmine Mohamed** | **692400546** | **PySpark Distributed Engineer** | PySpark 7-stage pipeline + Stage 4b unsupervised LDA cross-validation, YARN cluster configuration, explicit `StructType` schema enforcement, Parquet lakehouse, full-corpus Spark profile/aggregates (`src/spark_pipeline.py`, `src/profile_all_the_news_hf.py`) |
| **4** | **Shehab Osama** | **692400743** | **NLP, Sentiment & Machine Learning Scientist** | Distributed TF-IDF vectorization, PySpark MLlib LDA + k-sweep/3-fold unsupervised CV, VADER sentiment UDF, Spark MLlib logistic-regression pipeline with 3-fold supervised `CrossValidator`, All the News sentiment/topics/classifier/SHAP/temporal evidence (`src/supervised_classifier.py`, `src/lda_topic_selection.py`, `src/atn_analytics.py`) |
| **5** | **Mohamed Ibrahim** | **692300381** | **NoSQL & MongoDB Specialist** | MongoDB polymorphic document modeling, BSON schema design, compound B-tree & text search indexes, aggregation pipelines (`src/mongo_loader.py`) |
| **6** | **Mohamed Magdi** | **692400704** | **Visualization & Dashboards Lead** | Publication-quality chart generator ($300\text{ DPI}$), semantic word cloud grids, 10-section Historical/Live/Combined workspace (21 configured views across 10 sections), All the News evidence tabs, live monitoring and auto-refresh, model-labelled Command Center, GitHub Pages (`src/dashboard.py`, `src/build_command_center.py`) |
| **7** | **Mazen Salem** | **692400708** | **QA, Benchmarking & Presentation Lead** | Automated 250-test suite (24 modules), Cloudflare Tunnel launcher, scale benchmark, temporal forecast evaluation, topic-drift monitoring, 18-slide PowerPoint deck, CI/Pages verification (`tests/`, `scripts/`, `presentation/`, `.github/workflows/`) |

The read-only hybrid ownership map — what each member owns, what changed in the live release, and the final verification each member signs off — is in [`TEAM_ROLES.md`](TEAM_ROLES.md).

---

## 🗂️ Unified Repository Structure

```
c:\News Article Analysis and Topic Extraction\
│
├── run_all.py                         # One-Click Master Pipeline Orchestrator (Steps 0-15; optional k sweep = 16)
├── run_all.bat                        # Windows batch launcher for double-click execution
├── PROJECT_REPORT.md                  # Concise academic capstone report (Sections 1-10; artifact-backed)
├── PROJECT_REPORT.docx                # Word export with three key figures (generated)
├── README.md                          # Master documentation & architectural reference
├── CONTRIBUTING.md                    # Setup, test protocol, data policy & PR checklist
├── CHANGELOG.md                       # Version history of features and fixes
├── EXECUTION_GUIDE.md                 # All-in-one runbook: every stage, Streamlit, dashboards, Docker, tests
├── CITATION.cff                       # Machine-readable citation metadata
├── LICENSE                            # MIT for code; dataset licences noted separately
├── .editorconfig                      # Cross-editor formatting rules
├── .gitattributes                     # LF/CRLF normalisation and binary asset rules
├── .gitignore                         # Excludes regenerable intermediates & secrets
├── .github/workflows/ci.yml           # GitHub Actions: compile, regenerate, run 250 tests
├── .github/workflows/pages.yml        # GitHub Actions: publish dashboard/ to GitHub Pages
├── .streamlit/config.toml             # Obsidian-dark Streamlit theme + headless server
├── requirements.txt                   # Flexible runtime dependencies (lower bounds)
├── requirements.lock.txt              # Pinned exact versions for reproducibility
├── requirements-dev.txt               # Runtime deps + test tooling (pytest)
├── requirements-dashboard.txt         # Slim Streamlit Cloud runtime (no PySpark/Jupyter)
├── .env.example                       # Optional env overrides (Mongo, Spark, Kaggle)
├── Dockerfile                         # Multi-stage image (Python 3.11 + OpenJDK 17 + Streamlit)
├── docker-compose.yml                 # Multi-container orchestration (MongoDB + Pipeline + Jupyter)
├── docker-compose-cluster.yml         # Physical 10-container distributed cluster (NameNode, 3 DataNodes, YARN, Spark, Mongo)
├── .dockerignore                      # Docker build ignore rules
│
├── data/
│   ├── raw_news_articles.csv          # 6,000 synthetic full-text articles with realistic noise (5.7 MB)
│   ├── mapreduce_term_counts.tsv      # Hadoop MapReduce output (2,255 unique terms & n-grams)
│   ├── pipeline_analytics_summary.json# PySpark LDA results, temporal trends & metadata
│   ├── analytics_intelligence.json    # Specificity, trends, patterns, tests, allocation, insights
│   ├── processed_parquet/             # Snappy Parquet lakehouse (/year=YYYY/month=MM/)
│   ├── real_news/                     # REAL-WORLD CORPUS (NLTK Reuters-21578 wire archive)
│   │   ├── raw_news_articles_real.csv # 10,712 real full-text articles (10.7 MB)
│   │   ├── processed_parquet/         # Real-corpus lakehouse (/year=YYYY/month=MM/)
│   │   ├── pipeline_analytics_summary.json # Real-corpus LDA results (auto-derived labels)
│   │   ├── analytics_intelligence.json # Real-corpus specificity/trends/statistics/insights
│   │   ├── live_rss_articles.csv      # 521 genuine RSS rows (16 columns, append-only)
│   │   ├── live_rss_provenance.json   # Collection runs, feeds, last successful collection
│   │   ├── live_rss_sentiment.json    # VADER summary for the 521-row live snapshot
│   │   └── provenance.json            # Full provenance: source, licence, counts, sha256
│   ├── raw/all_the_news_hf/           # COMPLETE ALL THE NEWS 2.1 (36 Parquet, 2,688,878 rows; Git-ignored)
│   ├── interim/atn_audit/             # Compact all-row dedup/quality audit (hashes only)
│   ├── processed/atn_corpus/          # Deduplicated metadata index (no article text)
│   ├── processed/integrated_corpus/   # Small Reuters/live/synthetic full-text sources
│   ├── analytical/                    # Full-corpus EDA, documented sample, topics, trends
│   ├── evidence/                      # Integration/model/sentiment/topic/pattern JSON evidence
│   ├── live/                          # HYBRID LIVE LAYER (additive, never overwrites history)
│   │   ├── processed_parquet/         # 521 deduplicated RSS rows + VADER/topic inference
│   │   ├── live_status.json           # Checkpoint, batch audit, totals, model source
│   │   ├── alerts.jsonl               # Negative-sentiment alerts (172 triggers)
│   │   ├── collection_status.json     # Per-feed fetch status and malformed counts
│   │   └── seed/stream_input/         # 521-row committed JSONL seed for offline replay
│   ├── hadoop_ecosystem/              # FULL HADOOP ECOSYSTEM EVIDENCE (the 9-module Hadoop ecosystem stack)
│   │   ├── hdfs/                      # Simulated HDFS: 3 DataNodes, blocks, NameNode fsimage
│   │   ├── cluster/                   # core-site/hdfs-site/yarn-site/mapred-site XML + capacity plan
│   │   ├── zookeeper/                 # zoocfg, znode_tree, leader election, watches
│   │   ├── sqoop/                     # RDBMS (SQLite) <-> HDFS import/export
│   │   ├── flume/                     # Streaming agent config + spooled events -> HDFS
│   │   ├── hbase/                     # Column-family store (cf_meta/cf_nlp/cf_raw)
│   │   ├── hive/                      # HiveQL DDL + 6 analytical result CSVs
│   │   ├── pig/                       # 3 Pig Latin scripts + output part-files
│   │   ├── oozie/                     # workflow.xml, coordinator.xml, execution journal
│   │   ├── hadoop_cli_commands.md     # 77 production-equivalent `hdfs dfs` commands emitted by the local simulation (evidence)
│   │   └── hadoop_ecosystem_summary.json # Aggregated summary for the 9-module Hadoop ecosystem stack
│   ├── mongodb_offline_collections/   # Offline BSON JSON collections (3 collections)
│   │   ├── articles_sample.json       # 500 enriched sample article documents
│   │   ├── publisher_analytics.json   # Publisher cross-tabulations
│   │   └── topic_definitions.json     # Discovered LDA topic keywords & weights
│   ├── lda_k_sweep.json               # k sweep evidence (k=3 statistical knee; production keeps k=6)
│   ├── lda_selection_note.md          # Honest reconciliation of the k sweep vs production k=6
│   ├── scale_benchmark.json           # Measured 50,000-article throughput + labelled 143k/2.7M projection
│   ├── temporal_forecast_evaluation.json # Held-out 2024->2025 MAE/RMSE/MAPE for both corpora
│   ├── visualization_manifest.json    # Canonical inventory of the 14 static charts (DPI + source)
│   └── date_imputation_report.json    # Sidecar: count of imputed dates on Kaggle ingestion
│
├── src/
│   ├── generate_sample_data.py        # Baseline dataset synthesizer (6,000 full-text articles)
│   ├── ingest_kaggle_real.py          # Kaggle streaming chunked ingestion adapter
│   ├── ingest_real_news.py            # Real-corpus ingestion (NLTK Reuters / 20 Newsgroups)
│   ├── ingest_live_rss.py             # Genuine append-only RSS ingestion (BBC, NYT, NPR) + provenance
│   ├── streaming_news_pipeline.py     # PySpark Structured Streaming: clean, dedup, VADER, topic reuse
│   ├── spark_pipeline.py              # 7-stage PySpark pipeline + Stage 4b unsupervised LDA CV (corpus-agnostic CLI)
│   ├── spark_env.py                   # Pre-JVM winutils/Hadoop + Windows loopback SPARK_LOCAL_IP bootstrap used by all Spark entry points
│   ├── atn_integration.py             # Complete All the News 2.1 -> compact five layers, Spark dedup, manifest/EDA
│   ├── atn_analytics.py               # Documented sample -> VADER, NMF, classifier, SHAP, temporal, patterns
│   ├── atn_intelligence.py            # ATN insights, automated pattern discovery, allocation, decision triggers
│   ├── profile_all_the_news_hf.py     # Download + full-corpus PySpark profile of the All the News mirror
│   ├── supervised_classifier.py       # Reuters sklearn benchmark + Spark MLlib Pipeline (dual-corpus)
│   ├── analytics_intelligence.py      # Specificity, trends, patterns, tests, allocation, insights
│   ├── topic_drift_monitor.py         # MLOps concept drift monitoring (Jensen-Shannon & PSI)
│   ├── lda_topic_selection.py         # Reproducible k sweep (data/lda_k_sweep.json; knee selects k=3, production keeps k=6)
│   ├── temporal_forecast_eval.py      # Held-out 2024->2025 topic-volume forecast (baseline vs trend)
│   ├── scale_benchmark.py             # Chunked 50k-article throughput benchmark + labelled projection
│   ├── viz_palette.py                 # Shared topic color palette across Matplotlib/Plotly/Streamlit
│   ├── generate_architecture_diagram.py # Headless renderer -> presentation/architecture.png (300 DPI)
│   ├── mongo_loader.py                # MongoDB NoSQL loader with compound/text indexes
│   ├── visualize_analytics.py         # 6-chart publication visualization suite (300 DPI)
│   ├── generate_presentation_pptx.py  # 18-slide PowerPoint deck generator (python-pptx)
│   ├── dashboard.py                   # Interactive Streamlit executive web dashboard
│   ├── build_command_center.py        # Consolidated dark-mode Command Center builder (JSON payload + HTML)
│   ├── export_report_docx.py          # Markdown -> Word (.docx) report exporter (python-docx)
│   ├── hadoop/                        # FULL HADOOP ECOSYSTEM IMPLEMENTATION
│   │   ├── run_hadoop_ecosystem.py    # Master orchestrator for all 9 ecosystem services
│   │   ├── hdfs_client.py             # HDFS client simulation (blocks, replication, fsimage)
│   │   ├── cluster_config.py          # YARN/HDFS/MapReduce XML + capacity planning
│   │   ├── zookeeper_sim.py           # ZooKeeper znodes, sessions, watches, leader election
│   │   ├── sqoop_jobs.py              # Sqoop RDBMS <-> HDFS bulk transfer
│   │   ├── flume_ingest.py            # Flume spooling agent -> memory channel -> HDFS sink
│   │   ├── hbase_loader.py            # HBase column-family store with salted row keys
│   │   ├── hive_analytics.py          # Hive warehouse DDL + HiveQL analytical rollups
│   │   ├── pig_transform.py           # Pig Latin ETL engine
│   │   └── oozie_runner.py            # Oozie workflow/coordinator DAG execution
│   └── mapreduce/
│       ├── mapper.py                  # Hadoop Streaming mapper (regex tokenization & bigrams)
│       ├── reducer.py                 # Hadoop Streaming reducer (frequency count aggregation)
│       └── run_mapreduce_local.py     # Local streaming simulation & HDFS command generator
│
├── notebooks/
│   └── News_Article_Analysis_Pipeline.ipynb # Executed Jupyter Notebook (38 cells: 16 code + 22 Markdown)
│
├── dashboard/
│   ├── index.html                     # Dark landing page: Command Center + live Streamlit handoff
│   ├── command_center.html            # Intelligence Command Center (self-contained, ~2 MB, 3,510 rows)
│   ├── command_center.template.html   # Source template (CSS/JS) for the Command Center builder
│   ├── interactive_dashboard.html     # Legacy URL kept alive as a ~2 KB redirect to command_center.html
│   ├── interactive_dashboard_real.html # Legacy URL kept alive as a ~2 KB redirect to command_center.html
│   └── .nojekyll                      # Serve dashboard/ as-is on GitHub Pages
│
├── scripts/
│   ├── reexecute_notebook.py          # Re-execute the notebook in place (nbconvert --execute --inplace)
│   ├── build_submission_zip.py        # Portable submission ZIP with required-member checks
│   ├── fetch_atn_analytical.py        # Provision verified ATN analytical Parquet from pinned GitHub Release
│   └── start_cloudflare_tunnel.py     # Instant HTTPS sharing for the Streamlit workspace
│
├── docs/
│   ├── README.md                      # Documentation index and evidence map
│   ├── REQUIREMENTS_COMPLIANCE.md     # Self-assessed 9/9 groups, 100/100, Level 5/5 (not an official grade)
│   ├── DATASET_AUDIT.md               # Verified local counts, Three-Layer policy, dedup, provenance and 500k cap
│   ├── HYBRID_ARCHITECTURE.md         # Historical + live contracts, checkpoints, 12-scenario matrix
│   ├── SHARING.md                     # GitHub Pages, Cloudflare Tunnel HTTPS, Streamlit Cloud, Docker & LAN sharing
│   ├── DASHBOARD_VERIFICATION.md      # 10 sections x 3 modes + 21 configured views, filters and regression
│   ├── screenshots/                   # Live Streamlit evidence (Command Center, LDA view)
│   └── SCALABILITY_AND_KAGGLE.md      # Proof-of-concept vs production scale; Kaggle ingest commands
│
├── tests/                             # Automated Test Suite (250/250 Passing across 24 Modules)
│   ├── run_tests.py                   # Unified test runner
│   ├── test_mapreduce.py              # MapReduce regex, stopwords & bigram unit tests
│   ├── test_spark_schema.py           # StructType schema & VADER sentiment UDF tests
│   ├── test_mongo_schema.py           # BSON document integrity & indexing tests
│   ├── test_hadoop_ecosystem.py       # HDFS/YARN/Hive/HBase/Pig/Sqoop/Flume/Oozie/ZooKeeper tests
│   ├── test_dashboard.py              # Streamlit app + consolidated Command Center regression tests
│   ├── test_live_collector.py         # RSS parsing, append-only dedup, retries, provenance
│   ├── test_live_streaming.py         # Real Spark query, checkpoint restart, idempotent sink
│   ├── test_hybrid_dashboard.py       # Six sections x three data modes, live status, empty states
│   ├── test_data_integrity.py         # Dataset, Parquet, and asset integrity tests (data-driven)
│   ├── test_ingest_kaggle.py          # Kaggle adapter: column mapping, chunked streaming, CLI contract
│   ├── test_lda_topic_selection.py    # Held-out split determinism & k-selection/validation logic (Spark-free)
│   ├── test_scale_benchmark.py        # Projection math, byte formatting & JSON schema (offline)
│   ├── test_temporal_forecast_eval.py # Series construction, MAE/RMSE/MAPE & time-split tests (offline)
│   ├── test_supervised_classifier.py  # Reuters ground-truth split, metric bounds & artifact contract
│   ├── test_live_rss_and_streaming.py # Committed 521-row RSS, live sink, status and alerts
│   ├── test_portability.py            # Windows/macOS/Linux contracts + iOS/Android viewport checks
│   ├── test_topic_drift_monitor.py    # JSD/PSI maths, quarterly windows & alert thresholds
│   ├── test_cloudflare_tunnel.py      # Cloudflare Tunnel CLI flags, redaction & URL regex tests
│   ├── test_phase2_evaluation.py      # Group-disjoint splits, leakage checks & exact SHAP additivity
│   └── test_command_center.py         # Command Center payload contract, topic/entity counts & HTML build
│

├── visualizations/                    # 14 Unique Publication-Quality Visual Assets (300 DPI PNG; inventory in data/visualization_manifest.json)
│   ├── topic_volume_distribution.png  # Baseline chart 1
│   ├── lda_topic_top_terms.png        # Baseline chart 2
│   ├── publisher_topic_heatmap.png    # Baseline chart 3
│   ├── temporal_topic_trends.png      # Baseline chart 4
│   ├── topic_sentiment_distribution.png # Baseline chart 5
│   ├── topic_wordclouds_grid.png      # Baseline chart 6
│   ├── eda_overview.png               # Notebook chart 1
│   ├── mapreduce_term_analysis.png    # Notebook chart 2
│   ├── sentiment_analysis.png         # Notebook chart 3
│   ├── lda_k_sweep.png                # Chart 10: perplexity/coherence/overlap for k = 3-12
│   ├── temporal_forecast_evaluation.png # Chart 11: held-out forecast diagnostics for both corpora
│   ├── supervised_confusion_matrix.png # Chart 12: Reuters-21578 hold-out confusion matrix
│   ├── supervised_model_comparison.png # Chart 13: classifier accuracy / macro-F1 comparison
│   └── topic_drift_monitoring.png     # Chart 14: JSD & PSI drift over quarterly windows
│
└── presentation/
    ├── News_Article_Analysis_Presentation.pptx # Widescreen 16:9 18-slide PowerPoint deck
    ├── architecture.png               # 300-DPI rendering of report §3.1 architecture blueprint
    ├── dashboard_screenshot.png       # 1600x1050 capture of the Streamlit executive dashboard
    ├── dashboard_screenshot.md        # Provenance & regeneration steps for the screenshot
    └── slide_deck_outline.md          # 18-slide speaking notes, demo runbook & 16 Q&A defense answers
```

> **Simulation vs. Production:** The `data/hadoop_ecosystem/**/real_cluster_commands.md` files and `hadoop_cli_commands.md` are **production-equivalent command templates**; the workload in this repository was executed locally via the Python simulation in `src/hadoop/`. No real Hadoop/Spark cluster was provisioned for validation. The commands document operating procedures that would apply on a real cluster, and the recorded `hdfs dfs` lines are emitted by the local simulation.

---

## 📊 Visual Analytics Gallery

Three of the fourteen 300 DPI charts in the gallery (`src/visualize_analytics.py` renders the six core charts) (the complete set is in [`visualizations/`](visualizations/), with the canonical inventory in `data/visualization_manifest.json`). These are static PNGs; the interactive, filterable versions of the same views are in the Streamlit dashboard (Method 2).

**Topic Volume Distribution — synthetic benchmark (6,000 raw / 5,947 unique)**

![Topic volume distribution across the LDA topics](visualizations/topic_volume_distribution.png)

**Temporal Topic Trajectories — monthly share per topic**

![Monthly topic share trajectories](visualizations/temporal_topic_trends.png)

**Publisher × Topic Heatmap — editorial concentration**

![Publisher by topic heatmap](visualizations/publisher_topic_heatmap.png)

> Run `streamlit run src/dashboard.py` for the fully interactive hybrid workspace: Historical / Live / Combined modes, drag-to-zoom sentiment box plots, semantic topic treemaps, the corpus switcher, analytics intelligence, live collection status and the Hadoop ecosystem evidence panel. The single consolidated offline page [`dashboard/command_center.html`](dashboard/command_center.html) keeps the cross-filtered topic map, entity bars and slide-over article inspector; the old `interactive_dashboard*.html` URLs are now lightweight redirects to it. Start from the landing page `dashboard/index.html`, and see `presentation/architecture.png` for the rendered end-to-end architecture diagram (report §3.1).

---

## 🔬 Evaluation, Forecasting & Scale Evidence

Beyond descriptive dashboards, five reproducible experiments back the analytical claims:

- **Analytics intelligence (`src/analytics_intelligence.py`):** computes topic specificity and category purity, per-source profiles (including publisher HHI and effective-source count, with source-lift suppressed for the single-publisher Reuters corpus), three-month momentum against a nine-month baseline, pattern discovery (topic co-movement, source lift, term Jaccard), non-parametric statistics (Kruskal-Wallis, chi-square/Cramér's V, Spearman, bootstrap CIs), the descriptive → diagnostic → predictive → prescriptive framework, a transparent 40-hour review-capacity allocation, and generated decision insights for both corpora. Evidence: `data/analytics_intelligence.json`, `data/real_news/analytics_intelligence.json`; the Streamlit "Analytics Intelligence" view and both static HTML dashboards read these files directly.
- **Topic-count selection & unsupervised CV (`src/lda_topic_selection.py`, Stage 4b of `src/spark_pipeline.py`):** a k sweep over 3–12 with UMass coherence, held-out perplexity and topic overlap on a 438-term feature space. The statistical knee selects k=3; production retains k=6 for interpretability and cross-corpus comparability. A 3-fold cross-validation at the production k=6 gives **4.9332 ± 0.0058** held-out log perplexity on the synthetic corpus (folds 4.9287 / 4.9296 / 4.9414) and **7.2349 ± 0.0306** on Reuters (folds 7.2213 / 7.2060 / 7.2773), so the deployed topic count is stable across folds. The CV-inclusive pipeline runtime is **174.25 s** synthetic / **228.39 s** Reuters; the fit-only pre-CV baseline was **52.08 s** / **68.4 s**. Since 2026-12-03 the same CV runs as **Stage 4b of every production pipeline execution** and is written to `model_selection.unsupervised_cross_validation` in both summaries; the standalone sweep remains available for per-k selection evidence. Full reconciliation in `data/lda_selection_note.md`; chart `visualizations/lda_k_sweep.png`.
- **Held-out temporal forecast (`src/temporal_forecast_eval.py`):** strict 2024-train / 2025-test split comparing a naive persistence baseline against a fitted linear trend. Honest result: the naive baseline is stronger overall (macro MAE 10.03 vs 10.72), a defensible negative finding given only 24 monthly points and Reuters' derived dates. Metrics in `data/temporal_forecast_evaluation.json`; chart `visualizations/temporal_forecast_evaluation.png`.
- **Live RSS sentiment (`data/real_news/live_rss_sentiment.json`):** the same VADER function applied to the 521-article multi-publisher RSS snapshot yields mean **−0.1058** (95% CI −0.1528 to −0.0573): **245 negative, 196 positive, 80 neutral**, with publisher means from −0.1320 (CBS News) to +0.0578 (NPR News). This is the expected hard-news negativity skew; it is descriptive only because the feeds are unbalanced.
- **Scale benchmark (`src/scale_benchmark.py`):** a measured 50,000-article run at 10,108 rows/s (45 MiB CSV → 7.3 MiB Snappy Parquet), with a clearly labelled linear projection to 143k (~14 s) and 2.7M articles (~4.45 min). No Kaggle download was attempted (no credentials/client available). Details in `docs/SCALABILITY_AND_KAGGLE.md`; measurements in `data/scale_benchmark.json`.

Regenerate all evidence: `python src/analytics_intelligence.py --corpus all`, `python src/lda_topic_selection.py`, `python src/temporal_forecast_eval.py`, `python src/scale_benchmark.py`.

---

## 🚀 Production Extensions (Implemented)

Report §9.1 discloses the project's initial boundaries; §9.2 shows how five of them were closed with working, tested code:

- **Supervised ground truth (`src/supervised_classifier.py`):** 9,549 Reuters-21578 articles across 17 editorial categories → **92.57% test accuracy**, **0.8423 macro-F1**, **0.8515 5-fold CV macro-F1** (Linear SVM/SGD). Evidence: `data/supervised_classification_metrics.json`, `visualizations/supervised_model_comparison.png`, `visualizations/supervised_confusion_matrix.png`.
- **Required Spark MLlib Pipeline (`src/supervised_classifier.py --spark-ml`):** one explicit 11-stage `Pipeline` — `StringIndexer → RegexTokenizer → StopWordsRemover → CountVectorizer → IDF → StringIndexer → OneHotEncoder → VectorAssembler → StandardScaler → VectorAssembler → LogisticRegression` — trained on **both** corpora. Synthetic benchmark: **1.0000 accuracy / 1.0000 macro-F1** (template-separable correctness check). Real Reuters: **0.9257 accuracy / 0.8411 macro-F1 / 0.9250 weighted-F1** across 17 classes. A Spark MLlib `CrossValidator` (3 folds, `regParam ∈ {0.01, 0.05, 0.1, 0.5}`) selected `regParam=0.01` for Reuters with a **0.9265 mean validation F1** (synthetic: 1.0000); the held-out test split stayed untouched. Evidence: `data/spark_ml_pipeline_metrics.json`, `data/spark_ml_predictions_sample.csv`; five regression tests in `tests/test_supervised_classifier.py`.
- **Live multi-publisher RSS (`src/ingest_live_rss.py`):** **521 genuine articles** from BBC, The New York Times, NPR and CBS (the 30 CBS rows are retained from the original seed), with real RFC-822 timestamps, canonical URLs, collection timestamps and provenance. Evidence: `data/real_news/live_rss_articles.csv`, `data/real_news/live_rss_provenance.json`.
- **Spark Structured Streaming (`src/streaming_news_pipeline.py`):** a genuine local file-source query with `availableNow`, schema validation, 7-day watermark + `dropDuplicates(article_id)`, reused VADER and LDA term-overlap/feed-category inference, breaking-news alerts at sentiment ≤ −0.35, checkpointing and an idempotent Parquet sink (`data/live/processed_parquet/`). Verified: **521 rows, 0 duplicates, 172 alerts**, restart stayed at 521; **19 term-overlap + 502 feed-category, 0 Unassigned**.
- **Topic-drift monitoring (`src/topic_drift_monitor.py`):** quarterly Jensen-Shannon divergence and PSI over eight windows (max baseline JSD 0.0375, max quarter-over-quarter JSD 0.0650, max PSI 0.0113). Evidence: `data/topic_drift_analysis.json`, `visualizations/topic_drift_monitoring.png`.
- **Leakage-Safe Phase 2 Evaluation & Exact Linear SHAP (`src/phase2_leakage_eval.py`):** evaluates `StratifiedGroupKFold` zero-leakage Reuters splits across 5 models (`0.9269` accuracy, `0.8356` macro-F1, `0.9765` OvR ROC-AUC, `0.3186` log-loss for Spark MLlib LR), computes exact interventional Linear SHAP (`2.13e-14` additivity error, **99.51%** lexical tokens vs **0.39%** derived-date control), length-quartile accuracy vs confidence, calibration buckets, and derived-year time-shift stability. Evidence: `data/phase2_evaluation.json`, `docs/PHASE2_EVALUATION.md`, surfaced live in Streamlit `Model Performance` and Notebook Section 14.
- **Cloudflare Tunnel Instant HTTPS (`scripts/start_cloudflare_tunnel.py`):** pairs loopback Streamlit (`127.0.0.1:8501`) with `cloudflared` for instant public `https://*.trycloudflare.com` sharing (or `CLOUDFLARE_TUNNEL_TOKEN`), covered by 6 unit tests in `tests/test_cloudflare_tunnel.py`.
- **Cluster IaC (`docker-compose-cluster.yml`):** 10 containers — NameNode, 3 DataNodes, YARN ResourceManager, 2 NodeManagers, Spark master, 2 workers and MongoDB.

Reproduce them with `python src/supervised_classifier.py --all`, `python src/ingest_live_rss.py`, `python src/streaming_news_pipeline.py` and `python src/topic_drift_monitor.py`.

---

## 🔄 Hybrid Live Layer (Genuine RSS + Spark Structured Streaming)

The hybrid layer is additive: the committed historical corpus and every batch
result stay untouched, while genuine newly published articles flow through a
separate, checkpointed live path. Full design and verification matrix:
[`docs/HYBRID_ARCHITECTURE.md`](docs/HYBRID_ARCHITECTURE.md).

```
BBC / NYT / NPR / CBS RSS
  -> src/ingest_live_rss.py        # append-only CSV + provenance + JSONL
  -> data/live/seed/stream_input/  # or a fresh drop folder
  -> src/streaming_news_pipeline.py# Spark availableNow, clean, watermark, dedup
  -> data/live/processed_parquet/  # VADER + LDA term-overlap/feed-category
  -> Streamlit Historical / Live / Combined modes
```

**Run it:**

```bash
# Offline-safe replay of the committed 521-row seed (no network)
python src/streaming_news_pipeline.py

# Genuine refresh from the public feeds, then stream the new rows
python src/ingest_live_rss.py
python src/streaming_news_pipeline.py \
  --input data/live/stream_input \
  --sink data/live/processed_parquet \
  --checkpoint data/live/checkpoint

# Or let the orchestrator opt in explicitly
python run_all.py --live
```

**Guarantees and evidence:**

| Concern | Implementation | Evidence |
|---|---|---|
| Unique IDs | `RSS_<hash>`; historical IDs remain `ART_...` | 521/521 unique live IDs |
| Duplicate prevention | ID + normalised URL in the collector; 7-day watermark + `dropDuplicates`; idempotent snapshot merge | 48 duplicates rejected in the last collection; 0 duplicate sink IDs |
| History protection | Live writes only to `data/real_news/live_rss_articles.csv` and `data/live/` | Historical SHA-256 guards in `tests/test_live_collector.py` |
| Restart recovery | Spark checkpoint in `data/live/checkpoint/` | Replay test stays at the same row count |
| Outages / malformed rows | Bounded retries, 429 handling, per-feed status, malformed counter | Mocked outage and malformed tests |
| Model reuse | VADER + fitted LDA term dictionary; no retraining | `topic_method = term-overlap` or `feed-category`, `sentiment_compound` on every live row |
| Live visibility | Collection status, last success, batch audit, alerts | `data/live/live_status.json`, `data/live/alerts.jsonl` |

The dashboard labels every row as **Synthetic benchmark**, **Reuters wire** or
**Live RSS**. Live topic assignment is explicitly `term-overlap` against the
fitted LDA topics only when at least two distinctive terms match at score
≥ 0.07; otherwise the publisher's genuine feed section (World/Business/
Technology) is kept as `feed-category`. Neither is a new posterior, no row is
`Unassigned`, and live sentiment is descriptive because the RSS feed mix is
unbalanced and has no live ground truth.

---

## 🔍 Real Reuters-21578 vs Synthetic Benchmark

### Source, attribution & licensing (read before grading)

| Dataset | Authenticity | Source / how to obtain | Attribution & licence | Committed evidence |
|---|---|---|---|---|
| **Synthetic benchmark — 6,000 articles** | **Synthetic. Not Reuters and not Kaggle data.** Generated by our own template synthesizer | `src/generate_sample_data.py` (seed 42); 12-column schema modeled on Kaggle's *All the News* | Project code is MIT; no third-party article text is included | `data/raw_news_articles.csv` (SHA-256 `5b404997…41ca6b2`), 6,000 rows |
| **Reuters-21578 — 10,712 articles** | **Genuine Reuters newswire text** | NLTK `reuters` corpus: <https://www.nltk.org/nltk_data/> (original archive: <https://kdd.ics.uci.edu/databases/reuters21578/reuters21578.html>); ingested by `src/ingest_real_news.py` | Copyright Reuters Ltd.; free distribution **for research purposes only**. Cite “Reuters-21578, Distribution 1.0” | `data/real_news/provenance.json` (SHA-256 `0c89e155…34f9f6d1`), 10,712 rows |
| **Live RSS — 521 articles** | **Genuine headlines and RSS summaries** | Public RSS endpoints of BBC, The New York Times and NPR; the 521-row snapshot includes 30 CBS rows retained from the original seed; refreshed 2026-12-05 by `src/ingest_live_rss.py` | Publisher copyright; only headline + summary (~33 words/article) retained with the source URL; research/educational use | `data/real_news/live_rss_provenance.json`, `data/real_news/live_rss_articles.csv` (SHA-256 `31ef9f2b…24dffece` CRLF / `9d917d27…e5c29739` LF), `data/live/processed_parquet/` |
| **All the News 2.1 — 2,688,878 articles** | **Genuine historical news text** | Hugging Face redistribution: <https://huggingface.co/datasets/Tooaaan/all-the-news-2-1-Component-one> (original Components.one release by Andrew Thompson) | Publisher copyright remains with each outlet; research use only | `data/evidence/atn_integration_manifest.json` (36 files, per-file SHA-256, 2,688,878 rows); `data/all_the_news_2_1_profile.json`; `data/analytical/atn_eda.json` |
| **Kaggle “All the News”** | **Reference schema only — no Kaggle file is committed** | <https://www.kaggle.com/datasets/snapcrack/all-the-news> | Kaggle dataset terms | 12-column schema; optional `src/ingest_kaggle_real.py` adapter |

**Line endings and hashes.** The SHA-256 values above are for the Windows CRLF working tree. The committed LF-normalized content hashes are `14c516c4…34f9f6d1` (Reuters), `6a7ca120…badebe74a` (synthetic) and `9d917d27…e5c29739` (live RSS). `tests/test_live_collector.py` pins both historical variants and the live snapshot's shape, unique IDs, provenance and publisher coverage, so a Windows checkout and the Linux CI checkout verify the same data.

**Authenticity statement.** Reuters-21578, the 521-article live RSS snapshot and the complete All the News 2.1 corpus contain genuine news text. The synthetic benchmark (6,000 raw rows, 5,947 unique) is synthetic and is labelled “Synthetic benchmark” in every report, dashboard and slide. No Kaggle data is redistributed; Kaggle is cited only as the schema reference. The Hugging Face mirror is used as the reproducible acquisition path for All the News 2.1 and is recorded with its revision hash.

**Verified Phase 1 counts.** The committed Reuters/live/synthetic raw rows total **17,233** (6,000 synthetic + 10,712 Reuters + 521 live). HTML/whitespace-normalized deduplication removes **175** exact duplicate rows (53 synthetic, 122 Reuters, 0 live, 0 cross-source), leaving **17,058 unique records**, of which **11,111 are genuine** (10,590 Reuters + 521 live). Those committed rows use **3.4116%** of the strict 500,000-record ceiling. Reproduce with `python src/build_unified_corpus.py`; see [`docs/DATASET_AUDIT.md`](docs/DATASET_AUDIT.md).

**Complete All the News 2.1 status.** The full 36-file corpus is present in the acquisition workspace and processed through the five-layer pipeline. The raw layer is **2,688,878 rows / 5.30 GB**, preserved without truncation and kept as the **only full-text copy**. The measured audit flags **138,643 duplicates** (17 canonical-URL collisions, 138,643 title+content collisions, 17 both, and 223,475 exact-content repeats) and keeps **2,550,235** rows. The interim layer is a compact all-row dedup/quality audit (`data/interim/atn_audit/`, **181.1 MB**), and the processed layer is a deduplicated metadata index (`data/processed/atn_corpus/`, **157.4 MB** for All the News) with no article bodies, titles or URLs. Sampled text is resolved from raw with a Spark hash join for VADER/NMF/classifier fitting. The full integration runs in **570 s** at **4,714 rows/s** on `local[6]`. Total project data is **5.73 GB**, of which **92.5%** is the immutable raw corpus; the previous duplicated-text layout was about **8.36 GB**. Exact deduplication counts, layer bytes, cross-source drops and per-file hashes are recorded in `data/evidence/atn_integration_manifest.json`; the dashboard reads those artifacts rather than hard-coded numbers. Commands and contract: [`docs/ALL_THE_NEWS_INTEGRATION.md`](docs/ALL_THE_NEWS_INTEGRATION.md).

### Definitions

| | Synthetic benchmark | Real Reuters-21578 wire |
|---|---|---|
| What it is | 6,000 full-text articles generated by `src/generate_sample_data.py` from a 12-column schema modeled on Kaggle's "All the News" | 10,712 genuine Reuters newswire documents acquired via NLTK; the historical row-level harness evaluates 9,549 across 17 categories with support ≥ 80 |
| Labels | 6 balanced editorial categories | 79 raw Reuters categories; 17 robust categories for supervised evaluation |
| Time span | Jan 2024 – Dec 2025, sampled | Deterministic derived dates (the public NLTK bundle has no per-article timestamps) |
| Publishers | 8 publications | 1 wire service (Reuters) |
| Purpose | Controlled reproducibility, dashboard/UX demonstration, multi-publisher null checks | External validity, real vocabulary/noise, generalization check |

### Why both exist

- The synthetic corpus makes the pipeline reproducible and fast enough to grade and demo, and it is the only corpus with a controlled multi-publisher design.
- The Reuters corpus proves the identical code handles real, messy wire copy; it is **not** used for publisher-bias or temporal claims.
- Neither corpus alone is sufficient: synthetic-only results cannot support generalization; Reuters-only results cannot isolate pipeline behavior from corpus noise.

### Results and what changes

| Evidence | Synthetic 6,000 | Real Reuters |
|---|---:|---:|
| **Phase 2 leakage-safe accuracy** | not evaluated (template-overlap) | **0.9269** |
| **Phase 2 leakage-safe macro-F1** | not evaluated (template-overlap) | **0.8356** |
| **Phase 2 leakage-safe weighted-F1** | not evaluated (template-overlap) | **0.9262** |
| **Phase 2 untouched test rows** | — | **1,887** |
| Phase 2 train rows | — | 7,547 |
| Phase 2 leak groups crossing the split | — | **0** |
| Historical row-level harness accuracy | 1.0000 | 0.9257 |
| Historical row-level harness macro-F1 | 1.0000 | 0.8411 |
| Historical row-level harness weighted-F1 | 1.0000 | 0.9250 |
| Historical 3-fold CV best validation F1 | 1.0000 (`regParam=0.01`) | 0.9265 (`regParam=0.01`) |
| Unsupervised LDA 3-fold CV (k=6) | 4.9332 ± 0.0058 log perplexity | 7.2349 ± 0.0306 log perplexity |
| scikit-learn accuracy | n/a | 0.9257 |
| scikit-learn macro-F1 | n/a | 0.8423 |
| LDA topics | k=6, five dominant + one unused | k=6 auto-labelled topics |
| Mean sentiment | +0.4543 (99.15% confidence) | +0.2553 (95% CI +0.2453 to +0.2665) |

**Phase 2 is the authoritative estimate.** It groups rows that share a content hash, normalized title or canonical URL, assigns whole groups to one side (`StratifiedGroupKFold`, seed 42), fits every preprocessing stage on the training split only, tunes `regParam` with 3-fold CV inside that split, and scores the untouched test split once. The result is **0.9269 accuracy / 0.8356 macro-F1 / 0.9262 weighted-F1** on 1,887 Reuters rows, with **zero** train/test overlap on article ID, content hash, normalized title and canonical URL. The synthetic corpus is recorded as **`not_evaluable`**: its generator reuses headline templates, so 5,947 rows collapse into 610 groups and a group-disjoint split leaves entire classes absent from one side. No synthetic score is published from Phase 2. Full method and per-class evidence: [`docs/PHASE2_EVALUATION.md`](docs/PHASE2_EVALUATION.md).

**The earlier row-level harness is retained for continuity.** It reports **0.9257 accuracy / 0.8411 macro-F1** on a random 1,843-row Reuters test split. It is slightly lower than Phase 2 and is not leakage-controlled, so it is historical evidence rather than the headline. Its synthetic 1.0000 score is a template-separability check, not a generalisation claim. Reuters remains hard because its financial, commodity and corporate vocabulary overlaps across 17 support-filtered categories from a 79-category raw label space.

**What changes when the corpus changes:** vocabulary size and sparsity increase; label granularity moves from 6 balanced categories to 17 support-filtered Reuters categories; topic names must be derived from top terms (`--auto-labels`) because Reuters has no single clean editorial label; publisher and temporal conclusions are disabled for Reuters because it has one publisher and derived dates.

---

## 🧭 What Changed, Problems Faced & How They Were Solved

| Problem | Symptom | Resolution | Verification |
|---|---|---|---|
| Compliance review: synthetic and genuine corpora were easy to conflate | A reader could mistake the 6,000-article benchmark for Reuters or Kaggle data | Added a source/attribution register with NLTK/UCI/Kaggle links, the Reuters research-only licence, the RSS publisher-copyright note, both SHA-256 hashes and an explicit “what is genuine vs synthetic” statement | `README.md` dataset section; `PROJECT_REPORT.md` §2; `data/real_news/provenance.json` |
| Dashboard filters were only smoke-tested on the default view | A selector could crash on interaction without the test suite noticing | Ran 18 section × mode checks, 24 legacy view × corpus runs and 12 filter interactions (all 0 exceptions); fixed the idempotency bug in the topic selector; strengthened the committed dashboard test | `docs/DASHBOARD_VERIFICATION.md`, `docs/screenshots/`, `tests/test_dashboard.py`, `tests/test_hybrid_dashboard.py` |
| LDA cluster IDs were being read as stable topic names | Charts/report could show a label attached to the wrong cluster after a re-run | Labels are assigned post-hoc from each cluster's majority `category`; `label_mode = majority-category`; cluster IDs remain model artifacts, labels are descriptive | `data/pipeline_analytics_summary.json` metadata; 14 unique charts and 1 consolidated dashboard regenerated; 250 tests |
| Publisher shares were over-interpreted as editorial bias | A synthetic corpus with category assigned independently of publisher produced apparent "specialization" | Documented as a **null validation check**; deviations reported, no bias claim | `publisher_distribution` + `visualizations/publisher_topic_heatmap.png` |
| Sentiment numbers drifted after the label fix | Old values no longer matched the regenerated topic assignment | Recomputed VADER means by topic and overall; all report/deck/dashboard values updated from the JSON | Markets +0.337, AI +0.568, Clinical +0.558, Grid +0.787, Quantum −0.028, overall +0.4543 |
| Streamlit sidebar contrast bug (white sidebar + transparent blue-highlighted text) | Mixing `#F8FAFC` white sidebar CSS inside dark-mode Streamlit made sidebar controls invisible unless highlighted | Added `.streamlit/config.toml` (`base="dark"`), unified Obsidian Dark CSS across sidebar and all legacy views, styled tech-stack pill chips, and added shared `style_plotly()` helper | Headless `AppTest` executes all 12 legacy views across both corpora with 0 exceptions |
| Duplicate charts & bloated notebook gallery blobs | 3 duplicate `notebook_*.png` files (3.41 MB) and 4.11 MB raw PNG blobs inside `.ipynb` | Removed redundant `notebook_*.png` saves (`17 -> 14` unique charts), compressed inline gallery previews, deleted temp lock/scratch files, and added missing `[Markdown -> Code]` headers for every section | Re-executed notebook size <1 MB; 14 unique 300-DPI PNGs in manifest |
| Spark MLlib 2-point CV grid capped Reuters at 91.26% | Regularization grid `{0.0, 0.1}` missed lighter optimal penalty | Expanded 3-fold `CrossValidator` grid to `{0.01, 0.05, 0.1, 0.5}`, selecting `regParam=0.01` (`0.9265` val F1) and reaching **0.9257** held-out accuracy (**0.8411** macro-F1) | `data/spark_ml_pipeline_metrics.json`, 5 Spark MLlib tests passing |
| Required Spark MLlib stages were missing | Rubric required `StringIndexer`, `OneHotEncoder`, `StandardScaler`, `VectorAssembler`, `Pipeline`, `LogisticRegression`, predictions | Added explicit `build_spark_ml_pipeline()` + `run_spark_ml_pipeline()` and `--spark-ml`/`--all` CLI; dual-corpus metrics, prediction CSV, and 3-fold `CrossValidator` | `data/spark_ml_pipeline_metrics.json`, `data/spark_ml_predictions_sample.csv`, 5 tests |
| Analytics stopped at description | No specificity, trend, pattern, statistical or prescriptive evidence | Added `src/analytics_intelligence.py` computing all layers from the committed Parquet/summaries; new Streamlit view and three static figures | `data/analytics_intelligence.json`, `data/real_news/analytics_intelligence.json`, 5 tests |
| Windows Spark path/Java & streaming CI test timing issues | `ModuleNotFoundError: src` on direct runs; streaming test skipped before generator step in CI | Added project-root `sys.path` bootstrap, `SPARK_LOCAL_IP=127.0.0.1`, `PYSPARK_PYTHON=sys.executable`; bundled a Windows-only `winutils` shim gated by `os.name == "nt"`; reordered `run_all.py` so tests run last | CI green; `python tests/run_tests.py` passes 250/250 |
| Clean CI checkout rebuilt Command Center without ATN rows and failed Streamlit ATN AppTests | `run_all.py --force` regenerated `dashboard/command_center.html` with 11 topics / 24 months, and tests raised `FileNotFoundError: data/analytical/atn_sample.parquet` because the 53.3 MB measured analytical Parquet/model layer is git-ignored | Published the measured layer as the pinned public GitHub Release asset `atn-analytical-v1`; added `scripts/fetch_atn_analytical.py` (archive + per-file SHA-256 verification, no-clobber default, `--force` opt-in); `ci.yml` runs it before `run_all.py` and `run_all.py` invokes it automatically when the layer is missing. Also pinned `src/generate_sample_data.py` to LF line endings (`lineterminator="\n"`) so `--force` regeneration matches the committed SHA-256 on every OS | Clean-checkout provisioning (`--force` regression included) and `python tests/run_tests.py` pass 250/250 with 3,510 rows / 21 topics / 75 months |

---

## ✅ Course Requirement Verification (PDF checklist)

**Project scale rating: Level 5 / 5 — Capstone / Portfolio-grade · 9/9 requirement groups · 100/100 weighted coverage.** The PDF lists required components but no numeric scale; this is an evidence-based internal self-assessment, not an official grade. The project is **large / hybrid batch + live**: 73,105 model-labelled records including the 55,872-row All the News 2.1 sample, a 50,000-row scale benchmark, Spark batch + Structured Streaming, exact Linear SHAP model evidence, 250 tests, Cloudflare HTTPS sharing, and four public URLs. Full matrix: [`docs/REQUIREMENTS_COMPLIANCE.md`](docs/REQUIREMENTS_COMPLIANCE.md).

| Course requirement | Score | Status | Where it is satisfied | Evidence |
|---|---:|:---:|---|---|
| Team of 5–7 students | 5/5 | ✅ 7 members | Roster with roles and student IDs | `README.md` §Team, `PROJECT_REPORT.md` §1 |
| 1. Data collection + documented source | 10/10 | ✅ | 5,947 unique synthetic benchmark rows, 10,590 unique Reuters-21578 wire rows via NLTK, 521-article live RSS snapshot; source/attribution/licence register separates genuine from synthetic | `README.md` dataset table, `PROJECT_REPORT.md` §2, `data/real_news/provenance.json` (source, licence, SHA-256) |
| 2. Data preprocessing + missing values | 10/10 | ✅ | Schema enforcement, regex/HTML/URL cleaning, author fallback, deterministic date imputation | `src/spark_pipeline.py`, `src/ingest_kaggle_real.py`, `data/date_imputation_report.json` |
| 3. Apache Spark / PySpark used meaningfully | 20/20 | ✅ | 7-stage DataFrame pipeline + Stage-4b LDA CV with filters/aggregations, Spark SQL queries (notebook §9), MLlib LDA + logistic regression | `src/spark_pipeline.py`, `notebooks/News_Article_Analysis_Pipeline.ipynb` |
| 4. EDA + meaningful patterns | 10/10 | ✅ | 14 publication charts, trending topics, pattern discovery, non-parametric tests | `visualizations/`, `data/analytics_intelligence.json` |
| 5. Project-specific analysis / ML + evaluation | 15/15 | ✅ | LDA topic model + unsupervised 3-fold CV, VADER sentiment, logistic regression with supervised 3-fold CV, forecast evaluation, scale benchmark | `data/spark_ml_pipeline_metrics.json`, `data/temporal_forecast_evaluation.json` |
| 6. Interactive dashboard | 10/10 | ✅ | 10 main sections (21 configured views across 10 sections) across Historical/Live/Combined + one consolidated offline Command Center | `src/dashboard.py`, `dashboard/command_center.html` |
| Dashboard: title/description, KPIs, filters, findings, model results | 5/5 | ✅ | Every view carries a title/description, KPI cards, sidebar/corpus filters, findings and model metrics | Streamlit app, Command Center, public Pages site |
| Final deliverables: code/notebook, dataset, dashboard, report, deck, README | 15/15 | ✅ | All six present and linked | Table below |
| **Weighted total** | **100/100** | **✅ 9/9 groups** | **Level 5/5 — Capstone/Portfolio (self-assessed; not an official grade)** | [`docs/REQUIREMENTS_COMPLIANCE.md`](docs/REQUIREMENTS_COMPLIANCE.md) |

| Final deliverable | Location |
|---|---|
| Source code / notebook | `src/`, `notebooks/News_Article_Analysis_Pipeline.ipynb` |
| Dataset + attribution | `data/raw_news_articles.csv`, `data/real_news/raw_news_articles_real.csv`, `data/real_news/provenance.json` |
| Interactive dashboard | `src/dashboard.py`, `dashboard/index.html` |
| Concise report | `PROJECT_REPORT.md`, `PROJECT_REPORT.docx` |
| Presentation/demo | `presentation/News_Article_Analysis_Presentation.pptx`, `presentation/slide_deck_outline.md` |
| Setup/run instructions | This README, `EXECUTION_GUIDE.md`, `run_all.py` |

---

## 🚀 Comprehensive Execution Guide

> **All-in-one runbook:** [`EXECUTION_GUIDE.md`](EXECUTION_GUIDE.md) covers every component in execution order - data generation, MapReduce, both Spark pipelines, Hadoop ecosystem, MongoDB, dashboards, Streamlit, Docker, tests, artifacts and troubleshooting - with copy-paste commands and expected outputs. The sections below are the quick-reference version.

### Prerequisites & System Requirements
- **Python**: Version `3.10` or higher (`3.13` tested and verified).
- **Java Runtime**: OpenJDK 17 (Docker runtime; 11+ supported; required by PySpark).
- **Core Dependencies**: Install all required libraries in one command:
  ```powershell
  pip install -r requirements.txt
  ```
  For byte-for-byte reproducibility, install the pinned lock file instead: `pip install -r requirements.lock.txt`. Optional environment overrides (Mongo URI, Spark master/memory, Kaggle credentials) are documented in `.env.example`; every variable has a safe default.

> **Fresh clone note:** the canonical raw datasets (`data/raw_news_articles.csv`, `data/real_news/raw_news_articles_real.csv`), the live RSS snapshot (`data/real_news/live_rss_articles.csv`), the live Parquet sink (`data/live/processed_parquet/`), the Word report, the consolidated offline Command Center and the light ATN JSON evidence are **committed**, so the project is inspectable immediately. Large *regenerable* intermediates - the historical Parquet lakehouses, MongoDB offline collections, simulated HDFS block files, Hadoop staging/spool files, Spark checkpoints, the 5.30 GB raw ATN mirror and the git-ignored ATN `data/analytical/*.parquet` sample/section-model files - are intentionally excluded from Git. The measured 53.3 MB ATN analytical layer is published as a pinned GitHub Release asset (`atn-analytical-v1`, <https://github.com/OmarHanii-bit/News-Article-Analysis-and-Topic-Extraction/releases/tag/atn-analytical-v1>): run `python scripts/fetch_atn_analytical.py` (also invoked automatically by `run_all.py` when missing) to download and SHA-256-verify it into `data/analytical/`, or extract it from the portable submission ZIP (`scripts/build_submission_zip.py`). It can also be regenerated from the Hugging Face mirror with `python src/atn_integration.py` then `python src/atn_analytics.py --rebuild-sample` (see `docs/ALL_THE_NEWS_INTEGRATION.md`). Materialize remaining lakehouses with `python run_all.py` (or the individual stages below) before running the full test suite. Tests that depend on absent artifacts report as **skipped**, and the runner fails if fewer than the 250-test floor actually *execute* (the suite currently contains 250 tests across 24 modules).

---

### Quick start (fresh clone, copy-paste)

```powershell
git clone https://github.com/OmarHanii-bit/News-Article-Analysis-and-Topic-Extraction.git
cd "News-Article-Analysis-and-Topic-Extraction"
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt

# 1) Reproduce every artifact (synthetic + Reuters + live seed + dashboards + report/deck + 250 tests)
#    The missing ATN analytical Parquet layer is fetched automatically from
#    the pinned GitHub Release asset (checksum verified) before generation.
python run_all.py

# 2) Launch the interactive dashboard (or expose live HTTPS via Cloudflare Tunnel)
streamlit run src/dashboard.py
python scripts/start_cloudflare_tunnel.py
```

Expected: `run_all.py` prints 16 step banners (0–15) and ends with a **250 passed** test summary; Streamlit opens at `http://localhost:8501` (or `https://<random>.trycloudflare.com` via `start_cloudflare_tunnel.py`). A full run takes roughly 5–10 minutes on a laptop (the two Spark runs dominate). If PowerShell blocks the virtual-environment activation script, run `Set-ExecutionPolicy -Scope Process Bypass` once in that shell. The live collection step is offline by default; use `python run_all.py --live` to refresh genuine RSS feeds, or `python src/ingest_live_rss.py` followed by `python src/streaming_news_pipeline.py` for the explicit two-step path.

**Dataset preparation.** The Reuters/live/synthetic corpora are committed, so no download is required to grade. The complete All the News 2.1 mirror is multi-gigabyte and excluded from Git; fetch it with one command (idempotent):

- **Synthetic (6,000):** `python src/generate_sample_data.py` regenerates `data/raw_news_articles.csv` with seed 42.
- **Reuters (10,712):** `python -c "import nltk; nltk.download('reuters')"` then `python src/ingest_real_news.py --source reuters --output data/real_news/raw_news_articles_real.csv` re-fetches the genuine NLTK corpus. The committed CSV is used by default.
- **All the News 2.1 (2,688,878):** `python scripts/fetch_atn_analytical.py` materializes the git-ignored measured 53.3 MB analytical layer (55,872-row sample, VADER scores, NMF topics, test predictions, section model) from the pinned GitHub Release asset with archive + per-file SHA-256 verification. To rebuild from source instead, `python src/profile_all_the_news_hf.py --download` fetches the 36 raw Parquet files into `data/raw/all_the_news_hf/`, then `python src/atn_integration.py` builds the compact five layers and `python src/atn_analytics.py --rebuild-sample` resolves sample text and regenerates model evidence. Raw files are never committed.
- **Optional Kaggle adapter:** `python src/ingest_kaggle_real.py --input <all-the-news.csv> --output data/real_news/kaggle_news.csv --limit 50000` normalizes a user-supplied Kaggle CSV; no Kaggle file is committed or used for reported metrics.

### Method 1: One-Click Master Pipeline Orchestrator (Recommended)

To execute the entire end-to-end data engineering and analytics pipeline automatically:

#### Via Terminal / PowerShell:
```powershell
python run_all.py
```

#### Via Windows File Explorer:
Double-click `run_all.bat`.

> **Disk footprint:** a full run creates ~40 MB of simulated HDFS/Sqoop/Flume/Pig/ZooKeeper state for the local stack. `run_all.py` removes that regenerable runtime automatically when it finishes; committed summaries, command logs and query results are untouched. Use `python run_all.py --keep-runtime` to preserve the state for inspection, or `python run_all.py --clean-only` to clean an existing run. The delivered repository is **~41.7 MB including packed Git history** (30.4 MB working tree + 11.3 MB reachable-history bundle) — under the 50 MB limit — after the consolidation of the two 5 MB Plotly exports; regenerable Parquet/HDFS/checkpoint state is ignored. The separate portable submission ZIP is larger (~68 MiB) because it intentionally includes the incompressible analytical Parquet sample; the 50 MB gate applies to the repository, not that ZIP.

#### What Happens Under the Hood:
| Stage | Operation | Module | Key Output / Verification |
| :---: | :--- | :--- | :--- |
| **0** | **Pre-Flight Health Check** | Native Python / OS | Validates Python, Java JDK, and all core packages |
| **1** | **Dataset Generation & Verification** | `src/generate_sample_data.py` | Validates 6,000 full-text articles in `data/raw_news_articles.csv` |
| **2** | **Hadoop Streaming MapReduce** | `src/mapreduce/run_mapreduce_local.py` | Extracts 2,255 terms & bigrams into `data/mapreduce_term_counts.tsv` |
| **3** | **PySpark Distributed Processing** | `src/spark_pipeline.py` | Cleaning, VADER sentiment, MLlib LDA + **Stage 4b 3-fold LDA CV**, Parquet lakehouse (`data/processed_parquet/`) |
| **4** | **Hadoop Ecosystem Stack** | `src/hadoop/run_hadoop_ecosystem.py` | Runs the 9-module Hadoop ecosystem stack (HDFS/YARN/MapReduce/Hive/HBase/Pig/Sqoop/Flume/Oozie/ZooKeeper) → `data/hadoop_ecosystem/` |
| **5** | **Real-World Corpus Re-Run** | `src/ingest_real_news.py` + `src/spark_pipeline.py` | Ingests 10,712 real Reuters articles → `data/real_news/` lakehouse + summary |
| **6** | **Live Multi-Publisher RSS** | `src/ingest_live_rss.py` | Appends new genuine BBC / NYT / NPR articles; 521-row snapshot includes 30 retained CBS rows, with provenance (offline seed by default, `--live` to refresh) |
| **7** | **Spark Structured Streaming** | `src/streaming_news_pipeline.py` | Genuine file-source `availableNow` query: clean, watermark dedup, VADER, topic inference, checkpoint and live Parquet sink |
| **8** | **Supervised Benchmarks** | `src/supervised_classifier.py --all` | Reuters sklearn benchmark + dual-corpus Spark MLlib Pipeline metrics and predictions |
| **9** | **Topic-Drift Monitoring** | `src/topic_drift_monitor.py` | Quarterly JSD/PSI stability evidence |
| **10** | **MongoDB NoSQL Ingestion** | `src/mongo_loader.py` | Ingests 3 collections & builds B-tree/text indexes (with offline JSON fallback) |
| **11** | **Visual Analytics & Intelligence Suite** | `src/visualize_analytics.py` + `src/analytics_intelligence.py` | Renders the six-chart publication suite/word clouds and computes specificity, trends, patterns, statistics, allocation and insights for both corpora |
| **12** | **Offline Command Center** | `src/build_command_center.py` | One consolidated dark-mode Intelligence Command Center (`dashboard/command_center.html`); the two old Plotly URLs are lightweight redirects |
| **13** | **PowerPoint Presentation Deck** | `src/generate_presentation_pptx.py` | Generates 16:9 widescreen 18-slide deck (`presentation/News_Article_Analysis_Presentation.pptx`) |
| **14** | **Report Export to Word** | `src/export_report_docx.py` | `PROJECT_REPORT.docx` regenerated from the Markdown source |
| **15** | **Automated Test Suite** | `tests/run_tests.py` | Executes 250 unit & integration tests with 0 failures |
| **16** | **Optional LDA k Sweep** | `src/lda_topic_selection.py` | Enabled with `--run-lda-sweep`; writes `data/lda_k_sweep.json` and the k-sweep chart |

> **Interactive Dashboard:** launch separately with `streamlit run src/dashboard.py` (see Method 2).

---

### Method 2: Launching the Interactive Web Dashboard Directly

If pipeline data has already been processed and you want to open the executive dashboard:

```powershell
streamlit run src/dashboard.py
```
- **URL**: `http://localhost:8501` (also reachable from phones/tablets on the same LAN)
- **Primary navigation (10 main sections)**:
  - **Data Mode** in the sidebar: **Historical** (full selected lakehouse: 6,000 synthetic or 10,712 Reuters), **Live** (521 genuine RSS rows), or **Combined** (6,521 or 11,233 rows with disjoint IDs). The separate Command Center embeds a 3,510-row historical sample; that is not the Historical mode.
  - **Overview**, **News Explorer**, **Topic Intelligence**, **Sentiment Analysis**, **News Trends**, **Source Intelligence**, **Dataset & Growth**, **Model Performance**, **Data Quality** and **Live Monitoring**. Sections with more than one view expose a **Section View** selector that preserves all 21 configured views.
  - **Live Monitoring** shows per-feed collection status, last successful collection, checkpoint/batch audit, duplicate-integrity count and recent negative-sentiment alerts. Auto-refresh is configurable (15/30/60/120 s) and can be toggled off.
  - **Dataset & Growth** adds verified corpus composition, month-over-month growth, trailing Z-scores (counts only), source activity and strict 500,000-cap evidence; **Data Quality** adds missing-value, duplicate, overlap, text-integrity, provenance and reproducibility evidence.
- **Retained views under the 10 sections**: Intelligence Command Center, Executive Overview, Topic Modeling & Keywords, Publisher Editorial Analysis, Temporal Trajectory, Analytics Intelligence, Article Explorer, Hadoop Ecosystem Stack, Architecture & 7-Member Team, Supervised ML & Drift Monitoring, Cross-Corpus Benchmark and Insights & What Next.
- **Shared analytics**:
  - Global KPI summary cards (Total Articles, Word Counts, Topics, Vocabulary).
  - **Corpus switcher**: synthetic benchmark (6,000 articles) ↔ real Reuters-21578 wire archive (10,712 articles), with the active `label_mode` shown live.
  - Dynamic topic volume filter and publisher distribution breakdown.
  - Interactive Plotly visuals throughout: sentiment box plots, semantic topic term treemaps, publisher × topic heatmaps, editorial-share bars and monthly trajectories (drag-to-zoom, hover tooltips, legend toggling).
  - Cross-publisher sentiment distributions and per-topic top TF-IDF keyword rankings.
  - **Hadoop Ecosystem Stack tab**: live execution evidence for the 9-module Hadoop ecosystem stack — HDFS block/replication stats and the logical × replication invariant, YARN capacity plan, and Hive/HBase/Pig/Sqoop/Flume/Oozie/ZooKeeper metrics.
  - **Cross-Corpus Benchmark view**: definitions and purpose of both corpora, the identical 11-stage Spark MLlib Pipeline side by side, **both 3-fold model-selection tracks** (supervised `CrossValidator` and Stage-4b unsupervised LDA CV), per-class Reuters F1, prediction samples, and a reproducible "why the scores differ" explanation.
  - **Analytics Intelligence view**: six tabs — the four-layer framework, trending topics with monthly trajectories, topic/source specificity, pattern discovery and statistical tests, resource optimization, and generated decision insights — all read from the committed `analytics_intelligence.json` artifacts.
  - Interactive full-text article search engine with sentiment badges.
  - Sidebar download of the consolidated Command Center plus the live RSS CSV for audit.

#### Streamlit verification (10 main sections · 21 configured views · ATN default · Obsidian Dark UI)

Configured cleanly via `.streamlit/config.toml` (`base="dark"`, obsidian black canvas `#060709`, panel `#0B0D10`, card `#101318`, hover `#151920`, borders `#1E232B`/`#323A46`, text `#F4F6F8`/`#9BA4B0`/`#687280`), typography (`Plus Jakarta Sans`, `Inter`, `JetBrains Mono` with tabular numbers), and shared `style_plotly()` helpers. All ten main sections render in all three baseline data modes with zero exceptions; the ATN workspace and every batch deep-dive remain available through the **Section View** selector.

| Primary section | Historical | Live | Combined |
|---|---|---|---|
| **Overview** | Full selected lakehouse (6,000 synthetic or 10,712 Reuters), batch KPIs | 521 RSS rows, collection status | 6,521 or 11,233 rows, source-labelled KPIs |
| **News Explorer** | Full-text search + filters | Latest live feed | Unified search across both |
| **Topic Analysis** | LDA/NMF posterior topics with synchronized Topic Inspector, Interactive Topic Breakdown, Volume by topic, clickable Share of corpus legend & Clear | Reused term-overlap/feed-category labels + synchronized topic selection | Side-by-side topic shares + cross-highlighted selection |
| **Sentiment Analysis** | VADER distribution by topic | Live sentiment + alerts | Combined distribution |
| **Model Performance** | Supervised/unsupervised metrics + Phase 2 leakage-safe results | Inference contract + drift | Both, clearly separated |
| **Data Quality** | Missing values, duplicates, overlap, hashes | Same verified corpus | Same verified corpus |
| **Dataset & Growth** | Corpus composition + cap evidence | Live growth, Z-scores, publication→ingestion lag | Both, separated by clock |
| **Live Monitoring** | — | Feed status, checkpoint, alerts | Live slice of the merged view |

> **Topic selection note:** Plotly pie traces emit `plotly_click`, not
> `plotly_selected`, so Streamlit `on_select` cannot receive a donut-slice click.
> The color-swatched **Share of corpus** legend under the donut is the supported
> clickable equivalent and drives the same synchronized selection; the donut
> itself remains a live display of the selected state.

| Batch deep-dive | What it shows & clarifies | Committed evidence | Verified |
|---|---|---|---|
| **Intelligence Command Center** | Dark command bar, 4 KPIs, bubble cluster map, 24m timeline, NER bars, article inspector | `build_command_center` payload, `hbase/news_articles.json` | ✅ |
| **Executive Overview** | Corpus KPIs, Red/Amber/Green triggers, topic bar/table, sentiment boxplot & scatter | `pipeline_analytics_summary.json`, `processed_parquet/` | ✅ |
| **Topic Modeling & Keywords** | Interactive topic selector, Dirichlet $\beta$ bar chart, drillable semantic term treemap | `topics`, `topic_summary` | ✅ |
| **Publisher Editorial Analysis** | Publisher × topic cross-tab, heatmap, normalized editorial share (null check vs single-source Reuters) | `publisher_distribution` | ✅ |
| **Temporal Trajectory** | Monthly multi-line topic trajectories across 24 months (flags Reuters deterministic-date caveat) | `temporal_trends` | ✅ |
| **Analytics Intelligence** | 6 sub-tabs: 4 analytics layers, trending momentum, specificity & lift, patterns & tests, 40h allocation, insights | `analytics_intelligence.json` (both corpora) | ✅ |
| **Article Explorer** | Multi-select publisher/topic filters, keyword search, most-confident table (corpus-specific scales) | `processed_parquet/` (active corpus) | ✅ |
| **Hadoop Ecosystem Stack** | 9-service metrics, HDFS $3\times$ invariant check, YARN capacity plan, Hive/HBase/Pig/Sqoop/Flume/Oozie/ZK | `data/hadoop_ecosystem/hadoop_ecosystem_summary.json` | ✅ |
| **Architecture & 7-Member Team** | End-to-end ASCII blueprint + 7-member responsibility matrix (student IDs excluded from UI per brief) | Verified system specification | ✅ |
| **Supervised ML & Drift Monitoring** | Phase 2 leakage-safe Reuters (`92.69%`, macro-F1 `0.8356`), historical row-level harness, JSD/PSI drift, streaming sink | `phase2_evaluation.json`, `supervised_classification_metrics.json`, `spark_ml_pipeline_metrics.json`, `topic_drift_analysis.json` | ✅ |
| **Cross-Corpus Benchmark** | Definitions, purpose, why scores differ, 11-stage Spark MLlib chain, supervised + unsupervised 3-fold CV tables, per-class F1, predictions | `spark_ml_pipeline_metrics.json`, `spark_ml_predictions_sample.csv` | ✅ |
| **Insights & What Next** | Numeric threshold triggers → accountable owners → concrete operational actions | `PROJECT_REPORT.md §6.3`, computed KPIs | ✅ |
| Sidebar controls | Data Mode (`Historical` / `Live` / `Combined`), corpus switcher, live `label_mode`, 13 interactive tech toggle buttons + detail card + Clear, Command Center download, live RSS CSV download | `CORPORA` registry, `dashboard/command_center.html`, `data/real_news/live_rss_articles.csv` | ✅ |

The Streamlit app is a presentation layer over committed artifacts; it does not
invent numbers. Every KPI and chart is traceable to a JSON/CSV/Parquet file in
this repository. The ten-section × three-mode matrix, all 21 configured views
(including the all-ATN pass) and live screenshots are recorded in
[`docs/DASHBOARD_VERIFICATION.md`](docs/DASHBOARD_VERIFICATION.md). The hybrid
design and reliability contract are in
[`docs/HYBRID_ARCHITECTURE.md`](docs/HYBRID_ARCHITECTURE.md).

#### Static / Offline Command Center (no server required)
For a portable, self-contained deliverable that opens in any browser with **no Streamlit server and no internet connection**:

```bash
python src/build_command_center.py
```
- **Output**: `dashboard/command_center.html` (≈2.4 MB, 3,510 historical rows, 21 topics, 16 entities), published to GitHub Pages.
- **Legacy URLs**: `dashboard/interactive_dashboard.html` and `dashboard/interactive_dashboard_real.html` are now ~2 KB redirect pages, so the two old public links stay alive without shipping duplicate 5 MB Plotly bundles.
- **Contents**: cross-filtered topic map, brushable velocity timeline, entity sentiment, article feed and slide-over inspector; built-in Synthetic / Reuters / All the News 2.1 corpus filter. All values are computed from committed PySpark artifacts.
- **Mobile**: static HTML/CSS/JS with responsive breakpoints at 1180 px and 720 px; works on iOS Safari and Android Chrome without an app.

#### Intelligence Command Center (dark mode, cross-filtered)
A third static dashboard aimed at executive review and live demoing. It is built
from the committed PySpark summaries, HBase article records and raw corpora, and
embeds its JSON payload so the page works offline:

```powershell
python src/build_command_center.py
```

- **Output**: `dashboard/command_center.html` (≈2.4 MB, 21 topics, 3,510 article rows, 16 entities).
- **Layout**: sticky command bar (search, date range, source multi-select), four KPI cards with sparklines, a zoomable topic cluster map (60%), a brushable topic-velocity timeline with a sentiment ribbon (40%), top-entity sentiment bars, and a live article feed with a slide-over inspector.
- **Interaction**: every filter cross-filters the KPI cards, map, entity list and feed; clicking a bubble or an entity sets a filter chip; dragging the timeline brushes the date range; the article drawer highlights gazetteer entities inline and shows the dominant-topic LDA/NMF probability.
- **Provenance**: topic volume, sentiment, confidence and monthly series are measured PySpark/NMF outputs. Article topic assignments join the committed Parquet lakehouse on `article_id` and carry the Stage-5 `topic_label` / `topic_confidence` posterior (synthetic/Reuters) or the stored NMF dominant-topic weight (ATN) for **100% of the 3,510 embedded rows** (2,750 synthetic + 360 Reuters + 400 All the News 2.1 sample); `provenance.article_posteriors` records the coverage (3,110 LDA + 400 NMF, 0 keyword fallback). The named-entity gazetteer remains a documented display heuristic; the learned-term keyword path is retained only as a fallback for a checkout without the lakehouse (see the footer and `src/build_command_center.py`).

#### Publishing the dashboards
The **Publish Dashboards** workflow deploys `dashboard/` to GitHub Pages on every
push to `main`. See [`docs/SHARING.md`](docs/SHARING.md) for the public URL,
Streamlit Community Cloud, Docker and LAN options.

---

### Method 3: Executing the Interactive Jupyter Notebook

For an interactive, cell-by-cell walkthrough with embedded visualizations and markdown commentary:

#### Option A — In Visual Studio Code:
1. Open the file `notebooks/News_Article_Analysis_Pipeline.ipynb`.
2. Select your Python interpreter / kernel in the top-right corner.
3. Click **"Run All"** to execute all 38 cells sequentially, or step through individual code blocks.

#### Option B — In JupyterLab / Classic Notebook:
```powershell
jupyter notebook notebooks/News_Article_Analysis_Pipeline.ipynb
```

---

### Method 4: Running Individual Pipeline Stages Manually

Each component of the architecture can be run standalone from the project root:

| Step | Component | Command | Key Generated Artifact |
| :---: | :--- | :--- | :--- |
| **1** | **Generate Raw Data** | `python src/generate_sample_data.py` | `data/raw_news_articles.csv` (5.7 MB) |
| **2** | **MapReduce Aggregation** | `python src/mapreduce/run_mapreduce_local.py` | `data/mapreduce_term_counts.tsv` |
| **3** | **PySpark Distributed ML** | `python src/spark_pipeline.py` | `data/processed_parquet/`, `data/pipeline_analytics_summary.json` |
| **4** | **Hadoop Ecosystem Stack** | `python src/hadoop/run_hadoop_ecosystem.py` | `data/hadoop_ecosystem/` (HDFS · YARN · Hive · HBase · Pig · Sqoop · Flume · Oozie · ZooKeeper) |
| **5** | **Real-World Corpus Re-Run** | `python src/ingest_real_news.py --source reuters --output data/real_news/raw_news_articles_real.csv` then `python src/spark_pipeline.py --input-csv data/real_news/raw_news_articles_real.csv --output-parquet data/real_news/processed_parquet --output-json data/real_news/pipeline_analytics_summary.json --auto-labels` | `data/real_news/` (10,712-article lakehouse + summary) |
| **6** | **MongoDB NoSQL Load** | `python src/mongo_loader.py` | `data/mongodb_offline_collections/` |
| **7** | **Generate Charts (300 DPI)** | `python src/visualize_analytics.py` | `visualizations/*.png` (6 core charts; 14 unique assets total) |
| **8** | **Build Slide Deck** | `python src/generate_presentation_pptx.py` | `presentation/News_Article_Analysis_Presentation.pptx` (18 slides) |
| **9** | **Run Test Suite** | `python tests/run_tests.py` | 250 unit & regression test reports |
| **10** | **Build Offline Command Center** | `python src/build_command_center.py` | `dashboard/command_center.html` (consolidated, self-contained) |
| **11** | **Export Report to Word** | `python src/export_report_docx.py` | `PROJECT_REPORT.docx` (Markdown source left intact) |
| **12** | **Collect + Stream Live RSS** | `python src/ingest_live_rss.py` then `python src/streaming_news_pipeline.py` | `data/real_news/live_rss_articles.csv`, `data/live/processed_parquet/`, `data/live/live_status.json` |

---

### Method 5: Automated Test Suite & Quality Assurance

To independently verify all data contracts, schemas, and processing algorithms:

```powershell
python tests/run_tests.py
```

> **Windows note:** if the test runner prints an encoding error, run with `PYTHONIOENCODING=utf-8` (already fixed in `run_all.bat`).

The test runner validates 250 tests across 24 specialized test modules:
- `test_mapreduce.py`: Verifies HTML tag stripping, URL removal, entity decoding (`&amp;`), stopword purging, and bigram generation.
- `test_spark_schema.py`: Verifies PySpark `StructType` schema enforcement, null handling, VADER sentiment bounds $[-1.0, +1.0]$, and dominant topic indexing.
- `test_mongo_schema.py`: Verifies BSON document schema validity, field completeness, and index specifications.
- `test_data_integrity.py`: Data-driven verification of raw CSV row counts, Parquet partition structures (`year=*/month=*`), summary JSON invariants (`total_articles_processed` matches the lakehouse row count, `num_topics` matches the emitted topic list), slide-deck validity, and the real-corpus artifacts (`label_mode == "auto"`) when present.
- `test_hadoop_ecosystem.py`: Verifies all 9 ecosystem services executed without failure, HDFS block integrity ($\text{logical} \times 3 = \text{physical}$, $3\times$ replication, 3 live DataNodes, 0 missing blocks), cluster config files, ZooKeeper coordination, the Sqoop transfer, Flume ingestion, the HBase column-family store ($\ge 3$ families), Hive queries + result CSVs, Pig Latin ETL, and the Oozie workflow terminating `SUCCEEDED`.
- `test_dashboard.py`: Regression-tests the interactive layer — the three-corpus registry (All the News 2.1 default), the consolidated Command Center payload/HTML, the ATN intelligence contract, the redirect pages, the HDFS-invariant ecosystem panel, and headless `AppTest` runs across the ten main sections and all 21 configured views under both the ATN and synthetic corpora.
- `test_ingest_kaggle.py`: Exercises the external-dataset adapter (`src/ingest_kaggle_real.py`) — polymorphic column mapping onto the canonical 12-attribute schema, temporal decomposition, id namespacing and fallback, the mandatory full-text column contract, the $\ge 15$-word hygiene filter, chunked streaming across multiple chunks (index re-basing), the `--max-rows` cap, and the documented CLI flags end to end.
- `test_lda_topic_selection.py`: Held-out split determinism and k-selection/validation logic (Spark-free).
- `test_scale_benchmark.py`: Projection math, byte formatting, and JSON schema (offline).
- `test_temporal_forecast_eval.py`: Series construction, MAE/RMSE/MAPE, and time-split tests (offline).
- `test_supervised_classifier.py`: Reuters ground-truth split, metric bounds, artifact contract, and the dual-corpus Spark MLlib Pipeline (required stages, metrics, prediction sample, fit/predict).
- `test_live_rss_and_streaming.py`: Committed 521-row RSS snapshot, live Parquet sink, status/batch audit and alert integrity.
- `test_live_collector.py`: RSS parsing, append-only dedup by ID and normalised URL, retries/backoff, 429 handling, outage recovery, provenance and historical SHA-256 guards.
- `test_live_streaming.py`: Real local Spark `availableNow` query, cleaning, VADER/topic inference, checkpoint restart, idempotent sink, empty-batch safety and alerts.
- `test_hybrid_dashboard.py`: Ten sections × three data modes, ATN default-corpus startup, combined-count reconciliation, disjoint IDs, live status labels, auto-refresh controls and empty/error states.
- `test_all_the_news_hf_profile.py`: Five-layer ATN manifest, raw-row/byte invariants, per-file hashes and profile contract.
- `test_atn_integration.py`: ATN dedup/audit contracts, compact derived layers and one-full-text-copy storage evidence.
- `test_portability.py`: Windows/macOS/Linux execution contracts and iOS/Android viewport/responsive breakpoints.
- `test_topic_drift_monitor.py`: JSD/PSI maths, quarterly windows, and alert thresholds.
- `test_command_center.py`: Command Center payload contract, 21 topics, three-corpus union timeline, ATN feed rows and HTML build.

---

### Method 6: Docker Multi-Container Deployment

To deploy the entire environment inside isolated Docker containers (including a live MongoDB 7.0 database):

```bash
# Build and start all services in the background
docker-compose up --build -d

# View container status
docker-compose ps

# Access services:
# - Streamlit Web Dashboard: http://localhost:8501
# - Jupyter Lab Workspace:   http://localhost:8888
# - MongoDB NoSQL Database:  mongodb://localhost:27017

# Stop all services
docker-compose down
```

---

### Method 7: Ingesting Real-World External Datasets (Kaggle)

To process a user-supplied Kaggle news archive (for example *All the News 2.0*, whose published reference volume is ~2.69M rows; **no Kaggle file is bundled or required**):

```powershell
python src/ingest_kaggle_real.py --input path/to/all-the-news-2-1.csv --max-rows 100000 --chunk-size 10000
```
- Performs streaming, chunked reading to prevent memory exhaustion.
- Standardizes diverse publisher column names into the pipeline's schema.
- Emits clean CSV ready for immediate ingestion by PySpark and MapReduce.

### Method 8: Integrating All the News 2.1 (complete corpus)

The project integrates the **complete** Hugging Face redistribution of All the
News 2.1: 36 Parquet files, **2,688,878 rows**, 12 source columns and 5.30 GB.
The source is preserved byte-for-byte in `data/raw/all_the_news_hf/` and is
never sampled, truncated or overwritten. One bounded-memory PySpark pass
normalizes and hashes every row, writes an all-row dedup/quality audit to
`data/interim/atn_audit/` and a deduplicated metadata index to
`data/processed/atn_corpus/`. Article bodies stay only in the raw layer; the
analytical sample resolves capped text from raw with a Spark hash join.
Genuine and synthetic rows stay separated by `collection_source` and
`is_synthetic`.

```powershell
python -m pip install -r requirements.txt

# Download the complete mirror (idempotent, resumes partial downloads)
python src/profile_all_the_news_hf.py --download

# Build the five layers (raw/interim/processed/analytical/evidence)
python src/atn_integration.py

# Spark profile of every row + independent Spark aggregates
python src/profile_all_the_news_hf.py --from-parquet
python src/spark_pipeline.py --integrated-corpus

# Documented stratified sample -> VADER, NMF, classifier, SHAP, temporal checks
python src/atn_analytics.py --rebuild-sample
```

The complete full-corpus profile is written to `data/all_the_news_2_1_profile.json`.
In Streamlit, **All the News 2.1 (2.55M corpus · 55,872 sample)** is the
**default Active Corpus**: it renders provenance, quality evidence, word-count
buckets, filterable publication/year/section charts, the regenerated model
evidence (untouched test, confusion matrix, feature importance, exact linear
SHAP and temporal holdout), sentiment, topics and the highest trending article
per section from ATN artifacts. Full-corpus EDA covers every audited raw row
(2,688,878); only VADER/NMF/linear-SVM fitting uses the documented 55,872-row
sample recorded in `data/analytical/atn_sample_manifest.json`. The final ATN
classifier is SGD logistic (log-loss) with 0.8196 accuracy / 0.8131 macro-F1 on
**11,175 untouched group-disjoint test rows** (validation macro-F1 0.8142), and
the 2019-2020 temporal holdout scores 0.7568 accuracy / 0.7600 macro-F1.
Topic intelligence is generated by `src/atn_intelligence.py`
(`data/analytical/atn_intelligence.json`, same contract as the synthetic /
Reuters payloads plus ATN-specific pattern discovery, resource evidence and
decision triggers).
Source links: [Hugging Face mirror](https://huggingface.co/datasets/Tooaaan/all-the-news-2-1-Component-one)
and [archived Components.one dataset page](https://web.archive.org/web/20210416001405/https://components.one/datasets/all-the-news-2-news-articles-dataset/).
The full contract and provenance record are in
[`docs/ALL_THE_NEWS_INTEGRATION.md`](docs/ALL_THE_NEWS_INTEGRATION.md).

Model Evidence is available under **Model Performance** for the Reuters
ground-truth evaluation. It includes validation comparisons, untouched-test
metrics and confusion evidence, global and local exact linear SHAP, selected
hyperparameters, and time-shift checks. These Reuters results are not presented
as All the News 2.1 model results.
