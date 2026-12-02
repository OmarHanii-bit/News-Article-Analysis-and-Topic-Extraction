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
| **Presentation** | [`presentation/News_Article_Analysis_Presentation.pptx`](presentation/News_Article_Analysis_Presentation.pptx) | 17-slide, 7-speaker defense deck |
| **Live dashboards** | [Public site](https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/) · `streamlit run src/dashboard.py` | 12-view Streamlit app + 3 offline HTML dashboards |
| **Reproduction** | [`EXECUTION_GUIDE.md`](EXECUTION_GUIDE.md) | Copy-paste runbook for every stage |
| **Submission manifest** | [`SUBMISSION_MANIFEST.md`](SUBMISSION_MANIFEST.md) | PDF deliverable map and final compliance checklist |

> **Authenticity:** the 10,712-article Reuters-21578 corpus is genuine wire text; the 6,000-article benchmark is synthetic and labelled as such everywhere. Source links, licences and SHA-256 hashes are in [Dataset provenance](#-real-reuters-21578-vs-synthetic-benchmark) and `data/real_news/provenance.json`.

---

## 📋 Project Summary

This directory represents the **single, unified, and complete Big Data project deliverable**. It integrates all foundational baseline implementations (data synthesis, Hadoop MapReduce, PySpark distributed engine, MongoDB NoSQL, Snappy Parquet lakehouse) together with all advanced production capabilities: **the 9-module Hadoop ecosystem stack** (HDFS, YARN, MapReduce, Hive, HBase, Pig, Sqoop, Flume, Oozie, ZooKeeper), a **dual-corpus design** (6,000-article synthetic benchmark + 10,712-article real Reuters wire corpus), **both supervised and unsupervised cross-validation inside the production Spark MLlib workflows**, probabilistic LDA-posterior article labels in every dashboard, one-click orchestrators, an automated **130-test** suite, a 17-slide PowerPoint deck, a held-out temporal forecast evaluation (`src/temporal_forecast_eval.py`), a measured 50,000-article scale benchmark (`src/scale_benchmark.py`), streaming Kaggle ingestion, and Docker multi-container deployment.

---

## 🌐 Public Dashboards (no server required)

The three static dashboards are published from `dashboard/` by the
**Publish Dashboards** GitHub Actions workflow:

| Dashboard | Public link | What it shows |
|---|---|---|
| **Intelligence Command Center** | [command_center.html](https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/command_center.html) | Dark-mode topic clusters, brushable velocity timeline, entity sentiment, cross-filtered feed and slide-over article inspector |
| **Synthetic benchmark** | [interactive_dashboard.html](https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/interactive_dashboard.html) | Ten offline Plotly figures (seven core + three analytics-intelligence) for the 6,000-article synthetic benchmark corpus |
| **Reuters wire** | [interactive_dashboard_real.html](https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/interactive_dashboard_real.html) | The same ten figures for the 10,712-article real corpus |

Landing page: **https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/**

If the link is not live yet, set **Settings → Pages → Source: GitHub Actions** once
and re-run the workflow. Full instructions for Pages, Streamlit Community Cloud,
Docker and LAN sharing are in [`docs/SHARING.md`](docs/SHARING.md).

---

## 👥 7-Member Collaborative Engineering Team

| Member | Name | Student ID | Role | Primary Responsibility & File Ownership |
| :---: | :--- | :---: | :--- | :--- |
| **1** | **Omar Hani** | **692400470** | **Project Lead & Solutions Architect** | End-to-end architecture blueprint, 5Vs scoping, Kaggle ingestion adapter (`src/ingest_kaggle_real.py`), `README.md`, `PROJECT_REPORT.md` |
| **2** | **Mohammed Hossam** | **602400713** | **Hadoop Ecosystem & MapReduce Specialist** | HDFS storage design ($128\text{ MB}$ blocks, $3\times$ replication), full Hadoop ecosystem layer (`src/hadoop/`), Hadoop Streaming mapper & reducer (`src/mapreduce/`) |
| **3** | **Yasmine Mohamed** | **692400546** | **PySpark Distributed Engineer** | PySpark 7-stage pipeline + Stage 4b unsupervised LDA cross-validation, YARN cluster configuration, explicit `StructType` schema enforcement, Parquet lakehouse (`src/spark_pipeline.py`) |
| **4** | **Shehab Osama** | **692400743** | **NLP, Sentiment & Machine Learning Scientist** | Distributed TF-IDF vectorization, PySpark MLlib LDA + k-sweep/3-fold unsupervised CV, VADER sentiment UDF, Spark MLlib logistic-regression pipeline with 3-fold supervised `CrossValidator` (`src/supervised_classifier.py`, `src/lda_topic_selection.py`) |
| **5** | **Mohamed Ibrahim** | **692300381** | **NoSQL & MongoDB Specialist** | MongoDB polymorphic document modeling, BSON schema design, compound B-tree & text search indexes, aggregation pipelines (`src/mongo_loader.py`) |
| **6** | **Mohamed Magdi** | **692400704** | **Visualization & Dashboards Lead** | Publication-quality chart generator ($300\text{ DPI}$), semantic word cloud grids, 12-view Streamlit dashboard, LDA-posterior-joined Command Center + static HTML dashboards, GitHub Pages (`src/dashboard.py`, `src/build_command_center.py`, `src/build_interactive_dashboard.py`) |
| **7** | **Mazen Salem** | **692400708** | **QA, Benchmarking & Presentation Lead** | Automated 130-test suite, scale benchmark, temporal forecast evaluation, topic-drift monitoring, 17-slide PowerPoint deck, CI/Pages verification (`tests/`, `presentation/`, `.github/workflows/`) |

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
├── .github/workflows/ci.yml           # GitHub Actions: compile, regenerate, run 130 tests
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
│   │   └── provenance.json            # Full provenance: source, licence, counts, sha256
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
│   ├── ingest_live_rss.py             # Live multi-publisher RSS ingestion (NYT, BBC, CBS, NPR)
│   ├── spark_pipeline.py              # 7-stage PySpark pipeline + Stage 4b unsupervised LDA CV (corpus-agnostic CLI)
│   ├── streaming_news_pipeline.py     # PySpark Structured Streaming engine & breaking news alerting
│   ├── supervised_classifier.py       # Reuters sklearn benchmark + Spark MLlib Pipeline (dual-corpus)
  ├── analytics_intelligence.py      # Specificity, trends, patterns, tests, allocation, insights
│   ├── topic_drift_monitor.py         # MLOps concept drift monitoring (Jensen-Shannon & PSI)
│   ├── lda_topic_selection.py         # Reproducible k sweep (data/lda_k_sweep.json; knee selects k=3, production keeps k=6)
│   ├── temporal_forecast_eval.py      # Held-out 2024->2025 topic-volume forecast (baseline vs trend)
│   ├── scale_benchmark.py             # Chunked 50k-article throughput benchmark + labelled projection
│   ├── viz_palette.py                 # Shared topic color palette across Matplotlib/Plotly/Streamlit
│   ├── generate_architecture_diagram.py # Headless renderer -> presentation/architecture.png (300 DPI)
│   ├── mongo_loader.py                # MongoDB NoSQL loader with compound/text indexes
│   ├── visualize_analytics.py         # 6-chart publication visualization suite (300 DPI)
│   ├── generate_presentation_pptx.py  # 17-slide PowerPoint deck generator (python-pptx)
│   ├── dashboard.py                   # Interactive Streamlit executive web dashboard
│   ├── build_interactive_dashboard.py # Self-contained offline Plotly HTML dashboard generator
│   ├── build_command_center.py        # Dark-mode Command Center dashboard builder (JSON payload + HTML)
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
│   ├── index.html                     # Dark landing page linking all three dashboards
│   ├── command_center.html            # Intelligence Command Center (self-contained, ~2 MB)
│   ├── command_center.template.html   # Source template (CSS/JS) for the Command Center builder
│   ├── interactive_dashboard.html     # Self-contained offline Plotly dashboard, synthetic corpus (5.0 MB)
│   ├── interactive_dashboard_real.html # Same dashboard for the real Reuters corpus (5.1 MB)
│   └── .nojekyll                      # Serve dashboard/ as-is on GitHub Pages
│
├── scripts/
│   └── reexecute_notebook.py          # Re-execute the notebook in place (nbconvert --execute --inplace)
│
├── docs/
│   ├── README.md                      # Documentation index and evidence map
│   ├── SHARING.md                     # GitHub Pages, Streamlit Cloud, Docker and LAN sharing
│   ├── DASHBOARD_VERIFICATION.md      # 12 views x 2 corpora, 12 filters, screenshots and regression
│   ├── screenshots/                   # Live Streamlit evidence (Command Center, LDA view)
│   └── SCALABILITY_AND_KAGGLE.md      # Proof-of-concept vs production scale; Kaggle ingest commands
│
├── tests/                             # Automated Test Suite (130/130 Passing)
│   ├── run_tests.py                   # Unified test runner
│   ├── test_mapreduce.py              # MapReduce regex, stopwords & bigram unit tests
│   ├── test_spark_schema.py           # StructType schema & VADER sentiment UDF tests
│   ├── test_mongo_schema.py           # BSON document integrity & indexing tests
│   ├── test_hadoop_ecosystem.py       # HDFS/YARN/Hive/HBase/Pig/Sqoop/Flume/Oozie/ZooKeeper tests
│   ├── test_dashboard.py              # Streamlit app + offline Plotly HTML dashboard regression tests
│   ├── test_data_integrity.py         # Dataset, Parquet, and asset integrity tests (data-driven)
│   ├── test_ingest_kaggle.py          # Kaggle adapter: column mapping, chunked streaming, CLI contract
│   ├── test_lda_topic_selection.py    # Held-out split determinism & k-selection/validation logic (Spark-free)
│   ├── test_scale_benchmark.py        # Projection math, byte formatting & JSON schema (offline)
│   ├── test_temporal_forecast_eval.py # Series construction, MAE/RMSE/MAPE & time-split tests (offline)
│   ├── test_supervised_classifier.py  # Reuters ground-truth split, metric bounds & artifact contract
│   ├── test_live_rss_and_streaming.py # RSS parsing, provenance and streaming alert/schema tests
│   ├── test_topic_drift_monitor.py    # JSD/PSI maths, quarterly windows & alert thresholds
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
    ├── News_Article_Analysis_Presentation.pptx # Widescreen 16:9 17-slide PowerPoint deck
    ├── architecture.png               # 300-DPI rendering of report §3.1 architecture blueprint
    ├── dashboard_screenshot.png       # 1600x1050 capture of the Streamlit executive dashboard
    ├── dashboard_screenshot.md        # Provenance & regeneration steps for the screenshot
    └── slide_deck_outline.md          # 17-slide speaking notes, demo runbook & 16 Q&A defense answers
```

> **Simulation vs. Production:** The `data/hadoop_ecosystem/**/real_cluster_commands.md` files and `hadoop_cli_commands.md` are **production-equivalent command templates**; the workload in this repository was executed locally via the Python simulation in `src/hadoop/`. No real Hadoop/Spark cluster was provisioned for validation. The commands document operating procedures that would apply on a real cluster, and the recorded `hdfs dfs` lines are emitted by the local simulation.

---

## 📊 Visual Analytics Gallery

Three of the seventeen 300 DPI charts in the gallery (`src/visualize_analytics.py` renders the six core charts) (the complete set is in [`visualizations/`](visualizations/), with the canonical inventory in `data/visualization_manifest.json`). These are static PNGs; the interactive, filterable versions of the same views are in the Streamlit dashboard (Method 2).

**Topic Volume Distribution — 6,000-article synthetic benchmark**

![Topic volume distribution across the LDA topics](visualizations/topic_volume_distribution.png)

**Temporal Topic Trajectories — monthly share per topic**

![Monthly topic share trajectories](visualizations/temporal_topic_trends.png)

**Publisher × Topic Heatmap — editorial concentration**

![Publisher by topic heatmap](visualizations/publisher_topic_heatmap.png)

> Run `streamlit run src/dashboard.py` for the fully interactive versions: drag-to-zoom sentiment box plots, semantic topic treemaps, the corpus switcher, analytics intelligence, and the Hadoop ecosystem evidence panel. The self-contained offline HTML files (`dashboard/interactive_dashboard.html`, `dashboard/interactive_dashboard_real.html`) reproduce ten Plotly figures, KPI cards, the decision and intelligence panels, but **do not** include the semantic treemaps or the corpus switcher — those exist only in Streamlit. The dark-mode [`dashboard/command_center.html`](dashboard/command_center.html) adds a cross-filtered topic map, entity bars and a slide-over article inspector; its Streamlit twin reads the payload island already embedded in `dashboard/command_center.html`, so the first paint is instant instead of rebuilding the 3,110-article feed. Start from the landing page `dashboard/index.html`, and see `presentation/architecture.png` for the rendered end-to-end architecture diagram (report §3.1).

---

## 🔬 Evaluation, Forecasting & Scale Evidence

Beyond descriptive dashboards, five reproducible experiments back the analytical claims:

- **Analytics intelligence (`src/analytics_intelligence.py`):** computes topic specificity and category purity, per-source profiles (including publisher HHI and effective-source count, with source-lift suppressed for the single-publisher Reuters corpus), three-month momentum against a nine-month baseline, pattern discovery (topic co-movement, source lift, term Jaccard), non-parametric statistics (Kruskal-Wallis, chi-square/Cramér's V, Spearman, bootstrap CIs), the descriptive → diagnostic → predictive → prescriptive framework, a transparent 40-hour review-capacity allocation, and generated decision insights for both corpora. Evidence: `data/analytics_intelligence.json`, `data/real_news/analytics_intelligence.json`; the Streamlit "Analytics Intelligence" view and both static HTML dashboards read these files directly.
- **Topic-count selection & unsupervised CV (`src/lda_topic_selection.py`, Stage 4b of `src/spark_pipeline.py`):** a k sweep over 3–12 with UMass coherence, held-out perplexity and topic overlap on a 438-term feature space. The statistical knee selects k=3; production retains k=6 for interpretability and cross-corpus comparability. A 3-fold cross-validation at the production k=6 gives **4.9332 ± 0.0058** held-out log perplexity on the synthetic corpus (folds 4.9287 / 4.9296 / 4.9414) and **7.2349 ± 0.0306** on Reuters (folds 7.2213 / 7.2060 / 7.2773), so the deployed topic count is stable across folds. The CV-inclusive pipeline runtime is **174.25 s** synthetic / **228.39 s** Reuters; the fit-only pre-CV baseline was **52.08 s** / **68.4 s**. Since 2026-12-03 the same CV runs as **Stage 4b of every production pipeline execution** and is written to `model_selection.unsupervised_cross_validation` in both summaries; the standalone sweep remains available for per-k selection evidence. Full reconciliation in `data/lda_selection_note.md`; chart `visualizations/lda_k_sweep.png`.
- **Held-out temporal forecast (`src/temporal_forecast_eval.py`):** strict 2024-train / 2025-test split comparing a naive persistence baseline against a fitted linear trend. Honest result: the naive baseline is stronger overall (macro MAE 10.03 vs 10.72), a defensible negative finding given only 24 monthly points and Reuters' derived dates. Metrics in `data/temporal_forecast_evaluation.json`; chart `visualizations/temporal_forecast_evaluation.png`.
- **Live RSS sentiment (`data/real_news/live_rss_sentiment.json`):** the same VADER function applied to the 289-article multi-publisher RSS sample yields mean **−0.0909** (95% CI −0.1463 to −0.0321): **140 negative, 112 positive, 37 neutral**, with publisher means from −0.1192 (CBS News) to +0.0008 (NPR News). This is the expected hard-news negativity skew; it is descriptive only because the feeds are unbalanced.
- **Scale benchmark (`src/scale_benchmark.py`):** a measured 50,000-article run at 10,108 rows/s (45 MiB CSV → 7.3 MiB Snappy Parquet), with a clearly labelled linear projection to 143k (~14 s) and 2.7M articles (~4.45 min). No Kaggle download was attempted (no credentials/client available). Details in `docs/SCALABILITY_AND_KAGGLE.md`; measurements in `data/scale_benchmark.json`.

Regenerate all evidence: `python src/analytics_intelligence.py --corpus all`, `python src/lda_topic_selection.py`, `python src/temporal_forecast_eval.py`, `python src/scale_benchmark.py`.

---

## 🚀 Production Extensions (Implemented)

Report §9.1 discloses the project's initial boundaries; §9.2 shows how five of them were closed with working, tested code:

- **Supervised ground truth (`src/supervised_classifier.py`):** 9,549 Reuters-21578 articles across 17 editorial categories → **92.57% test accuracy**, **0.8423 macro-F1**, **0.8515 5-fold CV macro-F1** (Linear SVM/SGD). Evidence: `data/supervised_classification_metrics.json`, `visualizations/supervised_model_comparison.png`, `visualizations/supervised_confusion_matrix.png`.
- **Required Spark MLlib Pipeline (`src/supervised_classifier.py --spark-ml`):** one explicit 11-stage `Pipeline` — `StringIndexer → RegexTokenizer → StopWordsRemover → CountVectorizer → IDF → StringIndexer → OneHotEncoder → VectorAssembler → StandardScaler → VectorAssembler → LogisticRegression` — trained on **both** corpora. Synthetic benchmark: **1.0000 accuracy / 1.0000 macro-F1** (template-separable correctness check). Real Reuters: **0.9257 accuracy / 0.8411 macro-F1 / 0.9250 weighted-F1** across 17 classes. A Spark MLlib `CrossValidator` (3 folds, `regParam ∈ {0.01, 0.05, 0.1, 0.5}`) selected `regParam=0.01` for Reuters with a **0.9265 mean validation F1** (synthetic: 1.0000); the held-out test split stayed untouched. Evidence: `data/spark_ml_pipeline_metrics.json`, `data/spark_ml_predictions_sample.csv`; five regression tests in `tests/test_supervised_classifier.py`.
- **Live multi-publisher RSS (`src/ingest_live_rss.py`):** 289 genuine articles from NYT, BBC, CBS and NPR with real RFC-822 timestamps and URLs. Evidence: `data/real_news/live_rss_articles.csv`, `data/real_news/live_rss_provenance.json`.
- **Structured Streaming (`src/streaming_news_pipeline.py`):** drop-folder micro-batches, schema validation, VADER scoring, breaking-news alerts at sentiment ≤ −0.35 and a checkpointed Parquet sink (`data/streaming_parquet/`).
- **Topic-drift monitoring (`src/topic_drift_monitor.py`):** quarterly Jensen-Shannon divergence and PSI over eight windows (max baseline JSD 0.0375, max quarter-over-quarter JSD 0.0650, max PSI 0.0113). Evidence: `data/topic_drift_analysis.json`, `visualizations/topic_drift_monitoring.png`.
- **Cluster IaC (`docker-compose-cluster.yml`):** 10 containers — NameNode, 3 DataNodes, YARN ResourceManager, 2 NodeManagers, Spark master, 2 workers and MongoDB.

Reproduce them with `python src/supervised_classifier.py --all`, `python src/ingest_live_rss.py`, `python src/streaming_news_pipeline.py` and `python src/topic_drift_monitor.py`.

---

## 🔍 Real Reuters-21578 vs Synthetic Benchmark

### Source, attribution & licensing (read before grading)

| Dataset | Authenticity | Source / how to obtain | Attribution & licence | Committed evidence |
|---|---|---|---|---|
| **Synthetic benchmark — 6,000 articles** | **Synthetic. Not Reuters and not Kaggle data.** Generated by our own template synthesizer | `src/generate_sample_data.py` (seed 42); 12-column schema modeled on Kaggle's *All the News* | Project code is MIT; no third-party article text is included | `data/raw_news_articles.csv` (SHA-256 `5b404997…41ca6b2`), 6,000 rows |
| **Reuters-21578 — 10,712 articles** | **Genuine Reuters newswire text** | NLTK `reuters` corpus: <https://www.nltk.org/nltk_data/> (original archive: <https://kdd.ics.uci.edu/databases/reuters21578/reuters21578.html>); ingested by `src/ingest_real_news.py` | Copyright Reuters Ltd.; free distribution **for research purposes only**. Cite “Reuters-21578, Distribution 1.0” | `data/real_news/provenance.json` (SHA-256 `0c89e155…34f9f6d1`), 10,712 rows |
| **Live RSS — 289 articles** | **Genuine headlines and RSS summaries** | Public RSS endpoints of NYT, BBC, CBS and NPR, acquired 2026-11-25 by `src/ingest_live_rss.py` | Publisher copyright; only headline + summary (~33 words/article) retained with the source URL; research/educational use | `data/real_news/live_rss_provenance.json`, `data/real_news/live_rss_articles.csv` |
| **Kaggle “All the News”** | **Reference schema only — no Kaggle file is committed or used at grading time** | <https://www.kaggle.com/datasets/snapcrack/all-the-news> (canonical; sign-in/availability varies); public CSV mirror: <https://github.com/hyunwookshin/all_news_dataset_kaggle> | Kaggle dataset terms; verify the licence on the dataset page before reuse | 12-column schema in `PROJECT_REPORT.md` §2.2; adapter `src/ingest_kaggle_real.py` |

**Authenticity statement.** Of the three corpora, only Reuters-21578 and the 289-article RSS sample contain genuine news text. The 6,000-article benchmark is synthetic and is labelled “Synthetic benchmark” in every report, dashboard and slide. No Kaggle data is redistributed; Kaggle is cited only as the schema reference.

### Definitions

| | Synthetic benchmark | Real Reuters-21578 wire |
|---|---|---|
| What it is | 6,000 full-text articles generated by `src/generate_sample_data.py` from a 12-column schema modeled on Kaggle's "All the News" | 10,712 genuine Reuters newswire documents acquired via NLTK; 9,549 retained across 17 categories with support ≥ 80 |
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
| Spark ML accuracy | 1.0000 | 0.9257 |
| Spark ML macro-F1 | 1.0000 | 0.8411 |
| Spark ML weighted-F1 | 1.0000 | 0.9250 |
| Supervised 3-fold CV best validation F1 | 1.0000 (`regParam=0.01`) | 0.9265 (`regParam=0.01`) |
| Unsupervised LDA 3-fold CV (k=6) | 4.9332 ± 0.0058 log perplexity | 7.2349 ± 0.0306 log perplexity |
| scikit-learn accuracy | n/a | 0.9257 |
| scikit-learn macro-F1 | n/a | 0.8423 |
| LDA topics | k=6, five dominant + one unused | k=6 auto-labelled topics |
| Mean sentiment | +0.4543 (99.15% confidence) | +0.2553 (95% CI +0.2453 to +0.2665) |

**Why accuracy moves from 100% (synthetic) to 92.57% (Reuters):** the synthetic generator uses category-specific templates, so the six classes are close to linearly separable; Reuters contains overlapping financial, commodity and corporate vocabulary, longer documents and a long tail of 79 categories (17 evaluated at `support >= 80`). The 100% result is a pipeline-correctness check, not a generalization claim. The **92.57% / 0.8411 macro-F1** Reuters result matches the independent scikit-learn benchmark (92.57% accuracy / 0.8423 macro-F1), providing strong independent verification of real-world performance.

**Cross-validation:** the same pipeline is tuned with a 3-fold Spark MLlib `CrossValidator` over `regParam ∈ {0.01, 0.05, 0.1, 0.5}` on the training split only. Reuters average validation F1 rises as regularization lightens (`0.8318` at `0.5`, `0.9117` at `0.1`, `0.9215` at `0.05`, **`0.9265`** at `0.01`), so `regParam=0.01` is refitted on the full training split and scored once on the held-out 1,843-article test split (**0.9257 accuracy / 0.8411 macro-F1**). Synthetic validation F1 is 1.0000 across all settings. Full supervised CV execution takes **39.32 s** (synthetic) and **35.94 s** (Reuters) reusing one `SparkSession`. The **unsupervised counterpart** is Stage 4b of the topic pipeline: 3-fold LDA CV at k=6 selects nothing (k is fixed for comparability) but quantifies stability as held-out log perplexity **4.9332 ± 0.0058** (synthetic) and **7.2349 ± 0.0306** (Reuters); both blocks are emitted into `spark_ml_pipeline_metrics.json` and shown side by side in the Streamlit Cross-Corpus view.

**What changes when the corpus changes:** vocabulary size and sparsity increase; label granularity moves from 6 balanced categories to 17 support-filtered Reuters categories; topic names must be derived from top terms (`--auto-labels`) because Reuters has no single clean editorial label; publisher and temporal conclusions are disabled for Reuters because it has one publisher and derived dates.

---

## 🧭 What Changed, Problems Faced & How They Were Solved

| Problem | Symptom | Resolution | Verification |
|---|---|---|---|
| Compliance review: synthetic and genuine corpora were easy to conflate | A reader could mistake the 6,000-article benchmark for Reuters or Kaggle data | Added a source/attribution register with NLTK/UCI/Kaggle links, the Reuters research-only licence, the RSS publisher-copyright note, both SHA-256 hashes and an explicit “what is genuine vs synthetic” statement | `README.md` dataset section; `PROJECT_REPORT.md` §2; `data/real_news/provenance.json` |
| Dashboard filters were only smoke-tested on the default view | A selector could crash on interaction without the test suite noticing | Ran 12 views × 2 corpora (24/24, 0 exceptions) and 12 filter interactions (0 exceptions); fixed the idempotency bug in the topic selector; strengthened the committed dashboard test | `docs/DASHBOARD_VERIFICATION.md`, `docs/screenshots/`, `tests/test_dashboard.py` |
| LDA cluster IDs were being read as stable topic names | Charts/report could show a label attached to the wrong cluster after a re-run | Labels are assigned post-hoc from each cluster's majority `category`; `label_mode = majority-category`; cluster IDs remain model artifacts, labels are descriptive | `data/pipeline_analytics_summary.json` metadata; 14 unique charts and 3 dashboards regenerated; 130 tests |
| Publisher shares were over-interpreted as editorial bias | A synthetic corpus with category assigned independently of publisher produced apparent "specialization" | Documented as a **null validation check**; deviations reported, no bias claim | `publisher_distribution` + `visualizations/publisher_topic_heatmap.png` |
| Sentiment numbers drifted after the label fix | Old values no longer matched the regenerated topic assignment | Recomputed VADER means by topic and overall; all report/deck/dashboard values updated from the JSON | Markets +0.337, AI +0.568, Clinical +0.558, Grid +0.787, Quantum −0.028, overall +0.4543 |
| Streamlit sidebar contrast bug (white sidebar + transparent blue-highlighted text) | Mixing `#F8FAFC` white sidebar CSS inside dark-mode Streamlit made sidebar controls invisible unless highlighted | Added `.streamlit/config.toml` (`base="dark"`), unified Obsidian Dark CSS across sidebar and all 12 views, styled tech-stack pill chips, and added shared `style_plotly()` helper | Headless `AppTest` executes all 12 views across both corpora with 0 exceptions |
| Duplicate charts & bloated notebook gallery blobs | 3 duplicate `notebook_*.png` files (3.41 MB) and 4.11 MB raw PNG blobs inside `.ipynb` | Removed redundant `notebook_*.png` saves (`17 -> 14` unique charts), compressed inline gallery previews, deleted temp lock/scratch files, and added missing `[Markdown -> Code]` headers for every section | Re-executed notebook size <1 MB; 14 unique 300-DPI PNGs in manifest |
| Spark MLlib 2-point CV grid capped Reuters at 91.26% | Regularization grid `{0.0, 0.1}` missed lighter optimal penalty | Expanded 3-fold `CrossValidator` grid to `{0.01, 0.05, 0.1, 0.5}`, selecting `regParam=0.01` (`0.9265` val F1) and reaching **0.9257** held-out accuracy (**0.8411** macro-F1) | `data/spark_ml_pipeline_metrics.json`, 5 Spark MLlib tests passing |
| Required Spark MLlib stages were missing | Rubric required `StringIndexer`, `OneHotEncoder`, `StandardScaler`, `VectorAssembler`, `Pipeline`, `LogisticRegression`, predictions | Added explicit `build_spark_ml_pipeline()` + `run_spark_ml_pipeline()` and `--spark-ml`/`--all` CLI; dual-corpus metrics, prediction CSV, and 3-fold `CrossValidator` | `data/spark_ml_pipeline_metrics.json`, `data/spark_ml_predictions_sample.csv`, 5 tests |
| Analytics stopped at description | No specificity, trend, pattern, statistical or prescriptive evidence | Added `src/analytics_intelligence.py` computing all layers from the committed Parquet/summaries; new Streamlit view and three static figures | `data/analytics_intelligence.json`, `data/real_news/analytics_intelligence.json`, 5 tests |
| Windows Spark path/Java & streaming CI test timing issues | `ModuleNotFoundError: src` on direct runs; streaming test skipped before generator step in CI | Added project-root `sys.path` bootstrap, `SPARK_LOCAL_IP=127.0.0.1`, `PYSPARK_PYTHON=sys.executable`; reordered `run_all.py` so tests run last and made streaming test self-healing | CI green; `python tests/run_tests.py` passes 130/130 |

---

## ✅ Course Requirement Verification (PDF checklist)

| Course requirement | Status | Where it is satisfied | Evidence |
|---|---|---|---|
| Team of 5–7 students | ✅ 7 members | Roster with roles and student IDs | `README.md` §Team, `PROJECT_REPORT.md` §1 |
| 1. Data collection + documented source | ✅ | 6,000-article synthetic benchmark, 10,712-article Reuters-21578 wire corpus via NLTK, 289-article live RSS sample; source/attribution/licence register separates genuine from synthetic | `README.md` dataset table, `PROJECT_REPORT.md` §2, `data/real_news/provenance.json` (source, licence, SHA-256) |
| 2. Data preprocessing + missing values | ✅ | Schema enforcement, regex/HTML/URL cleaning, author fallback, deterministic date imputation | `src/spark_pipeline.py`, `src/ingest_kaggle_real.py`, `data/date_imputation_report.json` |
| 3. Apache Spark / PySpark used meaningfully | ✅ | 7-stage DataFrame pipeline + Stage-4b LDA CV with filters/aggregations, Spark SQL queries (notebook §9), MLlib LDA + logistic regression | `src/spark_pipeline.py`, `notebooks/News_Article_Analysis_Pipeline.ipynb` |
| 4. EDA + meaningful patterns | ✅ | 14 publication charts, trending topics, pattern discovery, non-parametric tests | `visualizations/`, `data/analytics_intelligence.json` |
| 5. Project-specific analysis / ML + evaluation | ✅ | LDA topic model + unsupervised 3-fold CV, VADER sentiment, logistic regression with supervised 3-fold CV, forecast evaluation, scale benchmark | `data/spark_ml_pipeline_metrics.json`, `data/temporal_forecast_evaluation.json` |
| 6. Interactive dashboard | ✅ | 12-view Streamlit app + three self-contained HTML dashboards | `src/dashboard.py`, `dashboard/*.html` |
| Dashboard: title/description, KPIs, filters, findings, model results | ✅ | Every view carries a title/description, KPI cards, sidebar/corpus filters, findings and model metrics | Streamlit app, Command Center, public Pages site |
| Final deliverables: code/notebook, dataset, dashboard, report, deck, README | ✅ | All six present and linked | Table below |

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

> **Fresh clone note:** the canonical raw datasets (`data/raw_news_articles.csv`, `data/real_news/raw_news_articles_real.csv`), the Word report and all three offline HTML dashboards (including the Command Center) are **committed**, so the project is inspectable immediately. Large *regenerable* intermediates - the Parquet lakehouses, MongoDB offline collections, simulated HDFS block files, and Hadoop staging/spool files - are intentionally git-ignored; materialize them with `python run_all.py` (or the individual stages below) before running the full test suite. Tests that depend on absent artifacts report as **skipped**, and the runner fails if fewer than the 130-test floor actually *execute* (the suite currently contains 130 tests).

---

### Quick start (fresh clone, copy-paste)

```powershell
git clone https://github.com/OmarHanii-bit/News-Article-Analysis-and-Topic-Extraction.git
cd "News-Article-Analysis-and-Topic-Extraction"
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt

# 1) Reproduce every artifact (synthetic + Reuters + dashboards + report/deck + 130 tests)
python run_all.py

# 2) Launch the interactive dashboard
streamlit run src/dashboard.py
```

Expected: `run_all.py` prints 16 step banners (0–15) and ends with a **130 passed** test summary; Streamlit opens at `http://localhost:8501`. A full run takes roughly 5–10 minutes on a laptop (the two Spark runs dominate). If PowerShell blocks the virtual-environment activation script, run `Set-ExecutionPolicy -Scope Process Bypass` once in that shell.

**Dataset preparation.** Both raw corpora are committed, so no download is required to grade:

- **Synthetic (6,000):** `python src/generate_sample_data.py` regenerates `data/raw_news_articles.csv` with seed 42.
- **Reuters (10,712):** `python -c "import nltk; nltk.download('reuters')"` then `python src/ingest_real_news.py --source reuters --output data/real_news/raw_news_articles_real.csv` re-fetches the genuine NLTK corpus. The committed CSV is used by default.
- **Optional Kaggle adapter:** `python src/ingest_kaggle_real.py --input <all-the-news.csv> --output data/real_news/kaggle_news.csv --limit 50000` normalizes a user-supplied Kaggle CSV; no Kaggle file is committed or used for reported metrics.

### Method 1: One-Click Master Pipeline Orchestrator (Recommended)

To execute the entire end-to-end data engineering and analytics pipeline automatically:

#### Via Terminal / PowerShell:
```powershell
python run_all.py
```

#### Via Windows File Explorer:
Double-click `run_all.bat`.

> **Disk footprint:** a full run creates ~40 MB of simulated HDFS/Sqoop/Flume/Pig/ZooKeeper state for the local stack. `run_all.py` now removes that regenerable runtime automatically when it finishes; committed summaries, command logs and query results are untouched. Use `python run_all.py --keep-runtime` to preserve the state for inspection, or `python run_all.py --clean-only` to clean an existing run. The committed project folder is now **about 41 MB** (lossless PNG optimization; the Git object store is stored separately under `.git`), instead of growing past 130 MB after a full run.

#### What Happens Under the Hood:
| Stage | Operation | Module | Key Output / Verification |
| :---: | :--- | :--- | :--- |
| **0** | **Pre-Flight Health Check** | Native Python / OS | Validates Python, Java JDK, and all core packages |
| **1** | **Dataset Generation & Verification** | `src/generate_sample_data.py` | Validates 6,000 full-text articles in `data/raw_news_articles.csv` |
| **2** | **Hadoop Streaming MapReduce** | `src/mapreduce/run_mapreduce_local.py` | Extracts 2,255 terms & bigrams into `data/mapreduce_term_counts.tsv` |
| **3** | **PySpark Distributed Processing** | `src/spark_pipeline.py` | Cleaning, VADER sentiment, MLlib LDA + **Stage 4b 3-fold LDA CV**, Parquet lakehouse (`data/processed_parquet/`) |
| **4** | **Hadoop Ecosystem Stack** | `src/hadoop/run_hadoop_ecosystem.py` | Runs the 9-module Hadoop ecosystem stack (HDFS/YARN/MapReduce/Hive/HBase/Pig/Sqoop/Flume/Oozie/ZooKeeper) → `data/hadoop_ecosystem/` |
| **5** | **Real-World Corpus Re-Run** | `src/ingest_real_news.py` + `src/spark_pipeline.py` | Ingests 10,712 real Reuters articles → `data/real_news/` lakehouse + summary |
| **6** | **Live Multi-Publisher RSS** | `src/ingest_live_rss.py` | 289 real articles from NYT, BBC, CBS and NPR |
| **7** | **Structured Streaming** | `src/streaming_news_pipeline.py` | 25-event micro-batch run, VADER alerts, checkpointed Parquet sink |
| **8** | **Supervised Benchmarks** | `src/supervised_classifier.py --all` | Reuters sklearn benchmark + dual-corpus Spark MLlib Pipeline metrics and predictions |
| **9** | **Topic-Drift Monitoring** | `src/topic_drift_monitor.py` | Quarterly JSD/PSI stability evidence |
| **10** | **MongoDB NoSQL Ingestion** | `src/mongo_loader.py` | Ingests 3 collections & builds B-tree/text indexes (with offline JSON fallback) |
| **11** | **Visual Analytics & Intelligence Suite** | `src/visualize_analytics.py` + `src/analytics_intelligence.py` | Renders the six-chart publication suite/word clouds and computes specificity, trends, patterns, statistics, allocation and insights for both corpora |
| **12** | **Offline HTML Dashboards** | `src/build_interactive_dashboard.py` + `src/build_command_center.py` | Self-contained corpus-specific Plotly dashboards (`dashboard/interactive_dashboard*.html`) and the dark-mode Intelligence Command Center (`dashboard/command_center.html`) |
| **13** | **PowerPoint Presentation Deck** | `src/generate_presentation_pptx.py` | Generates 16:9 widescreen 17-slide deck (`presentation/News_Article_Analysis_Presentation.pptx`) |
| **14** | **Report Export to Word** | `src/export_report_docx.py` | `PROJECT_REPORT.docx` regenerated from the Markdown source |
| **15** | **Automated Test Suite** | `tests/run_tests.py` | Executes 130 unit & integration tests with 0 failures |
| **16** | **Optional LDA k Sweep** | `src/lda_topic_selection.py` | Enabled with `--run-lda-sweep`; writes `data/lda_k_sweep.json` and the k-sweep chart |

> **Interactive Dashboard:** launch separately with `streamlit run src/dashboard.py` (see Method 2).

---

### Method 2: Launching the Interactive Web Dashboard Directly

If pipeline data has already been processed and you want to open the executive dashboard:

```powershell
streamlit run src/dashboard.py
```
- **URL**: `http://localhost:8501`
- **Features**:
  - Global KPI summary cards (Total Articles, Word Counts, Topics, Vocabulary).
  - **Corpus switcher**: synthetic benchmark (6,000 articles) ↔ real Reuters-21578 wire archive (10,712 articles), with the active `label_mode` shown live.
  - Dynamic topic volume filter and publisher distribution breakdown.
  - Interactive Plotly visuals throughout: sentiment box plots, semantic topic term treemaps, publisher × topic heatmaps, editorial-share bars and monthly trajectories (drag-to-zoom, hover tooltips, legend toggling).
  - Cross-publisher sentiment distributions and per-topic top TF-IDF keyword rankings.
  - **Hadoop Ecosystem Stack tab**: live execution evidence for the 9-module Hadoop ecosystem stack — HDFS block/replication stats and the logical × replication invariant, YARN capacity plan, and Hive/HBase/Pig/Sqoop/Flume/Oozie/ZooKeeper metrics.
  - **Cross-Corpus Benchmark view**: definitions and purpose of both corpora, the identical 11-stage Spark MLlib Pipeline side by side, **both 3-fold model-selection tracks** (supervised `CrossValidator` and Stage-4b unsupervised LDA CV), per-class Reuters F1, prediction samples, and a reproducible "why the scores differ" explanation.
  - **Analytics Intelligence view**: six tabs — the four-layer framework, trending topics with monthly trajectories, topic/source specificity, pattern discovery and statistical tests, resource optimization, and generated decision insights — all read from the committed `analytics_intelligence.json` artifacts.
  - Interactive full-text article search engine with sentiment badges.
  - Sidebar one-click download of the self-contained Plotly HTML dashboard **for whichever corpus is currently selected**.

#### Streamlit verification (all 12 views · Obsidian Dark UI)

Configured cleanly via `.streamlit/config.toml` (`base="dark"`, obsidian canvas `#090D16`, card slate `#111827`, cyan accent `#06B6D4`) and shared `style_plotly()` helpers so the sidebar, navigation controls, and all 12 views render with consistent dark-mode contrast across **Real Reuters-21578 Wire (10,712 articles)** and **Synthetic Benchmark (6,000 articles)**:

| View | What it shows & clarifies | Committed evidence | Verified |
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
| **Supervised ML & Drift Monitoring** | Reuters sklearn (`92.57%`) + Spark MLlib CV (`92.57%` Reuters / `100%` synthetic), JSD/PSI drift, streaming sink | `supervised_classification_metrics.json`, `spark_ml_pipeline_metrics.json`, `topic_drift_analysis.json` | ✅ |
| **Cross-Corpus Benchmark** | Definitions, purpose, why scores differ, 11-stage Spark MLlib chain, supervised + unsupervised 3-fold CV tables, per-class F1, predictions | `spark_ml_pipeline_metrics.json`, `spark_ml_predictions_sample.csv` | ✅ |
| **Insights & What Next** | Numeric threshold triggers → accountable owners → concrete operational actions | `PROJECT_REPORT.md §6.3`, computed KPIs | ✅ |
| Sidebar controls | Corpus switcher (`Real Reuters` ↔ `Synthetic`), live `label_mode`, 13 tech chips, offline HTML download | `CORPORA` registry, `dashboard/interactive_dashboard*.html` | ✅ |

The Streamlit app is a presentation layer over committed artifacts; it does not
invent numbers. Every KPI and chart is traceable to a JSON/CSV file in this
repository. The full 12-view × 2-corpus matrix, the 12 filter checks and live
screenshots are recorded in [`docs/DASHBOARD_VERIFICATION.md`](docs/DASHBOARD_VERIFICATION.md).

#### Static / Offline HTML Dashboard (no server required)
For a portable, fully self-contained deliverable that opens in any browser with **no Streamlit server and no internet connection**:

```powershell
python src/build_interactive_dashboard.py            # builds every available corpus
python src/build_interactive_dashboard.py --corpus real
```
- **Output**: `dashboard/interactive_dashboard.html` (synthetic, ≈5.0 MB) and `dashboard/interactive_dashboard_real.html` (real Reuters, ≈5.2 MB), plotly.js inlined once per file.
- **Contents**: 10 interactive Plotly figures (the seven core charts plus trending momentum, topic specificity vs. category purity, and resource allocation), executive KPI cards, a four-layer analytics-intelligence panel with generated insights, a "Most Confident Articles" table, and a **Hadoop ecosystem execution-evidence panel** (service KPIs + per-service metrics table) — all computed live from the Parquet lakehouse.

#### Intelligence Command Center (dark mode, cross-filtered)
A third static dashboard aimed at executive review and live demoing. It is built
from the committed PySpark summaries, HBase article records and raw corpora, and
embeds its JSON payload so the page works offline:

```powershell
python src/build_command_center.py
```

- **Output**: `dashboard/command_center.html` (≈2 MB, 11 topics, 3,110 article rows, 16 entities).
- **Layout**: sticky command bar (search, date range, source multi-select), four KPI cards with sparklines, a zoomable topic cluster map (60%), a brushable topic-velocity timeline with a sentiment ribbon (40%), top-entity sentiment bars, and a live article feed with a slide-over inspector.
- **Interaction**: every filter cross-filters the KPI cards, map, entity list and feed; clicking a bubble or an entity sets a filter chip; dragging the timeline brushes the date range; the article drawer highlights gazetteer entities inline and shows the dominant-topic LDA posterior probability.
- **Provenance**: topic volume, sentiment, confidence and monthly series are measured LDA outputs. Article topic assignments join the committed Parquet lakehouse on `article_id` and carry the Stage-5 `topic_label` / `topic_confidence` posterior for **100% of the 3,110 embedded rows** (2,750 synthetic + 360 Reuters); `provenance.article_posteriors` records the coverage. The named-entity gazetteer remains a documented display heuristic; the learned-term keyword path is retained only as a fallback for a checkout without the lakehouse (see the footer and `src/build_command_center.py`).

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
| **8** | **Build Slide Deck** | `python src/generate_presentation_pptx.py` | `presentation/News_Article_Analysis_Presentation.pptx` (17 slides) |
| **9** | **Run Test Suite** | `python tests/run_tests.py` | 130 unit & regression test reports |
| **10** | **Build Offline HTML Dashboards** | `python src/build_interactive_dashboard.py` | `dashboard/interactive_dashboard.html` + `interactive_dashboard_real.html` (self-contained Plotly) |
| **11** | **Export Report to Word** | `python src/export_report_docx.py` | `PROJECT_REPORT.docx` (Markdown source left intact) |

---

### Method 5: Automated Test Suite & Quality Assurance

To independently verify all data contracts, schemas, and processing algorithms:

```powershell
python tests/run_tests.py
```

> **Windows note:** if the test runner prints an encoding error, run with `PYTHONIOENCODING=utf-8` (already fixed in `run_all.bat`).

The test runner validates 130 tests across 14 specialized test modules:
- `test_mapreduce.py`: Verifies HTML tag stripping, URL removal, entity decoding (`&amp;`), stopword purging, and bigram generation.
- `test_spark_schema.py`: Verifies PySpark `StructType` schema enforcement, null handling, VADER sentiment bounds $[-1.0, +1.0]$, and dominant topic indexing.
- `test_mongo_schema.py`: Verifies BSON document schema validity, field completeness, and index specifications.
- `test_data_integrity.py`: Data-driven verification of raw CSV row counts, Parquet partition structures (`year=*/month=*`), summary JSON invariants (`total_articles_processed` matches the lakehouse row count, `num_topics` matches the emitted topic list), slide-deck validity, and the real-corpus artifacts (`label_mode == "auto"`) when present.
- `test_hadoop_ecosystem.py`: Verifies all 9 ecosystem services executed without failure, HDFS block integrity ($\text{logical} \times 3 = \text{physical}$, $3\times$ replication, 3 live DataNodes, 0 missing blocks), cluster config files, ZooKeeper coordination, the Sqoop transfer, Flume ingestion, the HBase column-family store ($\ge 3$ families), Hive queries + result CSVs, Pig Latin ETL, and the Oozie workflow terminating `SUCCEEDED`.
- `test_dashboard.py`: Regression-tests the interactive layer — the dual-corpus registry, the seven-figure Plotly builder for both corpora, the HDFS-invariant ecosystem panel, the self-contained and corpus-specific HTML artifacts (the real dashboard must not fall back to synthetic data), and a headless `AppTest` smoke run of the Streamlit application.
- `test_ingest_kaggle.py`: Exercises the external-dataset adapter (`src/ingest_kaggle_real.py`) — polymorphic column mapping onto the canonical 12-attribute schema, temporal decomposition, id namespacing and fallback, the mandatory full-text column contract, the $\ge 15$-word hygiene filter, chunked streaming across multiple chunks (index re-basing), the `--max-rows` cap, and the documented CLI flags end to end.
- `test_lda_topic_selection.py`: Held-out split determinism and k-selection/validation logic (Spark-free).
- `test_scale_benchmark.py`: Projection math, byte formatting, and JSON schema (offline).
- `test_temporal_forecast_eval.py`: Series construction, MAE/RMSE/MAPE, and time-split tests (offline).
- `test_supervised_classifier.py`: Reuters ground-truth split, metric bounds, artifact contract, and the dual-corpus Spark MLlib Pipeline (required stages, metrics, prediction sample, fit/predict).
- `test_live_rss_and_streaming.py`: RSS parsing, provenance, and streaming alert/schema tests.
- `test_topic_drift_monitor.py`: JSD/PSI maths, quarterly windows, and alert thresholds.
- `test_command_center.py`: Command Center payload contract, topic/entity counts, and HTML build.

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

To process real external news archives (such as the Kaggle *All the News 2.0* 2.7M article dataset):

```powershell
python src/ingest_kaggle_real.py --input path/to/all-the-news-2-1.csv --max-rows 100000 --chunk-size 10000
```
- Performs streaming, chunked reading to prevent memory exhaustion.
- Standardizes diverse publisher column names into the pipeline's schema.
- Emits clean CSV ready for immediate ingestion by PySpark and MapReduce.
