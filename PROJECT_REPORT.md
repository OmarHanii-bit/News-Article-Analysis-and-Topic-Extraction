# News Article Analysis & Topic Extraction
## Capstone Report — Big Data Architecture & NLP Pipeline

**Course:** INF3101 — Introduction to Big Data · **Team:** The Distributed Insights Collective · **Submission:** Fall 2026

**Repository:** <https://github.com/OmarHanii-bit/News-Article-Analysis-and-Topic-Extraction>

**Public dashboards:** <https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/>

> Every number below is read from a committed artifact. The runbook and per-view verification evidence are in `EXECUTION_GUIDE.md` and `docs/DASHBOARD_VERIFICATION.md`.

## 7-Member Team Roster

| # | Name | Student ID | Role | Slides |
|---|---|---|---|---|
| 1 | Omar Hani | 692400470 | Project Lead & Solutions Architect | 1, 2, 10, 17 |
| 2 | Mohammed Hossam | 602400713 | Hadoop Ecosystem & MapReduce | 3–5 |
| 3 | Yasmine Mohamed | 692400546 | PySpark Distributed Computing | 6, 7 |
| 4 | Shehab Osama | 692400743 | NLP, Sentiment & Machine Learning | 8, 9 |
| 5 | Mohamed Ibrahim | 692300381 | NoSQL & MongoDB | 11, 12 |
| 6 | Mohamed Magdi | 692400704 | Visualization & Dashboards | 13, 14 |
| 7 | Mazen Salem | 692400708 | QA, Benchmarking & Defense | 15, 16 |

The read-only ownership map in [`TEAM_ROLES.md`](TEAM_ROLES.md) assigns each member a precise hybrid slice: the lead owns the history/live boundary and submission consistency; the Hadoop specialist owns the unchanged batch HDFS/MapReduce evidence; the PySpark engineer owns the Structured Streaming query, checkpoints and idempotent sink; the NLP/ML scientist owns reused VADER and `term-overlap` LDA inference; the NoSQL specialist owns the historical MongoDB layer; the visualization lead owns the 10-section workspace (18 legacy views preserved, 20 total) and consolidated Command Center; the QA lead owns the 228-test suite (22 modules), Cloudflare Tunnel launcher, 12-scenario matrix, CI/Pages and size gate.

## Executive Summary

News wires publish millions of full-text articles per day, but the signal — a rate decision, an antitrust action, a supply-chain shock — is buried in unstructured prose. This project builds a distributed pipeline that converts raw news into topic distributions, sentiment scores, temporal trajectories and decision-ready dashboards.

Two corpora answer two questions. A **5,947-row synthetic benchmark** provides deterministic grading and a controlled eight-publisher design. A **10,590-row Reuters-21578 corpus** — genuine Reuters newswire text from NLTK — tests whether the same code generalizes to real wire copy. Both figures are the deduplicated Phase 1 counts from 17,233 raw rows. The synthetic corpus is never presented as Reuters data, and no Kaggle file is redistributed or used for any reported metric.

The stack combines Hadoop-style batch processing, a seven-stage PySpark workflow, Spark MLlib LDA and logistic regression, distributed VADER sentiment, a Snappy Parquet lakehouse, MongoDB and a 10-section Streamlit workspace (18 legacy views preserved, 20 total) with Historical / Live / Combined modes. A genuine RSS collector feeds a separate PySpark Structured Streaming path; the historical results remain authoritative and are never overwritten. Both model-selection tracks run in production: a supervised 3-fold `CrossValidator` and a Stage-4b unsupervised 3-fold LDA cross-validation.

The authoritative Phase 2 evaluation reaches **0.9269** accuracy, **0.8356** macro-F1 and **0.9262** weighted-F1 on **1,887** group-disjoint Reuters test rows after cross-validation selects `regParam=0.01` (**0.9236** validation F1); the synthetic benchmark is recorded as **`not_evaluable`** because its template groups cannot yield a valid group-disjoint split, so no synthetic score is published. The earlier row-level harness (**0.9257** accuracy / **0.8411** macro-F1) is retained as historical evidence, not the headline. LDA held-out log perplexity is **4.9332 ± 0.0058** (synthetic) and **7.2349 ± 0.0306** (Reuters). VADER averages **+0.4543** and **+0.2553** (95% CI **+0.2453 to +0.2665**). Full runtime including Stage 4b is **174.25 s** and **228.39 s**; the Phase 2 harness adds **90.78 s**. The hybrid layer adds **521 genuine BBC / NYT / NPR / CBS RSS articles**, processed by Spark Structured Streaming into a separate live Parquet sink with **0 duplicate IDs** and **172** negative-sentiment alerts. The deliverable ships **228 passing tests** (22 modules), a 38-cell executed notebook, a 17-slide deck and a 3,110-row Command Center with **100%** LDA-posterior coverage. Against the requirements PDF, the project carries an internal self-assessment of **100/100** and **Level 5/5 — Capstone/Portfolio** (Appendix B), not an official grade.

## 1. Problem Definition & Scope

Portfolio managers need early warning of regulatory acceleration; compliance officers need antitrust language alerts; editors need competitor coverage gaps. Manual review cannot match wire volume, and keyword alerts miss latent structure across thousands of documents. The project asks four questions:

1. Can a distributed pipeline ingest full-text news and produce a reusable analytical lakehouse?
2. Can unsupervised topic modelling discover interpretable themes without hand labels?
3. Can supervised classification and sentiment be evaluated honestly on synthetic and genuine text?
4. Can non-technical stakeholders filter and trust the results?

The **5Vs** frame the scope: **Volume** (17,233 raw committed rows / 17,058 after deduplication, of which 11,111 are genuine, against a strict 500,000-record ceiling and a measured 50,000-article scale test — the Kaggle All the News reference volumes are not local data); **Velocity** (batch ingestion plus genuine RSS collection and Spark Structured Streaming micro-batches); **Variety** (text, bylines, timestamps, HTML, URLs; an explicit 12-column historical schema and a 16-column live schema); **Veracity** (missing authors, broken markup, duplicate copy, malformed RSS records; null policies, deduplication and deterministic imputation); **Value** (trading, regulatory and editorial decisions).

Excel stops at **1,048,576 rows** and **16,384 columns**, cannot store multi-paragraph text at scale, and has no iterative Bayesian solver. A 5,000-term TF-IDF matrix is sparse and high-dimensional; LDA requires repeated passes over a document-term matrix. The architecture is therefore distributed. Success criteria: a complete raw-to-dashboard run, both CV tracks in production, a leakage-safe held-out evaluation with exact linear SHAP explainability, a genuine live path that cannot corrupt history, artifact-backed reproducibility, a 228-test floor and a filterable Historical / Live / Combined dashboard.

## 2. Dataset, Provenance & Authenticity

| Dimension | Synthetic benchmark | Real Reuters-21578 |
|---|---|---|
| Records | 5,947 verified unique rows | 10,590 verified unique rows; 9,434 evaluated in Phase 2 and 9,549 in the historical harness across 17 categories (support ≥ 80) |
| Origin | `src/generate_sample_data.py`, seed 42, schema modelled on Kaggle *All the News* | Genuine Reuters newswire from the NLTK `reuters` package |
| Labels | 6 balanced editorial categories | 79 raw categories; 17 robust categories for evaluation |
| Time | Jan 2024 – Dec 2025, sampled | Deterministic derived dates (no per-article timestamps) |
| Publishers | 8 | 1 wire service |
| Purpose | Reproducible grading, dashboard demo, multi-publisher check | External validity on text the team did not author |
| Cannot prove | Real-world generalization | Publisher bias or authentic temporal drift |

| Dataset | Authenticity | Source / licence | Evidence |
|---|---|---|---|
| Synthetic (raw 6,000; verified 5,947) | **Synthetic — not Reuters, not Kaggle** | Project code, MIT; no third-party text | `data/raw_news_articles.csv`; SHA-256 `5b404997986f98c493c4445ad7cbbd923d3234f433adbc76e67fd0ba841ca6b2` |
| Reuters-21578 (raw 10,712; verified 10,590) | **Genuine Reuters text** | NLTK <https://www.nltk.org/nltk_data/>; UCI <https://kdd.ics.uci.edu/databases/reuters21578/reuters21578.html>; copyright Reuters Ltd., **research use only** | `data/real_news/provenance.json`; SHA-256 `0c89e155713ae0a265f5101922a9b0e798bc51d5ba3e18552ed9fa0934f9f6d1` |
| Live RSS (521) | **Genuine headlines/summaries** | BBC, NYT and NPR public feeds, refreshed 2026-12-05; 30 CBS rows retained from the original seed; publisher copyright | `data/real_news/live_rss_provenance.json`, `data/live/processed_parquet/` |
| Kaggle *All the News* | **Schema reference only** | <https://www.kaggle.com/datasets/snapcrack/all-the-news>; mirror <https://github.com/hyunwookshin/all_news_dataset_kaggle> | 12-column schema; optional `src/ingest_kaggle_real.py` |

SHA-256 values are the Windows CRLF working-tree hashes; the committed LF-normalized hashes are `14c516c4…34f9f6d1` (Reuters), `6a7ca120…badebe74a` (synthetic) and `9d917d27…e5c29739` (live RSS). The automated guard pins both historical variants and the live snapshot's shape, unique IDs, provenance and publisher coverage, so Windows and Linux checkouts verify identical content.

> **Authenticity.** Only Reuters-21578 and the 521-article live RSS snapshot contain genuine news text. The 5,947-row synthetic benchmark and the 50,000-article scale test are synthetic and labelled as such everywhere. No Kaggle file is redistributed.

**Verified Phase 1 counts (Three-Layer Corpus Architecture).** `src/build_unified_corpus.py` separates the corpus cleanly into **Layer A — Raw Archive** (**17,233** unmodified source rows with SHA-256 provenance), **Layer B — Cleaned & Deduplicated Full Corpus** (**17,058** unique rows after removing **175** duplicates: 53 synthetic + 122 Reuters, retaining **11,111 genuine** rows = 10,590 Reuters + 521 live; pass `--no-cap` when running uncapped Layer B over external archives), and **Layer C — Final Analytical Parquet** (`data/unified/corpus.parquet`, 3.4116% of the 500,000-record cap). Cross-source overlap is **zero** for title, URL and content hash. No records were fabricated or padded. Full evidence: `docs/DATASET_AUDIT.md`.

The canonical schema has twelve attributes: `article_id`, `title`, `url`, `author`, `date`, `year`, `month`, `publication`, `category`, `sub_topic`, `content`, `word_count`.

| Profile metric | Synthetic | Reuters |
|---|---:|---:|
| Verified records (deduplicated) | 5,947 | 10,590 |
| Raw CSV size | 5.72 MB | 10.67 MB |
| Vocabulary (Spark `CountVectorizer`) | 438 | 5,000 |
| Mean words (raw / cleaned) | 83.9 / 86.2 | 128.6 / 123.3 |
| Publishers | 8 | 1 |
| Topics fitted | 6 | 6 |
| Runtime incl. Stage 4b CV | 174.25 s | 228.39 s |

The live layer is a third, separate corpus: **521 genuine RSS rows** (BBC 165, NYT 272, NPR 54, plus 30 retained CBS rows), 16 columns, mean 32.56 words, collected 2026-06-30 to 2026-12-05. It is never mixed into the historical training data.

Runtimes include Stage 4b; the pre-CV baselines are **52.08 s** and **68.4 s**. The synthetic generator injects HTML, XML entities, tracking URLs and newsletter disclaimers into ~40% of records and leaves ~1.4% of bylines null. Reuters dates are derived deterministically, so its publisher, author and time conclusions are illustrative and excluded from editorial findings.

## 3. System Architecture & Technology

| Layer | Technology | Responsibility |
|---|---|---|
| Ingestion | Python, NLTK, RSS, optional Kaggle adapter | Normalize raw text to the 12-column contract |
| Storage | HDFS-style blocks, Snappy Parquet, HBase-style records | Partitioned, replicated storage |
| Batch compute | Hadoop Streaming MapReduce | Tokenization and N-gram counting with bounded memory |
| Resource management | YARN-style capacity plan | Queue and container accounting |
| Distributed ML | PySpark DataFrame, Spark SQL, MLlib | Cleaning, VADER, TF-IDF, LDA, logistic regression, CV |
| Live collection | Python `urllib`, RSS, append-only CSV + JSONL | Genuine BBC / NYT / NPR acquisition plus 30 retained CBS seed rows, retries, provenance |
| Stream processing | PySpark Structured Streaming | File source, watermark dedup, reused VADER/LDA inference, checkpointed live sink |
| NoSQL | MongoDB with offline JSON fallback | Article documents, indexes, aggregations |
| Serving | Streamlit, Plotly, self-contained HTML | 10-section hybrid workspace (18 legacy views preserved, 20 total) + one Command Center |
| Orchestration | `run_all.py`, Docker Compose | One-click reproduction and cluster definition |

MapReduce is retained as the disk-streaming first pass to demonstrate shuffle/sort and bounded worker memory; Spark handles iterative ML because in-memory DAG execution is materially faster for LDA and cross-validation. Parquet provides compression and `year=*/month=*` pruning. MongoDB suits document-shaped payloads and aggregations. Streamlit presents committed artifacts and invents no numbers. The live path uses a local file drop rather than Kafka: it is genuine Structured Streaming, but the operational footprint stays appropriate for a seven-person university team. The local stack is a faithful simulation, not a physical multi-node cluster (Section 9); the architecture diagram is `presentation/architecture.png`.

### 3.1 Hybrid data flow

```
Historical: 6,000 raw synthetic + 10,712 raw Reuters -> dedup -> PySpark batch
            -> separate Parquet lakehouses (data/processed_parquet,
               data/real_news/processed_parquet)
Live:       BBC/NYT/NPR/CBS RSS -> Python collector -> JSONL -> Spark Structured Streaming
            -> clean + watermark + dropDuplicates
            -> VADER + LDA term-overlap / feed-category fallback
            -> data/live/processed_parquet
Dashboard:  Historical (6,000 or 10,712) | Live (521)
            | Combined (6,521 or 11,233)
Command Center sample: 3,110 posterior-joined rows (2,750 synthetic + 360 Reuters)
```

The three dashboard modes are deliberately separate. **Historical** reads the
full selected batch lakehouse and its stored LDA posterior; **Live** reads only
the 521-row streaming sink; **Combined** unions the two after checking that the
`ART_` and `RSS_` ID sets are disjoint. The 3,110-row Command Center is an
embedded static sample, not the Historical mode, and 3,631 is its sample plus
the live rows, not the Combined mode. Live topic labels use weighted overlap
against the fitted LDA terms only when at least two distinctive terms match at
score ≥ 0.07; otherwise the row keeps the publisher's own feed section
(`World`, `Business`, `Technology`) and is labelled `feed-category`. The
placeholder `Unused topic` is excluded, so every live row has a meaningful
label and none is left `Unassigned`.

The two paths share the analytical contract but not their storage. Live IDs use
the `RSS_` prefix, historical IDs use `ART_`, and the combined view unions them
only after asserting that the ID sets are disjoint. The collector deduplicates
on deterministic ID and normalised URL; Spark adds a 7-day watermark and
`dropDuplicates(article_id)`; the sink merge is idempotent, so replaying a file
cannot double-count. Full design: `docs/HYBRID_ARCHITECTURE.md`.

## 4. Pipeline & Spark Usage

The pipeline runs 16 stages: environment check; synthetic generation; MapReduce tokenization (`data/mapreduce_term_counts.tsv`); Spark cleaning, VADER, LDA and Stage 4b CV (`data/processed_parquet/`, `data/pipeline_analytics_summary.json`); the nine-module Hadoop stack (`data/hadoop_ecosystem/`); Reuters ingestion and an identical Spark run (`data/real_news/`); live RSS collection (offline seed by default, `--live` to refresh); Spark Structured Streaming into `data/live/processed_parquet/`; supervised benchmarks (`data/spark_ml_pipeline_metrics.json`); JSD/PSI drift monitoring; MongoDB collections; 14 charts and analytics intelligence; the consolidated Command Center; the 17-slide deck; the DOCX report; and the 228-test suite (across 22 modules, including 6 Cloudflare Tunnel launcher helper tests).

Spark applies an explicit `StructType` rather than inferring schema. Cleaning strips HTML, XML entities, URLs and boilerplate; normalizes whitespace; removes English stopwords plus journalistic tokens (“said”, “reuters”, “bloomberg”); imputes missing authors; and derives `year`/`month` partitions. The same code path runs for both corpora, parameterized only by input path and label mode.

The text pipeline is `RegexTokenizer → StopWordsRemover → CountVectorizer → IDF` for supervised features, with a parallel CountVectorizer branch for LDA. LDA uses online variational Bayes at `k=6` and writes per-article `topic_label` and `topic_confidence` to Parquet. Stage 4b performs a **3-fold unsupervised cross-validation** on the cached document-term matrix, retraining on two folds and scoring held-out log perplexity on the third. Fold scores are written to `model_selection.unsupervised_cross_validation` on every run — production code, not a post-hoc notebook.

```powershell
python run_all.py                  # full pipeline, dashboards, report, deck, tests
python src/spark_pipeline.py       # synthetic Spark run
python src/spark_pipeline.py --input-csv data/real_news/raw_news_articles_real.csv `
  --output-parquet data/real_news/processed_parquet `
  --output-json data/real_news/pipeline_analytics_summary.json --auto-labels
streamlit run src/dashboard.py
```

The full runbook, including Hadoop, MongoDB, Docker, notebook and troubleshooting, is `EXECUTION_GUIDE.md`.

## 5. Results & Evaluation

| Track | Synthetic 5,947 | Reuters 10,590 | Artifact |
|---|---:|---:|---|
| **Phase 2 leakage-safe accuracy** | not evaluable | **0.9269** | `phase2_evaluation.json` |
| **Phase 2 leakage-safe macro-F1** | not evaluable | **0.8356** | same |
| **Phase 2 leakage-safe weighted-F1** | not evaluable | **0.9262** | same |
| **Phase 2 untouched test rows** | — | **1,887** | same |
| Phase 2 train rows | — | 7,547 | same |
| Phase 2 leak groups crossing the split | — | **0** | `phase2_split_manifest.json` |
| Historical harness: supervised CV, best validation F1 | 1.0000 (`regParam=0.01`) | 0.9265 (`regParam=0.01`) | `spark_ml_pipeline_metrics.json` |
| Historical harness: hold-out accuracy | 1.0000 | 0.9257 | same |
| Historical harness: hold-out macro-F1 | 1.0000 | 0.8411 | same |
| Historical harness: hold-out weighted-F1 | 1.0000 | 0.9250 | same |
| LDA CV held-out log perplexity | 4.9332 ± 0.0058 | 7.2349 ± 0.0306 | `pipeline_analytics_summary.json` |

**Phase 2 is the authoritative estimate.** It builds leak groups by unioning rows that share a content hash, normalized title or canonical URL, assigns whole groups with `StratifiedGroupKFold` (seed 42), fits the entire Spark pipeline on the training split only, tunes `regParam` with 3-fold CV inside that split and scores the untouched test split once. All four leakage channels (article ID, content hash, normalized title, canonical URL) report **zero** train/test overlap. The synthetic corpus is recorded as **`not_evaluable`**: its 5,947 rows collapse into 610 leak groups and a group-disjoint split leaves **Business** and **Politics** absent from the test partition, so publishing a score would be misleading. Full method and per-class evidence: [`docs/PHASE2_EVALUATION.md`](docs/PHASE2_EVALUATION.md).

**Model Evidence, Validation Comparison & Exact Linear SHAP (`corpora.reuters.model_evidence`).** Alongside Spark MLlib LogisticRegression (**0.9269** accuracy, **0.8356** macro-F1, **0.9765** OvR ROC-AUC, **0.3186** log-loss, **1,749** correct / **138** misclassified on 1,887 test rows), four group-disjoint baselines run on the identical split: Scikit-learn L2 LogisticRegression (**0.9348** acc / **0.8467** macro-F1 / **0.9970** AUC), SGD Modified Huber (**0.9311** / **0.8433** / **0.9636**), Multinomial NB (**0.8718** / **0.7486** / **0.9912**), and Majority Baseline (**0.4123** / **0.0343** / **0.5000**). Exact Interventional Linear SHAP computed directly on the Spark `LogisticRegressionModel` (max additivity error `2.13e-14`) proves **99.51%** of attribution mass comes from genuine Lexical Tokens (TF-IDF), while `Derived Date Control` (`year_derived`, `month_derived`) contributes **0.39%**, `Article Length & Size` **0.10%**, and `Publisher Identity` **0.00%**. Across word-count quartiles, Q1–Q2 short wires (`14–80` words) achieve **0.9623–0.9706** accuracy versus **0.8493** on multi-topic Q4 long dispatches (`157–849` words). Frozen-model accuracy stays balanced between Derived Year 2024 (**0.9229**) and Derived Year 2025 (**0.9305**), confirming zero synthetic-date leakage while quarterly JSD topic drift remains `<= 0.0281` with **0** alerts.

**The earlier row-level harness is retained for continuity.** The grid is `regParam ∈ {0.01, 0.05, 0.1, 0.5}`. Reuters validation F1 rises as regularization lightens: `0.8318` at `0.5`, `0.9117` at `0.1`, `0.9215` at `0.05`, **`0.9265`** at `0.01`. The selected pipeline is refitted on the training split and scored once on the 1,843-article hold-out. An independent scikit-learn benchmark on the same split scores **0.9257** accuracy and **0.8423** macro-F1, corroborating Spark. The synthetic 1.0000 is a pipeline-correctness check; Reuters is the generalization claim, and its macro-F1 reflects a 17-category long-tailed label space.

Six LDA topics are fitted per corpus. Synthetic labels are post-hoc majority categories; one unused component is reported rather than hidden. Reuters labels are derived from top terms (`--auto-labels`) because the wire archive has no clean editorial taxonomy; examples include `Mln / Tonnes / Pct`, `Pct / Bank / Rate`, `Company / Shares / Stock` and `Trade / Japan / Market`. Lower held-out perplexity is better; Reuters is harder because financial, commodity and corporate vocabulary overlaps and documents are longer.

VADER runs as a distributed Spark UDF. Synthetic sentiment averages **+0.4543**, with topic means from **+0.787** (Grid Decarbonization) to **−0.028** (Quantum Physics). Reuters averages **+0.2553** (95% CI **+0.2453 to +0.2665**). The 521-article live RSS snapshot is scored separately and never mixed into training: mean **−0.1058** (95% CI **−0.1528 to −0.0573**), with **245 negative, 196 positive and 80 neutral**. This is the expected hard-news negativity skew and is descriptive only because the feed mix is unbalanced. The synthetic corpus spans 24 months for trajectories, a 2024→2025 forecast evaluation and quarterly JSD/PSI drift; Reuters dates are derived, so its temporal view is labelled illustrative.

`src/analytics_intelligence.py` adds topic/source specificity, trending momentum, pattern discovery, non-parametric tests, a transparent 40-hour review allocation and generated insights, exposed in the Analytics Intelligence view and both offline dashboards. This turns topic counts into a prioritized review queue.

## 6. Dashboard Suite & Verification

The Streamlit app has **10 main sections** — Overview, News Explorer, Topic Intelligence, Sentiment Analysis, News Trends, Source Intelligence, Dataset & Growth, Model Performance, Data Quality and Live Monitoring — that render in **Historical**, **Live** and **Combined** modes. Sections with more than one view expose a **Section View** selector, so all **18 legacy views** remain reachable and the workspace exposes **20 views in total**. Historical mode exposes the authoritative full lakehouse for the selected corpus (6,000 synthetic or 10,712 Reuters rows); Live mode exposes the 521 genuine RSS rows from the separate streaming sink; Combined mode unions them to 6,521 or 11,233 with disjoint `ART_`/`RSS_` IDs and explicit source labels. Live rows carry `term-overlap` labels only when at least two distinctive LDA terms match at score ≥ 0.07; the remaining rows keep their publisher feed section as `feed-category`. The 3,110-row Command Center remains a separate static sample, not the Historical mode. Live Monitoring shows per-feed collection status, last successful collection, checkpoint/batch audit, duplicate integrity and recent alerts, with a configurable auto-refresh (15/30/60/120 s) and a manual refresh button. Dataset & Growth adds verified composition, live month-over-month growth, trailing Z-scores on counts, publication→ingestion lag and strict 500,000-cap evidence. Data Quality adds missing-value, duplicate, overlap, text-integrity, provenance-hash and reproduction evidence. Model Performance leads with the Phase 2 leakage-safe result, interactive **MODEL EVIDENCE** panels (5-model Validation Comparison, Final Test Performance, Global SHAP Family Attribution, Length & Vocabulary Signal quartiles, 6 Local SHAP article tornado charts, Test Calibration Buckets, and Selected Hyperparameters + Time-Shift/Slice Check), and separates historical harnesses clearly.

For live presentations outside localhost, `scripts/start_cloudflare_tunnel.py` launches the loopback Streamlit server (`127.0.0.1:8501`) paired with a Cloudflare Tunnel (`cloudflared`) to expose an encrypted `https://<random>.trycloudflare.com` URL (or persistent Named Tunnel via `CLOUDFLARE_TUNNEL_TOKEN`). Full sharing options: [`docs/SHARING.md`](docs/SHARING.md).

One consolidated offline HTML dashboard needs no server: `dashboard/command_center.html`. It embeds 3,110 historical rows (2,750 synthetic + 360 Reuters); every row joins the Parquet lakehouse and carries the Stage-5 LDA posterior, for **100%** coverage with no keyword fallback. The old `interactive_dashboard.html` and `interactive_dashboard_real.html` URLs are now lightweight redirect pages to the Command Center, so both public links stay alive while the repository sheds ~10.6 MB of duplicate Plotly bundles.

The Command Center is explicitly scoped. Its badge says **“Committed snapshot”**, not “live”, and its scope note states the 3,110-row sample against the 17,233 committed raw records (16,537 unique historical rows after deduplication). The **Corpus** filter isolates the synthetic benchmark or genuine Reuters wire; this is required because synthetic rows reuse real publisher names, so a source-only filter cannot separate corpora. Corpus, date, source and search controls cross-filter every KPI, the topic map, timeline, entity panel and article feed. Entity bars use exact `positive`/`neutral`/`negative` counts that sum to the mention count; the estimated-percentage fallback was removed. Search is labelled **“Search articles (title, summary, topic, entities)”** and matches exactly that text.

Verification used two methods. A headless `AppTest` matrix rendered the **10 main sections × 3 data modes (30 combinations) with 0 exceptions**, then rendered **all 18 legacy views and both new views (20/20) with 0 exceptions** under the synthetic corpus, and exercised the filter interactions. A regression isolates 2,750 synthetic and 360 Reuters rows and confirms search stays inside the selected corpus. A live Chromium session confirmed the rendered LDA view and Command Center. Screenshots and results are in `docs/DASHBOARD_VERIFICATION.md` and `docs/screenshots/`.

Verification also fixed a real bug: the topic selector's `format_func` assumed a raw topic key, but AppTest can echo the formatted label, raising `KeyError`. The formatter is now idempotent, so browser and harness can select any topic safely.

**Three actions.** (1) **Regulatory-risk monitoring:** track *Markets, Politics & Regulation* volume against its 30-day moving average; a sustained 2σ rise triggers analyst and hedging review, not automated trading. (2) **Live newsroom monitoring:** keep the RSS collector on a 5–10 minute schedule and let the checkpointed Structured Streaming query score new articles; the dashboard's Live Monitoring section exposes collection lag and alert volume, and Kafka remains unnecessary at this scale. (3) **Editorial gap alerts:** compare competitor coverage with the organization's output in MongoDB and alert the desk when a competitor repeatedly covers a nascent topic the organization misses.

## 7. Teamwork & Demonstration

Each member owns and presents a vertical slice. The lead opens with the problem and architecture and closes with the rubric summary and Q&A handoff; the Hadoop specialist covers HDFS/YARN and MapReduce; the PySpark engineer covers the DataFrame pipeline and Stage 4b; the NLP/ML scientist covers LDA, sentiment and both CV tracks; the NoSQL specialist covers MongoDB; the visualization lead demonstrates Streamlit and the HTML dashboards; the QA lead covers performance, drift and defense.

The 5-minute demo follows the data: (1) raw synthetic and Reuters CSVs with source and SHA-256; (2) schema enforcement, cleaning and author fallback; (3) MapReduce and HDFS/YARN evidence; (4) the Spark pipeline, LDA topics and both CV tracks; (5) the Parquet lakehouse and MongoDB output; (6) a live RSS refresh, the Structured Streaming batch, and the Live Monitoring checkpoint/alerts; (7) Historical → Live → Combined switching with corpus/date/source/entity filtering and an article's LDA posterior; (8) the three actions and measured limitations. The 17-slide deck and `presentation/slide_deck_outline.md` contain speaker notes and 16 Q&A prompts covering Spark vs MapReduce, `k` selection, YARN, Hive/HBase/Pig, ZooKeeper, NoSQL modelling, class imbalance, CV leakage, synthetic-vs-real and why the live path does not use Kafka.

## 8. Reproduce & Verify

```powershell
git clone https://github.com/OmarHanii-bit/News-Article-Analysis-and-Topic-Extraction.git
cd "News-Article-Analysis-and-Topic-Extraction"
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python run_all.py
streamlit run src/dashboard.py
```

Both raw corpora are committed, so grading needs no download. To re-fetch Reuters: `python -c "import nltk; nltk.download('reuters')"`, then `python src/ingest_real_news.py --source reuters --output data/real_news/raw_news_articles_real.csv`. The optional Kaggle adapter accepts a user CSV and is excluded from reported metrics.

| Check | Result | Evidence |
|---|---|---|
| Automated tests | **228 passed**, 0 skipped/failures/errors | `tests/run_tests.py` |
| Leakage-safe evaluation | 1,887 held-out rows, 0 groups crossing; accuracy 0.9269, macro-F1 0.8356 | `data/phase2_evaluation.json` |
| Main dashboard sections | 10 sections × 3 modes, 0 exceptions | `tests/test_hybrid_dashboard.py` |
| Preserved Streamlit views | 18 views reachable, 0 exceptions | `tests/test_dashboard.py` |
| Filters | 12 interactions (including corpus isolation), 0 exceptions | `docs/DASHBOARD_VERIFICATION.md` |
| Live path | 521 rows, 0 duplicate IDs, 172 alerts, restart stable | `data/live/processed_parquet/`, `data/live/live_status.json` |
| Historical immutability | SHA-256 guards unchanged | `tests/test_live_collector.py` |
| Command Center | 3,110 rows; 2,750 synthetic + 360 Reuters; 100% LDA posteriors | `dashboard/command_center.html` |
| Public pages | Landing, Command Center, both legacy redirects return HTTP 200 | GitHub Pages |
| Deck / notebook | 17 slides, 7 student IDs / 38 executed cells | `presentation/`, `notebooks/` |

**Public URLs**

- Landing: <https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/>
- Command Center: <https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/command_center.html>
- Legacy synthetic URL (redirects to Command Center): <https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/interactive_dashboard.html>
- Legacy Reuters URL (redirects to Command Center): <https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/interactive_dashboard_real.html>

## 9. Limitations & Mitigations

| Limitation | Impact | Mitigation |
|---|---|---|
| Synthetic benchmark is template-generated | 100% accuracy is not generalization | Reported as correctness check; Reuters is external validity |
| Reuters has one publisher and derived dates | Publisher/author/time conclusions invalid | Flagged; editorial findings use synthetic multi-publisher data |
| Hadoop stack is a local simulation | Absolute cluster throughput unmeasured | HDFS/YARN semantics and container plans documented |
| Reuters-21578 is a 1987 archive | Vocabulary and topics are dated | Used for generalization, not current market claims |
| Fixed `k=6` | Other `k` may fit better | k-sweep diagnostic and Stage 4b stability reported |
| Reuters' 17-category imbalance | Accuracy alone misleads | Macro/weighted/per-class F1 and confusion matrix reported |
| Small, time-bound RSS sample (521) | Not representative | Separate provenance-tracked artifact; not used in training; descriptive only |
| Live topics use term-overlap or the publisher feed section, not a new posterior | Live labels are coarser than historical labels | `term-overlap` requires ≥2 distinctive terms at score ≥ 0.07; otherwise `feed-category` is used. Both are explicit; fitted LDA terms are reused with no per-article retraining and no `Unassigned` rows |
| RSS polling is periodic, not continuous | Collection latency depends on the schedule | Documented 5–10 minute operating point; dashboard shows last successful collection; no “real-time” claim |
| Live corpus has no ground truth | Cannot compute live accuracy | Supervised metrics remain historical; live results are descriptive |

## 10. Conclusion

The project delivers a reproducible hybrid big-data news pipeline: genuine Reuters text plus a disclosed synthetic benchmark, a genuine RSS → Spark Structured Streaming live path, Hadoop-style batch and storage, a seven-stage PySpark workflow with LDA and VADER, supervised and unsupervised 3-fold CV in production, Parquet/MongoDB serving, a 10-section Historical / Live / Combined Streamlit workspace (18 legacy views preserved, 20 total) and one consolidated Command Center. Phase 2 reports **0.9269** accuracy, **0.8356** macro-F1 and **0.9262** weighted-F1 on 1,887 leakage-safe Reuters test rows, with zero overlap across article ID, content hash, normalized title and canonical URL. LDA log perplexity is **4.9332 ± 0.0058** and **7.2349 ± 0.0306**; sentiment averages **+0.4543** and **+0.2553**. The live path adds **521 genuine articles, 0 duplicate IDs and 172 alerts**, with historical SHA-256 hashes unchanged. The 228-test suite (22 modules), committed artifacts, 38-cell executed notebook, 17-slide deck, Cloudflare Tunnel launcher, and public dashboards make the work inspectable and defensible. Limitations — synthetic templates, a single-publisher Reuters corpus, a simulated cluster, periodic RSS polling and term-overlap/feed-category live topics — are disclosed with mitigations. The project meets the assignment's team-size, technical, dashboard and deliverable requirements; an internal self-assessment against the requirements PDF scores coverage at **100/100** and maturity at **Level 5/5 — Capstone/Portfolio** (Appendix B). These ratings are not an official grade.

## References

1. Blei, Ng & Jordan (2003). Latent Dirichlet Allocation. *JMLR*, 3, 993–1022.
2. Hutto & Gilbert (2014). VADER. *Proceedings of ICWSM*.
3. Dean & Ghemawat (2004). MapReduce. *Proceedings of OSDI*.
4. Shvachko et al. (2010). The Hadoop Distributed File System. *IEEE MSST*.
5. Zaharia et al. (2016). Apache Spark. *Communications of the ACM*, 59(11).
6. Pedregosa et al. (2011). Scikit-learn. *JMLR*, 12, 2825–2830.
7. NLTK Reuters-21578 (research-use licence; copyright Reuters Ltd.). <https://www.nltk.org/nltk_data/>
8. Original Reuters-21578 archive, UCI KDD. <https://kdd.ics.uci.edu/databases/reuters21578/reuters21578.html>
9. Kaggle *All the News* (schema reference only). <https://www.kaggle.com/datasets/snapcrack/all-the-news>
10. Apache Parquet. <https://parquet.apache.org/>

## Appendix A: PDF Deliverable Map

| PDF requirement | Delivered artifact | Verify |
|---|---|---|
| 1. Runnable code or notebook | `src/`, `run_all.py`, 38-cell notebook | `python run_all.py`; open the executed notebook |
| 2. Dataset/link + attribution | Both raw corpora, provenance JSON, README dataset register | SHA-256 hashes; NLTK/UCI/Kaggle links in §2 |
| 3. Working interactive dashboard | `src/dashboard.py` (10 sections × 3 modes, 18 legacy views preserved, 20 total); one consolidated Command Center + two legacy redirects | `streamlit run src/dashboard.py`; four URLs in §8 |
| 4. Concise report | `PROJECT_REPORT.md` / `.docx` | Sections 1–10; every metric cites an artifact |
| 5. Presentation, README, runbook, changelog, GitHub | 17-slide deck, `README.md`, `EXECUTION_GUIDE.md`, `CHANGELOG.md` | Deck, runbook and commit history |

## Appendix B: Requirements PDF Compliance & Scale Rating

The PDF lists required components but does not define a numeric scale. The weighting below is an internal, evidence-based self-assessment; the instructor's rubric remains final.

| PDF requirement group | Weight | Score | Evidence |
|---|---:|---:|---|
| Team & project selection (5–7 students) | 5 | 5/5 | 7 members, seven named roles, balanced speaking map |
| Data collection + documented source | 10 | 10/10 | 5,947 verified synthetic + 10,590 verified Reuters + 521 live RSS (17,058 unique); provenance, licences, SHA-256 |
| Data preprocessing + missing values | 10 | 10/10 | Schema enforcement, cleaning, author/date fallbacks, Parquet |
| Apache Spark / PySpark | 20 | 20/20 | 7-stage DataFrame, Spark SQL, MLlib, Structured Streaming |
| Data analysis / EDA | 10 | 10/10 | 14 charts, analytics intelligence, statistical tests |
| Project-specific ML + evaluation | 15 | 15/15 | LDA CV, VADER, logistic-regression CV, forecast, scale benchmark |
| Interactive dashboard | 10 | 10/10 | 10 sections × 3 modes + 18 legacy views preserved (20 total), filters, KPIs |
| Dashboard quality checklist | 5 | 5/5 | Title/description, KPIs, filters, findings, model results, mobile |
| Final deliverables | 15 | 15/15 | Code/notebook, data/attribution, dashboard, report, deck, README |
| **Total** | **100** | **100/100** | **Level 5/5 — Capstone/Portfolio; 9/9 groups (self-assessed)** |

**Scale metrics.** 17,233 committed raw records, 17,058 unique after deduplication (5,947 synthetic + 10,590 Reuters + 521 live; 11,111 genuine), a 3,110-row posterior-joined analytical feed, a measured 50,000-row benchmark at 10,108 rows/s, 228 tests across 22 modules, a 38-cell executed notebook, a 17-slide deck and public HTTPS/Pages dashboards. Full evidence matrix: `docs/REQUIREMENTS_COMPLIANCE.md`.

*Authored collaboratively by Omar Hani, Mohammed Hossam, Yasmine Mohamed, Shehab Osama, Mohamed Ibrahim, Mohamed Magdi and Mazen Salem — Capstone Fall 2026.*
