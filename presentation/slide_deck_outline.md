# Week 12 Final Presentation & Technical Defense
## News Article Analysis and Topic Extraction (Big Data Architecture)
**Course:** Introduction To Big Data  
**Date:** Week 12 Final Capstone Delivery  
**Team Name:** The Distributed Insights Collective

---

## 👥 7-Member Team Roster & Speaking Schedule

| Member # | Name | Student ID | Team Role | Presentation Slides | Live Demo Segment |
| :--- | :--- | :---: | :--- | :--- | :--- |
| **Member 1** | Omar Hani | **692400470** | **Project Lead & Solutions Architect** | Slides 1, 2, 3, 11, 18 | Opening, ATN Scale, Dataset & Project Vision |
| **Member 2** | Mohammed Hossam | **692400713** | **Hadoop Ecosystem & MapReduce Specialist** | Slides 4, 5, 6 | Hadoop Ecosystem + MapReduce Demo |
| **Member 3** | Yasmine Mohamed | **692400546** | **PySpark Distributed Computing Engineer** | Slides 7, 8 | PySpark Pipeline + Stage 4b CV Execution |
| **Member 4** | Shehab Osama | **692400743** | **NLP, Sentiment & Machine Learning Scientist** | Slides 9, 10 | LDA, Sentiment, Supervised + Unsupervised CV |
| **Member 5** | Mohamed Ibrahim | **692300381** | **NoSQL & MongoDB Database Specialist** | Slides 12, 13 | MongoDB Aggregation Queries |
| **Member 6** | Mohamed Magdi | **692400704** | **Visualization & Dashboards Lead** | Slides 14, 15 | 10-section (21 configured views) Historical/Live/Combined Streamlit + model-labelled Command Center |
| **Member 7** | Mazen Salem | **692400708** | **QA, Benchmarking & Defense Lead** | Slides 16, 17 | 250-test suite, streaming restart evidence, Cloudflare HTTPS, Q&A Defense |

---

## 📑 Slide-by-Slide Presentation Structure (18 Slides)

### Slide 1: Title Slide & Project Overview
- **Speaker:** Omar Hani (Project Lead)
- **Title:** News Article Analysis & Topic Extraction at Big Data Scale
- **Subtitle:** An End-to-End Distributed Lakehouse Pipeline (Hadoop Ecosystem, PySpark, MongoDB, Streamlit)
- **Key Visual:** System architecture banner, university/track insignia, team member badges, and an explicit **data journey strip**: Raw CSV / RSS → Collector + JSONL → Schema + cleaning → HDFS / MapReduce → PySpark LDA + ML → Structured Streaming → Parquet / MongoDB → Streamlit + HTML → Findings.
- **Talking Points:**
  - Brief welcome and problem framing: the exponential proliferation of global uncurated digital news wires.
  - Why traditional tabular spreadsheets collapse under multi-gigabyte unstructured text streams.
  - Walk the audience once across the journey strip so every later slide has a known place in the pipeline.
  - Introducing our 7-member architecture and our deliverables.

### Slide 2: Problem Definition & The 5Vs of Big News Data
- **Speaker:** Omar Hani (Project Lead)
- **Core Headings:**
  - **Volume:** Ingesting multi-gigabyte corpora of full-text articles (thousands to millions of multi-paragraph stories).
  - **Velocity:** High-frequency news feeds streaming from global wires (Reuters, Bloomberg, AP).
  - **Variety:** Heterogeneous unstructured text interspersed with HTML entities, markup noise, missing authors, and varied publication schemas.
  - **Veracity:** Web-scraping artifacts, contradictory sources, and subjective lexical sentiment.
  - **Value:** Transforming noisy raw prose into structured intelligence, market insights, and regulatory signals.
- **Key Metric:** Real-world comparison: Excel row limits (1,048,576 rows) and memory crash vs. horizontal distributed cluster scalability.

### Slide 3: Production-Scale All the News 2.1 Integration
- **Speaker:** Omar Hani (Project Lead)
- **Core Headings:**
  - **Complete corpus preserved byte-for-byte:** 36 Parquet files, **2,688,878 raw rows**, **5,297,634,585 bytes**, SHA-256 manifest; no row deleted, sampled or truncated. Source: Hugging Face `Tooaaan/all-the-news-2-1-Component-one` (revision `76fb9dd75fec97f5fe90175c1496996c86e79b19`).
  - **Five-layer contract:** `raw/` (single full-text copy) → `interim/` (compact all-row audit) → `processed/` (deduplicated metadata index) → `analytical/` (55,872-row sample + sentiment/topics/predictions) → `evidence/` (JSON evidence).
  - **Measured preprocessing:** one bounded-memory PySpark pass in **570.35 s** at **4,714 rows/s**; **138,643** duplicate flags; **2,550,235** rows kept; article text resolves from raw by hash join only for the analytical sample.
  - **Storage outcome:** project data **5.73 GB** (raw 5.30 GB + interim 181 MB + processed 164 MB + analytical 53.8 MB + evidence 0.13 MB) with **one full-text copy**, down from ~8.36 GB.
  - **Baseline boundary:** the legacy 500,000-record cap applies only to the 17,058-row baseline (6,000 synthetic + 10,712 Reuters + 521 live; 11,111 genuine), never to ATN.
- **Key Visual:** five-layer diagram with byte counts and the 2,688,878 → 2,550,235 dedup funnel. Evidence: `data/evidence/atn_integration_manifest.json`, `docs/ALL_THE_NEWS_INTEGRATION.md`.

### Slide 4: Distributed Ingestion & Hadoop HDFS Storage
- **Speaker:** Mohammed Hossam (Hadoop Specialist)
- **Core Headings:**
  - HDFS Block Storage Architecture (128 MB default block splitting, 3x replication factor).
  - Rack-awareness and fault tolerance against worker DataNode termination.
  - NameNode metadata namespace (`fsimage`) + `hdfs dfs` client operations (mkdir/put/cat/ls/du/rm).
  - Raw Ingestion Layer: Handling multi-paragraph text across 6 distinct news domains.
- **Key Visual:** Diagram showing NameNode metadata coordination and DataNode block distribution. Show the rendered end-to-end blueprint from `presentation/architecture.png` (captioned "End-to-end architecture (rendered from report §3.1)") — the PowerPoint generator embeds it here when the PNG is available.

### Slide 5: First-Stage Batch Processing: Hadoop MapReduce
- **Speaker:** Mohammed Hossam (Hadoop Specialist)
- **Core Headings:**
  - Hadoop Streaming Python integration (`mapper.py` and `reducer.py`).
  - **Map Phase:** High-throughput regex tokenization, HTML tag stripping, stopword purging, and bigram candidate emission (`term \t 1`).
  - **Shuffle & Sort:** Native Hadoop hash partitioning and merge-sort key grouping.
  - **Reduce Phase:** Memory-bounded key aggregation with singleton filtering ($N \ge 5$).
- **Key Benchmark:** Linear scaling across input partitions; extracting 2,200+ distinct n-grams in under 5 seconds.

### Slide 6: The Wider Hadoop Ecosystem (Hive, HBase, Pig, Sqoop, Flume, Oozie, ZooKeeper)
- **Speaker:** Mohammed Hossam (Hadoop Specialist)
- **Core Headings:**
  - **Hive:** External Parquet warehouse tables; 6 HiveQL analytical rollups (topic volume ranking, sentiment ranking, month-over-month change) with partition pruning.
  - **HBase:** Column-family NoSQL store (`cf_meta`/`cf_nlp`/`cf_raw`) with salted row keys across 16 regions; 2,000 enriched articles loaded.
  - **Pig:** Pig Latin ETL (`LOAD`/`FOREACH`/`FILTER`/`GROUP`/`JOIN`/`STORE`); 3 scripts, 519K tokens aggregated.
  - **Sqoop:** Bulk RDBMS $\leftrightarrow$ HDFS transfer via SQLite staging; 6,008 rows imported, 6,000 exported.
  - **Flume:** Spooling-directory agent $\rightarrow$ in-memory channel $\rightarrow$ HDFS sink; 500 JSON events (103,790 bytes) streamed.
  - **Oozie:** Workflow + coordinator DAG (`sqoop` $\rightarrow$ `pig` $\rightarrow$ `hive` $\rightarrow$ `spark` $\rightarrow$ `shell`); final status SUCCEEDED, 5/5 actions.
  - **ZooKeeper:** 11 znodes (6 ephemeral) for leader election, distributed config and locks; 3 watches fired.
  - **Cluster Computing (YARN):** CapacityScheduler queues sized from measured on-disk volume; `core-site`/`hdfs-site`/`yarn-site`/`mapred-site` XML emitted.
- **Verification:** the 9-module Hadoop ecosystem stack, 0 failures in the verified 4.28 s run; 77 production-equivalent `hdfs dfs` commands emitted by the local simulation in `data/hadoop_ecosystem/`.

### Slide 7: Distributed In-Memory Processing: Apache Spark Engine
- **Speaker:** Yasmine Mohamed (PySpark Engineer)
- **Core Headings:**
  - Transition from disk-bound MapReduce to memory-resident PySpark Resilient Distributed Datasets (RDDs) and DataFrames.
  - Lazy evaluation and Catalyst Optimizer execution plans.
  - Explicit Schema Enforcement (`StructType`) preventing schema drift and handling corrupted records gracefully.
- **Key Code Snippet:** `SparkSession.builder.master("local[*]").config("spark.sql.shuffle.partitions", "8")`.

### Slide 8: Lakehouse Parquet Storage & Partitioning Strategy
- **Speaker:** Yasmine Mohamed (PySpark Engineer)
- **Core Headings:**
  - Columnar compression: Snappy-compressed Parquet yielding ~92.6% storage reduction over raw CSV (92.58% in the artifacts).
  - Two-level partitioning scheme: `partitionBy("year", "month")` enabling partition pruning during analytical time-slice scans.
  - Cross-platform fault-tolerant writing: native Hadoop FileSystem with PyArrow fallback for Windows environments.

### Slide 9: Distributed Feature Engineering & TF-IDF Vectorization
- **Speaker:** Shehab Osama (NLP, Sentiment & ML Scientist)
- **Core Headings:**
  - Distributed `RegexTokenizer` and custom domain stopword filtering.
  - `CountVectorizer`: Building a 5,000-term distributed sparse vector space with $minDF=3$; its **term counts feed LDA**.
  - `IDF` (Inverse Document Frequency) is computed for downstream TF-IDF analytics, not as an LDA input:
    $$\text{TF-IDF}(t, d, D) = \text{TF}(t, d) \times \log\left(\frac{|D| + 1}{\text{DF}(t, D) + 1}\right)$$
- **Key Visual:** Token frequency distribution curve and sparsity visualization.

### Slide 10: Latent Dirichlet Allocation (LDA) Topic Extraction
- **Speaker:** Shehab Osama (NLP, Sentiment & ML Scientist)
- **Core Headings:**
  - Unsupervised Bayesian topic modeling via PySpark MLlib `LDA`.
  - Online Variational Bayes optimizer for distributed batch scalability.
  - Discovered Latent Topics ($k=6$; five dominant clusters + one unused component):
    - Topic 0: Clinical Medicine & Genomics — 951 articles (15.8%)
    - Topic 1: Grid Decarbonization & Clean Energy — 723 articles (12.1%)
    - Topic 2: Quantum Physics & Advanced Materials — 470 articles (7.8%)
    - Topic 3: Markets, Politics & Regulation — 2,386 articles (39.8%; Business + Politics merge)
    - Topic 4: Unused — no dominant assignments
    - Topic 5: AI Infrastructure & Compute — 1,470 articles (24.5%)
  - Document Dominant Topic Assignment with Dirichlet posterior probability confidence scores; the production pipeline emits Stage 4b 3-fold LDA CV at k=6 on every run, and the Command Center feed joins those stored posteriors on `article_id` (All the News 2.1 rows use the stored MiniBatchNMF dominant-topic weight).
  - **Semantic Labelling:** LDA topic indices are not stable across runs, so each cluster is named **post-hoc from its majority `category`** (`metadata.label_diagnostics` records the majority and share). The clustering itself remains fully unsupervised; real corpora without a category column use auto-derived labels from each topic's top terms.
  - **Selection Evidence Figure:** the generator embeds `visualizations/lda_k_sweep.png` here when available. Speaker caption: "k sweep (438 terms): statistical knee selected k=3; production retains k=6 for interpretability/cross-corpus comparability. An unsupervised 3-fold CV at k=6 gives 4.9332 ± 0.0058 held-out log perplexity, so the deployed k is stable." See `src/lda_topic_selection.py` and `data/lda_k_sweep.json`.

### Slide 11: Real-World Corpus Validation (Reuters-21578 Wire Archive)
- **Speaker:** Omar Hani (Project Lead)
- **Core Headings:**
  - **Authentic Dataset:** NLTK Reuters-21578 news wire corpus - genuine article text (not just headlines), with source links (nltk.org/nltk_data, UCI KDD archive), the Reuters Ltd. research-use licence and a SHA-256 in `data/real_news/provenance.json`.
  - **Authenticity Boundary:** the synthetic benchmark is labelled as such (6,000 raw rows, 5,947 unique; seed 42); no Kaggle file is redistributed or used for any reported metric. The 521-article RSS snapshot is headline + summary only and stays in a separate live sink.
  - **Scale:** 10,712 full-text articles ingested (10,590 unique after deduplication; 1,377,941 words; mean 128.6 words/article) across the 90-category Reuters taxonomy (25 sampled labels recorded in `provenance.json`).
  - **Honest Provenance:** Reuters-21578 carries no timestamps, so dates are derived deterministically across 2024–2025 for `year`/`month` partitioning.
  - **Schema-Faithful:** mapped to the identical 12-column canonical contract, so zero pipeline code changes were required.
  - **One Pipeline, Two Corpora:** `python src/spark_pipeline.py --input-csv <corpus> --auto-labels` — synthetic and real lakehouses both produced and verified.
  - **Phase 2 (authoritative):** leak groups unioned on content hash, normalized title and canonical URL; `StratifiedGroupKFold` (seed 42) assigns whole groups; 7,547 train / 1,887 test; every stage and `regParam` CV fitted on train only. Held-out **0.9269 accuracy / 0.8356 macro-F1 / 0.9262 weighted-F1**, with **zero** overlap on all four leakage channels. The synthetic corpus is **`not_evaluable`** (610 template groups leave Business/Politics absent from test), so no synthetic score is published. Evidence: `data/phase2_evaluation.json`, `docs/PHASE2_EVALUATION.md`.
  - **Historical harness (retained):** the required 11-stage Spark MLlib chain scores **1.0000 accuracy / 1.0000 macro-F1** on the template-separable synthetic corpus and **0.9257 accuracy / 0.8411 macro-F1 / 0.9250 weighted-F1** on 9,549 real Reuters articles across 17 categories. A 3-fold `CrossValidator` over `regParam ∈ {0.01, 0.05, 0.1, 0.5}` selects `regParam=0.01` (validation F1 **0.9265**); synthetic validation F1 is 1.0000. Stage 4b LDA CV gives **4.9332 ± 0.0058** synthetic / **7.2349 ± 0.0306** Reuters at k=6. Evidence: `data/spark_ml_pipeline_metrics.json`.
  - **Genuine Live Layer:** 521 deduplicated RSS articles (BBC 165, NYT 272, NPR 54, CBS 30 retained seed) flow through a Python collector into JSONL, then a real Spark Structured Streaming `availableNow` query with a 7-day watermark, `dropDuplicates`, reused VADER and fitted-LDA term inference, checkpoints and a separate `data/live/processed_parquet` sink (**0 duplicate IDs**, **172 alerts**; restart stays at 521). Live labels are **19 `term-overlap` + 502 `feed-category`, 0 `Unassigned`**: the LDA taxonomy is used only when at least two distinctive terms match at score ≥ 0.07, otherwise the publisher's own section (World/Business/Technology) is retained. The historical lakehouses (6,000 synthetic, 10,712 Reuters) and the 3,510-row Command Center sample are untouched.

### Slide 12: Serving & Persistence: MongoDB NoSQL Document Store
- **Speaker:** Mohamed Ibrahim (MongoDB Specialist)
- **Core Headings:**
  - Why NoSQL document store over traditional RDBMS: polymorphic article structure, nested topic probabilities, and flexible schema evolution.
  - Three distinct collection topologies:
    1. `articles`: Master collection of enriched full-text news stories.
    2. `topic_definitions`: Discovered topic keywords and Dirichlet beta weights.
    3. `publisher_analytics`: Aggregated rollups for rapid operational dashboards.
- **Key Visual:** JSON/BSON document schema diagram.

### Slide 13: High-Performance MongoDB Indexing & Aggregations
- **Speaker:** Mohamed Ibrahim (MongoDB Specialist)
- **Core Headings:**
  - Compound Indexing: `{"dominant_topic": 1, "date": -1}` reducing query execution time from $O(N)$ table scans to $O(\log N)$ B-tree index seeks.
  - Full-Text Search Index: `{"title": "text", "topic_label": "text"}` for sub-millisecond keyword discovery.
  - MongoDB Aggregation Pipeline demonstration: multi-stage `$match` $\rightarrow$ `$group` $\rightarrow$ `$sort` execution.

### Slide 14: Visual Analytics: Topic Distribution & Publisher Coverage
- **Speaker:** Mohamed Magdi (Visualization & Dashboards Lead)
- **Core Headings:**
  - Cross-tabulation heatmap: Publisher coverage mix across topics (Reuters, Bloomberg, WSJ, NYT, TechCrunch, BBC).
  - Honest null result: publishers broadly track the corpus base rates. Every publisher allocates **38.3–41.6%** to Markets, Politics & Regulation and **21.0–26.8%** to AI Infrastructure & Compute; Clinical is 14.5–17.1%, Clean Energy 10.7–13.9% and Quantum 6.8–9.4%. WSJ has the highest AI share (26.8%), Reuters the highest Markets share (41.6%), the FT the highest Clean Energy share (13.9%) and the NYT the highest Quantum share (9.4%). The synthetic generator assigns topic/category independently of publisher, so this is a **null validation check**, not evidence of editorial bias — computed from `data/pipeline_analytics_summary.json` → `publisher_distribution`.
  - **Hybrid dashboard:** the Streamlit workspace renders **10 main sections** (Overview, News Explorer, Topic Intelligence, Sentiment Analysis, News Trends, Source Intelligence, Dataset & Growth, Model Performance, Data Quality, Live Monitoring) in three distinct modes, with 15/30/60/120 s auto-refresh. Sections with more than one view expose a **Section View** selector preserving all **21 configured views**, with **All the News 2.1 as the default Active Corpus**. **Historical** = full selected lakehouse (6,000 synthetic or 10,712 Reuters) with stored LDA posteriors. **Live** = 521 RSS rows only, labelled `term-overlap` or `feed-category`. **Combined** = 6,521 or 11,233 rows with disjoint `ART_`/`RSS_` IDs. The separate consolidated Command Center keeps the 3,510-row model-labelled sample (2,750 synthetic + 360 Reuters + 400 ATN; not the Historical mode), and the two legacy URLs redirect to it.
  - **Source profiles:** the synthetic multi-publisher view reports topic×source lift with a null-validation caveat. Reuters-21578 is single-publisher, so lift is undefined; the dashboard shows its within-publisher topic mix and top-topic share instead, and the topic specificity table remains valid.
- **Key Visual:** Side-by-side display of `publisher_topic_heatmap.png` and `topic_volume_distribution.png`.

### Slide 15: Sentiment Dynamics & Temporal Trajectories
- **Speaker:** Mohamed Magdi (Visualization & Dashboards Lead)
- **Core Headings:**
  - Sentiment polarity distribution across topics (VADER compound score).
  - **Quantum Physics & Advanced Materials** is the only cluster with negative mean polarity ($-0.0282$, 95% CI $-0.0556$ to $-0.0009$). **Grid Decarbonization & Clean Energy** is the most positive ($+0.7868$), followed by AI Infrastructure ($+0.5682$), Clinical Medicine ($+0.5581$) and Markets/Politics/Regulation ($+0.3370$). A Kruskal-Wallis test rejects equal sentiment distributions ($H=1834.59$, $p<0.001$, $\varepsilon^2=0.3054$), so the separation is statistically supported with a moderate effect size.
  - **Specificity and trends:** the merged Markets/Politics cluster has a specificity index of 0.290 (category purity 0.563); the four single-category clusters score 0.732–0.756. Recent-three-month momentum flags **Pct / Bank / Rate +14.95%, z=1.70** as rising on Reuters; no synthetic topic clears the rising threshold (Grid Decarbonization is +17.34% but z=0.87).
  - Multi-year temporal trajectories are stable by construction (~250 articles/month), so no synthetic event-spike claim is made; the drift monitor validates threshold logic rather than synthetic volatility.
  - Held-out 2024→2025 forecast: naive persistence beat the linear trend (macro MAE 10.03 vs 10.72) — an honest negative result on 24 monthly points; chart `temporal_forecast_evaluation.png`, metrics `data/temporal_forecast_evaluation.json`.
  - **Four analytics layers:** descriptive (counts, shares, sentiment) → diagnostic (Kruskal-Wallis, chi-square/Cramér's V, Spearman, co-movement) → predictive (momentum with derived-date caveat) → prescriptive (40-hour review allocation and generated insights) in `data/analytics_intelligence.json`.
- **Key Visual:** Display of `temporal_topic_trends.png` and `topic_sentiment_distribution.png`.

### Slide 16: System Benchmarks, Scalability & Performance Analysis
- **Speaker:** Mazen Salem (Benchmarking Lead)
- **Core Headings:**
  - Comparative execution profiling:
    - Hadoop ecosystem stack (9 modules): 4.28 s in the verified run
    - MapReduce Tokenization: 2,255 terms in ~2.5 s locally
    - PySpark Pipeline (6,000 documents, LDA 20 iterations + Stage 4b 3-fold CV): **174.25 s**; pre-CV fit baseline **52.08 s**
    - PySpark Pipeline (10,712 real Reuters documents + Stage 4b 3-fold CV): **228.39 s**; pre-CV fit baseline **68.4 s**
    - Spark MLlib Pipeline (11 stages + 3-fold CrossValidator over 4 `regParam` values): **39.32 s** synthetic / **35.94 s** Reuters reusing one SparkSession (`0.9257` Reuters accuracy / `0.8411` macro-F1 historical harness)
    - Phase 2 leakage-safe harness: **90.78 s** total for both corpora; Reuters 7,547 train / 1,887 test, **0.9269 accuracy / 0.8356 macro-F1**
    - Unsupervised LDA CV (Stage 4b, k=6): **4.9332 ± 0.0058** synthetic / **7.2349 ± 0.0306** Reuters held-out log perplexity
    - Spark Structured Streaming live batch: 521 rows in the first batch, **172 alerts**, restart adds **0** rows (idempotent sink, checkpoint retained)
    - Parquet Columnar Querying vs. CSV: indicative columnar-scan advantage (not a controlled benchmark)
  - Horizontal scalability projections: projected scale-out model (not measured; pipeline runs `local[*]` on one host).
  - Measured scale benchmark: 50,000 articles at 10,108 rows/s (45 MiB CSV → 7.3 MiB Parquet); labelled linear projection (NOT measured) ~14 s for 143k and ~4.45 min for 2.7M articles. Details in `docs/SCALABILITY_AND_KAGGLE.md`.

### Slide 17: Managerial Recommendations & "What Next?" Decisions
- **Speaker:** Mazen Salem (Benchmarking Lead)
- **Core Headings:**
  - **Action 1 (Enterprise Intelligence):** The genuine file-drop RSS → Structured Streaming path is already running; the production next step is to replace the collector's file drop with a Kafka topic while keeping the same schema, watermark and idempotent-sink contract.
  - **Action 2 (Financial Risk Hedging):** Correlate extracted central bank topic sentiment directly with algorithmic trading volatility signals.
  - **Action 3 (Automated Editorial Monitoring):** Provide media analysts with automated competitor topic gap detection.
  - **Resource optimization:** reallocate 40 weekly analyst-review hours by volume × (1 + positive momentum) × (1 + negative-sentiment risk), clipped to 2–16 h/topic. Synthetic: Markets 15.28 h (baseline 15.91), Grid +0.61 h, Clinical +0.44 h. Reuters: Mln/Dlrs/Net 11.62 h (baseline 12.30), Pct/Bank/Rate +0.50 h, Nil/Prev/Usda +1.51 h. This is a transparent heuristic, not a solved optimization model.
  - **Decision insight example:** Reuters' Pct/Bank/Rate is the fastest-rising topic (+14.95%, z=1.70); the synthetic corpus' lowest-sentiment topic is Quantum Physics (−0.0282). Both are human-review triggers, not trading instructions.

### Slide 18: Conclusion & Technical Defense Handoff
- **Speaker:** Omar Hani (Project Lead)
- **Core Headings:**
  - Summary of accomplishments: full rubric coverage (10/10 self-assessed target; instructor final).
  - **Requirements PDF audit (internal self-assessment, not an official grade):** **9/9 requirement groups**, **100/100 weighted coverage**, **Level 5/5 — Capstone/Portfolio**; full matrix in `docs/REQUIREMENTS_COMPLIANCE.md`. Verified local data: 17,233 raw rows → 17,058 unique (11,111 genuine), 3.41% of the 500,000 ceiling (`docs/DATASET_AUDIT.md`).
  - Verified integration across the 9-module Hadoop ecosystem stack (HDFS, YARN, MapReduce, Hive, HBase, Pig, Sqoop, Flume, Oozie, ZooKeeper), PySpark, MongoDB, and Streamlit.
  - Dual-corpus validation: 5,947 verified synthetic rows + 10,590 verified Reuters wire rows (17,233 raw → 17,058 unique).
  - Evidence depth: **250 passing tests** (24 modules), leakage-safe Phase 2 evaluation (**0.9269 accuracy / 0.8356 macro-F1 / 0.9765 OvR ROC-AUC** on 1,887 untouched Reuters rows), 5-model validation comparison, exact Linear SHAP explainability (**99.51%** lexical tokens, additivity error `2.13e-14`), held-out 2024→2025 forecast evaluation (naive baseline wins), measured 50k-article scale benchmark (10,108 rows/s), honest k-selection reconciliation, analytics intelligence with statistical tests and allocation, the historical Spark MLlib Pipeline with supervised 3-fold cross-validation (**92.57% Reuters accuracy / 0.8411 macro-F1; 0.9265 validation F1**), Stage 4b unsupervised LDA CV (**4.9332 ± 0.0058** synthetic / **7.2349 ± 0.0306** Reuters log perplexity), a 3,510-row Command Center feed with **100%** model-label coverage (3,110 LDA + 400 NMF), a genuine 521-row RSS → Spark Structured Streaming live layer with **0 duplicate IDs** and **172 alerts**, and Cloudflare Tunnel HTTPS sharing (`scripts/start_cloudflare_tunnel.py`).
  - **All the News 2.1 evidence:** 2,688,878 raw / 2,550,235 kept rows; 55,872-row analytical sample; 10 NMF topics; VADER mean +0.2215; SGD logistic **0.8196 accuracy / 0.8131 macro-F1 / 0.5897 log-loss** on **11,175** untouched rows; temporal holdout **0.7568 / 0.7600** (delta **−0.0628**); 9 generated insights and 3 decision triggers in `data/analytical/atn_intelligence.json`.
  - Seamless handoff to Live Interactive Demonstration and technical Q&A session.

---

## 🖥️ Live Demonstration Runbook (5 Minutes)

### Step 0: Hadoop Ecosystem Stack Execution (1 min) - Member 2 (Mohammed Hossam)
- Command: `python src/hadoop/run_hadoop_ecosystem.py`
- Highlight: Watch the 9-module Hadoop ecosystem stack run in order (HDFS format & corpus landing, YARN capacity plan, ZooKeeper election, Sqoop import/export, Flume streaming, HBase load, Hive HiveQL rollups, Pig Latin ETL, Oozie DAG). Point to the 77 production-equivalent `hdfs dfs` commands emitted by the local simulation in `data/hadoop_ecosystem/hadoop_cli_commands.md`.

### Step 1: Terminal MapReduce Execution (1 min) - Member 2 (Mohammed Hossam)
- Command: `python src/mapreduce/run_mapreduce_local.py`
- Highlight: Stream processing via standard POSIX pipes; show instant token and bigram aggregation output.

### Step 2: Distributed PySpark Pipeline Execution (1 min) - Member 3 & 4 (Yasmine Mohamed & Shehab Osama)
- Command: `python src/spark_pipeline.py`
- Highlight: Real-time console logs showing Stages 1 through 7, schema enforcement, Spark MLlib LDA convergence, and Parquet lakehouse creation.
- Optional: Show corpus-agnostic re-run on real data: `python src/spark_pipeline.py --input-csv data/real_news/raw_news_articles_real.csv --output-parquet data/real_news/processed_parquet --output-json data/real_news/pipeline_analytics_summary.json --auto-labels`.

### Step 3: MongoDB Ingestion & Query Verification (1 min) - Member 5 (Mohamed Ibrahim)
- Command: `python src/mongo_loader.py`
- Highlight: Connection check, compound index creation, and live aggregation pipeline grouping.

### Step 4: Interactive Web Dashboard Exploration (1 min) - Member 6 (Mohamed Magdi)
- Command: `streamlit run src/dashboard.py`
- Highlight: Switch **Data Mode** between Historical (6,000 synthetic or 10,712 Reuters), Live (521) and Combined (6,521 or 11,233); walk the 10 sections (Overview, News Explorer, Topic Intelligence, Sentiment, Trends, Source Intelligence, Dataset & Growth with Three-Layer Audit, Model Performance with interactive **Model Evidence + Global/Local SHAP**, Data Quality, Live Monitoring); expose via `python scripts/start_cloudflare_tunnel.py` for instant public HTTPS; and show the consolidated offline Command Center + GitHub Pages URL.

---

## 🛡️ Technical Q&A Defense Cheat Sheet (16 Comprehensive Answers)

### Q1: Why use Hadoop MapReduce when Apache Spark is significantly faster?
**Answer (Member 2 - Mohammed Hossam):**  
"MapReduce serves a distinct architectural purpose in our multi-tier architecture. For the initial, unindexed, raw streaming ingestion of multi-terabyte web logs and news scrapings, MapReduce provides rock-solid fault tolerance with minimal RAM overhead. It executes sequential streaming I/O directly from HDFS blocks without requiring the entire dataset to fit into distributed memory. Once data is cleaned and tokenized, we hand off to Spark's in-memory DAG engine for iterative machine learning (LDA) where Spark outperforms MapReduce by 10x to 100x."

### Q2: How did you select $k=6$ as the number of topics for Latent Dirichlet Allocation?
**Answer (Member 4 - Shehab Osama):**  
"`src/lda_topic_selection.py` swept $k \in [3,12]$ over the same 438-term feature space, recording log perplexity, UMass-style document co-occurrence coherence and topic distinctness (`data/lda_k_sweep.json`). Perplexity was non-monotonic, so it was reported but not decisive; a statistical knee rule (marginal coherence gain <5% of the coherence span) selected $k=3$. Mean UMass coherence was actually best at $k=8$ ($-0.3251$), then $k=9$ ($-0.3848$) and $k=3$ ($-0.3950$), versus $k=6$ ($-0.5111$); held-out log perplexity improved from $5.2095$ at $k=3$ to $4.8200$ at $k=8$. An unsupervised 3-fold CV at the production $k=6$ gives $4.9332 \pm 0.0058$ held-out log perplexity. Production retains $k=6$ because the six-domain synthetic benchmark and cross-corpus comparability require a fixed $k$, and the topic labels are interpretable at $k=6$. This is an engineering/interpretability choice, not a proven optimum; a 5,000-term rerun is future work. No alternative coherence variant was computed."

### Q3: What is the mathematical foundation of Latent Dirichlet Allocation?
**Answer (Member 4 - Shehab Osama):**  
"LDA is a generative probabilistic hierarchical Bayesian model. It posits that each document $d$ is a finite mixture over a set of $K$ latent topics, governed by a Dirichlet prior $\theta_d \sim \text{Dir}(\alpha)$. Each topic $k$, in turn, is a multinomial distribution over the vocabulary $V$, governed by a Dirichlet prior $\beta_k \sim \text{Dir}(\eta)$. The joint distribution is given by:
$$P(W, Z, \theta, \beta \mid \alpha, \eta) = \prod_{k=1}^K P(\beta_k \mid \eta) \prod_{d=1}^D P(\theta_d \mid \alpha) \prod_{n=1}^{N_d} P(z_{dn} \mid \theta_d) P(w_{dn} \mid \beta_{z_{dn}})$$
In Spark MLlib, this is solved via the Online Variational Bayes algorithm (Hoffman et al.), which updates variational parameters on mini-batches, making it highly scalable for massive corpora."

### Q4: Why add Hive, HBase, Pig, Sqoop, Flume, Oozie and ZooKeeper instead of only HDFS + MapReduce + Spark?
**Answer (Member 2 - Mohammed Hossam):**  
"Each service solves a distinct production concern. **Hive** gives analysts a SQL warehouse over the same Parquet lakehouse. **HBase** provides low-latency key lookups for randomly-accessed enriched articles. **Pig** offers a higher-level ETL scripting layer above MapReduce. **Sqoop** connects the Hadoop world to operational RDBMSs. **Flume** handles continuous streaming ingestion. **Oozie** orchestrates the whole DAG as a scheduled workflow. **ZooKeeper** underpins coordination — leader election, distributed configuration and locks — which is what makes HDFS High Availability and HBase region assignment possible. Together they demonstrate operating procedures for a real cluster; local validation is simulation-based."

### Q5: How does your architecture handle node failure during execution?
**Answer (Member 3 - Yasmine Mohamed):**  
"Fault tolerance is guaranteed at both storage and compute layers:
1. At the **HDFS storage layer**, blocks are replicated across three distinct DataNodes (rack-aware). If a DataNode goes down, the NameNode detects missed heartbeats and initiates automatic block re-replication.
2. At the **Spark compute layer**, Spark builds a Directed Acyclic Graph (DAG) of Resilient Distributed Datasets (RDDs) with full lineage graphs. If a worker node crashes mid-computation, Spark simply re-executes only the lost partition's lineage on a surviving worker without restarting the entire job."

### Q6: Why did you choose MongoDB instead of a relational SQL database like PostgreSQL?
**Answer (Member 5 - Mohamed Ibrahim):**  
"News articles are fundamentally semi-structured and polymorphic. Each article possesses variable metadata (multiple authors, varying image attachments, dynamic categories), an array of cleaned tokens, and a dense probability distribution vector across $K$ topics. In MongoDB, this is stored natively as a flexible BSON document without requiring rigid multi-table joins. Furthermore, MongoDB enables horizontal sharding across article IDs and supports built-in text search indexing and aggregation pipelines out of the box."

### Q7: How do you address Data Skew in PySpark when certain news topics or publishers dominate?
**Answer (Member 3 - Yasmine Mohamed):**  
"Data skew occurs when one partition receives a disproportionate volume of records, causing a single executor thread to drag out overall stage completion. To mitigate this:
1. We enforce repartitioning based on hash keys: `df.repartition(numPartitions, "article_id")`.
2. During analytical rollups, we avoid grouping by skewed string categories alone; instead, we implement two-stage aggregation (salting the key with a random integer prefix, aggregating locally, and then reducing across salt prefixes).
3. We set `spark.sql.adaptive.enabled = true` (Adaptive Query Execution), which dynamically coalesces shuffle partitions and splits skewed partitions at runtime."

### Q8: What distinguishes your text cleaning pipeline from basic Python string manipulation?
**Answer (Member 3 - Yasmine Mohamed):**  
"Our cleaning pipeline is distributed across the entire Spark worker cluster using Catalyst-compiled Spark SQL regular expressions (`regexp_replace`) rather than sequential Python loops. Native Catalyst regex expressions execute directly in optimized JVM bytecode without incurring Python-to-JVM serialization (Py4J) overhead. It purges HTML tags, web URLs, entities, and non-alphabetic noise simultaneously while preserving valid tokens."

### Q9: How did you evaluate the sentiment polarity, and what are its limitations?
**Answer (Member 4 - Shehab Osama):**  
"We utilized a distributed VADER sentiment intensity analyzer UDF, which scores compound valence between $-1.0$ (strongly negative) and $+1.0$ (strongly positive). VADER is particularly effective because it handles negations, punctuation emphasis, and booster words. Its primary limitation in financial and political news is domain-specific terminology (e.g., 'interest rate hike' or 'antitrust investigation' are framed objectively by journalists but may register negative valence). In future iterations, fine-tuning a domain-specific model like FinBERT within Spark NLP would enhance contextual precision."

### Q10: Why partition the Parquet dataset by Year and Month?
**Answer (Member 3 - Yasmine Mohamed):**  
"Partitioning by `year` and `month` creates a hierarchical directory structure on disk or HDFS (e.g., `/year=2025/month=04/`). When downstream analytics or dashboards query a specific timeframe, Spark performs **Partition Pruning**, skipping over 95% of irrelevant directory paths and files completely without reading them into memory. This reduces disk I/O and query latency by an order of magnitude."

### Q11: How do you prove the pipeline is not over-fit to the synthetic demo data?
**Answer (Member 1 - Omar Hani):**  
"We ran the exact same PySpark pipeline, unchanged, against a genuine third-party corpus — the NLTK Reuters-21578 news wire archive — ingesting 10,712 real full-text articles. The synthetic benchmark names each cluster from its majority `category` (post-hoc naming only; the clustering itself remains unsupervised), while the real run uses `--auto-labels`, deriving each topic label from the model's own top-weighted terms (e.g., 'Trade / Japan / Market'). The real lakehouse is written to `data/real_news/` and cross-validated by our automated tests, which assert internal consistency between the Parquet row count and the JSON metadata."

### Q12: What is the primary business value of this Big Data architecture to an enterprise?
**Answer (Member 1 - Omar Hani):**  
"The platform transforms millions of noisy, uncurated global news articles into real-time competitive intelligence. Rather than relying on human analysts reading individual articles, executives can monitor automated topic velocity, detect emerging regulatory threats or technology shifts weeks before they reach mainstream awareness, and evaluate sentiment divergence across global competitors with sub-second operational dashboard queries."

### Q13: How do you evaluate predictive accuracy when LDA topic modeling is unsupervised?
**Answer (Member 4 - Shehab Osama):**  
"While LDA is unsupervised for exploratory topic discovery, we validated predictive capability on genuine ground truth with two supervised harnesses. **Phase 2 is the authoritative estimate:** it builds leak groups from content hash, normalized title and canonical URL, assigns whole groups with `StratifiedGroupKFold` (seed 42), fits every preprocessing stage and the `regParam` cross-validation on the training split only, and scores 1,887 untouched Reuters rows once. It reaches **0.9269 accuracy / 0.8356 macro-F1 / 0.9262 weighted-F1** with **zero** overlap on all four leakage channels. The synthetic corpus is recorded as **`not_evaluable`** because its 5,947 rows collapse to 610 template groups and Business/Politics are absent from test; no synthetic score is published. The earlier row-level harness remains as historical evidence: scikit-learn reaches **92.57% / 0.8423 macro-F1**, and the required Spark MLlib Pipeline - `StringIndexer → RegexTokenizer → StopWordsRemover → CountVectorizer → IDF → StringIndexer → OneHotEncoder → VectorAssembler → StandardScaler → VectorAssembler → LogisticRegression` - reaches **92.57% / 0.8411** on 9,549 articles across 17 categories. A 3-fold `CrossValidator` selected `regParam=0.01` (validation F1 **0.9265**). For the unsupervised topic model, Stage 4b adds a 3-fold held-out log-perplexity CV at k=6 (**4.9332 ± 0.0058** synthetic / **7.2349 ± 0.0306** Reuters)."

### Q14: How does the system detect Concept Drift when news cycles evolve over time?
**Answer (Member 4 - Shehab Osama):**  
"We implemented an automated MLOps monitoring layer (`src/topic_drift_monitor.py`) tracking quarterly Jensen-Shannon Divergence (JSD) and Population Stability Index (PSI). Across all 8 quarters (2024-Q1 through 2025-Q4), JSD remained $\le 0.0375$ and PSI $\le 0.0113$ against global baseline. If JSD exceeds $0.15$ or PSI exceeds $0.25$, an automated alert fires recommending model retraining."

### Q15: How does this architecture handle high-velocity streaming data versus batch runs?
**Answer (Member 3 - Yasmine Mohamed):**  
"We run a genuine Spark Structured Streaming `availableNow` query (`src/streaming_news_pipeline.py`) over JSONL dropped by `src/ingest_live_rss.py`. It enforces the live schema, cleans text, applies a 7-day watermark and `dropDuplicates` on `article_id`, reuses the fitted VADER and LDA term dictionary without retraining, fires alerts when sentiment is at or below -0.35, and merges into a separate live Parquet sink. A row keeps a `term-overlap` label only when at least two distinctive terms match at score ≥ 0.07; otherwise it keeps the publisher's feed section as `feed-category`, so all 521 rows are labelled and none is `Unassigned`. Checkpoints plus an idempotent snapshot merge make restarts safe: the first batch wrote 521 rows and 172 alerts, and a restart added 0 rows. The historical lakehouses (5,947 verified synthetic, 10,590 verified Reuters; 3,510-row Command Center sample) are never touched, so batch and live results cannot double-count. We deliberately use a file drop instead of Kafka to keep the university deployment reproducible; the same schema/watermark/sink contract would accept a Kafka source unchanged."

### Q16: How does the deployment scale to a true physical cluster?
**Answer (Member 2 - Mohammed Hossam):**  
"We authored a complete multi-node Docker deployment (`docker-compose-cluster.yml`) specifying 10 distributed containers: 1 HDFS NameNode, 3 DataNodes ($3\times$ replication), 1 YARN ResourceManager, 2 NodeManagers, 1 Spark Master, 2 Spark Workers, and MongoDB. This enables one-command physical cluster provisioning."
