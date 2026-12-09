# Changelog

All notable changes to this project are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and the project uses semantic versioning.

## [Unreleased]

### Added
- **Model Evidence, Exact Spark Linear SHAP, Three-Layer Dataset Audit & Cloudflare Tunnel (2026-12-09):**
  - Extended `src/phase2_leakage_eval.py` with `compute_model_evidence()` generating **Validation Comparison** (5 models on identical `StratifiedGroupKFold` CV + untouched Reuters test: Spark MLlib LR, Scikit-learn LR, SGD Modified Huber, Multinomial NB, Majority Baseline), **Final Test Performance** (`0.9765` OvR ROC-AUC, `0.3186` Log-Loss, `1,749` correct / `138` misclassified), **Global Feature Importance** via exact Interventional Linear SHAP (`max additivity error = 2.13e-14`; **99.51%** Lexical Tokens TF-IDF vs **0.39%** Derived Date Control), **Length & Vocabulary Signal** (`Q1–Q4` word-count quartiles), **6 Local SHAP article tornado examples**, **Calibration Buckets**, and **Selected Hyperparameters + Time-Shift / Derived-Year Non-Leakage Checks**.
  - Updated `src/dashboard.py` (`Model Performance`, `Dataset & Growth`), fixed all 53 deprecated `use_container_width=True` calls to `width="stretch"`, and updated Cell 24/25/37 of the executed Jupyter notebook (`notebooks/News_Article_Analysis_Pipeline.ipynb`).
  - Added Three-Layer (`Layer A` raw / `Layer B` cleaned / `Layer C` analytical, plus `--no-cap`) tracking to `src/build_unified_corpus.py`.
  - Added `scripts/start_cloudflare_tunnel.py` (`--check`, loopback Quick HTTPS Tunnel `trycloudflare.com`, or Named Tunnel via `CLOUDFLARE_TUNNEL_TOKEN`) + 6 unit tests in `tests/test_cloudflare_tunnel.py` and 1 Model Evidence / SHAP test in `tests/test_phase2_evaluation.py` (raising the automated test floor to **228 tests across 22 modules**).

### Earlier Additions
- **Phase 2 leakage-safe evaluation, 10-section dashboard and verified growth analytics
  (2026-12-07):** new `src/phase2_leakage_eval.py` builds leak groups from content hash,
  normalized title and canonical URL, splits whole groups with `StratifiedGroupKFold`
  (seed 42), fits the Spark pipeline and `regParam` CV on the training split only, and
  scores the untouched test split once. Reuters-21578 reaches **0.9269 accuracy /
  0.8356 macro-F1 / 0.9262 weighted-F1** on **1,887** test rows (7,547 train, 17 classes,
  0 groups crossing, zero overlap on all four channels). The synthetic benchmark is
  recorded as **`not_evaluable`** because 5,947 template rows collapse to 610 groups and
  Business/Politics are absent from test; no synthetic score is published. Evidence:
  `data/phase2_evaluation.json`, `data/phase2_split_manifest.json`,
  `docs/PHASE2_EVALUATION.md` and 25 tests in `tests/test_phase2_evaluation.py`.
- **Dataset & Growth and Data Quality sections:** the Streamlit workspace now exposes
  exactly **10 main sections** (Overview, News Explorer, Topic Intelligence, Sentiment
  Analysis, News Trends, Source Intelligence, Dataset & Growth, Model Performance, Data
  Quality, Live Monitoring). A **Section View** selector preserves all **18 legacy views**
  (20 views total). Growth uses genuine live publication vs ingestion clocks, month-over-
  month change, trailing Z-scores on counts only, source activity and publication→ingestion
  lag; no Z-score is applied to raw text or categories. Data Quality exposes missing-value,
  deduplication, cross-source overlap, text-integrity, SHA-256 and reproduction evidence.
  `src/growth_analytics.py` carries the reusable calculations; 17 tests cover them.
- **Submission refresh:** README, report/DOCX, 17-slide deck, notebook appendix and
  compliance/verification docs now state the Phase 2 headline metrics, the 10-section
  navigation, the verified 17,058-record corpus and the **228-test** floor.
- **Phase 0/1 dataset audit, normalization, deduplication and cap validation (2026-12-07):**
  new `src/build_unified_corpus.py` audits only the corpora actually present, normalizes
  them into one transparent schema, removes exact duplicates, verifies cross-source
  overlap and enforces `0 < N_final <= 500,000`. Verified result: **17,233 raw rows →
  17,058 unique** (175 exact duplicates removed: 53 synthetic + 122 Reuters; zero
  cross-source overlap), of which **11,111 are genuine** (10,590 Reuters + 521 live).
  Cap utilization is **3.4116%**; no records were added or fabricated. Evidence:
  `data/unified/corpus_manifest.json`, `data/unified/dataset_audit.json`,
  `data/unified/DATA_QUALITY_REPORT.md` and `docs/DATASET_AUDIT.md`.
- **Phase 0 claim corrections:** removed the unsupported “2.7M-document target”, clarified
  that Kaggle *All the News* 1.0/2.0 are **not present locally** and contribute no metric,
  distinguished raw committed rows (17,233) from verified unique rows (17,058), and
  labelled the 9/9, 100/100 and Level 5/5 ratings as **internal self-assessment**, not an
  official grade.
- **New tests:** `tests/test_unified_corpus.py` covers schema normalization, text cleaning,
  hashing, URL normalization, deduplication policy, cross-source overlap, cap enforcement
  (including deterministic over-cap selection), empty-corpus rejection, provenance and
  All-the-News discovery.
- **18-section workspace consolidation and submission refresh (2026-12-07):**
  the Streamlit workspace now exposes **18 sections = 6 mode-aware views**
  (Overview, News Explorer, Topic Analysis, Sentiment Analysis, Model
  Performance and Live Monitoring) **+ 12 batch deep-dives**, replacing the
  former "six-section" wording across the report/DOCX, README, execution
  guide, manifest, team roles, landing page, Command Center and 17-slide
  deck. The 38-cell notebook records the live-layer evidence, and the
  submission set reconciles to the 3,110-row sample Command Center, 3,631
  sample + live rows, 521 live articles (19 `term-overlap` + 502
  `feed-category`, 0 `Unassigned`) and a 36.65 MB repository.
- **Transparent live topic fallback and source profiles (2026-12-06):** the
  streaming inference now excludes the synthetic placeholder topic, scores
  title + cleaned content with stemming and IDF weighting, and accepts a
  fitted-LDA topic only when at least two distinctive terms match at score
  ≥ 0.07. Other rows keep the publisher's genuine feed section
  (`World`/`Business`/`Technology`) as `feed-category`. The 521-row snapshot is
  **19 `term-overlap` + 502 `feed-category`, 0 `Unassigned`, 0 placeholder**.
  The Streamlit topic views distinguish model-labelled from feed-category rows,
  and the single-publisher Reuters profile now shows a within-publisher topic
  mix instead of a dead-end lift message.
- **Project Requirements PDF audit and scale rating (2026-12-05):** added
  `docs/REQUIREMENTS_COMPLIANCE.md` with a 9/9 requirement-group matrix,
  a transparent 100-point weighting and a five-level maturity scale. The
  project is rated **100/100** and **Level 5/5 — Capstone/Portfolio**, with
  17,233 committed records, a 50,000-row benchmark, 152 tests and four public
  URLs as evidence. Updated the README, report/DOCX, submission manifest,
  execution guide, notebook appendix, slide outline and closing deck slide.
- **Hybrid live RSS → Spark Structured Streaming layer (2026-12-05):**
  added a genuine additive live path beside the untouched historical
  lakehouse. `src/ingest_live_rss.py` polls BBC, NYT and NPR feeds with
  retries/backoff, append-only 16-column provenance, ID + normalized-URL
  deduplication, malformed-record quarantine and JSONL emission;
  `src/streaming_news_pipeline.py` runs a real Spark `availableNow` file-source
  query with schema enforcement, cleaning, a 7-day watermark,
  `dropDuplicates`, reused VADER scoring and fitted-LDA `term-overlap` topic
  inference, then writes a separate idempotent `data/live/processed_parquet`
  sink with checkpoints, batch audit and `live_status.json`. The committed
  snapshot is **521 genuine articles** (BBC 165, NYT 272, NPR 54, plus 30
  retained CBS seed rows), **0 duplicate IDs** and **172 alerts**; a restart
  stays at 521. Historical Reuters/synthetic SHA-256 hashes are unchanged.
- **Six-section mode-aware dashboard (2026-12-05):** `src/dashboard.py` now
  renders Overview, News Explorer, Topic Analysis, Sentiment Analysis, Model
  Performance and Live Monitoring in Historical (full selected lakehouse:
  6,000 synthetic or 10,712 Reuters), Live (521) and Combined (6,521 or
  11,233) modes, with configurable 15/30/60/120 s auto-refresh,
  per-feed collection status, last successful collection, checkpoint/batch
  audit, duplicate integrity and empty/error states. All twelve original
  batch views remain in the same navigation radio. Mobile breakpoints cover
  iOS Safari and Android Chrome.
- **Consolidated offline dashboard (2026-12-05):** retired the two ~5 MB
  Plotly exports; `dashboard/interactive_dashboard.html` and
  `interactive_dashboard_real.html` are now ~2 KB redirects to the
  posterior-joined Command Center, keeping both old public URLs alive while
  removing ~10.6 MB of duplicate bundles.
- **Portability and reliability (2026-12-05):** bundled a Windows-only
  `winutils.exe`/`hadoop.dll` shim under `tools/winutils/`, activated only when
  `os.name == "nt"`; macOS/Linux keep normal Spark native libraries.
  `.gitignore` excludes checkpoints and runtime JSONL.
- **Hybrid verification and documentation (2026-12-05):** added
  `docs/HYBRID_ARCHITECTURE.md` (contracts, dedup/checkpoint design, 12-scenario
  matrix, limitations) and `TEAM_ROLES.md` (read-only seven-member ownership
  map); updated README, report, execution guide, manifest, slide outline,
  architecture diagram and deck. The suite grew from 130 to **152 tests**
  across 18 modules, including real Spark streaming restart/idempotence,
  collector retry/outage, six-section × three-mode dashboard and portability
  contracts. `data/real_news/live_rss_sentiment.json` was regenerated for the
  521-row snapshot: mean **−0.1058** (95% CI **−0.1528 to −0.0573**), 245
  negative / 196 positive / 80 neutral.
- **Submission manifest and final compliance checklist (2026-12-04):**
  added `SUBMISSION_MANIFEST.md`, mapping each PDF deliverable to its exact
  file, command, artifact and public URL, with the 7-member roster, dataset
  hashes, measured results and a pass/fail checklist. Linked it from the README,
  documentation index and execution guide.
- **Compliance review response - dataset attribution register (2026-12-04):**
  `README.md` and `PROJECT_REPORT.md` §2 now carry a source/attribution
  table that separates the **genuine Reuters-21578** corpus from the
  **synthetic 6,000-article benchmark**, names the 289-article live RSS sample,
  and states that Kaggle *All the News* is a schema reference only. The table
  links the NLTK package, the original UCI KDD archive, the Kaggle page and a
  public CSV mirror, records the Reuters "research purposes only" licence and
  the publisher-copyright note for RSS, and publishes both raw-corpus SHA-256
  hashes. The report reference list now carries the same links.
- **Dashboard verification dossier (2026-12-04):** added
  `docs/DASHBOARD_VERIFICATION.md` with a 12-view × 2-corpus matrix (24/24
  runs, 0 exceptions), 12 filter/interaction checks (0 exceptions), live
  Chromium screenshots in `docs/screenshots/`, reproduction commands and the
  scope limits of headless `AppTest`.
- **Submission report consolidation (2026-12-04):** replaced the 14,900-word
  report with a ~3,000-word, ten-section `PROJECT_REPORT.md` / `.docx`, removed
  the duplicate `PROJECT_REPORT_CONCISE.*` edition and regenerated the DOCX
  with three key figures. The report keeps the problem, dataset/provenance,
  methodology, Spark usage, measured results, dashboard evidence, limitations
  and the PDF deliverable map, with every metric tied to a committed artifact.
- **Command Center accuracy and corpus filter (2026-12-04):** replaced the
  "Pipeline live / 14.2k articles/hr" badge with a **Committed snapshot** label,
  replaced the hard-coded `+14.2% MoM` with an artifact-derived six-month delta
  (hidden when history is insufficient), and removed the estimated
  entity-sentiment fallback so bars use the exact `positive` / `neutral` /
  `negative` counts. Date, source and search controls now cross-filter every
  KPI, chart and the feed, and a new **Corpus** filter isolates the 2,750
  synthetic rows from the 360 genuine Reuters rows. Search is labelled by its
  actual fields. Added regression coverage for the corpus split, bringing the
  suite to **130 tests**.
- **Explicit data journey in the deck (2026-12-04):** slide 1 now carries a
  persistent strip - Raw CSV / RSS → Schema + cleaning → HDFS / MapReduce →
  PySpark LDA + ML → Parquet / MongoDB → Streamlit + HTML → Findings - and the
  speaker outline tells the presenter to walk it once at the opening. The deck
  remains 17 slides.
- **Stage 4b - unsupervised LDA cross-validation in the production pipeline
  (2026-12-03):** `src/spark_pipeline.py` now runs a configurable 3-fold LDA
  CV on the cached CountVectorizer features immediately after training the
  deployed model. Each fold retrains on k-1 folds and scores held-out log
  perplexity (lower is better); the result is written to
  `model_selection.unsupervised_cross_validation` in both
  `data/pipeline_analytics_summary.json` and
  `data/real_news/pipeline_analytics_summary.json`. At k=6 the synthetic
  corpus scores **4.9332 ± 0.0058** (folds 4.9287 / 4.9296 / 4.9414) and
  Reuters **7.2349 ± 0.0306** (folds 7.2213 / 7.2060 / 7.2773). The CLI exposes
  `--cv-folds` (0/1 disables it for smoke tests); `src/supervised_classifier.py`
  mirrors both corpora into `data/spark_ml_pipeline_metrics.json` under
  `lda_cross_validation`, and the Streamlit Cross-Corpus view displays them
  beside the supervised `CrossValidator`. This is the unsupervised counterpart
  to the 3-fold supervised model selection, not a post-hoc script.
- **Stored LDA posteriors in the Command Center feed (2026-12-03):**
  `src/build_command_center.py` now joins `article_id` to the synthetic and
  Reuters Parquet lakehouses and reads `topic_label` / `topic_confidence`, so
  the feed uses the Stage-5 dominant-topic posterior instead of a display-only
  keyword match. The committed payload reports **3,110 / 3,110 LDA-labelled
  rows (100% coverage; 2,750 synthetic + 360 Reuters)** and
  `provenance.article_posteriors` records the counts; the keyword path remains
  only as a fallback for a checkout without the git-ignored lakehouse. The
  Streamlit drawer and static template now say "dominant-topic LDA posterior"
  and "posterior n/a" rather than claiming a keyword rule.
- **All-in-one execution runbook (2026-12-03):** added
  `EXECUTION_GUIDE.md`, covering prerequisites, one-click and component-by-
  component commands, both Spark CV tracks, Hadoop/MapReduce, MongoDB,
  Streamlit, static dashboards, Docker, notebook, report/PPTX export, the
  129-test protocol, artifact map, verification checklist and troubleshooting.
  Linked from `README.md`, `PROJECT_REPORT.md` and `docs/README.md`.
- **Live RSS sentiment artifact (2026-12-02):** applied the same VADER scorer
  to the 289-article multi-publisher RSS sample and committed
  `data/real_news/live_rss_sentiment.json` — mean **−0.0909** (95% CI
  −0.1463 to −0.0321), 140 negative / 112 positive / 37 neutral, with
  per-publisher means and top positive/negative examples. This closes the last
  corpus without a committed sentiment summary and is reported in §5.3.1.
- **Publisher concentration in the source profile (2026-12-02):**
  `src/analytics_intelligence.py` now reports a publisher Herfindahl-Hirschman
  index and effective-source count, so concentration is explicit rather than
  implied. The synthetic corpus has 8 publications and HHI 0.125 (~8.0
  effective sources); the single-publisher Reuters corpus has HHI 1.000 (1.0
  effective source), and source-lift claims are suppressed there because they
  are undefined by design.
- **Student IDs in the three written deliverables (2026-12-02):** the 7-member
  roster in `README.md`, `PROJECT_REPORT.md` and the PowerPoint title slide now
  carries the supplied student IDs (the Streamlit browser deliberately stays
  ID-free).
- **Required Spark MLlib Pipeline** (`src/supervised_classifier.py
  --spark-ml` / `--all`): one explicit 11-stage `Pipeline` —
  `StringIndexer → RegexTokenizer → StopWordsRemover → CountVectorizer → IDF →
  StringIndexer → OneHotEncoder → VectorAssembler → StandardScaler →
  VectorAssembler → LogisticRegression` — trained on both corpora. Results:
  synthetic **1.0000 accuracy / 1.0000 macro-F1** (template-separable
  correctness check) and Reuters **0.9257 accuracy / 0.8411 macro-F1 / 0.9250 weighted-F1** across 17 classes.
  Evidence: `data/spark_ml_pipeline_metrics.json`,
  `data/spark_ml_predictions_sample.csv`; five regression tests.
- **Spark MLlib cross-validation:** 3-fold `CrossValidator` + `ParamGridBuilder`
  over `regParam ∈ {0.01, 0.05, 0.1, 0.5}` on the training split. Reuters selects
  `regParam=0.01` (mean validation F1 **0.9265** vs 0.9215/0.9117/0.8318) and refits before
  the held-out test (**0.9257** accuracy / **0.8411** macro-F1); synthetic F1 1.0000.
  Full CV runtime: **39.32 s** synthetic / **35.94 s** Reuters.
- **Unsupervised cross-validation** (`src/lda_topic_selection.py`): the k sweep
  now also runs a 3-fold CV at the production `k=6`, scoring held-out log
  perplexity per fold. Result: **4.9332 ± 0.0058** (folds 4.9287 / 4.9296 /
  4.9414), written to `data/lda_k_sweep.json` alongside the per-k held-out
  sweep. The refreshed sweep also records `heldout_log_perplexity` for every
  k and keeps the statistical knee at `k=3`.
- **Analytics intelligence** (`src/analytics_intelligence.py`): topic
  specificity/category purity, per-source profiles and lift, recent-3-month
  momentum, pattern discovery (co-movement, source lift, term Jaccard),
  non-parametric statistics (Kruskal-Wallis, chi-square/Cramér's V, Spearman,
  bootstrap CIs), the descriptive→diagnostic→predictive→prescriptive
  framework, a 40-hour review-capacity allocation and generated decision
  insights for both corpora. Evidence: `data/analytics_intelligence.json`,
  `data/real_news/analytics_intelligence.json`. New Streamlit
  "Analytics Intelligence" view and three static Plotly figures.
- **Streamlit Obsidian Dark UI & contrast fix** (`.streamlit/config.toml` +
  `src/dashboard.py`): resolved white-sidebar transparent-text bug, unified dark
  obsidian styling across sidebar and all 12 views, replaced sidebar code tags
  with pill chips, and added shared `style_plotly()` helper.
- **Notebook rebuild & repo cleanup:** reorganized into 45 cells at the time
  (later consolidated to **38**: 16 code + 22 Markdown — see the 2026-12-02
  entry), with a clean `[Markdown -> Code]` pair per section, removed 3
  duplicate `notebook_*.png` saves
  (`17 -> 14` unique charts, saving 3.41 MB), compressed inline previews
  (`4.15 MB -> 0.56 MB`), shared `src.spark_pipeline` helpers, real PySpark
  DataFrame/Spark SQL section, Spark MLlib results
  section and an artifact-backed analytics-intelligence cell. Re-executed with
  `scripts/reexecute_notebook.py`.
- **Documentation:** README and report now include a Reuters-vs-synthetic
  comparison, a Phase 1–5 requirement matrix, a Streamlit verification table,
  and a "What Changed / Problems Faced / Resolutions" section.
- **Intelligence Command Center** (`src/build_command_center.py`,
  `dashboard/command_center.template.html`): a self-contained dark-mode
  dashboard with 11 topics, a brushable 24-month timeline, entity sentiment
  bars, a cross-filtered article feed and a slide-over inspector. Built from the
  committed PySpark summaries, HBase records and raw corpora.
- **Publish Dashboards** workflow (`.github/workflows/pages.yml`) and
  `docs/SHARING.md`: GitHub Pages is the primary public route; Streamlit
  Community Cloud, Docker and LAN options are documented.
- `requirements-dashboard.txt` — slim Streamlit Cloud runtime.
- `tests/test_command_center.py` — 6 payload/artifact contract tests.
- `CONTRIBUTING.md`, `CITATION.cff`, `.editorconfig` and a `docs/` index.
- README production-extensions summary and build/status badges.

### Changed
- **Final pipeline, dashboard and documentation refresh (2026-12-03):** the
  synthetic and Reuters production runs were re-executed with Stage 4b, so
  their measured wall-clock totals are now **174.25 s** and **228.39 s**
  (pre-CV fit baselines: 52.08 s / 68.4 s). Regenerated the Command Center
  payload (3,110 rows, 100% LDA-posterior coverage), both static Plotly
  dashboards, the Streamlit CV view, `PROJECT_REPORT.docx`, the 17-slide PPTX
  and the notebook/report/README runtime statements. The 7-member role
  descriptions now name the Stage-4b CV, posterior-joined feed and the
  all-in-one execution guide; `EXECUTION_GUIDE.md` was added and linked from
  the README, report and docs index. The 129-test floor is unchanged.
- **Lossless image optimization (2026-12-02):** all 16 PNG charts and the
  architecture diagram were recompressed with `oxipng` (`-o max`, metadata
  preserved). Pixel dimensions and 300-DPI tags are unchanged; the deck and
  Word report were regenerated from the optimized images, bringing the total
  folder to **~56 MB including `.git`** (~41 MB working tree).
- **Notebook appendices consolidated (2026-12-02):** replaced the five
  validation appendix cells with one artifact-backed evidence index, reducing
  the notebook from 45 to **38 cells** (16 code + 22 Markdown) without dropping
  any evidence; README and report now cite the new count.
- **Sentiment analysis documented end to end (2026-12-02):** added report
  §5.3.1 covering the distributed VADER UDF, per-corpus means and bootstrap
  CIs, topic ranges, Kruskal-Wallis results, dashboard/chart usage and the
  lexical-model limitation; all figures come from the committed
  `analytics_intelligence.json` artifacts.
- **Role/file ownership refreshed (2026-12-02):** the 7-member roster now
  names the sentiment/ML and dashboard deliverables explicitly in README,
  report §1/§7.1, the slide-deck outline, the PPTX team slide, the Streamlit
  team card and source headers; stale “119-test” and old role labels were
  corrected to 129 tests and the new titles.
- **Report conclusion (2026-12-02):** added `Section 10: Conclusion` to
  `PROJECT_REPORT.md`, covering the problem, dual-corpus method, Spark usage,
  measured results, dashboard, limitations and an explicit submission verdict,
  so the report matches the course PDF's required structure end to end.
- **Course-requirement matrix (2026-12-02):** the README verification table and
  report §8.3 now mirror the course PDF one-for-one — team size, data
  collection/source, preprocessing and missing values, Spark usage, EDA,
  project-specific analysis/ML evaluation, interactive dashboard, dashboard
  KPIs/filters/findings and the six final deliverables — with a file-level
  evidence link for each row.
- **Submission footprint below 70 MB (2026-12-02):** removed Python/ruff
  caches and compacted the repository history into one clean commit, so the
  folder now stays **under 70 MB including `.git`** (previously ~70.3 MB with
  23 commits carrying superseded dashboard, notebook and report blobs). The
  full history was exported first; all current source, datasets, artifacts and
  the 129-test suite are unchanged.
- **Disk-footprint guard (2026-11-29):** `run_all.py` now deletes its own
  git-ignored HDFS block replicas, Sqoop staging DB/CSVs, Flume spool, Pig
  staging, ZooKeeper transaction log and Python caches after every run (also on
  failure). `--keep-runtime` preserves them for inspection; `--clean-only`
  cleans an existing run. This prevents a full run from inflating the folder
  from ~70 MB to ~130 MB; all committed summaries, command logs and query
  results are untouched.
- Test suite is now **129 tests across 14 modules** (119 existing + 4 Spark ML
  pipeline tests + 1 cross-validation test + 5 analytics-intelligence tests);
  report, deck, README, CI labels and CONTRIBUTING were updated from the
  historical 113 count.
- Removed unused imports and the unused `ChannelEmpty` class to reduce noise.
- `PROJECT_REPORT.docx` now embeds 1400 px JPEGs instead of full-resolution
  PNGs: 9.9 MB → 1.8 MB with all 18 figures retained. Full-resolution charts
  remain in `visualizations/`.

### Fixed
- **Topic selector `KeyError` under headless interaction (2026-12-04):** the
  Topic Modeling `format_func` assumed it always received a raw `Topic_N` key.
  Streamlit's `AppTest` can echo the already-formatted label back as the widget
  value, which raised `KeyError` when a topic was selected. The formatter is
  now idempotent (returns non-key input unchanged), so both the browser and the
  test harness can select any topic. Covered by the strengthened
  `tests/test_dashboard.py`, which now renders all 12 views and exercises the
  topic and article filters.
- **Streamlit Command Center first load (2026-12-02):** the view rebuilt the
  Command Center feed on first paint, importing NLTK/VADER and taking ~73 s.
  `load_command_center_data()` now reads the JSON island already embedded in
  `dashboard/command_center.html` in ~26 ms, with the live builder kept as a
  fallback; no duplicate payload file is committed. The command-center tests
  read that same island, cutting their runtime from ~73 s to under 1 s.
- **Direct-script Spark imports (2026-11-30):** running
  `python src/supervised_classifier.py` failed with
  `ModuleNotFoundError: No module named 'src'`; the module now prepends the
  project root to `sys.path` and pins `SPARK_LOCAL_IP` / `PYSPARK_PYTHON` for
  local Windows runs. The `winutils.exe`/native-Hadoop warnings are documented
  as non-fatal.
- **LDA label alignment (2026-11-27):** LDA topic indices are not stable
  across runs, so the fixed index→label map could pair, for example, a
  Politics article with "Clinical Medicine & Genomics." Labels are now
  assigned **post-hoc from each cluster's majority `category`** (clustering
  remains unsupervised), and `metadata.label_diagnostics` records the
  majority and share; `metadata.label_mode` now records `majority-category`
  for the synthetic corpus instead of the obsolete `curated` value. The corrected five-cluster structure is Clinical
  Medicine & Genomics 951 (15.8%), Grid Decarbonization & Clean Energy 723
  (12.1%), Quantum Physics & Advanced Materials 470 (7.8%), Markets, Politics
  & Regulation 2,386 (39.8%; Business + Politics merged), and AI
  Infrastructure & Compute 1,470 (24.5%); one LDA component has no dominant
  assignments. Regenerated the Parquet lakehouse, analytics summary, drift
  monitor, forecast evaluation, MongoDB offline collections, 17 charts, all
  three HTML dashboards, report, DOCX and PPTX. The only negative-sentiment
  cluster is now Quantum (−0.028); the publisher cross-tab is reported as a
  null result (38.3–41.6% Markets share across every publisher), not as
  editorial bias.
- Refreshed report, README and deck metrics against the 2026-11-27 artifacts:
  pipeline 52.08 s (pre-CV fit baseline; 174.25 s with the 2026-12-03 Stage 4b
  CV), Reuters 68.4 s (pre-CV; 228.39 s with Stage 4b), Hadoop 4.28 s / 77 commands, HDFS
  6,236,201 logical bytes, Hive 26,594 rows scanned, overall sentiment +0.454,
  current publisher shares and MapReduce term frequencies.
- Documentation count drift: the Q&A bank is now consistently cited as 16
  answers (README, report, deck), and the test-suite description as 119 tests
  across 14 modules with the 118-test execution floor. Stale 12-answer,
  53-test and 7-module figures were removed.
- CI (pandas 3) crashed in `src/supervised_classifier.py`: `Series.values`
  returns an Arrow-backed array that scikit-learn cannot index, so
  `run_all.py` stopped before the MongoDB export. The split now materializes
  plain object arrays, and a regression check covers Arrow-backed strings.
- Streamlit **Intelligence Command Center** article cards read non-existent
  payload fields (`topic_label`, `timestamp`, `summary`), so every card showed
  "General" and "No summary available." Cards now use the payload's `topic`
  and `date` plus a new `brief_summary()` digest (markup and syndication
  boilerplate stripped, cut at a sentence boundary), and keyword-labelled rows
  no longer display a fabricated 95% LDA posterior.

### Removed
- `notebooks/News_Article_Analysis_Pipeline.html` — a derived 4.7 MB export of
  the notebook. Regenerate with `jupyter nbconvert --to html` when needed; the
  `.ipynb` with embedded outputs remains the source of truth.
- Hadoop staging/spool intermediates (`sqoop/articles_staging.csv`,
  `sqoop/articles_enriched.csv`, `pig/staging/`, `flume/spool/`) are now
  git-ignored. `run_all.py` rebuilds them; the committed `*_summary.json`
  files retain the measured record counts.
- `notebooks/News_Article_Analysis_Colab.ipynb` and its generator
  `scripts/create_colab_notebook.py` — an unmaintained duplicate of the
  executed pipeline notebook; nothing referenced either file.
- `~$OJECT_REPORT.docx` — a Microsoft Word lock file committed by accident.
- `data/hadoop_ecosystem/sqoop/publishers.csv` and `publishers.json` —
  generated table dumps; now git-ignored alongside the other Sqoop staging
  files.
- `data/hadoop_ecosystem/sqoop/news_staging.db` (2.0 MB) — the SQLite staging
  database is rebuilt by `run_all.py`; `sqoop_summary.json` keeps the measured
  path, table list and byte size. Now git-ignored with the other Sqoop
  intermediates.

## [2.1.0] - 2026-11-21

### Added
- **Submission manifest and final compliance checklist (2026-12-04):**
  added `SUBMISSION_MANIFEST.md`, mapping each PDF deliverable to its exact
  file, command, artifact and public URL, with the 7-member roster, dataset
  hashes, measured results and a pass/fail checklist. Linked it from the README,
  documentation index and execution guide.
- **Supervised ground-truth evaluation** (`src/supervised_classifier.py`):
  9,549 Reuters-21578 articles, 17 editorial categories, 92.57% held-out test
  accuracy, 0.8423 macro-F1, 0.8515 5-fold CV macro-F1.
- **Live multi-publisher RSS ingestion** (`src/ingest_live_rss.py`): 272 articles
  at initial acquisition (the current corpus contains 289) from NYT, BBC, CBS and
  NPR with genuine RFC-822 timestamps.
- **PySpark Structured Streaming** (`src/streaming_news_pipeline.py`): drop-folder
  micro-batches, VADER scoring, breaking-news alerts and a checkpointed Parquet
  sink.
- **Topic-drift monitoring** (`src/topic_drift_monitor.py`): Jensen-Shannon
  divergence and PSI over eight quarters.
- **Cluster IaC** (`docker-compose-cluster.yml`): 10-container NameNode,
  DataNodes, YARN, Spark and MongoDB topology.
- Three new visualizations and matching tests (113 tests across 13 modules).

### Changed
- Report Section 9 now separates *initial limitations* from *implemented
  extensions* and *remaining scope boundaries*.

## [2.0.0] - 2026-11-21

### Added
- **Submission manifest and final compliance checklist (2026-12-04):**
  added `SUBMISSION_MANIFEST.md`, mapping each PDF deliverable to its exact
  file, command, artifact and public URL, with the 7-member roster, dataset
  hashes, measured results and a pass/fail checklist. Linked it from the README,
  documentation index and execution guide.
- Section 9 (limitations, threats to validity, future work) and a 14-entry
  reference list in `PROJECT_REPORT.md`.
- MIT `LICENSE`, `.env.example`, held-out forecast evaluation and a measured
  50,000-article scale benchmark.
- Committed raw datasets, `PROJECT_REPORT.docx` and both offline HTML dashboards
  so a fresh clone is self-contained.

### Fixed
- Report/deck claims now match artifacts (TechCrunch 41.7%, Bloomberg 11.9%,
  FT 13.9%; k-sweep knee k=3 vs production k=6; Reuters 10,788 available →
  10,712 ingested).
- Test runner guards on *executed* (non-skipped) tests instead of discovered.
- CI rebuilt the Parquet lakehouse that a committed summary had masked.

## [1.1.0] - 2026-11-21

### Added
- **Submission manifest and final compliance checklist (2026-12-04):**
  added `SUBMISSION_MANIFEST.md`, mapping each PDF deliverable to its exact
  file, command, artifact and public URL, with the 7-member roster, dataset
  hashes, measured results and a pass/fail checklist. Linked it from the README,
  documentation index and execution guide.
- GitHub Actions workflow: compile, regenerate artifacts, run the suite.
- Kaggle streaming-ingestion adapter and its tests.

### Fixed
- Kaggle CSV column mapping and deprecated `datetime.utcnow()` usage.

## [1.0.0] - 2026-11-21

### Added
- **Submission manifest and final compliance checklist (2026-12-04):**
  added `SUBMISSION_MANIFEST.md`, mapping each PDF deliverable to its exact
  file, command, artifact and public URL, with the 7-member roster, dataset
  hashes, measured results and a pass/fail checklist. Linked it from the README,
  documentation index and execution guide.
- Initial end-to-end pipeline: 6,000-article synthetic corpus, Hadoop MapReduce,
  PySpark LDA + VADER, Parquet lakehouse, MongoDB, Streamlit and offline
  dashboards, 17-slide deck and report.
