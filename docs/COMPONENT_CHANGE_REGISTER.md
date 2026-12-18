# Component Change Register

This register records, for every graded component, **what was used**, **why**,
**the measured output**, **how to interpret it**, **what changed and why**, and
**benefits / limitations**. Values are read from committed artifacts; no number
is hand-typed for grading.

Final measured project data: **5,727,466,893 bytes (5.73 GB)** across
`raw/`, `interim/`, `processed/`, `analytical/` and `evidence/`
(`data/evidence/atn_integration_manifest.json`, refreshed
2026-12-15T14:19:49+00:00). Automated verification: **250 tests across 24
modules** (`python tests/run_tests.py`). Dashboard: 10 workspace sections,
**21 configured section views**, All the News 2.1 as the default Active Corpus.

---

## 1. Data collection & acquisition

- **Used:** complete All the News 2.1 Hugging Face mirror (36 Parquet files,
  2,688,878 rows, 5,297,634,585 bytes), Reuters-21578 via NLTK (10,712 rows),
  seeded synthetic benchmark (6,000 rows), live BBC/NYT/NPR/CBS RSS snapshot
  (521 rows).
- **Why:** the assignment requires genuine, attributable data with documented
  provenance; a synthetic benchmark provides a pipeline-correctness control,
  while Reuters and ATN provide real-world generalization evidence.
- **Output:** `data/evidence/atn_integration_manifest.json`,
  `data/real_news/provenance.json`, per-file SHA-256 digests and layer byte
  counts; raw ATN files remain the single full-text copy.
- **Interpretation:** every reported number is recomputable from a committed
  artifact; the 500,000-record cap applies only to the legacy baseline
  (17,058 unique), never to ATN.
- **Changed / added / removed:** added the complete ATN mirror and the live RSS
  layer; no raw row was deleted, sampled or truncated; no Kaggle file is
  redistributed.
- **Benefits:** genuine scale (2.69M rows), clear authenticity boundaries,
  reproducible acquisition.
- **Limitations:** the raw mirror is 5.30 GB and therefore excluded from Git;
  ATN is a 2016-2020 historical corpus and a Hugging Face redistribution.

## 2. Preprocessing & five-layer storage

- **Used:** one bounded-memory PySpark pass (570.35 s, 4,714 rows/s) writing an
  all-row audit and a deduplicated metadata index; article text is resolved
  from raw by hash join only for the analytical sample.
- **Why:** the earlier layout stored full normalized text twice (~8.36 GB);
  a single-text lake removes duplication while preserving all raw rows.
- **Output:** raw **5,297,634,585 B**; interim **181,068,670 B**; processed
  **164,414,200 B**; analytical **53,810,959 B**; evidence **127,737 B**;
  project total **5.73 GB**; duplicate flags **138,643**; kept **2,550,235**.
- **Interpretation:** 92.5% of project data is raw data, not copies; all
  dedup/quality decisions are auditable at row level.
- **Changed / added / removed:** replaced duplicated interim/processed text
  copies and a 298 MB SQLite index with a compact audit + metadata index;
  removed only derived duplicates, never raw rows. Added
  `scripts/fetch_atn_analytical.py`, which materializes the git-ignored
  53.3 MB measured analytical layer from the pinned `atn-analytical-v1`
  GitHub Release asset after verifying archive + per-file SHA-256 digests
  (idempotent; refuses to overwrite mismatched local files without `--force`).
- **Benefits:** ~3.24 GB saved, one full-text copy, faster joins, and a clean
  checkout/CI can reproduce the ATN sample and 250-test suite without the
  5.30 GB raw download and without storing 53 MB of Parquet in Git history.
- **Limitations:** text-dependent analysis must join back to raw; the sample
  is capped per section and is not the full corpus; first-time provisioning
  of the analytical layer needs network access to the pinned Release asset
  (offline users can extract it from the portable submission ZIP).

## 3. Spark processing

- **Used:** PySpark DataFrame pipeline (cleaning, VADER UDF, TF-IDF, LDA,
  Stage 4b LDA cross-validation), integrated-corpus Spark aggregates, and a
  Spark MLlib classifier pipeline.
- **Why:** the rubric requires meaningful distributed computation, not a
  single-machine pandas substitute.
- **Output:** full-corpus aggregates
  (`data/evidence/atn_spark_aggregates.json`): **2,567,468 rows** across ATN
  2,550,235 + Reuters 10,712 + synthetic 6,000 + live 521; 34 publishers,
  11 sections, 1,287,442,707 words, 69,735 empty bodies.
- **Interpretation:** Spark is load-bearing for the 2.55M-row ATN aggregation
  and the 40,000-feature classifier; the analytical sample is only for model
  fitting.
- **Changed / added / removed:** added `--integrated-corpus`, the shared
  `src/spark_env.py` bootstrap (bundled `winutils`/Hadoop DLL and loopback
  `SPARK_LOCAL_IP=127.0.0.1` default on Windows so local-mode Python workers do
  not time out on a VM adapter address) and ATN aggregate evidence.
- **Benefits:** genuine large-scale ETL, same code path across corpora.
- **Limitations:** validation uses `local[6]` on one machine, not a real
  multi-node YARN cluster.

## 4. EDA & statistical analysis

- **Used:** full-corpus ATN EDA (publication/section/year/month distributions,
  word-count buckets, quality flags), descriptive statistics, confidence
  intervals, Kruskal-Wallis, chi-square/Cramér's V, HHI concentration, monthly
  spike detection and section-shift analysis.
- **Why:** the rubric rewards meaningful patterns and diagnostics rather than
  charts alone.
- **Output:** `data/analytical/atn_eda.json`,
  `data/evidence/atn_patterns.json` (10 monthly spikes, HHI **0.13273**,
  Reuters **31.24%**, NYT **9.38%**, CNBC **8.85%**; 11 section shifts,
  Unknown +8.44pp, Other −7.22pp, Health +6.90pp; 9 trending sections).
- **Interpretation:** ATN coverage is broad but publisher-concentrated; the
  headline HHI and section shifts describe the full corpus, while sentiment and
  topic means describe the sample.
- **Changed / added / removed:** added ATN-specific pattern discovery,
  statistical tests and evidence artifacts; retained the synthetic/Reuters
  analytics-intelligence contract.
- **Benefits:** full-corpus scope, artifact-backed findings, decision-ready
  interpretation.
- **Limitations:** sample-based sentiment/topic estimates carry sampling error;
  section labels are noisy (7,505 raw labels, 912,273 unknown).

## 5. Machine learning & evaluation

- **Used:** MiniBatchNMF topic model (10 topics), VADER sentiment, SGD logistic
  regression (log-loss) on TF-IDF word unigrams+bigrams (40,000 features),
  group-disjoint train/validation/test split, untouched final test, exact
  Linear SHAP and a 2019-2020 temporal holdout.
- **Why:** a linear model supports exact SHAP and a leakage-safe evaluation;
  NMF gives stable dominant-topic weights for the Command Center.
- **Output:** fit **35,757** / validation **8,940** / train **44,697** / test
  **11,175**, group overlaps **0**; validation SGD accuracy **0.8187** /
  macro-F1 **0.8142**; untouched test accuracy **0.8196**, macro-F1 **0.8131**,
  weighted-F1 **0.8192**, log-loss **0.5897**, mean confidence **0.7221**;
  temporal holdout (2016-2018 train / 2019-2020 test) accuracy **0.7568**,
  macro-F1 **0.7600**, delta **−0.0628**.
- **Interpretation:** the model generalizes to unseen article groups; the
  temporal drop is a disclosed distribution-shift limitation, not a leakage
  artifact.
- **Changed / added / removed:** added ATN sentiment/topics/classifier/SHAP/
  temporal evidence (`src/atn_analytics.py`); kept synthetic/Reuters
  evaluation unchanged.
- **Benefits:** leakage-safe, explainable, reproducible, artifact-backed.
- **Limitations:** the classifier is trained on a stratified sample, labels are
  9 sections, and the model is linear; ATN results are not directly comparable
  to Reuters 17-category results.

## 6. Interactive dashboard (Streamlit)

- **Used:** 10 workspace sections, **21 configured section views**, ATN as the
  default Active Corpus, Historical/Live/Combined modes for the baseline
  corpora, Obsidian Black styling (`#060709`/`#0B0D10`/`#101318`) with
  `Plus Jakarta Sans`, `Inter`, and `JetBrains Mono` (`tabular-nums`), 13
  interactive Technology Stack toggle buttons + Clear (2-column, no text
  overflow), and synchronized Topic Analysis (`Topic Inspector`, `Interactive
  Topic Breakdown`, `Volume by topic`, clickable `Share of corpus` legend,
  `Clear`).
- **Why:** the rubric requires a working interactive dashboard with KPIs,
  filters, findings and model results; ATN must be inspectable end to end.
- **Output:** `src/dashboard.py`; ATN branches render overview, explorer, topic
  analysis/modeling, sentiment, analytics intelligence (ATN Patterns &
  Resources tab), model performance, data quality, dataset growth/profile,
  cross-corpus benchmark, architecture/team, insights and Command Center from
  ATN artifacts. Live public-HTTPS Chromium evidence is captured in
  `docs/screenshots/live_https_atn_overview.png` and
  `docs/screenshots/live_https_atn_topic_analysis.png` and recorded in
  `docs/DASHBOARD_VERIFICATION.md` §3.3 (13 technology cards, clickable Share
  legend, volume bar, breakdown row and Clear controls; 0 console errors on a
  paced walkthrough).
- **Interpretation:** the default view is now the full ATN workspace; synthetic
  and Reuters remain available for comparison, and Data Mode remains only for
  those corpora.
- **Changed / added / removed:** added `load_atn_workspace()`, ATN caption/
  empty-state logic, ATN intelligence tab, default-corpus selection, Obsidian
  Black palette + typography tokens, 13 interactive stack buttons + Clear, and
  synchronized Topic Analysis cross-highlighting + Clear; fixed the sidebar
  chip overflow by moving the stack from 3 to 2 columns; added a color-swatched,
  clickable `Share of corpus` legend because Plotly pie traces emit only
  `plotly_click` (not `plotly_selected`), which Streamlit `on_select` cannot
  receive; removed the forced ATN section override and the aggregate-only note.
- **Benefits:** one workspace covers all corpora; every section is genuinely
  interactive; exact chart colors, layouts, and existing functionality preserved.
- **Limitations:** ATN sentiment/topics are sample-based; the Streamlit app
  needs Python dependencies and is shared via Pages/Cloudflare for browser use.
  Donut slices are display-only for selection; the adjacent legend is the
  supported clickable path and mirrors the same selected state.

## 7. Offline Intelligence Command Center

- **Used:** single-file HTML with an embedded JSON payload built by
  `src/build_command_center.py`; no CDN, no server, no build step.
- **Why:** graders need a portable dashboard that opens offline and preserves
  the committed evidence.
- **Output:** `dashboard/command_center.html` (2.37 MB) with **3,510** embedded
  model-labelled historical rows (2,750 synthetic + 360 Reuters + 400 All the News 2.1 sample),
  **21 topics**, **75 months** (2016-01…2020-03 ATN + 2024-01…2025-12
  baseline), `timeline` sum **72,584** = `kpis.total_articles`, 16 typed
  entities, ATN corpus filter and 2016-2020 year options.
- **Interpretation:** the Command Center is the cross-corpus historical
  snapshot; live RSS is additive and served only by Streamlit.
- **Changed / added / removed:** added ATN topics/timeline/feed rows, corpus
  option, year filters, ATN labels/tooltips/drawer badges and provenance notes;
  kept synthetic/Reuters counts unchanged.
- **Benefits:** offline, self-contained, reconciled, no external scripts.
- **Limitations:** only 400 ATN rows are embedded (bounded feed), while topic
  volumes/monthly series cover the 55,872-row sample; it is not a live stream.

## 8. Live RSS / Structured Streaming

- **Used:** genuine RSS snapshot, append-only collector, Spark Structured
  Streaming `availableNow` sink, VADER/topic inference, alerts.
- **Why:** demonstrate an additive live path without retraining or rewriting
  historical data.
- **Output:** 521 rows, 0 duplicate IDs, 172 alerts, 19 `term-overlap` +
  502 `feed-category` labels, 0 Unassigned.
- **Interpretation:** live is a separate layer; historical SHA-256 is unchanged.
- **Changed / added / removed:** none in this ATN pass; retained as the hybrid
  extension.
- **Benefits:** safe incremental updates, checkpoint/idempotency evidence.
- **Limitations:** feeds are periodically polled, not a production Kafka
  stream; topic assignment is term-overlap/feed-category, not a full retrain.

## 9. Documentation, deck & notebook

- **Used:** README, report (MD/DOCX), 18-slide deck, notebook, execution guide,
  team roles, submission manifest, changelog, requirements compliance,
  integration guide and this register.
- **Why:** the rubric grades deliverables and explanation quality, not only
  code.
- **Output:** all documents reconciled to 5.73 GB, 2,688,878 raw rows /
  2,550,235 kept, 55,872-row sample, ATN test metrics, 21 views, 250 tests /
  24 modules; the deck and notebook describe the ATN integration and
  per-component decisions.
- **Interpretation:** each document answers what was used, why, output,
  interpretation, changes, benefits and limitations; stale aggregate-only
  wording is removed.
- **Changed / added / removed:** replaced stale byte/test/view references,
  added ATN evidence tables and this register; no raw data or user work was
  discarded.
- **Benefits:** graders can trace every claim to a file; submission is
  self-consistent.
- **Limitations:** public Pages URL depends on GitHub Pages enablement; local
  HTML is the guaranteed offline artifact.
