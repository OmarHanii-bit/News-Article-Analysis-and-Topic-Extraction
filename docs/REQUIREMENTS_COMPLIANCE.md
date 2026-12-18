# Project Requirements PDF — Compliance & Scale Rating

**Source:** `Project Requirements.pdf` (2 pages, Fall 2026)  
**Audit date:** 2026-12-05  
**Audited repository state:** `main` after the hybrid release (December 2026)  
**Scope:** team size, the six technical requirements, the interactive-dashboard checklist and the five final-deliverable bullets (the PDF combines presentation/demo and README in one bullet).

> The PDF lists required components but does **not** define a numeric grading scale. The 100-point weighting and the five-level maturity scale below are an internal, evidence-based self-assessment. They are not an official grade; the instructor's rubric remains final.

---

## 1. Rating at a glance

| Dimension | Result |
|---|---|
| **Requirement groups evidenced (self-assessed)** | **9 / 9** |
| **Internal weighted score (self-assessed)** | **100 / 100** |
| **Project scale** | **Large — hybrid batch + live capstone** |
| **Internal maturity rating (self-assessed)** | **Level 5 / 5 — Capstone / Portfolio-grade** |
| **Committed raw rows** | **17,233** (6,000 synthetic + 10,712 Reuters + 521 live RSS) |
| **Verified unique corpus after dedup** | **17,058** rows, of which **11,111 genuine** (3.41% of the 500,000 ceiling) |
| **Complete All the News 2.1 corpus** | **36 Parquet files / 2,688,878 rows / 5.30 GB**, preserved byte-for-byte and processed through five layers without the legacy cap |
| **Command Center embedded feed** | **3,510** model-labelled rows (2,750 synthetic + 360 Reuters + 400 All the News 2.1 sample), 21 topics, 75 months, 72,584 reconciled records |
| **All the News 2.1 models** | SGD logistic **0.8196** accuracy / **0.8131** macro-F1 on **11,175** untouched test rows; temporal holdout **0.7568** / **0.7600**; 10 NMF topics |
| **Scale benchmark** | **50,000** synthetic rows at **10,108 rows/s** |
| **Engineering evidence** | **250 tests / 24 modules**, exact Spark Linear SHAP, CI green, 4 public URLs + Cloudflare HTTPS, 18-slide deck |

> **Scope note.** The **complete All the News 2.1 corpus** is now integrated in the analysis
> workspace: 36 Parquet files and **2,688,878 rows** acquired from the pinned Hugging Face
> mirror, preserved byte-for-byte and normalized through `raw/`, `interim/`, `processed/`,
> `analytical/` and `evidence/`. The legacy 500,000-record cap applies only to the committed
> Reuters/live/synthetic baseline and is not applied to this corpus. The multi-gigabyte raw
> files are excluded from Git by `.gitignore` because of size, not because the dataset is
> absent; per-file hashes and layer counts are in
> [`../data/evidence/atn_integration_manifest.json`](../data/evidence/atn_integration_manifest.json)
> and the contract is in [`ALL_THE_NEWS_INTEGRATION.md`](ALL_THE_NEWS_INTEGRATION.md).

---

## 2. Requirement-by-requirement matrix

Weights reflect implementation depth, not an official PDF weighting.

| # | PDF requirement group | What the PDF asks | Delivered evidence | Score |
|---|---|---|---|---:|
| 1 | **Team & project selection** | 5–7 students | **7 members**, seven named roles, balanced speaking map, read-only ownership briefs | **5 / 5** |
| 2 | **Data collection** | Relevant dataset + documented source | Four genuine/synthetic sources: 5,947 verified synthetic rows (6,000 raw), 10,590 verified genuine Reuters-21578 rows (10,712 raw), 521 genuine live RSS, and the complete **2,688,878-row All the News 2.1** corpus (36 Parquet files) preserved byte-for-byte; provenance JSON, licences, SHA-256, collection timestamps and five-layer manifest | **10 / 10** |
| 3 | **Data preprocessing** | Inspect/clean, handle missing values, prepare for analysis | Schema enforcement, HTML/URL/regex cleaning, author fallback, deterministic date imputation, tokenization/stop-word removal, Parquet lakehouse | **10 / 10** |
| 4 | **Apache Spark / PySpark** | Meaningful Spark processing: filtering, aggregation, joins, DataFrames, Spark SQL | Seven-stage DataFrame pipeline, Spark SQL queries, joins/aggregations, MLlib LDA, logistic-regression Pipeline, Structured Streaming file source | **20 / 20** |
| 5 | **Data analysis / EDA** | EDA + meaningful patterns | 14 publication charts, topic/publisher/sentiment/temporal analysis, analytics-intelligence layer, non-parametric tests | **10 / 10** |
| 6 | **Project-specific analysis / ML** | Suitable analytical or ML method; evaluate models | LDA topic model + unsupervised 3-fold CV; VADER sentiment; leakage-safe Phase 2 evaluation (0.9269 accuracy / 0.8356 macro-F1); historical Spark MLlib logistic regression + supervised 3-fold CV; forecast evaluation; scale benchmark | **15 / 15** |
| 7 | **Interactive dashboard** | Dashboard with KPIs, charts, filters/selections | 10-section Historical/Live/Combined Streamlit workspace (21 configured views across 10 sections); consolidated Command Center; corpus/date/source/search filters; model-performance views | **10 / 10** |
| 8 | **Dashboard quality checklist** | Title/description, KPIs, interactions, findings, model results, clarity | Every view has a title/description, KPI cards, filters, findings and model metrics; 30/30 main-section × mode combinations, 21/21 views, 12/12 interaction checks; mobile breakpoints | **5 / 5** |
| 9 | **Final deliverables** | Code/notebook, dataset/link + attribution, dashboard, report, presentation/demo, README | `src/`, 38-cell notebook, committed corpora + provenance, Streamlit + public HTML dashboards, `PROJECT_REPORT.md/.docx`, 18-slide deck, `README.md`, `EXECUTION_GUIDE.md`, `CHANGELOG.md` | **15 / 15** |
| | **Total** | | | **100 / 100** |

---

## 3. Why Level 5 / 5

| Level | Definition | This project |
|---|---|---|
| 1 — Minimum | One dataset, basic Spark job, static dashboard | Exceeded |
| 2 — Standard | Preprocessing, EDA, one model, interactive filters | Exceeded |
| 3 — Advanced | Multiple models, evaluation, multi-view dashboard | Exceeded |
| 4 — Production-style | Streaming, provenance, tests, CI, public deployment | Exceeded |
| **5 — Capstone / Portfolio** | **Hybrid batch + live architecture, multiple genuine/synthetic corpora, full model evaluation, reproducible tests, public dashboards, report and deck** | **Met** |

Level 5 is supported by four independent signals:

1. **Architectural scale:** batch Hadoop/MapReduce + PySpark + Spark SQL + MLlib + Spark Structured Streaming + Parquet + MongoDB + Streamlit/static dashboards.
2. **Data scale:** the complete **2,688,878-row All the News 2.1** corpus preserved through five layers, plus 17,233 committed records across three baseline corpora, a 3,510-row model-labelled Command Center feed, a 55,872-row ATN analytical sample, and a measured 50,000-row benchmark.
3. **Evaluation depth:** leakage-safe Phase 2 evaluation with group-disjoint splits, supervised and unsupervised cross-validation, held-out forecast evaluation, topic-drift monitoring, VADER confidence intervals and a 12-scenario hybrid verification matrix.
4. **Delivery maturity:** 250 automated tests (24 modules), green CI, GitHub Pages deployment, four live URLs (including two legacy redirects), instant Cloudflare Tunnel HTTPS (`scripts/start_cloudflare_tunnel.py`), an 18-slide deck and a DOCX report generated from the same source.

---

## 4. Scale metrics

| Metric | Value | Evidence |
|---|---:|---|
| Synthetic benchmark | 6,000 articles | `data/raw_news_articles.csv` |
| Reuters-21578 | 10,712 articles | `data/real_news/raw_news_articles_real.csv` |
| Live RSS snapshot | 521 articles | `data/real_news/live_rss_articles.csv` |
| Complete All the News 2.1 | **2,688,878 rows / 36 Parquet files / 5.30 GB** (raw), full corpus preserved | `data/evidence/atn_integration_manifest.json` |
| Total committed records (raw) | 17,233 | sum of the three source CSVs |
| Verified unique records after dedup | 17,058 | `data/unified/corpus_manifest.json` |
| Genuine unique records | 11,111 | 10,590 Reuters + 521 live RSS |
| Duplicate rows removed | 175 | 53 synthetic + 122 Reuters; 0 cross-source |
| Cap utilization | 3.4116% | 17,058 / 500,000 |
| Genuine cap utilization | 2.2222% | 11,111 / 500,000 |
| Command Center model-labelled feed | 3,510 (3,110 LDA + 400 NMF; 21 topics) | `dashboard/command_center.html` payload |
| Streamlit Historical mode | 10,712 Reuters / 6,000 synthetic (full lakehouse) | full selected Parquet lakehouse |
| Streamlit Live mode | 521 | `data/live/processed_parquet/` |
| Streamlit Combined mode | 11,233 Reuters / 6,521 synthetic | selected historical lakehouse + 521 live |
| Leakage-safe Phase 2 | 1,887 Reuters test rows; 0.9269 accuracy / 0.8356 macro-F1 | `data/phase2_evaluation.json` |
| Scale benchmark | 50,000 rows / 10,108 rows/s | `data/scale_benchmark.json` |
| Automated tests | 250 across 24 modules | `tests/run_tests.py` |
| Notebook / deck / report | 38 cells / 18 slides / 10 DOCX tables | committed artifacts |
| Public URLs | 4 (landing, Command Center, 2 redirects) | §5 |

---

## 5. Public evidence

| Surface | URL | Status |
|---|---|---|
| Landing page | <https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/> | HTTP 200 |
| Intelligence Command Center | <https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/command_center.html> | HTTP 200 |
| Legacy synthetic URL | <https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/interactive_dashboard.html> | HTTP 200, redirect |
| Legacy Reuters URL | <https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/interactive_dashboard_real.html> | HTTP 200, redirect |

---

## 6. Verification commands

```powershell
# Requirement audit document
Get-Content docs/REQUIREMENTS_COMPLIANCE.md -TotalCount 30

# Full pipeline, artifacts and 250-test suite
python run_all.py

# Interactive dashboard
streamlit run src/dashboard.py

# Test floor
python tests/run_tests.py
```

Expected: the self-assessment shows **9/9 groups, 100/100, Level 5/5**; `run_all.py` ends with **250 passed**; Streamlit opens at `http://localhost:8501`; all four public URLs return **200**. These ratings are internal, not an official grade.

---

## 7. Rating caveats

- The PDF does not prescribe a numeric scale; the score measures **coverage and depth of the required components**, not originality, writing quality or presentation delivery.
- The synthetic benchmark (6,000 raw rows, 5,947 unique) is template-separable and is a pipeline-correctness check, not a real-world generalization claim. Phase 2 records it as `not_evaluable` under a group-disjoint split.
- Reuters-21578 is genuine wire text but single-publisher; live RSS has no ground truth and uses fitted-LDA `term-overlap` when the overlap is specific, otherwise the publisher's own feed section as `feed-category`.
- The Hadoop cluster is a local simulation; a 10-container Docker topology is provided for physical-cluster replication.
- The instructor's final grade may weight dimensions differently; this document is a transparent self-assessment, not a substitute for the official rubric.
- The complete All the News 2.1 corpus (2,688,878 rows) is present in the analysis workspace and preserved byte-for-byte; it is excluded from Git only because it is multi-gigabyte. The verified committed baseline remains 17,058 unique rows (11,111 genuine) and uses 3.41% of the 500,000 ceiling.
