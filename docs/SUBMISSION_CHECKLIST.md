# Submission Checklist, Scale Ranking & File-by-File Status

**Prepared:** 2026-12-18  
**Repository state:** final ATN integration release committed and pushed to
`main` (working tree preserved; no user work discarded)  
**Project data:** **5,727,466,893 bytes (5.73 GB)** across five layers, one
full-text copy (`data/evidence/atn_integration_manifest.json`)  
**Verification:** **250 tests / 24 modules** (`python tests/run_tests.py`),
21/21 configured dashboard views, 30/30 section × mode checks, fresh live
public-HTTPS Chromium verification on 2026-12-18, and clean-checkout CI/test
provisioning of the pinned ATN analytical Parquet layer

> Every number in this checklist is read from a committed artifact. The
> per-component what/why/output/interpretation/change/benefit/limitation
> record is in [`COMPONENT_CHANGE_REGISTER.md`](COMPONENT_CHANGE_REGISTER.md).

---

## 1. Progress checklist

### 1.1 `Project Requirements.pdf` deliverables

- [x] **Team of 7** with named roles and student IDs (`README.md`,
  `PROJECT_REPORT.md/.docx`, `SUBMISSION_MANIFEST.md`, deck; `TEAM_ROLES.md`
  records ownership without IDs by design).
- [x] **Data collection** — genuine Reuters-21578 (10,712), live RSS (521),
  complete All the News 2.1 (2,688,878 raw rows), seeded synthetic benchmark
  (6,000) with documented attribution.
- [x] **Data preprocessing** — cleaning, missing-value handling, text hygiene,
  deterministic deduplication and a five-layer storage contract.
- [x] **Meaningful Spark** — PySpark ETL, Spark SQL, MLlib TF-IDF/LDA,
  Stage-4b LDA cross-validation, Spark MLlib classifier pipeline and Spark
  Structured Streaming sink.
- [x] **EDA** — full-corpus ATN distributions, publication/section/year/month
  profiles, word-count buckets, quality flags, Kruskal-Wallis, chi-square /
  Cramér's V, HHI, spike detection and section-shift analysis.
- [x] **ML evaluation** — leakage-safe Phase 2 Reuters evaluation (0.9269
  accuracy / 0.8356 macro-F1) and ATN group-disjoint classifier (**0.8196**
  accuracy / **0.8131** macro-F1 on 11,175 untouched rows) plus temporal
  holdout (0.7568 / 0.7600).
- [x] **Interactive dashboard** — Streamlit workspace with 10 sections,
  21 configured views, ATN as the default Active Corpus, Obsidian Black
  palette (`#060709`/`#0B0D10`/`#101318`) + `Plus Jakarta Sans`/`Inter`/`JetBrains Mono`,
  13 interactive tech buttons + Clear (2-column, no overflow), and linked `Topic Analysis`
  (`Topic Inspector`, `Interactive Topic Breakdown`, `Volume by topic`, clickable
  `Share of corpus` legend, `Clear`);
  offline single-file Command Center with 3,510 rows / 21 topics / 75 months.
- [x] **Runnable source / notebook** — `src/`, `run_all.py`, executed
  38-cell notebook.
- [x] **Dataset link / attribution** — Hugging Face, NLTK/UCI Reuters and live
  RSS provenance in README §2, report §2 and the manifest.
- [x] **Concise report** — `PROJECT_REPORT.md` + regenerated
  `PROJECT_REPORT.docx`.
- [x] **Presentation / demo** — regenerated **18-slide** PPTX with speaker
  notes and Q&A.
- [x] **README** — setup, runbook, deliverables, metrics and evidence links.

### 1.2 Rubric section 2 evidence (15 marks)

- [x] **Idea & preprocessing (2.0)** — genuine + synthetic hybrid, five-layer
  lake, documented duplicate policy, one full-text copy.
- [x] **Spark (3.0)** — distributed ETL, Spark SQL, MLlib classifiers, LDA CV,
  Structured Streaming, 2.57M-row integrated aggregates.
- [x] **EDA / ML (2.5)** — full-corpus EDA, statistical tests, leakage-safe
  model selection, untouched test, exact Linear SHAP, temporal holdout.
- [x] **Dashboard & deliverables (2.5)** — ATN-default Streamlit, offline
  Command Center, report/DOCX, deck, notebook, execution guide, changelog.
- [x] **Presentation (5.0)** — 18 slides, 7 student IDs, architecture,
  results, limitations and Q&A.

### 1.3 Final quality gates

- [x] Raw ATN mirror preserved byte-for-byte (36 Parquet files, SHA-256
  manifest); no row deleted, sampled or truncated.
- [x] Legacy 500,000-record baseline unchanged (17,058 unique; 11,111
  genuine) and kept separate from ATN.
- [x] All ATN metrics recomputed from artifacts; no hand-typed numbers.
- [x] 21/21 configured views render for ATN; synthetic baseline renders all 21.
- [x] Command Center payload reconciles: 3,510 rows (2,750 + 360 + 400),
  21 topics, 75 months, `timeline` sum 72,584 = `kpis.total_articles`.
- [x] 250 tests / 24 modules pass on 2026-12-18 after the Windows loopback
  fix: **250 discovered / 250 executed / 0 skipped / 0 failures / 0 errors**
  in **347.62 s** (unittest 344.748 s; floor in `tests/run_tests.py`).
- [x] Clean-checkout provisioning: `scripts/fetch_atn_analytical.py`
  materializes the git-ignored 53.3 MB measured ATN analytical Parquet/model
  layer from the pinned `atn-analytical-v1` GitHub Release asset after
  verifying the archive SHA-256 (`fa887a30…`) and all six per-file digests.
  `.github/workflows/ci.yml` and `run_all.py` invoke it before artifacts/tests;
  it reuses matching local files and never overwrites mismatched files without
  `--force`.
- [x] Live HTTPS tunnel verified in Chromium (2026-12-17) and re-verified on a
  fresh tunnel (2026-12-18): 10 sections / 21 views, 13 technology cards,
  volume-bar + clickable Share legend + breakdown row + both Clear controls,
  0 console errors; fresh pass confirmed ATN default, PySpark telemetry card,
  Topic Analysis and `Game / Season / Team` legend selection (4,836 articles).
- [x] Report DOCX, 18-slide deck and notebook regenerated from final sources.
- [x] Submission ZIP rebuilt with **324 members** (323 files + manifest),
  **67.9 MiB** archive, `zip.testzip()` clean; includes new screenshots,
  the Windows loopback fix and `scripts/fetch_atn_analytical.py`.
- [x] Repository footprint **~41.7 MB** (30.4 MB working tree + 11.3 MB
  reachable packed Git history) — under the 50 MB limit; see §4.1.
- [x] **Public hyperlinks verified live** — final ATN build pushed to `main`;
  the landing page and all three dashboard URLs are published by GitHub Pages
  and verified HTTP 200 (see §5).

---

## 2. Scale ranking (internal self-assessment)

| Dimension | Result | Evidence |
|---|---|---|
| Requirement groups evidenced | **9 / 9** | `docs/REQUIREMENTS_COMPLIANCE.md` |
| Internal weighted score | **100 / 100** (self-assessed) | same |
| Maturity level | **Level 5 / 5 — Capstone / Portfolio-grade** (self-assessed) | same |
| Complete ATN corpus | **2,688,878 raw / 2,550,235 kept / 5.30 GB** | `data/evidence/atn_integration_manifest.json` |
| Integrated Spark aggregates | **2,567,468 rows** | `data/evidence/atn_spark_aggregates.json` |
| ATN analytical sample | **55,872 rows**, 9 sections, 11 publishers | `data/analytical/atn_sample_manifest.json` |
| Command Center feed | **3,510 rows / 21 topics / 75 months / 72,584 reconciled** | `dashboard/command_center.html` payload |
| Leakage-safe ATN test | **0.8196 Acc / 0.8131 macro-F1 / 0.5897 log-loss** on 11,175 rows | `data/evidence/atn_model_evidence.json` |
| Phase 2 Reuters test | **0.9269 Acc / 0.8356 macro-F1** on 1,887 rows | `data/phase2_evaluation.json` |
| Scale benchmark | **50,000 rows at 10,108 rows/s** | `data/scale_benchmark.json` |
| Engineering evidence | **250 tests / 24 modules**, CI, 18-slide deck | `tests/run_tests.py`, `.github/workflows/ci.yml` |

**Why Level 5:** the project exceeds a single-corpus CRUD dashboard on every
axis the rubric rewards — genuine multi-source data at 2.69M-row scale,
distributed processing, leakage-safe evaluation with explainability, a
default-corpus workspace, an offline portable dashboard, and 250 automated
tests. The rating is an internal self-assessment; the instructor's rubric is
final.

---

## 3. File-by-file completion table

Status legend: **Updated** = changed/regenerated for the final ATN release;
**Unchanged** = verified, no change required; **N/A** = not applicable to this
submission; **Blocked** = requires an external action or explicit user
confirmation.

### 3.1 Top-level deliverables

| File | Status | Evidence / note |
|---|---|---|
| `README.md` | Updated | ATN default, 5.73 GB, 250 tests, 21 views, deliverable links |
| `PROJECT_REPORT.md` | Updated | ATN model/pattern evidence + per-component register link |
| `PROJECT_REPORT.docx` | Updated | Regenerated from final report (concise gallery) |
| `SUBMISSION_MANIFEST.md` | Updated | Deliverable map, 250 tests, 3,510 feed, 18 slides |
| `EXECUTION_GUIDE.md` | Updated | 21-view matrix, ATN payload check, 250 tests |
| `TEAM_ROLES.md` | Updated | ATN ownership, 21 views, 250-test floor |
| `CHANGELOG.md` | Updated | ATN release + live HTTPS interaction fixes and test-count reconciliation |
| `CONTRIBUTING.md` | Updated | Test counts and validation commands |
| `run_all.py` | Updated | ATN-aware validation path; auto-provisions the missing pinned ATN analytical Parquet layer before Step 1 |
| `requirements.txt` | Updated | ATN analytics dependencies |
| `.gitignore` | Updated | Raw ATN mirror, derived layers and the local submission ZIP excluded from Git |
| `LICENSE` | Unchanged | No change required |
| `CITATION.cff` | Unchanged | Attribution unchanged |
| `Dockerfile`, `docker-compose.yml`, `docker-compose-cluster.yml` | Unchanged | Container stack unchanged |
| `run_all.bat`, `requirements-dashboard.txt`, `requirements-dev.txt`, `requirements.lock.txt` | Unchanged | No ATN change required |
| `.env.example`, `.editorconfig`, `.gitattributes`, `.dockerignore` | Unchanged | No change required |

### 3.2 `docs/`

| File | Status | Evidence / note |
|---|---|---|
| `docs/README.md` | Updated | Index includes ATN integration + component register |
| `docs/ALL_THE_NEWS_INTEGRATION.md` | Updated | Five-layer contract, 2.69M rows, ATN metrics |
| `docs/COMPONENT_CHANGE_REGISTER.md` | Updated (new) | Per-component what/why/output/interpretation/change/benefit/limitation |
| `docs/REQUIREMENTS_COMPLIANCE.md` | Updated | 9/9, 100/100, Level 5/5, 250 tests, scale table |
| `docs/DASHBOARD_VERIFICATION.md` | Updated | 30 section × mode, 21/21 views, ATN default, live HTTPS interaction + donut limitation |
| `docs/DATASET_AUDIT.md` | Updated | ATN + baseline inventory and cap evidence |
| `docs/HYBRID_ARCHITECTURE.md` | Updated | 3,510 + 4,031 reconciliation, 250 tests |
| `docs/SCALABILITY_AND_KAGGLE.md` | Updated | ATN scale/storage evidence |
| `docs/SHARING.md` | Updated | 3,510-article Command Center, Pages/Cloudflare, quick-tunnel expiry limits |
| `docs/SUBMISSION_CHECKLIST.md` | Updated (new) | This progress checklist, scale ranking, file-by-file status and ZIP contents |
| `docs/PHASE2_EVALUATION.md` | Unchanged | Reuters evaluation unchanged |
| `docs/screenshots/live_https_atn_overview.png`, `docs/screenshots/live_https_atn_topic_analysis.png` | Updated (new) | Live public-HTTPS Chromium captures of the fixed ATN-default build and Topic Analysis selected state |
| Other `docs/screenshots/*.png` | Unchanged | Existing browser screenshots unchanged |
| `scripts/build_submission_zip.py` | Updated (new) | Portable ZIP builder with required-member checks |
| `scripts/fetch_atn_analytical.py` | Updated (new) | Downloads pinned `atn-analytical-v1` Release asset; verifies archive + per-file SHA-256; no-op when local digests match; `--force` required to replace mismatched files |

### 3.3 `src/`

| File | Status | Evidence / note |
|---|---|---|
| `src/atn_integration.py` | Updated (new) | Full-corpus PySpark integration, five layers |
| `src/atn_analytics.py` | Updated (new) | 55,872-row sentiment/NMF/classifier/SHAP/holdout |
| `src/atn_intelligence.py` | Updated (new) | 9 insights, 3 triggers, 40 h/week allocation |
| `src/spark_env.py` | Updated (new) | Pre-JVM Windows winutils/Hadoop environment bootstrap plus loopback `SPARK_LOCAL_IP=127.0.0.1` default for every Spark entry point |
| `src/streaming_news_pipeline.py` | Updated | Windows helper also pins loopback `SPARK_LOCAL_IP`; streaming logic unchanged |
| `src/profile_all_the_news_hf.py` | Updated (new) | 2,688,878-row aggregate profile |
| `src/dashboard.py` | Updated | ATN default, 21 views, obsidian styling, 2-col tech chips, clickable Share legend |
| `src/build_command_center.py` | Updated | ATN rows/topics/timeline/corpus filter |
| `src/spark_pipeline.py` | Updated | `--integrated-corpus`, Windows winutils |
| `src/build_unified_corpus.py` | Updated | ATN-aware unified manifest |
| `src/generate_presentation_pptx.py` | Updated | 18-slide deck from artifacts |
| `src/analytics_intelligence.py` | Unchanged | Contract reused by ATN intelligence |
| `src/export_report_docx.py` | Unchanged | Generic Markdown → DOCX exporter |
| `src/generate_architecture_diagram.py` | Updated | 3,510-row Command Center labels, regenerated `presentation/architecture.png` |
| `src/generate_sample_data.py` | Unchanged | Synthetic generator unchanged |
| `src/growth_analytics.py` | Unchanged | Growth analytics unchanged |
| `src/cluster_config.py`, `flume_ingest.py`, `hbase_loader.py`, `hdfs_client.py`, `hive_analytics.py`, `oozie_runner.py`, `pig_transform.py`, `run_hadoop_ecosystem.py`, `sqoop_jobs.py`, `zookeeper_sim.py` | Unchanged | Hadoop ecosystem stack unchanged |
| `src/ingest_kaggle_real.py`, `ingest_real_news.py`, `ingest_live_rss.py` | Unchanged | Acquisition paths unchanged |
| `src/lda_topic_selection.py`, `mapper.py`, `reducer.py`, `run_mapreduce_local.py` | Unchanged | Batch topic selection / MapReduce unchanged |
| `src/mongo_loader.py`, `phase2_leakage_eval.py`, `png_optimize.py`, `scale_benchmark.py`, `supervised_classifier.py`, `temporal_forecast_eval.py`, `topic_drift_monitor.py`, `visualize_analytics.py`, `viz_palette.py`, `__init__.py` | Unchanged | No ATN change required |

### 3.4 `tests/`, notebook, deck and dashboard

| File | Status | Evidence / note |
|---|---|---|
| `tests/run_tests.py` | Updated | `MIN_EXPECTED_TESTS = 250` |
| `tests/test_dashboard.py` | Updated | 21 views, ATN default, ATN intelligence contract, Obsidian UI, 13 tech buttons, linked Topic Analysis incl. Share legend |
| `tests/test_hybrid_dashboard.py` | Updated | ATN default + synthetic mode flows |
| `tests/test_command_center.py` | Updated | 21 topics / 3 corpora / 75 months / 3,510 rows |
| `tests/test_phase2_evaluation.py` | Updated | Test isolation for ATN workspace |
| `tests/test_atn_integration.py` | Updated (new) | Layer/manifest/preservation contracts |
| `tests/test_all_the_news_hf_profile.py` | Updated (new) | Profile reconciliation |
| Other 17 test modules | Unchanged | Batch, Hadoop, streaming, ML, portability |
| `notebooks/News_Article_Analysis_Pipeline.ipynb` | Updated | 38 cells; ATN evidence sections 2 and 18 |
| `presentation/News_Article_Analysis_Presentation.pptx` | Updated | **18 slides** regenerated |
| `presentation/slide_deck_outline.md` | Updated | 18-slide outline, 250 tests |
| `presentation/architecture.png`, `dashboard_screenshot.png/.md` | Unchanged | Visual assets unchanged |
| `dashboard/command_center.html` | Updated | 2.37 MB self-contained, 3,510 rows, 21 topics |
| `dashboard/command_center.template.html` | Updated | ATN controls, 2016-2025 periods |
| `dashboard/index.html` | Updated | ATN default landing copy |
| `dashboard/interactive_dashboard.html`, `interactive_dashboard_real.html` | Unchanged | ~2 KB redirect pages |
| `dashboard/.nojekyll` | Unchanged | Pages marker |

### 3.5 Data and infrastructure

| Path | Status | Evidence / note |
|---|---|---|
| `data/raw/` (ATN mirror) | Unchanged | 36 Parquet files, 2,688,878 rows, 5,297,634,585 B, SHA-256 manifest; **excluded from Git and ZIP** |
| `data/interim/atn_audit/` | Updated | Compact all-row audit, 181,068,670 B; **excluded from ZIP** |
| `data/processed/atn_corpus/` | Updated | Deduplicated metadata index, 164,414,200 B; **excluded from ZIP** |
| `data/analytical/` | Updated | Sample, sentiment, topics, predictions, EDA, intelligence, trending; **included**; the 6 git-ignored binary/model files are provisioned by `scripts/fetch_atn_analytical.py` from the pinned `atn-analytical-v1` Release asset |
| `data/evidence/` | Updated | Integration manifest, Spark aggregates, model/pattern/sentiment/topic evidence; **included** |
| `data/all_the_news_2_1_profile.json` | Updated | 2,077,263 B aggregate profile; **included** |
| `data/unified/corpus_manifest.json`, `dataset_audit.json`, `DATA_QUALITY_REPORT.md` | Updated | ATN-aware unified evidence |
| `data/pipeline_analytics_summary.json`, `data/real_news/`, `data/live/`, `data/hadoop_ecosystem/`, `data/processed_parquet/`, `data/mongodb_offline_collections/`, `data/visualization_manifest.json` | Unchanged | Baseline artifacts unchanged |
| `.streamlit/config.toml` | Updated | Obsidian Black theme (`#060709` / `#0B0D10` / `#F4F6F8`) |
| `.github/workflows/ci.yml` | Updated | Provisions pinned ATN analytical Parquet before `run_all.py --force`; 250-test / 24-module CI labels and step |
| `.github/workflows/pages.yml` | Updated | Publishes `dashboard/` to Pages |

### 3.6 Blocked / not applicable

| Item | Status | Reason / mitigation |
|---|---|---|
| Streamlit Community Cloud deployment | **Blocked (external credentials)** | Not deployed: requires a Streamlit Community Cloud account login/authorization and GitHub repository access. The local Streamlit app and the public Cloudflare quick tunnel serve the complete workspace; static GitHub Pages needs no account. Note that `data/analytical/*.parquet` and the section model remain excluded from Git to keep the repository under 50 MB, so a Cloud-hosted clone needs the pinned Release asset via `python scripts/fetch_atn_analytical.py` (or the portable ZIP artifacts / regeneration step). |
| 5.30 GB raw ATN mirror in ZIP | **N/A** | Hugging Face hosts the dataset; the ZIP must stay portable. SHA-256 digests and the link preserve reproducibility. |
| Kaggle raw redistribution | **N/A** | License does not permit redistribution; attribution and ingestion script are provided. |

---

## 4. Submission archive

Build command (from the repository root):

```powershell
python scripts/build_submission_zip.py
```

The script excludes the raw mirror and the heavy interim/processed layers,
refuses to build if a required member is missing, and writes
`SUBMISSION_ZIP_MANIFEST.txt` inside the archive with per-file byte counts.

**Included:** source (`src/`), tests, notebook, presentation, dashboard,
docs, scripts, workflows, configuration, `run_all.py`, requirements, README,
report (MD + DOCX), manifest, execution guide, team roles, changelog,
`data/analytical/`, `data/evidence/`, `data/all_the_news_2_1_profile.json`,
`data/real_news/`, `data/live/`, `data/hadoop_ecosystem/`,
`data/processed_parquet/`, `data/unified/`, `data/mongodb_offline_collections/`,
`data/visualization_manifest.json` and the top-level analytics JSON.

**Excluded:** `.git/`, `data/raw/` (5.30 GB), `data/interim/` (181 MB),
`data/processed/` (164 MB), `__pycache__/`, virtual environments, OS caches.

**Integrity check (2026-12-18 build):** **324 members** (323 files +
`SUBMISSION_ZIP_MANIFEST.txt`), **~94.8 MB (90.4 MiB)** uncompressed across
the files, **~71.2 MB (67.9 MiB)** archive, about 25% compression,
`zip.testzip() is None`. Confirmed `README.md`, `dashboard/command_center.html`,
`notebooks/News_Article_Analysis_Pipeline.ipynb`,
`presentation/News_Article_Analysis_Presentation.pptx`,
`PROJECT_REPORT.docx`, `src/spark_env.py`, `scripts/fetch_atn_analytical.py`,
`docs/screenshots/live_https_atn_overview.png`,
`docs/screenshots/live_https_atn_topic_analysis.png`,
`data/evidence/atn_integration_manifest.json`,
`data/analytical/atn_intelligence.json` and the analytical Parquet files are
present; `data/raw/`, `data/interim/` and `data/processed/` are excluded.

---

## 5. Sharing status

| Channel | Status | Detail |
|---|---|---|
| Offline Command Center | **Ready** | `dashboard/command_center.html`, no server/CDN |
| Streamlit (local) | **Ready** | `streamlit run src/dashboard.py --server.headless true --server.port 8501`; health `/_stcore/health` = `ok` |
| GitHub Pages workflow | **Ready** | `.github/workflows/pages.yml` publishes `dashboard/` on push to `main` |
| Public URL (GitHub Pages) | **Live (final ATN build)** | Landing + Command Center + 2 redirects published from `main`; verified HTTP 200 during the 2026-12-18 completion pass |
| Cloudflare Tunnel | **Live (ephemeral)** | Fresh quick tunnel verified in Chromium on 2026-12-18: root HTTP 200, TLS verify 0, `/_stcore/health` = `ok`, Obsidian canvas `rgb(6, 7, 9)` / sidebar `rgb(11, 13, 16)`, ATN default corpus, all 10 workspace sections and 13 tech buttons present, PySpark card opened with artifact telemetry, Topic Analysis opened, clicking `Game / Season / Team 8.66%` selected it in the inspector (**4,836** articles, share **8.66%**, sentiment **+0.50**, confidence **0.043**) with 0 console errors. Also verified 2026-12-17 across all 13 cards, bar click, breakdown row and Clear controls. Quick `trycloudflare.com` tunnels have no uptime guarantee and a random URL per restart; the 2026-12-17 tunnel was retired server-side after ~90 min and the fresh tunnel DNS propagation took ~6 minutes. Restart with `python scripts/start_cloudflare_tunnel.py --port 8501`; use a named tunnel token for a stable link. |
| Streamlit Community Cloud | **Blocked (external credentials)** | Requires Streamlit Cloud account login/authorization; not deployed in this pass. Static Pages and the live quick tunnel already provide public access. |
