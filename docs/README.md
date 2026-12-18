# Documentation Index

Start with the top-level [`README.md`](../README.md) for setup and the
[`PROJECT_REPORT.md`](../PROJECT_REPORT.md) for the concise academic report.
This folder holds focused technical notes that would otherwise bloat the report.

| Document | Purpose | Related report section |
|---|---|---|
| [`../PROJECT_REPORT.md`](../PROJECT_REPORT.md) | Concise submission report aligned to the ten assignment sections | §1-§10 |
| [`../SUBMISSION_MANIFEST.md`](../SUBMISSION_MANIFEST.md) | PDF deliverable map and final compliance checklist | §1–§10 |
| [`SUBMISSION_CHECKLIST.md`](SUBMISSION_CHECKLIST.md) | Progress checklist, scale ranking, file-by-file status and submission-ZIP contents | §10 / Appendix |
| [`../TEAM_ROLES.md`](../TEAM_ROLES.md) | Read-only seven-member hybrid ownership map, revision briefs and sign-off sequence | §7 |
| [`COMPONENT_CHANGE_REGISTER.md`](COMPONENT_CHANGE_REGISTER.md) | Per-component what/why/output/interpretation/change/benefit/limitation register for every graded component | §5-§10 |
| [`REQUIREMENTS_COMPLIANCE.md`](REQUIREMENTS_COMPLIANCE.md) | Project Requirements PDF audit: self-assessed 9/9 groups, 100/100 weighted coverage and Level 5/5 scale rating (not an official grade) | §10 / Appendix B |
| [`DATASET_AUDIT.md`](DATASET_AUDIT.md) | Verified local dataset inventory, deduplication, cross-source overlap, provenance and 500,000-record cap evidence | §2, §5.5 |
| [`ALL_THE_NEWS_INTEGRATION.md`](ALL_THE_NEWS_INTEGRATION.md) | Complete 2,688,878-row All the News 2.1 corpus: five-layer contract, normalization, deduplication, sampling and provenance | §2, §4, §5 |
| [`HYBRID_ARCHITECTURE.md`](HYBRID_ARCHITECTURE.md) | Historical + live design, dedup/checkpoint contract, model reuse, 12-scenario verification matrix and limitations | §3-§6 |
| [`SCALABILITY_AND_KAGGLE.md`](SCALABILITY_AND_KAGGLE.md) | Measured 50k-article benchmark, complete 2,688,878-row integration and optional Kaggle ingestion commands | §5.5, §8 |
| [`DASHBOARD_VERIFICATION.md`](DASHBOARD_VERIFICATION.md) | 10 sections × 3 modes + all 21 configured views, ATN default-corpus checks, 12 filter interactions, live monitoring and the selector regression | §6 |
| [`SHARING.md`](SHARING.md) | Publish the static Command Center on GitHub Pages; optional Streamlit Cloud and Docker deployment | §8 |
| [`../README.md`](../README.md) | Quick start, repository map, execution methods, evidence summary | §8 |
| [`../EXECUTION_GUIDE.md`](../EXECUTION_GUIDE.md) | All-in-one runbook for every component, Streamlit, static dashboards, Docker, tests and troubleshooting | §8 |
| [`../presentation/slide_deck_outline.md`](../presentation/slide_deck_outline.md) | 18-slide speaker notes, demo runbook and Q&A defense answers | §7 |
| [`../CONTRIBUTING.md`](../CONTRIBUTING.md) | Local setup, test protocol, data policy and PR checklist | §8 |
| [`../CHANGELOG.md`](../CHANGELOG.md) | Version history of features and fixes | — |

## Data and evidence artifacts

Machine-readable evidence lives next to the code so claims can be checked
without re-running the pipeline:

- `data/lda_k_sweep.json` and `data/lda_selection_note.md` — topic-count sweep and the 3-fold unsupervised LDA CV estimate.
- `data/pipeline_analytics_summary.json` / `data/real_news/pipeline_analytics_summary.json` — production runs with Stage 4b `model_selection.unsupervised_cross_validation`.
- `data/spark_ml_pipeline_metrics.json` — supervised `CrossValidator` plus both corpora's mirrored LDA CV blocks.
- `data/temporal_forecast_evaluation.json` — held-out 2024→2025 forecast.
- `data/scale_benchmark.json` — throughput measurements and labelled projections.
- `data/supervised_classification_metrics.json` — Reuters ground-truth results.
- `data/topic_drift_analysis.json` — quarterly JSD/PSI monitoring.
- `data/real_news/live_rss_provenance.json` — live-feed provenance, collection runs and last successful collection.
- `data/real_news/live_rss_articles.csv` / `data/live/processed_parquet/` — 521 genuine RSS rows and their VADER/topic inference.
- `data/live/live_status.json` / `data/live/alerts.jsonl` — checkpoint, batch audit and 172 negative-sentiment alerts.
- `data/evidence/atn_integration_manifest.json` / `data/analytical/atn_eda.json` - complete 2,688,878-row All the News integration: layers, hashes, deduplication and full-corpus EDA.
- `data/all_the_news_2_1_profile.json` - full-corpus Spark profile for the complete corpus.
- `data/evidence/atn_model_evidence.json`, `atn_sentiment_summary.json`, `atn_topics_summary.json`, `atn_patterns.json` - All the News model comparison, untouched-test metrics, exact linear SHAP, temporal robustness, sentiment, topics and pattern scans.
- `data/analytical/atn_sample_manifest.json` - documented deterministic model-sample rule and counts.
- `data/visualization_manifest.json` — inventory of the 14 static charts.

## Regenerating documentation

```bash
python src/build_command_center.py         # rebuilds dashboard/command_center.html
python src/generate_presentation_pptx.py   # rebuilds the 18-slide deck
python src/export_report_docx.py           # rebuilds PROJECT_REPORT.docx (full gallery)
python scripts/reexecute_notebook.py       # re-executes the notebook in place
```
