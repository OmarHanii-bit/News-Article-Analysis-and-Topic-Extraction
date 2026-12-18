# All the News 2.1 — Full-Corpus Integration

This document describes how the complete **All the News** corpus is acquired,
preserved and integrated into the project without truncating, sampling or
overwriting the source. It is the authority for the five-layer data contract
and for the project's single-text-lake storage design.

## 1. Source and provenance

| Field | Value |
|---|---|
| Dataset | All the News 2.1 (Andrew Thompson / Components.one) |
| Acquisition mirror | <https://huggingface.co/datasets/Tooaaan/all-the-news-2-1-Component-one> |
| Verified revision | `76fb9dd75fec97f5fe90175c1496996c86e79b19` |
| Raw files | 36 Parquet files under `data/raw/all_the_news_hf/data/` |
| Verified rows | **2,688,878** (sum of Parquet metadata, every file) |
| Download size | 5,297,634,585 bytes (≈5.30 GB) |
| Columns | `idx, article_idx, date, year, month, day, author, title, article, url, section, publication` |
| Licence | Publisher copyright remains with each original outlet; research use. The mirror is a redistribution, not a new licence grant. |

The raw Parquet files are **never modified**. They are excluded from Git by
`.gitignore` because of their size, but their names, row counts, schemas,
byte sizes and SHA-256 digests are recorded in
`data/evidence/atn_integration_manifest.json`.

Acquire or re-verify the mirror:

```powershell
python src/profile_all_the_news_hf.py --download
python src/profile_all_the_news_hf.py --from-parquet   # full-corpus Spark profile
```

## 2. Five layers and the single-text-lake contract

| Layer | Path | Contract |
|---|---|---|
| `raw/` | `data/raw/all_the_news_hf/` | Unmodified source Parquet + HF metadata. Never sampled, truncated or overwritten. **The only full-text copy of All the News.** |
| `interim/` | `data/interim/atn_audit/` | Compact all-row audit: source identity, one-way hashes, duplicate flags, publisher, section, year and word count. No article text. |
| `processed/` | `data/processed/atn_corpus/` | Deduplicated metadata index (hashes, dates, publisher, section, word count). No title, URL or article body. Small non-ATN sources keep full text under `data/processed/integrated_corpus/source=<source>/`. |
| `analytical/` | `data/analytical/` | Deterministic stratified sample with capped text, VADER scores, NMF topics, untouched-test predictions, trending picks and full-corpus EDA. |
| `evidence/` | `data/evidence/` | Integration manifest, dedup audit totals, model metrics, SHAP, temporal robustness, patterns, Spark aggregates and storage measurements. |

Earlier versions wrote two full-text copies of the 2.69M articles (one in
`interim/`, one in `processed/`), which pushed the project above 8.5 GB without
adding analytical value. The current design keeps article bodies **only** in the
immutable raw layer. The analytical sample resolves the selected bodies from raw
with a Spark hash join, so VADER/NMF/classifier work still sees real text while
the project avoids two redundant multi-gigabyte text lakes.

The **complete** corpus contributes to EDA and aggregation. The legacy
500,000-record analytical cap is **not** applied to All the News. Only model
fitting uses a documented sample.

### Measured full-corpus result

| Metric | Measured value |
|---|---|
| Raw rows processed | **2,688,878** across 36 files |
| Duplicate flags | **138,643** (17 canonical URL, 138,643 title+content, 17 both; 223,475 exact-content repeats counted separately) |
| Kept All the News rows | **2,550,235** |
| Interim all-row audit | **181,068,670 bytes** (172.7 MiB) |
| Processed metadata index | **164,414,200 bytes** total; **157,399,491 bytes** for All the News |
| Analytical layer | **53,810,959 bytes** (53.8 MB / 51.3 MiB across analytical exports) |
| Evidence layer | **127,737 bytes** |
| Project data after integration | **5,727,466,893 bytes** (5.73 GB), of which raw is 5,297,634,585 bytes |
| Runtime | **570.35 s** on `local[6]` (**4,714 rows/s**) |

The previous full-text copies and SQLite index occupied roughly 3.24 GB; the
compact audit plus metadata index occupy about **345 MB** including the small
non-ATN sources. See `data/evidence/atn_integration_manifest.json` for exact
values and per-file hashes.

## 3. Commands

```powershell
# 0. Clean checkout: provision the git-ignored measured analytical Parquet layer
#    (~51 MiB; pinned archive + per-file SHA-256 verified; no-op when present)
python scripts/fetch_atn_analytical.py

# 1. Download the 36-file Parquet mirror (idempotent; resumes partial downloads)
python src/profile_all_the_news_hf.py --download

# 2. Full-corpus Spark integration: audit, dedup, compact processed index, EDA, manifest
python src/atn_integration.py
#    Smoke test on the first file only:
#    python src/atn_integration.py --limit-files 1 --skip-other-sources

# 3. Aggregate-only Spark profile (schema, dates, nulls, word counts)
python src/profile_all_the_news_hf.py --from-parquet

# 4. Independent full-corpus Spark aggregates over the compact processed index
python src/spark_pipeline.py --integrated-corpus

# 5. Resolve sample text from raw -> sentiment, topics, classifier, SHAP, temporal checks
python src/atn_analytics.py --rebuild-sample

# 6. Re-run the dashboard
streamlit run src/dashboard.py
```

- **Selected analytical layer (clean checkout):** the 53.3 MB measured ATN analytical Parquet/model files are git-ignored to keep the repository under 50 MB. `python scripts/fetch_atn_analytical.py` downloads the pinned `atn-analytical-v1` GitHub Release asset (`atn_analytical_parquet_v1.zip`, 53,323,752 B, SHA-256 `fa887a309379faef318ff54143b092aec4fc2c581cc1406cbafa388d2edf5d64`), verifies the archive and every file's SHA-256, and writes them under `data/analytical/`; matching local files are reused, and mismatched local files are never overwritten unless `--force` is passed. `run_all.py` invokes it automatically when the layer is missing. Release page: <https://github.com/OmarHanii-bit/News-Article-Analysis-and-Topic-Extraction/releases/tag/atn-analytical-v1>.

The integration is a single bounded-memory Spark pass. It normalizes and hashes
each row, flags URL/title-content/content duplicates with window functions, then
materializes only compact metadata. Spark stages Parquet through a space-free
temporary directory before moving it into the project path, which keeps Windows
paths with spaces reliable. The 2.69M article bodies are never collected to the
driver.

## 4. Normalization contract

| Source field | Unified field | Rule |
|---|---|---|
| `title` | `title` (analytical sample only) | HTML tags/entities removed, whitespace collapsed. |
| `article` | `article_text` (analytical sample only) | Same cleaning; capped when written to the sample. Full text remains in raw. |
| `author` | `author` (analytical sample only) | Blank → `Unknown Author`. |
| `publication` | `publisher` | Blank/null → `Unknown Publisher`; original retained in raw and provenance. |
| `section` | `section_raw`, `section` | Raw label preserved; deterministic keyword map to 11 canonical sections (`Politics`, `Business`, `World`, `Technology`, `Sports`, `Entertainment`, `Health`, `Science`, `Lifestyle`, `Other`, `Unknown`). |
| `date` | `publication_date`, `publication_year`, `publication_month` | ISO date; falls back to `year`/`month`/`day`; `date_is_derived` flags the fallback. |
| `url` | `url_hash`, `dedup_key` | Original URL stays in raw; canonical URL is hashed for dedup. |
| `idx` / `article_idx` | `source_record_id` | Original identifier preserved as `<file-stem>:<idx>`. |
| — | `article_id` | Stable `ATN-<20 hex chars>` identifier derived from the title+content hash. |
| — | `content_hash`, `title_hash`, `url_hash`, `title_content_hash` | 128-bit SHA-256 prefixes for dedup and joins. |

The interim audit and processed index keep only deterministic metadata and
hashes. Genuine and synthetic rows remain separated by `collection_source` and
`is_synthetic`.

## 5. Deduplication policy

Two rows collide when either:

1. their **canonical URL** (scheme/`www`/query/fragment removed) is identical, or
2. their **normalized title + cleaned-content SHA-256** is identical.

Exact cleaned-content duplicates are additionally counted as evidence but do
not, on their own, remove a row when both titles and URLs differ. The first
occurrence in deterministic source-file/row order wins, preserving provenance.
Duplicate flags and reasons are written row-by-row to
`data/interim/atn_audit/part-*.parquet`; no article text is stored there.
Aggregate duplicate counts are recorded in
`data/evidence/atn_integration_manifest.json`.

## 6. Sampling policy for models

VADER, NMF and the linear section classifier use one deterministic systematic
sample drawn from the complete deduplicated processed index:

- model sample: every *k*-th usable row per canonical section, capped at
  **5,000** rows per section;
- topic sample: every *k*-th usable row across the corpus, target **45,000**;
- the union is capped at **80,000** rows;
- sampled article text is resolved from raw and capped at **1,500** characters;
- random seed **42**.

The exact rule, counts, section mix, year mix and text volume are written to
`data/analytical/atn_sample_manifest.json`. This is a **fit-time** sample only;
it never replaces the corpus or the full-corpus EDA.

## 7. Outputs

| Artifact | Purpose |
|---|---|
| `data/evidence/atn_integration_manifest.json` | Layer counts, hashes, dedup audit, storage measurements and limitations. |
| `data/all_the_news_2_1_profile.json` | Aggregate-only Spark profile consumed by the dashboard. |
| `data/analytical/atn_eda.json` | Full-corpus publisher, section, year, month and word-count aggregates. |
| `data/analytical/atn_sample.parquet` | Documented model sample with capped text. |
| `data/analytical/atn_sentiment.parquet` | VADER scores for the sample. |
| `data/analytical/atn_topics.parquet` | NMF topic assignments. |
| `data/analytical/atn_section_predictions.parquet` | Untouched-test predictions. |
| `data/analytical/atn_trending_articles.json` | Highest trending article per canonical section. |
| `data/evidence/atn_model_evidence.json` | Model comparison, untouched-test metrics, per-class scores, confusion matrix, feature importance, exact linear SHAP, group CV, temporal robustness. |
| `data/evidence/atn_sentiment_summary.json` | Overall/by-year/by-section/by-publisher sentiment with 95% CIs. |
| `data/evidence/atn_topics_summary.json` | Topic terms, distributions and section mixes. |
| `data/evidence/atn_patterns.json` | Monthly outliers, publisher HHI, section-share shifts, duplicate rates. |
| `data/evidence/atn_spark_aggregates.json` | Independent PySpark verification of source, section, publisher and temporal counts. |

## 8. Verification checklist

- [x] 36 Parquet files present; metadata sum equals **2,688,878** rows.
- [x] All 12 source columns present; schema recorded.
- [x] Raw files byte-for-byte unchanged and excluded from Git.
- [x] Interim layer stores an all-row audit with **zero** article text.
- [x] Processed layer stores a deduplicated metadata index with **zero** article text.
- [x] Analytical sample resolves capped text from raw with a hash join.
- [x] Duplicate audit covers every raw row and records URL/title-content/content totals.
- [x] Genuine vs synthetic separated by `collection_source` / `is_synthetic`.
- [x] Model sample documented and reproducible with seed 42.
- [x] Full-corpus EDA covers every audited raw row; deduplicated kept counts are reported separately.
- [x] Dashboard profile view reads only aggregate evidence.
- [x] Spark profile and Spark integrated aggregates agree with the pipeline counts.

## 9. Limitations

- All the News 2.1 is a historical corpus (mostly 2016–2020) and is not a live
  feed. Live RSS remains a separate, smaller genuine stream.
- Publisher section labels are noisy; about half the rows have no section and
  are excluded from supervised training but retained in EDA and topics.
- Full-corpus VADER/NMF/linear-SVM fitting is not practical on the project
  laptop, so models use the documented sample above. Metrics describe that
  sample and are labelled as such; corpus statistics describe all rows.
- Article bodies are resolved from raw on demand. Moving or deleting the raw
  layer requires rebuilding the analytical sample, by design.
- The Hugging Face mirror is a redistribution. Users must respect publisher
  copyright and the original dataset terms.
