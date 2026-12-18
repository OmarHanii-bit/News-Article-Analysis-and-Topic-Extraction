# Scalability Evidence & Complete Corpus Integration

**Purpose.** Reviewers asked why this project needs a Big Data stack when the shipped baseline corpora are only 5.7 MB (6,000 synthetic full-text articles) and 10.7 MB (10,712 Reuters articles). This note records the measured 50,000-row benchmark, the **complete 2,688,878-row All the News 2.1 integration**, and the historical Kaggle-credential finding. All measured values are reproducible from `data/scale_benchmark.json` and `data/evidence/atn_integration_manifest.json`.

## 1. Proof-of-concept baseline vs complete production corpus

| Corpus | Articles | Full-text size | Status |
|---|---:|---:|---|
| Synthetic demo (`data/raw_news_articles.csv`) | 6,000 | ~5.7 MB | Shipped, used by all baseline runs |
| Reuters-21578 via NLTK (`data/real_news/raw_news_articles_real.csv`) | 10,712 | 10.7 MB (10,665,206 bytes) | Shipped, genuinely external corpus |
| **Benchmark corpus (`src/scale_benchmark.py`, default)** | **50,000** | **45.06 MiB (47,245,451 bytes)** | Generated locally, measured, then deleted |
| **All the News 2.1 (complete)** | **2,688,878** | **5,297,634,585 bytes (5.30 GB, 36 Parquet files)** | **Present locally, preserved byte-for-byte, integrated through five layers without the legacy cap** |

The shipped Reuters/live/synthetic corpora remain small **proof-of-concept** artifacts: they exercise the full PySpark → MapReduce → MongoDB → Parquet pipeline end to end and stay small enough for a repository/grading environment. The complete All the News 2.1 corpus is the production-scale workload: `src/atn_integration.py` normalizes and hashes every row in one bounded-memory PySpark pass, writes a compact all-row audit to `data/interim/atn_audit/` and a deduplicated metadata index to `data/processed/atn_corpus/`, and the dashboard/EDA read the full-corpus aggregates. Article bodies remain only in raw; the analytical sample resolves capped text with a Spark hash join. The measured run processed **2,688,878 rows in 570.35 s (4,714 rows/s)** on `local[6]`, flagged **138,643 duplicates**, kept **2,550,235 rows**, and wrote **181.1 MB + 157.4 MB** of derived metadata instead of the previous ~3.24 GB of duplicated full text. Only VADER/NMF/linear-SVM fitting uses that documented deterministic sample because full-corpus inference is not practical on the 12 GB analysis laptop. The strict **500,000-record ceiling** applies to the committed baseline (17,058 unique rows, 11,111 genuine); it is **not** applied to the preserved All the News corpus.

## 2. What was actually measured

Command used (default parameters: `--rows 50000 --seed 42 --chunk-size 5000`):

```powershell
python src/scale_benchmark.py
```

`src/scale_benchmark.py` calls the existing generator in `src/generate_sample_data.py` once per 5,000-row chunk (derived seed = `42 + chunk_index`), then streams each chunk through pandas text hygiene (the same HTML/URL/entity stripping rules as `src/spark_pipeline.py` Stage 2) into Snappy-compressed Parquet partitions laid out as `year=YYYY/month=M/`. Peak in-memory frame size is one chunk, not the whole 50k corpus. The bulky CSV/Parquet files are deleted afterwards; only the JSON summary is kept. The canonical `data/raw_news_articles.csv` is never touched.

Measured on 2026-11-21 (Python 3.13.14, Windows 11, 12 logical CPUs, pandas 2.3.3, PyArrow 22.0.0, PySpark 4.2.0 available):

| Metric | Value (from `data/scale_benchmark.json`) |
|---|---:|
| Articles generated / retained | 50,000 / 50,000 |
| Generation time | 1.637 s |
| Cleaning + Parquet time | 3.310 s |
| Measured total (sum of stages) | 4.947 s |
| Uncompressed full-text CSV output | 45.06 MiB |
| Snappy Parquet output | 7.29 MiB (7,645,740 bytes) |
| `year`/`month` partitions written | 24 |
| Generation throughput | 30,540.21 rows/s (27.521 MB/s) |
| Cleaning + Parquet throughput | 15,108.00 rows/s (2.203 MB/s) |
| End-to-end throughput | **10,107.77 rows/s (1.474 MB/s)** |

Here `1 MB = 1,048,576 bytes (MiB)`, as stated in the JSON. Timings cover only the two measured stages; interpreter startup and JSON serialization are excluded.

## 3. Linear projection from the 50k benchmark — superseded by the actual corpus

> **LINEAR PROJECTION (NOT A MEASUREMENT).** These numbers are arithmetic extrapolation of the measured 10,107.77 rows/s. They assume constant per-row cost and ignore I/O saturation, garbage collection, Spark shuffle/network, larger vocabularies, and storage growth. They are an order-of-magnitude argument, not a capacity plan.

| Target articles | Projected time (s) | Projected time (min) | Projected Parquet output |
|---:|---:|---:|---:|
| 143,000 | 14.15 | 0.24 | 20.85 MiB |
| 2,700,000 | 267.12 | 4.45 | 393.74 MiB |

The projection is retained as a historical cross-check. It is **superseded by the actual integration**: 2,688,878 raw rows were processed file by file with measured wall-clock time and per-file throughput recorded in `data/evidence/atn_integration_manifest.json`. Real per-row cost is higher than the synthetic 10,107 rows/s because All the News contains longer article bodies, HTML entities and many more duplicate keys; the manifest reports the measured rate rather than a projection.

## 4. Acquisition path: Hugging Face mirror, not Kaggle credentials

| Check | Result |
|---|---|
| `KAGGLE_USERNAME` / `KAGGLE_KEY` | Not set; no Kaggle credentials are needed |
| `import kagglehub` / `import kaggle` | Not installed; not required |
| Hugging Face mirror (`Tooaaan/all-the-news-2-1-Component-one`) | **Downloaded and verified**: 36 Parquet files, 2,688,878 rows, revision `76fb9dd75fec97f5fe90175c1496996c86e79b19` |

**Conclusion:** the project acquires All the News 2.1 from its pinned Hugging Face mirror with `python src/profile_all_the_news_hf.py --download`; no Kaggle account, credential or client is required. The optional Kaggle CSV adapter remains available for a user-supplied Kaggle download but is not part of any reported metric.

## 5. Why the raw corpus is not committed

The complete *All the News* archive is large third-party news content (5.30 GB across 36 Parquet files), so bulk redistribution is impractical and not version-control friendly; publisher copyright remains with each outlet. This project therefore ships:

- the **synthetic** generator (`src/generate_sample_data.py`), which creates full-text, noisy articles locally with a fixed seed;
- **Reuters-21578 via NLTK**, acquired through `src/ingest_real_news.py --source reuters` and documented in `data/real_news/provenance.json` (10,712 ingested articles, 90 true category labels, SHA-256 recorded); and
- the **All the News integration code, manifest, profile and evidence JSON**, with per-file SHA-256 digests and a pinned Hugging Face revision, so the corpus can be re-acquired and verified without committing it.

No Kaggle file is redistributed or used for a reported metric. The raw All the News files are preserved **byte-for-byte on the analysis host** and excluded from Git by `.gitignore`; they are never truncated, sampled or overwritten.

## 6. Reproducing and extending the evidence

```powershell
# Fast smoke test (~1 s): does not change the published 50k summary
python src/scale_benchmark.py --rows 5000

# Full default run (overwrites data/scale_benchmark.json with 50k figures)
python src/scale_benchmark.py

# Complete All the News acquisition + five layers
python src/profile_all_the_news_hf.py --download
python src/atn_integration.py

# Offline unit tests for the benchmark/integration helpers
python tests\run_tests.py
```

`--rows`, `--seed`, `--chunk-size`, `--work-dir` and `--output` are all configurable. The JSON records `generated_at`, parameters, stage timings, byte counts, throughput, labelled projections, environment, and caveats. `tests/test_scale_benchmark.py` validates the projection math, byte formatting, parameter validation and JSON schema keys without generating any corpus.
