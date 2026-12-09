# Dataset Audit & Data Quality Report

Generated: 2026-12-09T15:26:01+00:00

This report is produced by `src/build_unified_corpus.py`. It describes only the datasets actually present in the repository. Kaggle All the News 1.0/2.0 were **not** found locally, and no external corpus was downloaded for this phase.

## Source inventory

| Source | Rows | Unique title+content | Date range | Dates derived? | Content type | Licence |
|---|---:|---:|---|---|---|---|
| Synthetic benchmark (template-generated) | 6,000 | 5,947 | 2024-01-01 → 2025-12-31 | Yes | template-generated full text | Project code MIT; generated text, no third-party article text |
| Reuters-21578 via NLTK | 10,712 | 10,590 | 2024-01-01 → 2025-12-30 | Yes | wire full text (no timestamps) | Reuters Ltd.; free distribution for research use only |
| Live RSS snapshot (BBC / NYT / NPR / CBS) | 521 | 521 | 2026-06-30 → 2026-12-05 | No | RSS headline + summary | Publisher copyright; RSS syndication; descriptive research use |

## Three-Layer Architecture Summary

| Layer | Purpose | Rows | Genuine | Synthetic | Capped? |
|---|---|---:|---:|---:|---|
| Layer A — Raw Archive | Original unmodified source CSVs | 17,233 | 11,233 | 6,000 | No |
| Layer B — Cleaned & Unified | Normalized, filtered, deduplicated | 17,058 | 11,111 | 5,947 | No |
| Layer C — Final Analytical | Written to `corpus.parquet` | 17,058 | 11,111 | 5,947 | Yes (<= 500k) |

## Unified corpus

- Rows after normalization: **17,058**
- Genuine rows (`is_synthetic=false`): **11,111**
- Synthetic benchmark rows: **5,947**
- Unique article IDs: **17,058**
- Unique content hashes: **16,444**
- Publishers: **10**; categories: **86**
- Date range: **2024-01-01 → 2026-12-05**
- Mean / median words: **109.29 / 81**

## Deduplication

- Input rows: **17,233**
- Dropped empty: **0**
- Dropped below 5 words: **0**
- Dropped duplicate URLs: **0**
- Dropped duplicate normalized title+content: **175**
- Dropped duplicate content hash (opt-in): **0**
- Final rows: **17,058**

## Overlap between sources

| Pair | Title overlap | URL overlap | Content-hash overlap |
|---|---:|---:|---:|
| live_rss__reuters | 0 | 0 | 0 |
| live_rss__synthetic | 0 | 0 | 0 |
| reuters__synthetic | 0 | 0 | 0 |

## Cap validation

- Maximum: **500,000**
- Input rows: **17,058**
- Kept rows: **17,058**
- Dropped by cap: **0**
- Kept genuine rows: **11,111**
- Cap utilization: **3.4116%**
- Genuine cap utilization: **2.2222%**
- Selection method: none (corpus already within cap)

The 500,000 limit is a strict ceiling, not a target. No records were added to approach it.

## Performance

- Wall time: **12.458 s**
- Throughput: **1,369.2 rows/s**
- Measurement note: Single-process pandas run on the committed CSVs, including CSV read, normalization, deduplication, cap validation and Parquet write. Peak working set is measured externally and recorded in docs/DATASET_AUDIT.md; Spark is not used in Phase 1.

## All the News discovery

- Available locally: **False**
- Note: No Kaggle All the News 1.0/2.0 file was found in the repository. Published reference volumes are not local record counts.

## Limitations

- Kaggle All the News 1.0/2.0 are not present in the repository; the published ~204k/~2.69M volumes are reference figures, not local counts.
- Reuters-21578 has no timestamps; its dates are deterministically derived and must be excluded from genuine temporal-trend claims.
- The synthetic 6,000-row benchmark is template-generated and is not evidence of real dataset growth; it is labelled is_synthetic=true.
- Live RSS has no ground truth; live labels are descriptive, not accuracy claims. Publication time and ingestion time are kept separate.
- No HuffPost or other external corpus was ingested in this phase.
- The 500,000 limit is a maximum; the verified corpus is far below it and was not padded to approach it.

## Reproduction

```powershell
python src/build_unified_corpus.py --output-dir data/unified
python tests/run_tests.py
```
