# Phase 2 — Leakage-Safe Held-Out Evaluation

**Status:** complete and committed as evidence (`data/phase2_evaluation.json`,
`data/phase2_split_manifest.json`).
**Headline corpus:** Reuters-21578 genuine wire text.
**Authoritative estimate:** accuracy **0.9269**, macro-F1 **0.8356**,
weighted-F1 **0.9262** on **1,887** untouched test rows.

---

## 1. Why the label spaces are not merged

The synthetic benchmark uses six editorial categories; Reuters-21578 uses 79
raw wire categories, of which 17 have at least 80 labelled rows. These are
different taxonomies, so blending them would create artificial labels and an
uninterpretable score. Each corpus is evaluated on its own label space. The live
RSS layer has no ground truth and is excluded from every accuracy claim.

## 2. Data and label support

| Corpus | Rows used | Classes | Role |
|---|---:|---:|---|
| Reuters-21578 | 9,434 | 17 | Generalisation benchmark |
| Synthetic benchmark | 5,947 | 6 | Pipeline-correctness check |

Rows below the 80-article support floor are excluded from evaluation only; they
remain in the verified corpus and in the dashboard analytics.

## 3. Split construction

A row-level random split is not safe here: Reuters contains repeated headline
slugs, and the synthetic generator reuses title templates. Phase 2 therefore
builds **leak groups** first.

1. Each row starts in its own group.
2. Rows sharing any of the following are unioned into one group:
   - `content_hash` (normalized title + normalized content),
   - normalized title,
   - canonical URL.
3. `StratifiedGroupKFold(n_splits=5, shuffle=True, seed=42)` assigns whole
   groups, preserving the category distribution as far as the group structure
   allows. The first fold is the test partition; the other four are training.

### Reuters split

| Item | Value |
|---|---:|
| Train rows | 7,547 |
| Test rows | 1,887 |
| Leak groups | 9,044 |
| Largest group | 52 rows |
| Groups crossing the split | **0** |

### Leakage assertions

All four channels are asserted to be disjoint:

| Channel | Train/test overlap |
|---|---:|
| `article_id` | **0** |
| Content hash | **0** |
| Normalized title | **0** |
| Canonical URL | **0** |

The evaluation raises `RuntimeError` if any channel is non-zero, so a leak
cannot be silently reported as a score.

### Why the synthetic corpus is not scored

The synthetic generator reuses headline templates. Its 5,947 rows collapse into
**610 leak groups**, and a group-disjoint split leaves **Business** and
**Politics** entirely absent from the test partition. Training without a class
and then scoring it, or scoring only the classes that happened to land in test,
would produce a misleading number. Phase 2 therefore records the synthetic
corpus as **`not_evaluable`**, with the group count and absent classes as
evidence, and publishes no synthetic score. This is a deliberate integrity
decision, not a missing result.

## 4. Model and leakage controls

The evaluated model is the project's required Spark MLlib pipeline:

```
StringIndexer(category)
  → RegexTokenizer
  → StopWordsRemover
  → CountVectorizer(minDF=3, vocabSize=3000)
  → IDF
  → StringIndexer(publication) + OneHotEncoder
  → VectorAssembler + StandardScaler(numeric)
  → LogisticRegression
```

Controls:

- The pipeline is fitted on the **training split only**.
- `CrossValidator` runs **inside the training split** (3 folds) over
  `regParam ∈ {0.01, 0.05, 0.1, 0.5}` using weighted F1.
- The test split is transformed **once**, after model selection.
- No test row contributes to vocabulary construction, IDF, scaling or
  hyperparameter choice.
- Split membership is reproducible from seed 42 and is pinned by SHA-256 of the
  sorted train and test article IDs in `data/phase2_split_manifest.json`.

### Cross-validation result

| `regParam` | Mean validation weighted-F1 |
|---:|---:|
| **0.01** | **0.9236** |
| 0.05 | 0.9157 |
| 0.1 | 0.9021 |
| 0.5 | 0.8253 |

Selected model: `regParam = 0.01`.

## 5. Held-out results

| Metric | Value |
|---|---:|
| Accuracy | **0.9269** |
| Precision (macro) | 0.8617 |
| Recall (macro) | 0.8171 |
| **F1 (macro)** | **0.8356** |
| Precision (weighted) | 0.9278 |
| Recall (weighted) | 0.9269 |
| **F1 (weighted)** | **0.9262** |

### Per-class performance (sorted by F1)

| Class | Precision | Recall | F1 | Test support |
|---|---:|---:|---:|---:|
| Earn | 0.9808 | 0.9859 | 0.9833 | 778 |
| Acq | 0.9582 | 0.9745 | 0.9663 | 471 |
| Crude | 0.9159 | 0.9159 | 0.9159 | 107 |
| Coffee | 1.0000 | 0.8000 | 0.8889 | 25 |
| Sugar | 0.9130 | 0.8400 | 0.8750 | 25 |
| Money-Supply | 0.8438 | 0.9000 | 0.8710 | 30 |
| Corn | 0.8372 | 0.9000 | 0.8675 | 40 |
| Gold | 0.9412 | 0.8000 | 0.8649 | 20 |
| Cpi | 0.8824 | 0.8333 | 0.8571 | 18 |
| Interest | 0.8750 | 0.8235 | 0.8485 | 85 |
| Grain | 0.8448 | 0.8448 | 0.8448 | 58 |
| Trade | 0.7887 | 0.8889 | 0.8358 | 63 |
| Gnp | 0.8333 | 0.7500 | 0.7895 | 20 |
| Bop | 0.7778 | 0.6667 | 0.7179 | 21 |
| Dlr | 0.8571 | 0.6000 | 0.7059 | 30 |
| Money-Fx | 0.6494 | 0.7463 | 0.6944 | 67 |
| Ship | 0.7500 | 0.6207 | 0.6792 | 29 |

**Interpretation.** The two high-volume classes (Earn, Acq) dominate the
weighted score and exceed 0.96 F1. Macro-F1 is lower because rare,
semantically overlapping classes (Money-Fx, Ship, Dlr, Bop) are harder. The
confusion matrix in the dashboard shows where those classes compete; no class
is artificially balanced or resampled.

## 5.5 Model Evidence, Validation Comparison & Exact Linear SHAP

Every item below is computed directly by `src/phase2_leakage_eval.py` (`corpora.reuters.model_evidence`), rendered in `Model Performance` in Streamlit, and printed inside Section 14 of the executed Jupyter notebook:

| Candidate Model | 3-Fold Group CV w-F1 | Test Accuracy | Test Macro-F1 | OvR ROC-AUC | Test Log-Loss |
|---|---:|---:|---:|---:|---:|
| **Spark MLlib LogisticRegression (Pipeline + CV)** | **0.9236** | **0.9269** | **0.8356** | **0.9765** | **0.3186** |
| Scikit-learn LogisticRegression (L2, C=3.0) | 0.9318 | 0.9348 | 0.8467 | 0.9970 | 0.2520 |
| SGD Linear Classifier (Modified Huber) | 0.9158 | 0.9311 | 0.8433 | 0.9636 | 0.9962 |
| Multinomial Naive Bayes (alpha=0.2) | 0.8816 | 0.8718 | 0.7486 | 0.9912 | 0.4184 |
| Majority Class Baseline (Dummy) | 0.2406 | 0.4123 | 0.0343 | 0.5000 | 20.2986 |

- **Exact Interventional Linear SHAP (`max additivity error = 2.13e-14`):** Computed directly on the fitted Spark `LogisticRegressionModel` without a separate surrogate (`phi_{c,j} = W_{c,j} * (x_j - E_train[x_j])`).
- **Feature Family Attribution Share:** `Lexical Tokens (TF-IDF)` contributes **99.51%** of total mean `|SHAP|`, `Derived Date Control` (`year_derived`, `month_derived`) contributes **0.39%**, `Article Length & Size` **0.10%**, and `Publisher Identity (OHE)` **0.00%** — proving predictions rely on genuine text rather than derived timestamps.
- **Length & Vocabulary Signal (word-count quartiles on 1,887 untouched test rows):** Q1 Short Wires (`14–40` words, accuracy **0.9623**) and Q2 Medium-Short (`41–80` words, **0.9706**) outperform Q4 Long Dispatches (`157–849` words, **0.8493** accuracy / **0.7715** Macro-F1 despite `0.9281` confidence and higher multi-topic token SHAP spread).
- **Time-Shift & Slice Reliability:** Frozen Spark model accuracy is nearly identical across Derived Year 2024 (**0.9229**) and Derived Year 2025 (**0.9305**), confirming derived dates do not leak target signal; short wires (`<= 80` words) reach **0.9665** vs **0.8864** on longer wires, and quarterly JSD topic drift remains `<= 0.0281` with **0** alerts fired.

## 6. Reproduction

```powershell
# 1. Rebuild the verified corpus (writes data/unified/corpus.parquet)
python src/build_unified_corpus.py --output-dir data/unified

# 2. Run the leakage-safe evaluation (writes Model Evidence + SHAP JSON)
python src/phase2_leakage_eval.py

# 3. Verify the harness
python -m unittest tests.test_phase2_evaluation
```

Artifacts:

- `data/phase2_evaluation.json` — metrics, per-class table, confusion matrix,
  split hashes, leakage evidence, CV grid, validation comparison, exact linear SHAP evidence, length stratification, calibration buckets, and slice robustness checks.
- `data/phase2_split_manifest.json` — split counts, group counts and hashes for
  both corpora.
- `src/phase2_leakage_eval.py` — the harness.
- `tests/test_phase2_evaluation.py` — 25 tests covering grouping, splits,
  absent-class detection, leakage assertions, metrics, and exact SHAP additivity.

## 7. Limitations

- **Dates are not temporal evidence.** Reuters-21578 has no wire timestamps;
  the 2024–2025 dates are deterministically derived for partitioning. Phase 2
  makes no temporal generalisation claim.
- **Single-publisher corpus.** Reuters wire copy is stylistically homogeneous;
  the score does not establish cross-publisher generalisation.
- **Class imbalance.** Macro-F1 is the honest summary; weighted-F1 flatters the
  two dominant classes.
- **English only.** No multilingual claim is made.
- **Live data has no ground truth.** The 521 live RSS rows are monitored
  descriptively, not scored.
- **The earlier 0.9257 accuracy / 0.8411 macro-F1 run** used a row-level random
  split and is retained as historical evidence. Phase 2 is the
  leakage-controlled headline estimate.
