# Streamlit Dashboard Verification

**Date:** 2026-12-04  
**Environment:** Windows, Python 3.13.14, Streamlit 1.52.1  
**Application:** `src/dashboard.py`  
**Method:** Streamlit `AppTest` (headless) plus a live Chromium session at `http://localhost:8505`.

This document records the dashboard demonstration requested in the compliance review. It covers every view, both corpora and the main filters, and it records the one real bug the exercise found.

---

## 1. View × corpus matrix

Each cell is a fresh `AppTest` run: set the sidebar corpus, set the sidebar navigation view, then assert that the script produced no exception. **24 / 24 combinations passed with 0 exceptions.**

| View | Real Reuters-21578 (10,712) | Synthetic benchmark (6,000) |
|---|:---:|:---:|
| Intelligence Command Center | ✅ | ✅ |
| Executive Overview | ✅ | ✅ |
| Topic Modeling & Keywords | ✅ | ✅ |
| Publisher Editorial Analysis | ✅ | ✅ |
| Temporal Trajectory | ✅ | ✅ |
| Analytics Intelligence | ✅ | ✅ |
| Article Explorer | ✅ | ✅ |
| Hadoop Ecosystem Stack | ✅ | ✅ |
| Architecture & 7-Member Team | ✅ | ✅ |
| Supervised ML & Drift Monitoring | ✅ | ✅ |
| Cross-Corpus Benchmark | ✅ | ✅ |
| Insights & What Next | ✅ | ✅ |

The committed regression test `tests/test_dashboard.py::TestStreamlitApplication::test_app_renders_all_views_and_filters_without_exception` now renders all twelve views and exercises the topic selector and the Article Explorer topic filter, so this coverage is reproducible with the normal test suite.

---

## 2. Filter and interaction checks

**12 / 12 interactions passed with 0 exceptions.** Each interaction was applied to a freshly rendered view, and the post-interaction exception list was checked.

| # | View | Widget exercised | Action | Result |
|---|---|---|---|---|
| 1 | Intelligence Command Center | 🗂️ Corpus | Isolate Synthetic then Reuters | ✅ |
| 2 | Intelligence Command Center | 📅 Date Window | Select the last window | ✅ |
| 3 | Intelligence Command Center | 📡 News Sources | Select two sources | ✅ |
| 4 | Intelligence Command Center | Entity Type | Switch to `ORG` | ✅ |
| 5 | Intelligence Command Center | 🔍 Search articles | Search `bank` | ✅ |
| 6 | Topic Modeling & Keywords | Select Discovered Topic | Select the second topic | ✅ |
| 7 | Analytics Intelligence | Monthly trajectory | Select the second topic | ✅ |
| 8 | Article Explorer | Filter Publisher | Select two publishers | ✅ |
| 9 | Article Explorer | Filter Topic | Select two topics | ✅ |
| 10 | Article Explorer | Search Title Keyword | Search `market` | ✅ |
| 11 | Cross-Corpus Benchmark | Prediction corpus | Switch to `reuters_10712` | ✅ |
| 12 | Topic Modeling & Keywords | Sidebar Active Corpus | Switch Reuters → Synthetic while staying on the view | ✅ |

The corpus regression confirms 2,750 synthetic and 360 Reuters rows and verifies that search stays inside the selected corpus. The interaction checks also confirmed that the views re-render with the expected artifact-backed content (metrics, dataframes and article cards) rather than an empty state.

---

## 3. Live browser demonstration

A real Chromium session loaded the Streamlit app and confirmed that the widgets and Plotly charts render, not just that the Python script executes.

| Screenshot | What it shows |
|---|---|
| `docs/screenshots/streamlit_command_center_synthetic.png` | Intelligence Command Center on the synthetic corpus: KPI header, article search, date window, corpus and news-source filter chips. |
| `docs/screenshots/streamlit_topic_modeling_reuters.png` | Topic Modeling & Keywords on the genuine Reuters corpus: topic selector, Dirichlet β bar chart and the keyword coefficient table. |

The browser session also confirmed the sidebar corpus switcher (Reuters ↔ Synthetic) and the twelve-view navigation menu. No console errors were reported during the checks.

---

## 4. Bug found and fixed

The exercise found a genuine robustness bug in the Topic Modeling view. The selector used:

```python
format_func=lambda k: f"{k} - {topics[k].get('label_summary', '')[:40]}..."
```

In the browser, Streamlit passes the raw topic key (`Topic_1`), so the lookup succeeds. The headless `AppTest` harness can echo the **already-formatted label** back as the widget value; the formatter then looked up that label as a dictionary key and raised `KeyError: 'Topic_1 - pct, bank, ...'`. Selecting a topic in the headless test therefore crashed the view.

The formatter is now idempotent: it returns the input unchanged when it is not a raw topic key. The browser behavior is unchanged, and both the browser and the test harness can select any topic. The regression is covered by the committed dashboard test.

---

## 5. How to reproduce

```powershell
# 1) Committed regression test: all 12 views + corpus/search/topic/article filters
python -m unittest tests.test_dashboard.TestStreamlitApplication -v

# 2) Launch the live app for a manual walkthrough
streamlit run src/dashboard.py --server.headless true --server.port 8505

# 3) Open the public static dashboards (no server required)
start https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/
start https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/command_center.html
start https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/interactive_dashboard.html
start https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/interactive_dashboard_real.html
```

**Expected:** the unittest reports `OK`; Streamlit prints a local URL; each public page returns HTTP 200 and renders without a server.

---

## 6. Scope and limits

- `AppTest` executes the Streamlit script and builds the element tree; it does not rasterize Plotly canvases. The browser screenshots cover the visual rendering.
- The live browser check was run against the local app, not Streamlit Community Cloud. The public GitHub Pages dashboards are static and were checked separately.
- The synthetic corpus is used for the fastest full-matrix run; both corpora are covered in the 24-combination matrix.
