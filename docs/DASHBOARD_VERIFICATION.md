# Streamlit Dashboard Verification

**Date:** 2026-12-05  
**Environment:** Windows 11, Python 3.13.14, Streamlit 1.52.1; the same
headless suite runs on macOS and Linux because no Windows-only shell or path is
used.  
**Application:** `src/dashboard.py`  
**Method:** Streamlit `AppTest` (headless) plus a live Chromium session at
`http://localhost:8505`.

This document records the dashboard demonstration requested in the compliance
review. It covers the six hybrid sections, all three data modes, the twelve
retained batch deep-dives, the main filters, the live monitoring controls and
the one real bug the exercise found.

---

## 1. Hybrid section × data-mode matrix

Each cell is a fresh `AppTest` run: set the sidebar **Data Mode**, set the
sidebar navigation section, then assert that the script produced no exception.
**18 / 18 combinations passed with 0 exceptions.**

| Primary section | Historical | Live | Combined |
|---|:---:|:---:|:---:|
| Overview | ✅ | ✅ | ✅ |
| News Explorer | ✅ | ✅ | ✅ |
| Topic Analysis | ✅ | ✅ | ✅ |
| Sentiment Analysis | ✅ | ✅ | ✅ |
| Model Performance | ✅ | ✅ | ✅ |
| Live Monitoring | ✅ | ✅ | ✅ |

The committed regression tests are
`tests/test_hybrid_dashboard.py::TestSixSections` and
`TestDataModes`. They also assert the authoritative default-corpus counts:
Historical = **10,712 Reuters**, Live = **521**, Combined = **11,233**, with
disjoint `article_id` sets and no double counting. The synthetic corpus gives
**6,000 / 521 / 6,521**. The 3,110-row Command Center sample is a separate
static artifact, not the Historical mode.

---

## 2. Legacy batch deep-dive × corpus matrix

Each cell is a fresh `AppTest` run: set the sidebar corpus, set the navigation
view, then assert that the script produced no exception.
**24 / 24 combinations passed with 0 exceptions.**

| Batch deep-dive | Real Reuters-21578 (10,712) | Synthetic benchmark (6,000) |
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

The committed regression test
`tests/test_dashboard.py::TestStreamlitApplication::test_app_renders_all_views_and_filters_without_exception`
renders the six sections plus all twelve deep-dives and exercises the topic
selector and Article Explorer filters.

---

## 3. Filter and interaction checks

**12 / 12 interactions passed with 0 exceptions.** Each interaction was applied
to a freshly rendered view, and the post-interaction exception list was checked.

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

The corpus regression confirms 2,750 synthetic and 360 Reuters rows and verifies
that search stays inside the selected corpus. The interaction checks also
confirmed that the views re-render with artifact-backed content (metrics,
dataframes and article cards) rather than an empty state.

---

## 4. Live monitoring checks

| Check | Result |
|---|---|
| Live mode article count | **521** |
| Live Monitoring KPI: live articles | **521** |
| Live Monitoring KPI: alerts | **172** |
| Live Monitoring KPI: feed errors | **0** |
| Publisher label | **BBC · NYT · NPR** |
| Last successful collection shown | ✅ |
| Checkpoint / batch audit shown | ✅ |
| Duplicate-integrity count | 0 duplicate IDs |
| Auto-refresh toggle | ✅ enables without exception |
| Refresh interval options | 15 / 30 / 60 / 120 s |
| Empty live evidence | actionable empty state with the collector command |

The empty-state regression points the dashboard at a temporary directory via
`NEWS_LIVE_*` environment overrides, so it never mutates committed evidence.

---

## 5. Live browser demonstration

A real Chromium session loaded the Streamlit app and confirmed that the widgets
and Plotly charts render, not just that the Python script executes.

| Screenshot | What it shows |
|---|---|
| `docs/screenshots/streamlit_command_center_synthetic.png` | Intelligence Command Center on the synthetic corpus: KPI header, article search, date window, corpus and news-source filter chips. |
| `docs/screenshots/streamlit_topic_modeling_reuters.png` | Topic Modeling & Keywords on the genuine Reuters corpus: topic selector, Dirichlet β bar chart and the keyword coefficient table. |

The browser session also confirmed the sidebar Data Mode selector, the corpus
switcher and the navigation menu. No console errors were reported.

---

## 6. Bug found and fixed

The exercise found a genuine robustness bug in the Topic Modeling view. The
selector used:

```python
format_func=lambda k: f"{k} - {topics[k].get('label_summary', '')[:40]}..."
```

In the browser, Streamlit passes the raw topic key (`Topic_1`), so the lookup
succeeds. The headless `AppTest` harness can echo the **already-formatted label**
back as the widget value; the formatter then looked up that label as a
dictionary key and raised `KeyError: 'Topic_1 - pct, bank, ...'`. Selecting a
topic in the headless test therefore crashed the view.

The formatter is now idempotent: it returns the input unchanged when it is not a
raw topic key. The browser behavior is unchanged, and both the browser and the
test harness can select any topic. The regression is covered by the committed
dashboard test.

---

## 7. How to reproduce

```bash
# 1) Committed regression tests: hybrid matrix + legacy views + filters
python -m unittest tests.test_hybrid_dashboard -v
python -m unittest tests.test_dashboard.TestStreamlitApplication -v

# 2) Launch the live app for a manual walkthrough
streamlit run src/dashboard.py --server.headless true --server.port 8505

# 3) Open the public pages (no server required)
#    https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/
#    https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/command_center.html
#    https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/interactive_dashboard.html
#    https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/interactive_dashboard_real.html
```

**Expected:** the unittest reports `OK`; Streamlit prints a local URL; each
public page returns HTTP 200 and renders without a server. The two legacy URLs
redirect to the consolidated Command Center.

---

## 8. Scope and limits

- `AppTest` executes the Streamlit script and builds the element tree; it does
  not rasterize Plotly canvases. The browser screenshots cover visual rendering.
- The live browser check was run against the local app, not Streamlit Community
  Cloud. The public GitHub Pages pages are static and were checked separately.
- The synthetic corpus is used for the fastest full legacy-matrix run; both
  corpora are covered in the 24-combination matrix.
- Live RSS is periodically collected, not a continuous event stream. Dashboard
  auto-refresh is a display feature, not an ingestion trigger.
- Mobile responsiveness is verified structurally (viewport + 900/640 px
  breakpoints) and manually in a narrow Chromium viewport; it is not a native
  iOS/Android app.
