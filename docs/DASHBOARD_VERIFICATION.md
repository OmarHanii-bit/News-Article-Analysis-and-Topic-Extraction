# Streamlit Dashboard Verification

**Date:** 2026-12-05 (section/view matrix); 2026-12-17 (ATN-default and live
HTTPS re-verification); 2026-12-18 (fresh-tunnel completion re-verification)  
**Environment:** Windows 11, Python 3.13.14, Streamlit 1.52.1; the same
headless suite runs on macOS and Linux because no Windows-only shell or path is
used.  
**Application:** `src/dashboard.py`  
**Method:** Streamlit `AppTest` (headless) plus live Chromium sessions at
`http://localhost:8505` and through a Cloudflare quick tunnel
(`https://*.trycloudflare.com`).

This document records the dashboard demonstration requested in the compliance
review. It covers the ten main sections, all three baseline data modes, the
**21 configured views**, the ATN default corpus, the main filters, the live
monitoring controls and the one real bug the exercise found.

---

## 1. Main-section × data-mode matrix

Each cell is a fresh `AppTest` run: set the sidebar **Data Mode**, select the
main **Workspace Section**, then assert that the script produced no exception.
Sections with more than one view also expose a **Section View** selector.
**30 / 30 combinations passed with 0 exceptions.**

| Main section | Historical | Live | Combined |
|---|:---:|:---:|:---:|
| Overview | ✅ | ✅ | ✅ |
| News Explorer | ✅ | ✅ | ✅ |
| Topic Intelligence | ✅ | ✅ | ✅ |
| Sentiment Analysis | ✅ | ✅ | ✅ |
| News Trends | ✅ | ✅ | ✅ |
| Source Intelligence | ✅ | ✅ | ✅ |
| Dataset & Growth | ✅ | ✅ | ✅ |
| Model Performance | ✅ | ✅ | ✅ |
| Data Quality | ✅ | ✅ | ✅ |
| Live Monitoring | ✅ | ✅ | ✅ |

The committed regression tests are
`tests/test_hybrid_dashboard.py::TestSixSections`,
`TestDatasetSections` and `TestDataModes`. They also assert the authoritative
default-corpus counts: Historical = **10,712 Reuters**, Live = **521**,
Combined = **11,233**, with disjoint `article_id` sets and no double counting.
The synthetic corpus gives **6,000 / 521 / 6,521**. The 3,510-row Command
Center sample is a separate static artifact, not the Historical mode.

---

## 2. Preserved-view matrix

The complete **21 configured views** remain reachable through the main sections
and their **Section View** selectors. Each view is rendered fresh and checked
for exceptions. **21 / 21 views passed with 0 exceptions** (all 21 render from
ATN artifacts with All the News 2.1 as the default corpus, and the baseline
synthetic pass also covers all 21).

| Main section | Preserved view |
|---|---|
| Overview | Overview |
| Overview | Executive Overview |
| Overview | Architecture & 7-Member Team |
| Overview | Insights & What Next |
| News Explorer | News Explorer |
| News Explorer | Article Explorer |
| Topic Intelligence | Topic Analysis |
| Topic Intelligence | Topic Modeling & Keywords |
| Topic Intelligence | Intelligence Command Center |
| Sentiment Analysis | Sentiment Analysis |
| News Trends | Temporal Trajectory |
| News Trends | Analytics Intelligence |
| Source Intelligence | Publisher Editorial Analysis |
| Source Intelligence | Cross-Corpus Benchmark |
| Dataset & Growth | Dataset & Growth |
| Dataset & Growth | Hadoop Ecosystem Stack |
| Dataset & Growth | All the News 2.1 Profile |
| Model Performance | Model Performance |
| Model Performance | Supervised ML & Drift Monitoring |
| Data Quality | Data Quality |
| Live Monitoring | Live Monitoring |

The committed regression test
`tests/test_dashboard.py::TestStreamlitApplication::test_app_renders_all_views_and_filters_without_exception`
renders every main section and preserved view, and exercises the topic selector
and Article Explorer filters.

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

### 3.1 All the News 2.1 default-corpus checks

| # | Check | Result |
|---|---|---|
| 1 | Sidebar opens with **All the News 2.1 (2.55M corpus · 55,872 sample)** selected | ✅ |
| 2 | All **21 configured views** render from ATN artifacts with 0 exceptions | ✅ |
| 3 | Section captions name the ATN source/limit (sample vs full corpus) | ✅ |
| 4 | Model Performance shows the 0.8196 / 0.8131 untouched-test metrics and temporal holdout | ✅ |
| 5 | ATN Patterns & Resources tab reads `atn_intelligence.json` (9 insights, 3 triggers, 40 h/week) | ✅ |
| 6 | Command Center **Corpus** filter includes All the News 2.1 and isolates its 400 rows | ✅ |
| 7 | Command Center Year filter exposes 2016-2020 and timeline spans 75 months | ✅ |
| 8 | Switching Active Corpus to Synthetic still renders all 21 views | ✅ |

### 3.2 Finalization UI & Interaction Checks (Obsidian Black + Linked Topic Analysis)

| # | Control / Component | Verification | Result |
|---|---|---|---|
| 1 | Obsidian Black theme (`.streamlit/config.toml` + CSS) | Canvas `#060709`, panels `#0B0D10`, cards `#101318`, hover `#151920`, borders `#1E232B`/`#323A46`, text `#F4F6F8`/`#9BA4B0`/`#687280`, status `#34D399`/`#FBBF24`/`#F87171` | ✅ |
| 2 | Typography (`src/dashboard.py` CSS) | `Plus Jakarta Sans` headings, `Inter` body, `JetBrains Mono` metrics/code, `font-variant-numeric: tabular-nums` | ✅ |
| 3 | Sidebar Technology Stack (`_STACK` 13 buttons) | 2-column layout; all 13 buttons are 99 px wide with **zero text overflow** (fixed from 61 px 3-column chips that clipped `MapReduce`, `ZooKeeper`, `MongoDB`), and each opens 1 compact detail card (role, existing artifact path, telemetry metric, pipeline summary) with `Clear` dismissal | ✅ |
| 4 | Topic Analysis synchronized selection | Selecting any topic in Interactive Topic Breakdown, the clickable Share of corpus legend, or clicking a bar highlights the matching bar, pulls/dims the donut slice, updates Topic Inspector, and `Clear` restores the full view | ✅ |
| 5 | Plotly donut click limitation | A pie-slice click emits only `plotly_click`, not `plotly_selected`, so Streamlit `on_select` cannot capture it; the clickable color-swatched legend under the donut is the supported slice-equivalent control and mirrors the same state | Documented |

### 3.3 Live HTTPS interaction verification (2026-12-17)

A real Chromium session loaded the fixed build over a fresh Cloudflare quick
tunnel (`https://<random>.trycloudflare.com`, TLS verify `0`, HTTP `200`,
`/_stcore/health` = `ok`) and repeated the interaction checks against the
public HTTPS URL, not just the local server:

| Check | Live result |
|---|---|
| Public HTTPS delivery | Root HTTP **200**, TLS verify **0**, `/_stcore/health` **ok**; Obsidian canvas `rgb(6, 7, 9)`, sidebar `rgb(11, 13, 16)` |
| 10 workspace sections / 21 configured views | The 250-test suite executes every configured view for ATN with **0 exceptions**; the live HTTPS pass traversed all 10 sections and verified key headings across Overview, News Explorer, Topic Analysis, Source Intelligence, Dataset & Growth, Model Performance, Data Quality and Live Monitoring |
| Sidebar Technology Stack layout | **13 buttons**, **2 per row** in 2-child rows, each **99.2 px** wide, **0 overflow** |
| Technology cards | All **13** buttons opened their artifact-backed telemetry cards (role, artifact path, metric); **Clear** dismissed PySpark and re-clicking each chip closed its card |
| Share of corpus legend | Clicking `Game / Season / Team 8.66%` selected it in the inspector (`SELECTED`, **4,836** articles, share **8.66%**, mean sentiment **+0.50**, confidence **0.043**) and restored via `Clear Selection & Restore Full View` |
| Volume bar click | Clicking the `Trump / President / Donald` bar selected that topic (5,730 articles, 10.26%); selected bar opacity **1.0** vs **0.28** for the other nine, selected donut slice `fillOpacity` **1** vs **0.28**, and both the legend and breakdown row switched to `kind="primary"` |
| Breakdown row + both Clear controls | Clicking the `Trump` row selected the same state; the top `Clear` and the inspector's `Clear Selection & Restore Full View` both restored the full view (inspector returned to `TOP TOPIC Like / Just / New`) |
| Console | **0 console errors** during the normal paced checks (navigation, tech cards, bar/legend/row selection, Clear, Model Performance image load) |

**Evidence screenshots:** `docs/screenshots/live_https_atn_overview.png`
(2-column tech chips + Obsidian ATN default) and
`docs/screenshots/live_https_atn_topic_analysis.png` (selected bar, pulled
donut slice, dimmed peers and selected legend).

**Fresh-tunnel completion re-check (2026-12-18):** after an environment
restart, a new Cloudflare quick tunnel was started against the same local
Streamlit build (`/_stcore/health` = `ok`) and verified in Chromium over public
HTTPS: root HTTP **200**, TLS verify **0**; title `News Article Topic Extraction
| Big Data Pipeline`; canvas `rgb(6, 7, 9)` and sidebar `rgb(11, 13, 16)`;
default Active Corpus `All the News 2.1 (2.55M corpus · 55,872 sample)`; all
10 workspace sections and 13 technology buttons present. Clicking `PySpark`
opened its artifact-backed card (`ROLE` Distributed Spark SQL, LDA & MLlib NLP;
`ARTIFACT PATH` `data/evidence/atn_spark_aggregates.json`; telemetry
`2,567,468 integrated rows · 1.29B words · 34 publishers`), and `Clear`
dismissed it. Navigating to `Topic Intelligence` loaded `Topic Analysis` with
all 10 Share of corpus legend rows; clicking `Game / Season / Team 8.66%`
selected it (`TOPIC INSPECTOR` / `SELECTED`, **4,836** articles, share
**8.66%**, sentiment **+0.50 pos**, confidence **0.043**, `Clear Selection &
Restore Full View`) with **0 console errors**. The new quick-tunnel hostname
initially returned NXDOMAIN for roughly six minutes before DNS propagated, then
responded normally; this is another reason the URL is treated as ephemeral and
not pinned in the docs.

The donut itself remains display-only for selection because Plotly does not emit
`plotly_selected` for pie traces; the legend is the documented clickable path.
A rapid scripted view sweep that switched away while Streamlit `/media/*`
assets were still downloading logged transient 404s for the abandoned asset;
normal paced navigation loaded the three Model Performance images with HTTP
200/304 and **0 console errors**.

> **Tunnel note:** `trycloudflare.com` quick tunnels are ephemeral (random URL
> per restart, no uptime guarantee; the first 2026-12-17 tunnel was retired
> server-side after ~90 min). The verified quick-tunnel URL is intentionally not
> hard-coded in the docs. Restart with
> `python scripts/start_cloudflare_tunnel.py --tunnel-only --port 8501` or use
> a named tunnel token for a stable link.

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
| `docs/screenshots/live_https_atn_overview.png` | Live public-HTTPS Chromium capture of the fixed build: Obsidian-black ATN-default Overview with the 2-column Technology Stack chips at 99.2 px and zero overflow. |
| `docs/screenshots/live_https_atn_topic_analysis.png` | Live public-HTTPS Topic Analysis after clicking the `Trump / President / Donald` bar: selected bar at full opacity, peers dimmed, donut slice pulled out/dimmed peers, and the selected Share legend row. |
| `docs/screenshots/streamlit_command_center_synthetic.png` | Intelligence Command Center on the synthetic corpus: KPI header, article search, date window, corpus and news-source filter chips. |
| `docs/screenshots/streamlit_topic_modeling_reuters.png` | Topic Modeling & Keywords on the genuine Reuters corpus: topic selector, Dirichlet β bar chart and the keyword coefficient table. |

The browser session also confirmed the sidebar Data Mode selector, the corpus
switcher and the navigation menu. The normal paced live HTTPS session reported
no console errors; the rapid-sweep media caveat is noted in §3.3.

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
# 1) Committed regression tests: main-section matrix + preserved views + filters
python -m unittest tests.test_hybrid_dashboard -v
python -m unittest tests.test_dashboard.TestStreamlitApplication -v

# 2) Launch the live app for a manual walkthrough
streamlit run src/dashboard.py --server.headless true --server.port 8501

# 3) (Optional) Share that running app publicly over HTTPS with a Cloudflare quick tunnel
python scripts/start_cloudflare_tunnel.py --tunnel-only --port 8501

# 4) Open the public pages (no server required)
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
- The live browser checks ran against the local app and a public Cloudflare
  quick-tunnel HTTPS URL, not Streamlit Community Cloud. Quick-tunnel URLs are
  ephemeral (no uptime guarantee, new random hostname per restart), so the URL
  is not pinned in the docs. The public GitHub Pages pages are static and were
  checked separately.
- The synthetic corpus is used for the fastest full preserved-view run; both
  corpora remain available under Historical mode.
- The 30 main-section × mode combinations are the committed regression floor;
  the configured-view pass is a separate 21-view check.
- Live RSS is periodically collected, not a continuous event stream. Dashboard
  auto-refresh is a display feature, not an ingestion trigger.
- Mobile responsiveness is verified structurally (viewport + 900/640 px
  breakpoints) and manually in a narrow Chromium viewport; it is not a native
  iOS/Android app.
