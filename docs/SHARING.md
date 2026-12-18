# Sharing the Project

This project ships **one consolidated static dashboard** that needs no server,
database or API key at view time, plus two legacy redirect pages. That keeps the
public site fast and the repository small.

| Artifact | Size | Needs a server? | Best for |
|---|---:|:---:|---|
| `dashboard/command_center.html` | ~2 MB | No | The main public link: dark-mode topic/entity command center |
| `dashboard/interactive_dashboard.html` | ~2 KB | No | Legacy URL kept alive; redirects to the Command Center |
| `dashboard/interactive_dashboard_real.html` | ~2 KB | No | Legacy URL kept alive; redirects to the Command Center |
| `src/dashboard.py` | — | Yes (Streamlit) | Historical / Live / Combined filtering, semantic treemaps, live monitoring |

---

## 1. GitHub Pages (recommended, already automated)

The workflow `.github/workflows/pages.yml` uploads the whole `dashboard/`
directory to GitHub Pages on every push to `main`.

1. Open **Settings → Pages**.
2. Under **Build and deployment → Source**, choose **GitHub Actions**.
   The workflow also attempts to enable this automatically on its first run.
3. Push to `main` (or run **Actions → Publish Dashboards → Run workflow**).
4. The public URL is:

   ```
   https://omarhanii-bit.github.io/News-Article-Analysis-and-Topic-Extraction/
   ```

The landing page links to the Command Center and the Streamlit handoff. Everything
is relative-path, so the site also works from a project subpath, a USB stick, or
an email attachment. The old two Plotly URLs remain valid as redirects.

**Why this is enough for “share with everyone”:** the Command Center embeds its
data in the HTML file. A reviewer opens the link, and the topic map, timeline,
entity bars, feed, filters and article drawer all work without a backend.

### If Pages is not enabled automatically

- Confirm the repository is public (Pages on private repos needs a paid plan).
- Set **Settings → Pages → Source: GitHub Actions** manually, then re-run the
  workflow.
- The first deployment can take 1–2 minutes. The workflow summary prints the
  exact URL.

---

## 2. Streamlit Community Cloud (optional live app)

Use this when you want the *interactive* Streamlit app rather than the static
exports.

1. Sign in at <https://share.streamlit.io> with GitHub.
2. **New app** → repository
   `OmarHanii-bit/News-Article-Analysis-and-Topic-Extraction` → branch `main`.
3. Main file path: `src/dashboard.py`.
4. Python version: **3.11**.
5. Under **Advanced settings → Requirements file**, use
   `requirements-dashboard.txt` (a slim file that avoids installing PySpark,
   Jupyter and the presentation toolchain on the free tier).
6. Deploy.

Notes:

- The Command Center tab reads the JSON payload island already embedded in
  `dashboard/command_center.html`, so it paints immediately instead of
  rebuilding the 3,510-article feed (the previous ~73 s first load). The
  `.streamlit/config.toml` file pins the Obsidian-dark theme and headless mode.
- The analytics tabs read the committed JSON summaries, so they work from a
  fresh clone, and the ATN sample views use the git-ignored analytical Parquet
  layer materialized by `python scripts/fetch_atn_analytical.py` from the
  pinned `atn-analytical-v1` GitHub Release asset (or extracted from the
  portable submission ZIP).
- The **article search** tab reads the Parquet lakehouse
  (`data/processed_parquet`, `data/real_news/processed_parquet`), which is
  git-ignored as regenerable. The **live** evidence
  (`data/live/processed_parquet/`, `data/live/live_status.json`,
  `data/real_news/live_rss_articles.csv`) is committed, so Historical / Live /
  Combined modes and Live Monitoring work from a fresh clone. Run
  `python run_all.py --force` locally if you also need the historical search tab,
  or commit the two small historical Parquet directories.
- Free-tier apps sleep after inactivity; the first request wakes them in a few
  seconds.

---

## 3. Docker / Render / Railway (self-hosted Streamlit)

The repository already contains a multi-stage `Dockerfile` (Python 3.11 +
OpenJDK 17 + Streamlit on port 8501):

```bash
docker build -t news-intelligence .
docker run --rm -p 8501:8501 news-intelligence
# open http://localhost:8501
```

For Render or Railway, create a **Web Service** from the repository, choose
**Docker**, and expose port `8501`. The container’s health check is
`/_stcore/health`.

A free 512 MB instance may be tight because the image includes PySpark; the
static GitHub Pages dashboards avoid that cost entirely.

---

## 4. Share on a local network (no cloud account)

```bash
streamlit run src/dashboard.py --server.address 0.0.0.0 --server.port 8501
```

Then share `http://<your-LAN-IP>:8501` with devices on the same network. Allow
port 8501 through the firewall if prompted. This is useful for a classroom, a
demo table, or checking the responsive layout on an iPhone/iPad or Android
phone/tablet; it is not a public URL.

---

## 5. Share a single file

`dashboard/command_center.html` is self-contained. You can email it, put it on a
USB stick, or attach it to a submission. The only network request is the
optional Google Fonts stylesheet; offline it falls back to the system sans-serif
and monospace fonts, and every chart still renders.

To regenerate it after changing the data:

```bash
python src/build_command_center.py
```

The two old Plotly URLs are redirect pages, so there is nothing else to rebuild.
The Command Center is responsive at 1180 px and 720 px and works in mobile
Safari/Chrome.

---

## 6. Instant Public HTTPS via Cloudflare Tunnel (`cloudflared`)

For live Streamlit presentations (including real-time RSS refresh, the 10-section
workspace, and interactive Model Evidence / Local SHAP article inspection), expose
the loopback Streamlit app over TLS without opening firewall ports:

```powershell
# 1. Verify cloudflared and dashboard entrypoint
python scripts/start_cloudflare_tunnel.py --check

# 2. Launch loopback Streamlit (127.0.0.1:8501) + Quick TryCloudflare HTTPS Tunnel
python scripts/start_cloudflare_tunnel.py

# 3. (Optional) Attach to an already-running Streamlit instance
python scripts/start_cloudflare_tunnel.py --tunnel-only --port 8501

# 4. (Optional) Named Cloudflare Zero Trust tunnel using an env-stored token
$env:CLOUDFLARE_TUNNEL_TOKEN = "<your-tunnel-token>"
python scripts/start_cloudflare_tunnel.py
```

When started in Quick Tunnel mode, the launcher polls `http://127.0.0.1:8501/_stcore/health`,
starts `cloudflared tunnel --url http://127.0.0.1:8501`, and prints the temporary
`https://<random>.trycloudflare.com` URL. Pressing `Ctrl+C` shuts down both
child processes cleanly. Never commit tunnel tokens into repository files.

> **Quick-tunnel limits:** `trycloudflare.com` quick tunnels are intended for
> experiments. They have **no uptime guarantee**, the hostname is **random and
> changes on every restart**, and Cloudflare can retire a tunnel at any time.
> During the 2026-12-17 verification the first quick tunnel was retired
> server-side (`Unauthorized: Tunnel not found`) after roughly 90 minutes and
> had to be restarted with a new URL; on 2026-12-18 a newly created quick-tunnel
> hostname returned DNS NXDOMAIN for roughly six minutes before resolving, then
> served HTTP 200 and `/_stcore/health` = `ok`. For a stable presentation link,
> use a named Cloudflare Zero Trust tunnel (`CLOUDFLARE_TUNNEL_TOKEN`) or
> publish the static Command Center to GitHub Pages; keep the Streamlit process
> running for as long as the tunnel is needed.

---

## What is safe to publish

- The repository contains **no credentials**. `MONGODB_URI`, `KAGGLE_USERNAME`
  and similar values live in `.env` (git-ignored); `.env.example` documents the
  names only.
- The synthetic corpus is team-generated. The Reuters-21578 corpus is a public
  NLTK archive distributed **for research purposes only** (copyright Reuters
  Ltd.); see `data/real_news/provenance.json` for source, licence and SHA-256.
  The 521-article RSS snapshot contains headline + summary only and retains the
  publisher link. The complete All the News 2.1 corpus is a genuine historical
  archive acquired from a pinned Hugging Face mirror; it is **not** committed
  because it is 5.30 GB, but its 36 per-file SHA-256 digests and layer counts are
  committed in `data/evidence/atn_integration_manifest.json`. No Kaggle file is
  redistributed.
- The dashboards do not call external APIs or load remote JavaScript. The
  Command Center embeds its JSON payload and uses only inline CSS/JS.

## Verification checklist

- [ ] `python tests/run_tests.py` passes locally (250 tests).
- [ ] `python src/build_command_center.py` rewrites the dashboard without error.
- [ ] The Pages workflow is green under **Actions**.
- [ ] All four public pages return HTTP 200: landing, `command_center.html`,
      `interactive_dashboard.html`, `interactive_dashboard_real.html`.
- [ ] Search, source filter, topic click, timeline brush and article drawer all
      respond in the public page (not just locally).
