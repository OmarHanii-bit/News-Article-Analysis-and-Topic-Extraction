"""
Live Multi-Publisher RSS Ingestion Engine (append-only, restart-safe)
=====================================================================
Project: News Article Analysis and Topic Extraction (Big Data Architecture)
Component: Genuine live news acquisition with provenance, deduplication and
           a JSONL hand-off to PySpark Structured Streaming.

WHAT THIS MODULE DOES
---------------------
1. Fetches genuine RSS feeds from three international publishers
   (BBC News, The New York Times, NPR News).
2. Parses RFC-822 publication timestamps and article metadata.
3. Appends only NEW articles to the live CSV. Existing rows are never
   overwritten, so repeated runs cannot double-count history.
4. Deduplicates across runs by deterministic article id AND normalised URL.
5. Emits one compact JSON object per line into a Spark file-source directory.
6. Records per-feed status, retries, malformed records and collection
   timestamps in `data/live/collection_status.json`.
7. Refreshes `data/real_news/live_rss_provenance.json` with cumulative
   counts and a bounded collection-run history.

USAGE
-----
    python src/ingest_live_rss.py                 # collect once and append
    python src/ingest_live_rss.py --dry-run       # fetch/report, write nothing
    python src/ingest_live_rss.py --no-emit       # update CSV only
    python src/ingest_live_rss.py --feeds bbc,nyt # subset of publishers
    python src/ingest_live_rss.py --status        # print the last status

The collector never invents articles. If every feed is unavailable it exits
non-zero, records the failure, and leaves the committed corpus untouched.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import email.utils
import hashlib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from pathlib import Path

# -----------------------------------------------------------------------------
# Configuration
# -----------------------------------------------------------------------------
CANONICAL_COLUMNS = [
    "article_id", "title", "author", "date", "year", "month",
    "publication", "category", "sub_topic", "content", "word_count", "url",
]

# Metadata columns are appended once to the live CSV. They make every row
# auditable without changing the historical synthetic/Reuters schemas.
LIVE_COLUMNS = CANONICAL_COLUMNS + [
    "collected_at", "source_feed", "source_type", "date_source",
]

RSS_FEEDS = [
    {"publication": "BBC News", "category": "World", "slug": "bbc",
     "url": "http://feeds.bbci.co.uk/news/world/rss.xml"},
    {"publication": "BBC News", "category": "Business", "slug": "bbc",
     "url": "http://feeds.bbci.co.uk/news/business/rss.xml"},
    {"publication": "BBC News", "category": "Technology", "slug": "bbc",
     "url": "http://feeds.bbci.co.uk/news/technology/rss.xml"},
    {"publication": "The New York Times", "category": "World", "slug": "nyt",
     "url": "https://rss.nytimes.com/services/xml/rss/nyt/World.xml"},
    {"publication": "The New York Times", "category": "Technology", "slug": "nyt",
     "url": "https://rss.nytimes.com/services/xml/rss/nyt/Technology.xml"},
    {"publication": "The New York Times", "category": "Business", "slug": "nyt",
     "url": "https://rss.nytimes.com/services/xml/rss/nyt/Business.xml"},
    {"publication": "NPR News", "category": "World", "slug": "npr",
     "url": "https://feeds.npr.org/1004/rss.xml"},
    {"publication": "NPR News", "category": "Business", "slug": "npr",
     "url": "https://feeds.npr.org/1006/rss.xml"},
    {"publication": "NPR News", "category": "Technology", "slug": "npr",
     "url": "https://feeds.npr.org/1019/rss.xml"},
]

DEFAULT_CSV = "data/real_news/live_rss_articles.csv"
DEFAULT_PROVENANCE = "data/real_news/live_rss_provenance.json"
DEFAULT_STATUS = "data/live/collection_status.json"
DEFAULT_STREAM_DIR = "data/live/stream_input"

USER_AGENT = "NewsIntelligenceCapstone/3.0 (+https://github.com/OmarHanii-bit)"
RETRYABLE_HTTP = {408, 425, 429, 500, 502, 503, 504}
MIN_WORDS = 8


# -----------------------------------------------------------------------------
# Small utilities
# -----------------------------------------------------------------------------
def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def utc_now_iso() -> str:
    return utc_now().isoformat()


def _parse_iso(value: str | None) -> dt.datetime | None:
    if not value:
        return None
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed


def slugify(value: str) -> str:
    value = re.sub(r"[^a-z0-9]+", "_", value.lower()).strip("_")
    return value or "feed"


def clean_html(value: str) -> str:
    """Strip tags/entities and collapse whitespace without external packages."""
    value = re.sub(r"<script\b[^>]*>.*?</script>", " ", value or "", flags=re.I | re.S)
    value = re.sub(r"<style\b[^>]*>.*?</style>", " ", value, flags=re.I | re.S)
    value = re.sub(r"<[^>]+>", " ", value)
    value = (value.replace("&nbsp;", " ").replace("&amp;", "&")
                  .replace("&quot;", '"').replace("&#39;", "'")
                  .replace("&lt;", "<").replace("&gt;", ">"))
    return re.sub(r"\s+", " ", value).strip()


def normalize_url(url: str) -> str:
    """Canonical URL used for cross-run duplicate detection.

    Query strings and fragments are removed because publishers append
    tracking parameters (for example `?at_medium=RSS`) to the same story.
    """
    if not url:
        return ""
    try:
        parts = urllib.parse.urlsplit(url.strip())
    except ValueError:
        return url.strip().lower()
    host = parts.netloc.lower()
    if host.startswith("www."):
        host = host[4:]
    path = re.sub(r"/+", "/", parts.path).rstrip("/")
    return f"{host}{path}".lower()


def article_id_for(publication: str, url: str, title: str) -> str:
    seed = f"{publication}|{normalize_url(url) or title.strip().lower()}"
    return "RSS_" + hashlib.md5(seed.encode("utf-8")).hexdigest()[:10].upper()


def _safe_int(value) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


# -----------------------------------------------------------------------------
# RSS parsing and fetching
# -----------------------------------------------------------------------------
@dataclass
class FeedResult:
    publication: str
    category: str
    url: str
    status: str = "ok"                 # ok | error | rate_limited | malformed
    http_status: int | None = None
    fetched: int = 0
    articles: list[dict] = field(default_factory=list)
    malformed: int = 0
    attempts: int = 0
    error: str | None = None

    def as_dict(self) -> dict:
        return {
            "publication": self.publication,
            "category": self.category,
            "url": self.url,
            "status": self.status,
            "http_status": self.http_status,
            "fetched": self.fetched,
            "malformed": self.malformed,
            "attempts": self.attempts,
            "error": self.error,
        }


def parse_rss_items(xml_bytes: bytes, feed_info: dict,
                    collected_at: str) -> tuple[list[dict], int]:
    """Parse RSS XML into canonical live rows.

    Returns (articles, malformed_count). A record is malformed when it lacks a
    usable title, link, or enough words to be analysable. Malformed records are
    counted and skipped; they never abort the feed.
    """
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as exc:
        raise ValueError(f"invalid XML: {exc}") from exc

    articles: list[dict] = []
    malformed = 0
    collected_dt = _parse_iso(collected_at) or utc_now()

    for item in root.findall(".//item"):
        try:
            title = clean_html(item.findtext("title") or "")
            description = clean_html(item.findtext("description") or "")
            link = (item.findtext("link") or "").strip()
            raw_date = (item.findtext("pubDate") or "").strip()
            author = clean_html(
                item.findtext("author")
                or item.findtext("{http://purl.org/dc/elements/1.1/}creator")
                or "Staff Wire Correspondent"
            )

            if not title or not link:
                malformed += 1
                continue

            content = clean_html(f"{title}. {description}")
            words = content.split()
            if len(words) < MIN_WORDS:
                malformed += 1
                continue

            date_source = "rss_pubdate"
            published = None
            if raw_date:
                try:
                    published = email.utils.parsedate_to_datetime(raw_date)
                    if published.tzinfo is None:
                        published = published.replace(tzinfo=dt.timezone.utc)
                except (TypeError, ValueError, OverflowError):
                    published = None
            if published is None:
                published = collected_dt
                date_source = "collection_fallback"

            pub = feed_info["publication"]
            articles.append({
                "article_id": article_id_for(pub, link, title),
                "title": title,
                "author": author,
                "date": published.strftime("%Y-%m-%d"),
                "year": published.year,
                "month": published.month,
                "publication": pub,
                "category": feed_info["category"],
                "sub_topic": f"{feed_info['category']} Wire",
                "content": content,
                "word_count": len(words),
                "url": link,
                "collected_at": collected_at,
                "source_feed": feed_info["url"],
                "source_type": "rss",
                "date_source": date_source,
            })
        except Exception:
            # A single malformed item must never poison the rest of the feed.
            malformed += 1

    return articles, malformed


def fetch_feed(feed_info: dict, timeout: int = 10, retries: int = 3,
               backoff: float = 1.5, max_items: int | None = None) -> FeedResult:
    """Fetch one feed with bounded retries and explicit HTTP handling."""
    result = FeedResult(
        publication=feed_info["publication"],
        category=feed_info["category"],
        url=feed_info["url"],
    )
    request = urllib.request.Request(feed_info["url"], headers={"User-Agent": USER_AGENT})
    last_error: str | None = None

    for attempt in range(1, retries + 1):
        result.attempts = attempt
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                result.http_status = getattr(response, "status", 200)
                xml_bytes = response.read()
            articles, malformed = parse_rss_items(
                xml_bytes, feed_info, utc_now_iso()
            )
            if max_items is not None:
                articles = articles[:max_items]
            result.articles = articles
            result.fetched = len(articles) + malformed
            result.malformed = malformed
            result.status = "ok"
            return result
        except urllib.error.HTTPError as exc:
            result.http_status = exc.code
            last_error = f"HTTP {exc.code}: {exc.reason}"
            if exc.code == 429:
                result.status = "rate_limited"
            if exc.code not in RETRYABLE_HTTP or attempt == retries:
                break
            time.sleep(backoff ** attempt)
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            last_error = f"network error: {exc}"
            if attempt == retries:
                break
            time.sleep(backoff ** attempt)
        except ValueError as exc:
            # Well-formed HTTP but malformed XML: do not retry pointlessly.
            last_error = str(exc)
            result.status = "malformed"
            break

    result.status = result.status if result.status != "ok" else "error"
    result.error = last_error
    return result


# -----------------------------------------------------------------------------
# Persistent storage
# -----------------------------------------------------------------------------
def _read_csv_rows(csv_path: Path) -> tuple[list[dict], list[str]]:
    if not csv_path.exists() or csv_path.stat().st_size == 0:
        return [], list(LIVE_COLUMNS)
    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        rows = list(reader)
        fieldnames = list(reader.fieldnames or [])
    return rows, fieldnames


def migrate_live_csv(csv_path: Path, provenance_path: Path) -> list[dict]:
    """Add metadata columns to a legacy live CSV exactly once.

    Every existing row is preserved; only missing metadata is filled from the
    provenance acquisition timestamp (or the article date as a last resort).
    """
    rows, fieldnames = _read_csv_rows(csv_path)
    if not rows or all(column in fieldnames for column in LIVE_COLUMNS):
        return rows

    fallback = None
    if provenance_path.exists():
        try:
            fallback = json.loads(provenance_path.read_text(encoding="utf-8")).get(
                "acquisition_timestamp")
        except (json.JSONDecodeError, OSError):
            fallback = None
    fallback_dt = _parse_iso(fallback)

    migrated = []
    for row in rows:
        row = dict(row)
        if not row.get("collected_at"):
            stamp = fallback_dt
            if stamp is None:
                try:
                    stamp = dt.datetime.strptime(row.get("date", ""), "%Y-%m-%d").replace(
                        tzinfo=dt.timezone.utc)
                except ValueError:
                    stamp = utc_now()
            row["collected_at"] = stamp.isoformat()
        row.setdefault("source_feed", "legacy_live_rss")
        row["source_type"] = row.get("source_type") or "rss"
        row["date_source"] = row.get("date_source") or "rss_pubdate"
        migrated.append(row)

    _write_csv(csv_path, migrated)
    return migrated


def _write_csv(csv_path: Path, rows: list[dict]) -> None:
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = csv_path.with_suffix(csv_path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=LIVE_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({column: row.get(column, "") for column in LIVE_COLUMNS})
    os.replace(tmp, csv_path)


def append_new_articles(csv_path: Path, provenance_path: Path,
                        articles: list[dict]) -> int:
    """Append only unseen articles; returns the number appended."""
    existing, _ = _read_csv_rows(csv_path)
    if existing and not all(column in existing[0] for column in LIVE_COLUMNS):
        migrate_live_csv(csv_path, provenance_path)
        existing, _ = _read_csv_rows(csv_path)

    seen_ids = {row.get("article_id") for row in existing}
    seen_urls = {normalize_url(row.get("url", "")) for row in existing if row.get("url")}
    added = 0
    for article in articles:
        url_key = normalize_url(article.get("url", ""))
        if article["article_id"] in seen_ids or (url_key and url_key in seen_urls):
            continue
        existing.append(article)
        seen_ids.add(article["article_id"])
        if url_key:
            seen_urls.add(url_key)
        added += 1

    if added:
        _write_csv(csv_path, existing)
    return added


def emit_stream_files(articles: list[dict], stream_dir: Path, run_id: str) -> list[str]:
    """Atomically write compact JSONL files for the Spark file source."""
    if not articles:
        return []
    stream_dir.mkdir(parents=True, exist_ok=True)
    grouped: dict[tuple[str, str], list[dict]] = {}
    for article in articles:
        grouped.setdefault((slugify(article["publication"]), slugify(article["category"])), []).append(article)

    written = []
    for (publication, category), rows in grouped.items():
        filename = f"{publication}_{category}_{run_id}.jsonl"
        final_path = stream_dir / filename
        tmp_path = stream_dir / (filename + ".tmp")
        with tmp_path.open("w", encoding="utf-8") as handle:
            for row in rows:
                handle.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
        os.replace(tmp_path, final_path)
        written.append(str(final_path))
    return written


def load_stream_ids(stream_dir: Path) -> set[str]:
    """Ids already present in the Spark drop directory (restart safety)."""
    ids: set[str] = set()
    if not stream_dir.exists():
        return ids
    for path in stream_dir.glob("*.jsonl"):
        try:
            with path.open("r", encoding="utf-8") as handle:
                for line in handle:
                    line = line.strip()
                    if line:
                        try:
                            ids.add(json.loads(line).get("article_id", ""))
                        except json.JSONDecodeError:
                            continue
        except OSError:
            continue
    return {value for value in ids if value}


def update_provenance(provenance_path: Path, csv_path: Path, status: dict,
                      run_record: dict) -> dict:
    """Recompute cumulative provenance from the CSV, preserving prior history."""
    rows, _ = _read_csv_rows(csv_path)
    existing = {}
    if provenance_path.exists():
        try:
            existing = json.loads(provenance_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            existing = {}

    publishers: dict[str, int] = {}
    categories: dict[str, int] = {}
    dates: list[str] = []
    word_counts: list[int] = []
    for row in rows:
        publishers[row.get("publication", "Unknown")] = publishers.get(row.get("publication", "Unknown"), 0) + 1
        categories[row.get("category", "Unknown")] = categories.get(row.get("category", "Unknown"), 0) + 1
        if row.get("date"):
            dates.append(row["date"])
        word_counts.append(_safe_int(row.get("word_count")))

    runs = list(existing.get("collection_runs", []))
    runs.append(run_record)
    runs = runs[-30:]

    provenance = {
        "dataset_name": "Live International Multi-Publisher RSS Wire Feed",
        "schema_version": "3.0",
        "acquisition_timestamp": existing.get(
            "acquisition_timestamp", run_record.get("finished_at")),
        "first_acquisition_timestamp": existing.get(
            "first_acquisition_timestamp",
            existing.get("acquisition_timestamp", run_record.get("started_at"))),
        "last_successful_collection": status.get("last_successful_collection"),
        "last_run": run_record,
        "total_records": len(rows),
        "publishers_represented": dict(sorted(publishers.items(), key=lambda item: -item[1])),
        "categories_represented": dict(sorted(categories.items(), key=lambda item: -item[1])),
        "date_derived": False,
        "date_type": "Genuine RFC-822 timestamps from live web syndication endpoints",
        "date_range": [min(dates), max(dates)] if dates else [],
        "mean_word_count": round(sum(word_counts) / len(word_counts), 2) if word_counts else 0.0,
        "source_type": "rss",
        "feed_endpoints": [feed["url"] for feed in RSS_FEEDS],
        "collection_runs": runs,
    }
    provenance_path.parent.mkdir(parents=True, exist_ok=True)
    provenance_path.write_text(json.dumps(provenance, indent=2, ensure_ascii=False) + "\n",
                               encoding="utf-8")
    return provenance


def write_status(status_path: Path, status: dict) -> None:
    status_path.parent.mkdir(parents=True, exist_ok=True)
    status_path.write_text(json.dumps(status, indent=2, ensure_ascii=False) + "\n",
                           encoding="utf-8")


# -----------------------------------------------------------------------------
# Collection orchestration
# -----------------------------------------------------------------------------
def collect(feeds: list[dict], csv_path: Path, provenance_path: Path,
            status_path: Path, stream_dir: Path, *, timeout: int = 10,
            retries: int = 3, backoff: float = 1.5, delay: float = 0.5,
            max_items: int | None = None, emit: bool = True,
            dry_run: bool = False) -> dict:
    """Run one collection pass and return the status payload."""
    run_id = utc_now().strftime("%Y%m%dT%H%M%SZ")
    started = utc_now()
    status: dict = {
        "run_id": run_id,
        "started_at": started.isoformat(),
        "finished_at": None,
        "duration_seconds": None,
        "mode": "dry-run" if dry_run else "append",
        "feeds": [],
        "totals": {"fetched": 0, "new": 0, "duplicates": 0,
                   "malformed": 0, "errors": 0},
        "last_successful_collection": None,
        "output_csv": str(csv_path),
        "stream_dir": str(stream_dir),
    }

    if not dry_run:
        migrate_live_csv(csv_path, provenance_path)
    existing_rows, _ = _read_csv_rows(csv_path)
    existing_ids = {row.get("article_id") for row in existing_rows}
    existing_urls = {normalize_url(row.get("url", "")) for row in existing_rows if row.get("url")}
    stream_ids = load_stream_ids(stream_dir) if emit else set()

    successful_feeds = 0
    for feed in feeds:
        result = fetch_feed(feed, timeout=timeout, retries=retries,
                            backoff=backoff, max_items=max_items)
        accepted: list[dict] = []
        duplicates = 0
        for article in result.articles:
            url_key = normalize_url(article["url"])
            if (article["article_id"] in existing_ids or article["article_id"] in stream_ids
                    or (url_key and url_key in existing_urls)):
                duplicates += 1
                continue
            accepted.append(article)
            existing_ids.add(article["article_id"])
            if url_key:
                existing_urls.add(url_key)

        feed_status = result.as_dict()
        feed_status["accepted"] = len(accepted)
        feed_status["duplicates"] = duplicates
        status["feeds"].append(feed_status)
        status["totals"]["fetched"] += result.fetched
        status["totals"]["malformed"] += result.malformed
        status["totals"]["duplicates"] += duplicates
        if result.status == "ok":
            successful_feeds += 1
        else:
            status["totals"]["errors"] += 1

        if accepted and not dry_run:
            if emit:
                emit_stream_files(accepted, stream_dir, run_id)
            added = append_new_articles(csv_path, provenance_path, accepted)
            status["totals"]["new"] += added
            if added != len(accepted):
                # A race or a legacy URL form was caught by the CSV writer.
                status["totals"]["duplicates"] += len(accepted) - added
        elif accepted and dry_run:
            status["totals"]["new"] += len(accepted)

        if delay and feed is not feeds[-1]:
            time.sleep(delay)

    finished = utc_now()
    status["finished_at"] = finished.isoformat()
    status["duration_seconds"] = round((finished - started).total_seconds(), 3)
    if successful_feeds:
        status["last_successful_collection"] = finished.isoformat()
    elif status_path.exists():
        try:
            previous = json.loads(status_path.read_text(encoding="utf-8"))
            status["last_successful_collection"] = previous.get("last_successful_collection")
        except (json.JSONDecodeError, OSError):
            pass

    if not dry_run:
        run_record = {
            "run_id": run_id,
            "started_at": status["started_at"],
            "finished_at": status["finished_at"],
            "duration_seconds": status["duration_seconds"],
            "new_records": status["totals"]["new"],
            "duplicates": status["totals"]["duplicates"],
            "malformed": status["totals"]["malformed"],
            "errors": status["totals"]["errors"],
            "feeds_ok": successful_feeds,
            "feeds_total": len(feeds),
        }
        update_provenance(provenance_path, csv_path, status, run_record)
        write_status(status_path, status)
    return status


def print_status(status_path: Path) -> int:
    if not status_path.exists():
        print(f"[!] No collection status at {status_path}")
        return 1
    payload = json.loads(status_path.read_text(encoding="utf-8"))
    print(json.dumps(payload, indent=2, ensure_ascii=False))
    return 0


def _select_feeds(selector: str) -> list[dict]:
    if not selector or selector.lower() == "all":
        return RSS_FEEDS
    wanted = {part.strip().lower() for part in selector.split(",") if part.strip()}
    selected = [feed for feed in RSS_FEEDS if feed["slug"] in wanted]
    if not selected:
        raise SystemExit(f"No feeds matched --feeds {selector!r}; "
                         f"available: {sorted({f['slug'] for f in RSS_FEEDS})}")
    return selected


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Append-only live RSS news collector.")
    parser.add_argument("--csv", default=DEFAULT_CSV)
    parser.add_argument("--provenance", default=DEFAULT_PROVENANCE)
    parser.add_argument("--status", default=DEFAULT_STATUS)
    parser.add_argument("--stream-dir", default=DEFAULT_STREAM_DIR)
    parser.add_argument("--feeds", default="all",
                        help="Comma-separated publisher slugs: bbc,nyt,npr (default: all)")
    parser.add_argument("--timeout", type=int, default=10)
    parser.add_argument("--retries", type=int, default=3)
    parser.add_argument("--backoff", type=float, default=1.5)
    parser.add_argument("--delay", type=float, default=0.5)
    parser.add_argument("--max-per-feed", type=int, default=None)
    parser.add_argument("--no-emit", action="store_true",
                        help="Do not write Spark JSONL files")
    parser.add_argument("--dry-run", action="store_true",
                        help="Fetch and report without modifying any file")
    parser.add_argument("--status-only", action="store_true",
                        help="Print the last collection status and exit")
    args = parser.parse_args(argv)

    if args.status_only:
        return print_status(Path(args.status))

    print("=" * 80)
    print("  LIVE MULTI-PUBLISHER RSS INGESTION ENGINE (APPEND-ONLY)")
    print("  Genuine BBC / NYT / NPR feeds · provenance · dedup · Spark hand-off")
    print("=" * 80)

    feeds = _select_feeds(args.feeds)
    status = collect(
        feeds,
        Path(args.csv), Path(args.provenance), Path(args.status), Path(args.stream_dir),
        timeout=args.timeout, retries=args.retries, backoff=args.backoff,
        delay=args.delay, max_items=args.max_per_feed,
        emit=not args.no_emit, dry_run=args.dry_run,
    )

    for feed in status["feeds"]:
        state = feed["status"].upper()
        print(f"[{state:12s}] {feed['publication']:<20} {feed['category']:<12} "
              f"fetched={feed['fetched']:>3} new={feed['accepted']:>3} "
              f"dup={feed['duplicates']:>3} bad={feed['malformed']:>2}")
        if feed.get("error"):
            print(f"               -> {feed['error']}")

    totals = status["totals"]
    print("-" * 80)
    print(f"Fetched {totals['fetched']} items · new {totals['new']} · "
          f"duplicates {totals['duplicates']} · malformed {totals['malformed']} · "
          f"feed errors {totals['errors']}")
    print(f"CSV:    {status['output_csv']}")
    print(f"Stream: {status['stream_dir']}")
    if status.get("last_successful_collection"):
        print(f"Last successful collection: {status['last_successful_collection']}")

    if status["totals"]["errors"] == len(status["feeds"]):
        print("[!] Every feed failed; committed data was left unchanged.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
