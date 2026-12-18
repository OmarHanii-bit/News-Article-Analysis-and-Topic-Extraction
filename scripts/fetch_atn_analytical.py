"""Provision the git-ignored All the News 2.1 analytical Parquet layer.

The measured ATN analytical files (~53 MB) are intentionally excluded from Git
so the repository stays compact. They are published as a pinned GitHub Release
asset, and this script downloads that archive, verifies its SHA-256 and every
member digest, then materialises the files under ``data/analytical/``.

Existing files with matching digests are reused without downloading. Files
with a different digest are never overwritten unless ``--force`` is passed, so
locally regenerated measurements are preserved.

Usage:
    python scripts/fetch_atn_analytical.py
    python scripts/fetch_atn_analytical.py --force
"""

from __future__ import annotations

import argparse
import hashlib
import os
import shutil
import sys
import tempfile
import urllib.request
import zipfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

ARCHIVE_URL = (
    "https://github.com/OmarHanii-bit/News-Article-Analysis-and-Topic-Extraction/"
    "releases/download/atn-analytical-v1/atn_analytical_parquet_v1.zip"
)
ARCHIVE_SHA256 = "fa887a309379faef318ff54143b092aec4fc2c581cc1406cbafa388d2edf5d64"
ARCHIVE_BYTES = 53_323_752

# archive member -> (destination relative to project root, expected SHA-256)
FILES = {
    "data/analytical/atn_sample.parquet": (
        "data/analytical/atn_sample.parquet",
        "c3c168326ed271b41e01b830fede94ccce877acd03c305bcd1c9d23d438d6488",
    ),
    "data/analytical/atn_sentiment.parquet": (
        "data/analytical/atn_sentiment.parquet",
        "52089d9736015ed8b6dca7f1f2aaaf6706bdad33b7e2a6ea59f47a3bd2ad68ac",
    ),
    "data/analytical/atn_topics.parquet": (
        "data/analytical/atn_topics.parquet",
        "a5b49b5ae30f6fd63a1933129b4ccd873eca661b85722691fc3a99485f074ed3",
    ),
    "data/analytical/atn_section_predictions.parquet": (
        "data/analytical/atn_section_predictions.parquet",
        "9f681f31b1da3239ccbc65639df78584751b2e1e4b90532cd3afa2a9c8661afe",
    ),
    "data/analytical/atn_section_model/model.joblib": (
        "data/analytical/atn_section_model/model.joblib",
        "f07d1222b7fe5daaadf9a4a1305f246569e8bcc7b13eddf1f78011d8ecc8c3e4",
    ),
    "data/analytical/atn_section_model/vectorizer.joblib": (
        "data/analytical/atn_section_model/vectorizer.joblib",
        "4b3ed70d7c856dc020493437fa0235ff69409e855ee30ec56a19de75128fa452",
    ),
}


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def status() -> tuple[list[str], list[str]]:
    """Return (verified_present, mismatched_or_missing) destination paths."""
    present: list[str] = []
    problems: list[str] = []
    for _, (relative, expected) in FILES.items():
        target = PROJECT_ROOT / relative
        if target.exists() and sha256_file(target) == expected:
            present.append(relative)
        else:
            state = "different digest" if target.exists() else "missing"
            problems.append(f"{relative} ({state})")
    return present, problems


def download(url: str, destination: Path) -> None:
    request = urllib.request.Request(url, headers={"User-Agent": "atn-fetch/1.0"})
    with urllib.request.urlopen(request, timeout=180) as response, destination.open("wb") as handle:
        shutil.copyfileobj(response, handle, length=1024 * 1024)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--force", action="store_true",
                        help="replace existing files whose digest differs from the pinned asset")
    args = parser.parse_args(argv)

    present, problems = status()
    if not problems:
        print(f"[OK] All {len(present)} ATN analytical files already present with pinned SHA-256 digests.")
        return 0

    if present and not args.force:
        print(f"[OK] {len(present)} ATN analytical files already verified; provisioning missing/mismatched:")
        for item in problems:
            print(f"     - {item}")

    # Never clobber a locally regenerated file unless the operator asked for it.
    problem_paths = {item.split(" (")[0] for item in problems}
    mismatched = [
        relative
        for _, (relative, _expected) in FILES.items()
        if relative in problem_paths and (PROJECT_ROOT / relative).exists()
    ]
    if mismatched and not args.force:
        print(
            "[ERROR] Existing ATN analytical file(s) differ from the pinned asset: "
            + ", ".join(mismatched)
            + ". Re-run with --force to replace them (raw data is never touched).",
            file=sys.stderr,
        )
        return 1

    print(f"[*] Downloading pinned ATN analytical archive ({ARCHIVE_BYTES / 1024 / 1024:.1f} MB)...")
    with tempfile.TemporaryDirectory(prefix="atn-analytical-") as tmp:
        archive_path = Path(tmp) / "atn_analytical_parquet_v1.zip"
        try:
            download(ARCHIVE_URL, archive_path)
        except Exception as exc:  # network/HTTP failure
            print(f"[ERROR] Download failed: {exc}", file=sys.stderr)
            return 1
        if archive_path.stat().st_size != ARCHIVE_BYTES:
            print(
                f"[ERROR] Archive size {archive_path.stat().st_size} != expected {ARCHIVE_BYTES}.",
                file=sys.stderr,
            )
            return 1
        digest = sha256_file(archive_path)
        if digest != ARCHIVE_SHA256:
            print(f"[ERROR] Archive SHA-256 mismatch: {digest} != {ARCHIVE_SHA256}.", file=sys.stderr)
            return 1

        with zipfile.ZipFile(archive_path) as archive:
            names = set(archive.namelist())
            if names != set(FILES):
                print(
                    f"[ERROR] Unexpected archive members: {sorted(names ^ set(FILES))}.",
                    file=sys.stderr,
                )
                return 1
            bad_member = archive.testzip()
            if bad_member is not None:
                print(f"[ERROR] Corrupt archive member: {bad_member}.", file=sys.stderr)
                return 1
            for member, (relative, expected) in FILES.items():
                target = PROJECT_ROOT / relative
                if target.exists() and sha256_file(target) == expected:
                    continue
                target.parent.mkdir(parents=True, exist_ok=True)
                staged = target.with_name(target.name + ".download")
                try:
                    with archive.open(member) as source, staged.open("wb") as sink:
                        shutil.copyfileobj(source, sink, length=1024 * 1024)
                    actual = sha256_file(staged)
                    if actual != expected:
                        print(
                            f"[ERROR] {relative}: extracted SHA-256 {actual} != {expected}.",
                            file=sys.stderr,
                        )
                        return 1
                    os.replace(staged, target)
                finally:
                    if staged.exists():
                        staged.unlink()
                print(f"    [+] {relative} ({target.stat().st_size:,} bytes, SHA-256 verified)")

    _present, remaining = status()
    if remaining:
        print(f"[ERROR] Provisioning incomplete: {remaining}", file=sys.stderr)
        return 1
    print(f"[OK] Provisioned {len(FILES)} ATN analytical files with verified SHA-256 digests.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
