"""Build the portable submission ZIP.

Includes every graded deliverable, artifact and light evidence file, while
excluding the 5.30 GB raw All the News mirror and the heavy regenerable
interim/processed layers. The raw mirror stays reproducible from Hugging Face
and its SHA-256 digests are committed in
``data/evidence/atn_integration_manifest.json``.

Usage
-----
    python scripts/build_submission_zip.py
    python scripts/build_submission_zip.py --output submission/custom.zip
"""

from __future__ import annotations

import argparse
import zipfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUTPUT = PROJECT_ROOT / "submission" / "News_Article_Analysis_Submission.zip"

# Directories that are never shipped.
EXCLUDED_DIRS = {
    ".git",
    ".github/ISSUE_TEMPLATE",  # none today, kept for safety
    ".ipynb_checkpoints",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    ".venv",
    "__pycache__",
    "node_modules",
    "submission",
    "venv",
    # Heavy or regenerable data layers.
    "data/raw",
    "data/interim",
    "data/processed",
}

EXCLUDED_SUFFIXES = {".pyc", ".pyo", ".log", ".tmp"}

EXCLUDED_NAMES = {
    ".DS_Store",
    "Thumbs.db",
    "News_Article_Analysis_Presentation_Updated.pptx",
}

# Files that must be present for a valid submission.
REQUIRED_MEMBERS = [
    "README.md",
    "PROJECT_REPORT.md",
    "PROJECT_REPORT.docx",
    "SUBMISSION_MANIFEST.md",
    "EXECUTION_GUIDE.md",
    "TEAM_ROLES.md",
    "CHANGELOG.md",
    "run_all.py",
    "scripts/fetch_atn_analytical.py",
    "notebooks/News_Article_Analysis_Pipeline.ipynb",
    "presentation/News_Article_Analysis_Presentation.pptx",
    "dashboard/command_center.html",
    "src/dashboard.py",
    "src/atn_integration.py",
    "src/atn_analytics.py",
    "src/atn_intelligence.py",
    "data/evidence/atn_integration_manifest.json",
    "data/evidence/atn_model_evidence.json",
    "data/analytical/atn_intelligence.json",
    "data/analytical/atn_sample_manifest.json",
    "docs/COMPONENT_CHANGE_REGISTER.md",
    "docs/SUBMISSION_CHECKLIST.md",
    ".github/workflows/pages.yml",
]


def _is_excluded(relative: Path) -> bool:
    posix = relative.as_posix()
    for directory in EXCLUDED_DIRS:
        if posix == directory or posix.startswith(directory + "/"):
            return True
    if relative.name in EXCLUDED_NAMES:
        return True
    if relative.suffix.lower() in EXCLUDED_SUFFIXES:
        return True
    return False


def collect_files() -> list[Path]:
    files: list[Path] = []
    for path in PROJECT_ROOT.rglob("*"):
        if not path.is_file():
            continue
        relative = path.relative_to(PROJECT_ROOT)
        if _is_excluded(relative):
            continue
        files.append(relative)
    files.sort(key=lambda item: item.as_posix())
    return files


def build(output: Path) -> int:
    files = collect_files()
    missing = [member for member in REQUIRED_MEMBERS if member not in {f.as_posix() for f in files}]
    if missing:
        print("[!] Missing required submission members:")
        for member in missing:
            print(f"    - {member}")
        return 1

    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists():
        output.unlink()

    manifest_lines = [
        "News Article Analysis & Topic Extraction — Submission ZIP Manifest",
        "=" * 72,
        f"Project data (all layers): 5,727,466,893 bytes (5.73 GB)",
        "Included in this ZIP: source, docs, dashboards, notebook, deck, report,",
        "analytical/evidence artifacts and light baseline data.",
        "Excluded: data/raw (5.30 GB), data/interim (181 MB), data/processed (164 MB).",
        "Raw All the News 2.1 is re-acquirable from Hugging Face; SHA-256 digests",
        "are in data/evidence/atn_integration_manifest.json.",
        "",
        f"{'bytes':>12}  file",
        "-" * 72,
    ]

    total_bytes = 0
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
        for relative in files:
            source = PROJECT_ROOT / relative
            size = source.stat().st_size
            total_bytes += size
            manifest_lines.append(f"{size:>12,}  {relative.as_posix()}")
            archive.write(source, arcname=relative.as_posix())
        manifest_lines.extend(["", f"TOTAL: {total_bytes:,} bytes across {len(files)} files"])
        archive.writestr("SUBMISSION_ZIP_MANIFEST.txt", "\n".join(manifest_lines) + "\n")

    archive_bytes = output.stat().st_size
    print(f"[+] Submission ZIP created: {output}")
    print(f"    files: {len(files)}")
    print(f"    uncompressed: {total_bytes:,} bytes ({total_bytes / 1024**2:.1f} MiB)")
    print(f"    archive: {archive_bytes:,} bytes ({archive_bytes / 1024**2:.1f} MiB)")
    print(f"    compression: {(1 - archive_bytes / total_bytes) * 100:.1f}%")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Build the portable submission ZIP.")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    output = args.output if args.output.is_absolute() else PROJECT_ROOT / args.output
    return build(output)


if __name__ == "__main__":
    raise SystemExit(main())
