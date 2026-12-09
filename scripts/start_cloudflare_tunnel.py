"""
Public HTTPS Sharing via Cloudflare Tunnel (cloudflared)
========================================================
Project: News Article Analysis and Topic Extraction (Big Data Architecture)
Owner: Mazen Salem (QA, Benchmarking & Presentation Lead) & Omar Hani (Lead)

Exposes the local Streamlit Intelligence Command Center (src/dashboard.py) over a
public, TLS-encrypted `https://*.trycloudflare.com` URL (or a named Zero Trust
tunnel when CLOUDFLARE_TUNNEL_TOKEN is configured), without opening firewall
ports or exposing raw HTTP on 0.0.0.0.

Usage
-----
    python scripts/start_cloudflare_tunnel.py --check          # Verify cloudflared + Streamlit setup
    python scripts/start_cloudflare_tunnel.py                  # Launch Streamlit + Quick HTTPS Tunnel
    python scripts/start_cloudflare_tunnel.py --tunnel-only    # Attach tunnel to running :8501 app
    python scripts/start_cloudflare_tunnel.py --port 8501 --token-env CLOUDFLARE_TUNNEL_TOKEN
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_PORT = 8501
TRYCLOUDFLARE_RE = re.compile(r"https://[a-z0-9-]+\.trycloudflare\.com", re.IGNORECASE)

WINDOWS_CANDIDATES = (
    Path(r"C:\Program Files (x86)\cloudflared\cloudflared.exe"),
    Path(r"C:\Program Files\cloudflared\cloudflared.exe"),
)


def find_cloudflared(explicit_path: str | None = None) -> str | None:
    """Locate the cloudflared executable from explicit path, PATH, or default install dirs."""
    if explicit_path:
        candidate = Path(explicit_path)
        return str(candidate) if candidate.is_file() else None

    discovered = shutil.which("cloudflared")
    if discovered:
        return discovered

    for candidate in WINDOWS_CANDIDATES:
        if candidate.is_file():
            return str(candidate)
    return None


def build_streamlit_command(port: int = DEFAULT_PORT) -> list[str]:
    """Build a loopback-bound headless Streamlit command for secure tunneling."""
    if port <= 0 or port > 65535:
        raise ValueError(f"Port must be between 1 and 65535, got {port}.")
    return [
        sys.executable,
        "-m",
        "streamlit",
        "run",
        str(PROJECT_ROOT / "src" / "dashboard.py"),
        "--server.port",
        str(port),
        "--server.address",
        "127.0.0.1",
        "--server.headless",
        "true",
    ]


def build_tunnel_command(
    binary_path: str,
    port: int = DEFAULT_PORT,
    tunnel_token: str | None = None,
) -> list[str]:
    """Build either a Quick TryCloudflare HTTPS command or a named token tunnel command."""
    if not binary_path:
        raise ValueError("cloudflared binary path must not be empty.")
    if port <= 0 or port > 65535:
        raise ValueError(f"Port must be between 1 and 65535, got {port}.")
    if tunnel_token and tunnel_token.strip():
        return [binary_path, "tunnel", "--no-autoupdate", "run", "--token", tunnel_token.strip()]
    return [binary_path, "tunnel", "--no-autoupdate", "--url", f"http://127.0.0.1:{port}"]


def redact_command(cmd: list[str]) -> list[str]:
    """Redact sensitive tunnel tokens before printing commands to terminal logs."""
    redacted: list[str] = []
    mask_next = False
    for part in cmd:
        if mask_next:
            redacted.append("<REDACTED_TOKEN>")
            mask_next = False
        else:
            redacted.append(part)
            if part == "--token":
                mask_next = True
    return redacted


def wait_for_health(port: int, timeout_seconds: float = 30.0) -> bool:
    """Poll Streamlit's local health endpoint until it responds HTTP 200 or times out."""
    deadline = time.monotonic() + timeout_seconds
    url = f"http://127.0.0.1:{port}/_stcore/health"
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2.0) as resp:
                if resp.status == 200:
                    return True
        except (urllib.error.URLError, TimeoutError, OSError):
            time.sleep(0.5)
    return False


def run_check(binary_path: str | None, port: int) -> int:
    """Validate dashboard entrypoint and cloudflared binary availability without starting processes."""
    dashboard_path = PROJECT_ROOT / "src" / "dashboard.py"
    print("=" * 72)
    print("  CLOUDFLARE TUNNEL PREFLIGHT CHECK")
    print("=" * 72)
    print(f"  Project root  : {PROJECT_ROOT}")
    print(f"  Dashboard app : {'OK' if dashboard_path.is_file() else 'MISSING'} ({dashboard_path})")
    if not binary_path:
        print("  cloudflared   : NOT FOUND (install from https://developers.cloudflare.com/cloudflare-one/connections/connect-networks/downloads/)")
        return 1

    version = subprocess.run([binary_path, "--version"], capture_output=True, text=True, check=False)
    ver_line = (version.stdout or version.stderr).strip().splitlines()[0] if (version.stdout or version.stderr) else "unknown"
    print(f"  cloudflared   : OK ({binary_path} -> {ver_line})")
    print(f"  Local target  : http://127.0.0.1:{port}")
    print(f"  Quick command : {' '.join(build_tunnel_command(binary_path, port=port))}")
    return 0 if dashboard_path.is_file() else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Expose Streamlit dashboard via Cloudflare Tunnel HTTPS.")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Local Streamlit port (default: 8501).")
    parser.add_argument("--cloudflared", default=None, help="Explicit path to cloudflared executable.")
    parser.add_argument("--tunnel-only", action="store_true", help="Attach cloudflared to an already running local Streamlit server.")
    parser.add_argument("--token-env", default="CLOUDFLARE_TUNNEL_TOKEN", help="Env var holding named Cloudflare Tunnel token (optional).")
    parser.add_argument("--check", action="store_true", help="Validate setup and print command without launching servers.")
    args = parser.parse_args(argv)

    binary = find_cloudflared(args.cloudflared)
    if args.check:
        return run_check(binary, args.port)
    if not binary:
        print("[!] cloudflared binary not found. Install cloudflared or pass --cloudflared <path>.")
        return 1

    token = os.environ.get(args.token_env)
    tunnel_cmd = build_tunnel_command(binary, port=args.port, tunnel_token=token)
    st_proc: subprocess.Popen | None = None
    cf_proc: subprocess.Popen | None = None
    try:
        if not args.tunnel_only:
            st_cmd = build_streamlit_command(port=args.port)
            print(f"[*] Starting loopback Streamlit server on 127.0.0.1:{args.port}...")
            st_proc = subprocess.Popen(st_cmd, cwd=PROJECT_ROOT)
            if not wait_for_health(args.port, timeout_seconds=40.0):
                print(f"[!] Streamlit did not become healthy on port {args.port} within 40s.")
                return 1
            print(f"[+] Streamlit healthy at http://127.0.0.1:{args.port}")

        print("[*] Launching Cloudflare Tunnel:", " ".join(redact_command(tunnel_cmd)))
        cf_proc = subprocess.Popen(
            tunnel_cmd,
            cwd=PROJECT_ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        announced = False
        assert cf_proc.stdout is not None
        for line in cf_proc.stdout:
            sys.stdout.write(line)
            match = TRYCLOUDFLARE_RE.search(line)
            if match and not announced:
                announced = True
                print("\n" + "=" * 72)
                print(f"  PUBLIC HTTPS URL LIVE: {match.group(0)}")
                print("  Press Ctrl+C to shut down both Cloudflare Tunnel and Streamlit.")
                print("=" * 72 + "\n", flush=True)
        return cf_proc.wait()
    except KeyboardInterrupt:
        print("\n[*] Stopping Cloudflare Tunnel and Streamlit...")
        return 0
    finally:
        for proc in (cf_proc, st_proc):
            if proc is not None and proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()


if __name__ == "__main__":
    raise SystemExit(main())
