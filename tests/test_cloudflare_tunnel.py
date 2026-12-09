"""
Unit Tests: Cloudflare Tunnel Public HTTPS Launcher
====================================================
Component: Sharing & Deployment Helper (`scripts/start_cloudflare_tunnel.py`)
Author: Mazen Salem (QA, Benchmarking & Presentation Lead)
"""

import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from scripts.start_cloudflare_tunnel import (
    DEFAULT_PORT,
    TRYCLOUDFLARE_RE,
    build_streamlit_command,
    build_tunnel_command,
    find_cloudflared,
    redact_command,
)


class TestCloudflareTunnelHelpers(unittest.TestCase):
    """Validate command construction, redaction, binary lookup, and port safety."""

    def test_quick_tunnel_command_targets_loopback(self):
        cmd = build_tunnel_command("cloudflared", port=8501)
        self.assertEqual(
            cmd,
            ["cloudflared", "tunnel", "--no-autoupdate", "--url", "http://127.0.0.1:8501"],
        )

    def test_token_tunnel_command_and_redaction(self):
        cmd = build_tunnel_command("cloudflared", port=DEFAULT_PORT, tunnel_token="secret-tok-123")
        self.assertEqual(
            cmd,
            ["cloudflared", "tunnel", "--no-autoupdate", "run", "--token", "secret-tok-123"],
        )
        redacted = redact_command(cmd)
        self.assertNotIn("secret-tok-123", " ".join(redacted))
        self.assertIn("<REDACTED_TOKEN>", redacted)

    def test_streamlit_command_binds_loopback_headless(self):
        cmd = build_streamlit_command(port=8510)
        joined = " ".join(cmd)
        self.assertIn("--server.address 127.0.0.1", joined)
        self.assertIn("--server.port 8510", joined)
        self.assertIn("--server.headless true", joined)
        self.assertTrue(cmd[4].endswith(os.path.join("src", "dashboard.py")))

    def test_invalid_port_is_rejected(self):
        with self.assertRaises(ValueError):
            build_streamlit_command(port=0)
        with self.assertRaises(ValueError):
            build_tunnel_command("cloudflared", port=70000)

    def test_missing_explicit_binary_returns_none(self):
        self.assertIsNone(find_cloudflared(os.path.join(ROOT, "does_not_exist_cloudflared.exe")))

    def test_trycloudflare_url_regex_extracts_https_url(self):
        sample = "2026-12-09 INF |  https://amber-delta-stream.trycloudflare.com  |"
        match = TRYCLOUDFLARE_RE.search(sample)
        self.assertIsNotNone(match)
        self.assertEqual(match.group(0), "https://amber-delta-stream.trycloudflare.com")


if __name__ == "__main__":
    unittest.main(verbosity=2)
