"""
Verification Tests: Cross-Platform & Mobile Portability
=======================================================
Component: Windows / macOS / Linux execution and iOS / Android dashboard use.

These are static contract tests: they prove the codebase does not depend on a
Windows-only shell, that Spark's native shim is gated to Windows, and that both
the Streamlit workspace and the offline dashboards keep a responsive viewport
and phone breakpoints.
"""

import os
import re
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


def _read(relative):
    with open(os.path.join(ROOT, relative), "r", encoding="utf-8") as handle:
        return handle.read()


class TestCrossPlatformExecution(unittest.TestCase):
    """The pipeline must run from any OS shell without Windows-only calls."""

    def test_no_windows_only_shell_or_drive_paths(self):
        offenders = []
        drive_path = re.compile(r"['\"][A-Za-z]:\\\\")
        for folder in ("src", "tests"):
            for name in os.listdir(os.path.join(ROOT, folder)):
                if not name.endswith(".py") or name == "test_portability.py":
                    continue
                relative = f"{folder}/{name}"
                text = _read(relative)
                if drive_path.search(text):
                    offenders.append(relative)
                for token in ("os.startfile", "win32com", "pywin32"):
                    if token in text:
                        offenders.append(f"{relative}:{token}")
        self.assertEqual(offenders, [], f"Windows-only constructs found: {offenders}")

    def test_orchestrator_uses_platform_neutral_subprocess_calls(self):
        text = _read("run_all.py")
        self.assertIn("sys.executable", text)
        for token in ("shell=True", "powershell", "cmd.exe"):
            self.assertNotIn(token, text)
        self.assertIn("sys.platform", text)

    def test_spark_native_shim_is_windows_gated(self):
        text = _read("src/streaming_news_pipeline.py")
        self.assertIn('if os.name != "nt":', text)
        self.assertIn("HADOOP_HOME", text)
        self.assertIn("Path(__file__).resolve().parent.parent", text)
        # macOS/Linux must not be forced through the bundled Windows binaries.
        self.assertNotIn('os.environ["HADOOP_HOME"]', text)

    def test_requirements_are_cross_platform(self):
        text = _read("requirements.txt").lower()
        # VADER ships inside NLTK (nltk.sentiment.vader), so nltk is the
        # cross-platform dependency rather than the standalone vaderSentiment.
        for package in ("pyspark", "streamlit", "plotly", "pandas", "pyarrow",
                        "nltk", "python-pptx", "python-docx"):
            self.assertIn(package, text, f"missing required package: {package}")
        for windows_only in ("pywin32", "wmi", "comtypes"):
            self.assertNotIn(windows_only, text)


class TestMobileDashboardContract(unittest.TestCase):
    """Phones and tablets must receive a responsive, touch-friendly layout."""

    def test_streamlit_workspace_has_phone_breakpoints(self):
        text = _read("src/dashboard.py")
        self.assertIn('layout="wide"', text)
        self.assertIn("@media (max-width: 900px)", text)
        self.assertIn("@media (max-width: 640px)", text)
        self.assertIn(".workspace-hero", text)

    def test_every_public_page_declares_a_viewport(self):
        pages = ("dashboard/index.html", "dashboard/command_center.html",
                 "dashboard/command_center.template.html")
        for relative in pages:
            text = _read(relative)
            self.assertIn('name="viewport"', text, f"missing viewport: {relative}")
            self.assertIn("width=device-width", text, relative)


if __name__ == "__main__":
    unittest.main(verbosity=2)
