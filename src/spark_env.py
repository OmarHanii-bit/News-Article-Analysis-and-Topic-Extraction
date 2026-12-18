"""Cross-platform Spark startup helpers.

On Windows, Hadoop native file I/O needs ``winutils.exe`` and ``hadoop.dll``.
The repository bundles a Hadoop 3.3.6 shim under ``tools/winutils``. The
environment must be configured *before* the first JVM launch, so every Spark
entry point (pipeline, streaming, tests) calls this helper first.
"""

from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
WINUTILS_ROOT = PROJECT_ROOT / "tools" / "winutils" / "hadoop-3.3.6"


def configure_windows_hadoop() -> None:
    """Point Spark at the bundled winutils shim and loopback on Windows.

    Hadoop's NativeIO calls ``access0`` while listing local files. Without
    ``hadoop.dll``/``winutils.exe`` that call raises ``UnsatisfiedLinkError``.
    ``SPARK_LOCAL_IP`` is pinned to ``127.0.0.1`` because a Windows hostname can
    resolve to a VMware/Hyper-V adapter first (observed: ``192.168.244.1``),
    which makes local-mode Python workers time out when connecting back to the
    driver. Callers can still override the variable before startup. Linux
    (including GitHub Actions) never enters this branch.
    """
    if os.name != "nt":
        return
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    if not (WINUTILS_ROOT / "bin" / "winutils.exe").exists():
        return
    os.environ.setdefault("HADOOP_HOME", str(WINUTILS_ROOT))
    os.environ.setdefault("hadoop.home.dir", str(WINUTILS_ROOT))
    bin_dir = str(WINUTILS_ROOT / "bin")
    if bin_dir.lower() not in os.environ.get("PATH", "").lower():
        os.environ["PATH"] = bin_dir + os.pathsep + os.environ.get("PATH", "")
