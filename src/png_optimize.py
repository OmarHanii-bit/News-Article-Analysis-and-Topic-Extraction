"""Reduce committed PNG size without changing resolution.

Matplotlib writes 24-bit PNGs at 300 DPI. Most project figures are charts with
flat backgrounds and a small effective palette, so an adaptive 256-colour
palette is visually indistinguishable at report/deck scale while cutting file
size by 50-70%. The helper keeps the original DPI metadata and only replaces a
file when the quantized version is smaller.
"""

from __future__ import annotations

import os
from pathlib import Path

from PIL import Image


def optimize_png(path: str | Path, colors: int = 256) -> int:
    """Quantize an opaque PNG in place and return the bytes saved.

    Files smaller than 50 KB are left untouched: the metadata overhead is not
    worth the risk of touching logos or small screenshots.
    """
    target = Path(path)
    if not target.exists() or target.stat().st_size < 50_000:
        return 0

    with Image.open(target) as image:
        dpi = image.info.get("dpi", (300, 300))
        if image.mode == "RGBA":
            alpha = image.getchannel("A")
            if alpha.getextrema()[0] < 255:
                background = Image.new("RGB", image.size, "white")
                background.paste(image, mask=alpha)
                rgb = background
            else:
                rgb = image.convert("RGB")
        else:
            rgb = image.convert("RGB")

        quantized = rgb.quantize(
            colors=colors,
            method=Image.Quantize.MEDIANCUT,
            dither=Image.Dither.NONE,
        )
        temporary = target.with_suffix(target.suffix + ".opt")
        quantized.save(temporary, format="PNG", optimize=True, dpi=dpi)
        before = target.stat().st_size
        after = temporary.stat().st_size
        if after >= before:
            temporary.unlink()
            return 0
        os.replace(temporary, target)
        return before - after
