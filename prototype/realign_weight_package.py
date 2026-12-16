"""Re-lay out a Craft external weight package so every weight starts on an N-byte boundary.

Operates on the `weights.bin.json` (format_version 1) + `weights.bin` pair consumed by
tiiny_runtime/csrc/direct/weight_package.cpp. Graphs reference weights by hash, so only
`offset`, `align` and `binary_size` change; payload bytes are copied verbatim.
"""

from __future__ import annotations

import json
import os
from pathlib import Path


def _align_up(value: int, alignment: int) -> int:
    return (value + alignment - 1) // alignment * alignment


def realign_weight_package(index_path: str | Path, alignment: int = 4096) -> Path:
    if alignment <= 0 or alignment & (alignment - 1):
        raise ValueError("alignment must be a positive power of two")
    index_path = Path(index_path)
    manifest = json.loads(index_path.read_text())
    if manifest.get("format_version") != 1:
        raise ValueError("unsupported external weight package version")
    binary_path = index_path.parent / manifest["binary_file"]
    if binary_path.stat().st_size != manifest["binary_size"]:
        raise ValueError("weight binary size does not match its manifest")

    weights = sorted(manifest["weights"], key=lambda w: (w["offset"], w["size"]))
    tmp_bin = binary_path.with_name(binary_path.name + ".realign.tmp")
    tmp_idx = index_path.with_name(index_path.name + ".realign.tmp")
    moved: dict[tuple[int, int], int] = {}  # (old offset, size) -> new offset; keeps aliased ranges shared
    try:
        with open(binary_path, "rb") as src, open(tmp_bin, "wb") as dst:
            pos = 0
            for weight in weights:
                key = (weight["offset"], weight["size"])
                if key not in moved:
                    new_offset = _align_up(pos, max(alignment, weight["align"]))
                    dst.write(b"\0" * (new_offset - pos))
                    src.seek(weight["offset"])
                    payload = src.read(weight["size"])
                    if len(payload) != weight["size"]:
                        raise ValueError(f"weight {weight['hash']} lies outside the binary")
                    dst.write(payload)
                    moved[key] = new_offset
                    pos = new_offset + weight["size"]
                weight["offset"] = moved[key]
                weight["align"] = max(alignment, weight["align"])
            end = _align_up(pos, alignment)  # whole-page tail so O_DIRECT reads of the last weight stay in bounds
            dst.write(b"\0" * (end - pos))
            dst.flush()
            os.fsync(dst.fileno())
        manifest["binary_size"] = end
        tmp_idx.write_text(json.dumps(manifest, indent=2) + "\n")
        os.replace(tmp_bin, binary_path)
        os.replace(tmp_idx, index_path)
    finally:
        for tmp in (tmp_bin, tmp_idx):
            tmp.unlink(missing_ok=True)
    return index_path
