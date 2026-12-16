import hashlib
import json
import os
import random
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from realign_weight_package import realign_weight_package  # noqa: E402

READER = Path(__file__).parent / "reader_check"


def make_package(root: Path, *, seed: int = 0) -> Path:
    """Synthetic package in the exact schema parsed by tiiny_runtime's WeightPackage."""
    rng = random.Random(seed)
    blob = bytearray()
    weights = []
    for i in range(12):
        blob += b"\0" * (-len(blob) % 64)
        size = rng.choice([1, 63, 64, 100, 4095, 4096, 4097, 70000])
        weights.append({"hash": f"0x{0x1000 + i:x}", "offset": len(blob), "size": size, "align": 64})
        blob += rng.randbytes(size)
    weights.append({"hash": "0xbeef", "offset": weights[3]["offset"], "size": weights[3]["size"], "align": 64})  # aliased range
    graphs = [
        {"file": "a.hmm", "sub_models": [{"weight_hashes": [w["hash"] for w in weights[:7]]}]},
        {"file": "b.hmm", "sub_models": [{"weight_hashes": [w["hash"] for w in weights[5:]]}]},
    ]
    (root / "weights.bin").write_bytes(blob)
    for g in graphs:
        (root / g["file"]).write_bytes(b"hmm")
    manifest = {"format_version": 1, "binary_file": "weights.bin", "binary_size": len(blob), "weights": weights, "graphs": graphs}
    (root / "weights.bin.json").write_text(json.dumps(manifest))
    return root / "weights.bin.json"


def payloads(index: Path) -> dict[str, str]:
    m = json.loads(index.read_text())
    data = (index.parent / m["binary_file"]).read_bytes()
    return {w["hash"]: hashlib.sha256(data[w["offset"] : w["offset"] + w["size"]]).hexdigest() for w in m["weights"]}


def reader(index: Path) -> list[str]:
    out = subprocess.run([str(READER), str(index)], capture_output=True, text=True, check=True).stdout.splitlines()
    return out


class RealignTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.index = make_package(Path(self.tmp.name))

    def tearDown(self):
        self.tmp.cleanup()

    def test_offsets_aligned_and_payloads_preserved(self):
        before = payloads(self.index)
        realign_weight_package(self.index, 4096)
        m = json.loads(self.index.read_text())
        self.assertTrue(all(w["offset"] % 4096 == 0 and w["align"] == 4096 for w in m["weights"]))
        self.assertEqual(m["binary_size"] % 4096, 0)
        self.assertEqual(os.path.getsize(self.index.parent / "weights.bin"), m["binary_size"])
        self.assertEqual(payloads(self.index), before)
        offsets = {w["hash"]: w["offset"] for w in m["weights"]}
        self.assertEqual(offsets["0xbeef"], offsets["0x1003"])  # aliasing preserved
        self.assertEqual(sorted(p.name for p in self.index.parent.iterdir()), ["a.hmm", "b.hmm", "weights.bin", "weights.bin.json"])

    @unittest.skipUnless(READER.exists(), "reader_check not built")
    def test_runtime_reader_accepts_and_sees_same_bytes(self):
        before = reader(self.index)
        realign_weight_package(self.index, 4096)
        after = reader(self.index)
        strip = lambda rows: [(r.split()[0], r.split()[2], r.split()[3]) if not r.startswith("graph") else r for r in rows]
        self.assertEqual(strip(before), strip(after))  # same hashes, sizes, payload checksums, graph membership
        self.assertTrue(all(int(r.split()[1]) % 4096 == 0 for r in after if not r.startswith("graph")))

    def test_idempotent(self):
        realign_weight_package(self.index, 4096)
        first = {p.name: p.read_bytes() for p in Path(self.tmp.name).iterdir()}
        realign_weight_package(self.index, 4096)
        self.assertEqual(first, {p.name: p.read_bytes() for p in Path(self.tmp.name).iterdir()})

    def test_rejects_bad_alignment_and_truncated_binary(self):
        with self.assertRaises(ValueError):
            realign_weight_package(self.index, 3000)
        with open(self.index.parent / "weights.bin", "r+b") as f:
            f.truncate(10)
        with self.assertRaises(ValueError):
            realign_weight_package(self.index, 4096)


if __name__ == "__main__":
    unittest.main(verbosity=2)
