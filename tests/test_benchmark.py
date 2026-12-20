"""The benchmark still runs: old results without their program were worth nothing."""

import subprocess
import sys
from pathlib import Path

BENCH = Path(__file__).parent.parent / "benchmarks" / "bench.py"


def test_the_benchmark_measures_and_writes_its_report(tmp_path):
    report = tmp_path / "RESULTS.md"
    report.write_text("My text.\n\n<!-- Below: written by bench.py -->\n\nold numbers\n")
    options = ["--quick", "--rounds", "1", "--folder", tmp_path, "--output", report]
    options += [word for part in ("start", "react", "feed") for word in ("--part", part)]
    done = subprocess.run(  # noqa: S603
        [sys.executable, BENCH, *options],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    text = report.read_text()
    assert text.startswith("My text.")
    assert "old numbers" not in text
    assert all(words in text for words in ("`client.bind`", "at a full limit", "events/s"))
