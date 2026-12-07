import json
import subprocess
import sys
from pathlib import Path

import pytest

SAMPLE = Path(__file__).resolve().parents[1] / "data" / "sample_listen-2021-12-01_2Mlines.log"
LIMIT_BYTES = 800 * 1024 * 1024


@pytest.mark.slow
def test_real_sample_ingestion_stays_below_memory_limit(tmp_path: Path) -> None:
    if not SAMPLE.is_file():
        pytest.skip("No real sample file is present in data/")

    script = """
import json
import resource
import sys
from datetime import date
from pathlib import Path

from deezer_top50.daily import ingest_day

result = ingest_day(Path(sys.argv[1]), Path(sys.argv[2]), date(2021, 12, 1), 256)
print(json.dumps({
    "valid_lines": result.valid_lines,
    "invalid_lines": result.invalid_lines,
    "maxrss": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    "platform": sys.platform,
}))
"""
    completed = subprocess.run(
        [sys.executable, "-c", script, str(SAMPLE), str(tmp_path / "work")],
        cwd=Path(__file__).resolve().parents[1],
        check=True,
        capture_output=True,
        text=True,
    )
    measurement = json.loads(completed.stdout.strip().splitlines()[-1])
    raw_rss = int(measurement["maxrss"])
    max_rss_bytes = raw_rss if measurement["platform"] == "darwin" else raw_rss * 1024

    assert measurement["valid_lines"] == 1_999_956
    assert measurement["invalid_lines"] == 42
    assert max_rss_bytes < LIMIT_BYTES
