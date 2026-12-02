"""Run the previously reviewed LocalDB assessment into an isolated evidence root."""

import argparse
import csv
import hashlib
import json
import shutil
import sys
import time
from pathlib import Path


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--project", type=Path, required=True)
    p.add_argument("--trial", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    a = p.parse_args()
    a.output = a.output.resolve()
    a.output.mkdir(parents=True, exist_ok=False)
    (a.output / "sqlserver").mkdir()
    (a.output / "evidence").mkdir()
    hashes = {}
    for source in (a.project / "sqlserver").iterdir():
        if source.suffix.lower() in (".ps1", ".sql"):
            target = a.output / "sqlserver" / source.name
            shutil.copy2(source, target)
            hashes[source.name] = hashlib.sha256(source.read_bytes()).hexdigest()
            assert (
                hashlib.sha256(target.read_bytes()).hexdigest() == hashes[source.name]
            )
    result = json.loads((a.trial / "result.json").read_text())
    with (a.output / "controls.csv").open("w", newline="") as f:
        fields = ["claims", "incurred_cents", "net_paid_cents"]
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerow({k: result["final_controls"][k] for k in fields})
    sys.path.insert(0, str(a.project.resolve()))
    from scripts import sqlserver_assessment as adapter

    adapter.ROOT = a.output
    sys.argv = [
        "native_sql_scale",
        "--allow-local-script",
        "--warehouse",
        str((a.trial / "warehouse.duckdb").resolve()),
        "--controls",
        str(a.output / "controls.csv"),
        "--output",
        str(a.output / "execution"),
    ]
    start = time.perf_counter()
    status = "failed"
    try:
        adapter.main()
        status = "passed"
    finally:
        (a.output / "native-scale-timing.json").write_text(
            json.dumps(
                {
                    "status": status,
                    "claims": result["claims_requested"],
                    "elapsed_seconds": time.perf_counter() - start,
                    "repetitions": 1,
                    "source_sql_sha256": hashes,
                    "scope": "Single end-to-end native SQL Server validation observation, not a repeated performance benchmark; existing source/evidence unmodified",
                },
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
