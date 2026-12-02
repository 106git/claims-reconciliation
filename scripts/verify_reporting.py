"""Prove no-op incremental stability, a changed-row upsert and a failing financial control."""

import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing

import duckdb

from modernisation.pipeline import connect, land, transform
from scripts.reporting import ROOT, build, prepare


def main():
    folder = ROOT / "artifacts/incremental-verification"
    folder.mkdir(parents=True, exist_ok=True)
    snapshot = folder / "source.sqlite"
    warehouse = folder / "warehouse.duckdb"
    if snapshot.exists() or warehouse.exists():
        raise SystemExit("Verification output exists; use a fresh checkout or retain and rename the prior artifact folder")
    with closing(connect(ROOT / "data/control-centre/warehouse.sqlite")) as source, closing(sqlite3.connect(snapshot)) as target:
        source.backup(target)
    prepare(snapshot, warehouse)
    build(warehouse, full_refresh=True)
    def rows():
        with duckdb.connect(str(warehouse)) as db:
            return {r[0]: (r[1], r[2], r[3]) for r in db.execute(
                "SELECT claim_id,revision,incurred_cents,model_updated_at FROM analytics.fact_claim").fetchall()}
    baseline = rows()
    build(warehouse)
    noop = rows()
    assert baseline == noop, "No-op incremental run rewrote existing rows"
    with closing(connect(snapshot)) as source:
        original = json.loads(source.execute("SELECT payload FROM silver WHERE source='claims' AND entity_id='CLM-00001' "
                                             "ORDER BY revision DESC LIMIT 1").fetchone()[0])
        with source:
            land(source, "claims", [{**original, "revision": original["revision"] + 1,
                                     "effective_at": "2026-03-01", "incurred_cents": original["incurred_cents"] + 10000}])
        transform(source)
    prepare(snapshot, warehouse)
    incremental = build(warehouse)
    changed = rows()
    assert len(changed) == len(baseline)
    changed_ids = [key for key in baseline if baseline[key] != changed[key]]
    assert changed_ids == ["CLM-00001"], changed_ids
    assert changed["CLM-00001"][1] == baseline["CLM-00001"][1] + 10000
    with duckdb.connect(str(warehouse)) as db:
        db.execute("UPDATE analytics.fact_claim SET incurred_cents=incurred_cents+1 WHERE claim_id='CLM-00001'")
    negative_target = folder / "negative-control"
    env = os.environ.copy()
    env.update(MERIDIAN_WAREHOUSE_PATH=str(warehouse.resolve()),
               DBT_SEND_ANONYMOUS_USAGE_STATS="false", DO_NOT_TRACK="1")
    failed = subprocess.run([sys.executable, "-m", "dbt.cli.main", "test",
                             "--select", "reconcile_claim_valuations",
                             "--project-dir", str(ROOT / "reporting"),
                             "--profiles-dir", str(ROOT / "reporting"),
                             "--target-path", str(negative_target)],
                            cwd=ROOT, env=env, timeout=900)
    assert failed.returncode != 0, "Injected incorrect total was not detected"
    failed_results = json.loads((negative_target / "run_results.json").read_text(encoding="utf-8"))
    assert failed_results["results"][0]["status"] == "fail"
    with duckdb.connect(str(warehouse)) as db:
        db.execute("UPDATE analytics.fact_claim SET incurred_cents=incurred_cents-1 WHERE claim_id='CLM-00001'")
    build(warehouse)
    result = {"no_op_preserved_all_fact_timestamps": True, "changed_claim_ids": changed_ids,
              "claim_count_before": len(baseline), "claim_count_after": len(changed),
              "incurred_delta_cents": 10000, "injected_one_cent_error_detected": True,
              "negative_test_result": failed_results["results"][0]["status"],
              "incremental_nodes": [{"node": r["unique_id"], "status": r["status"]} for r in incremental["results"]]}
    (ROOT / "evidence/dbt-incremental-verification.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps({k:v for k,v in result.items() if k!='incremental_nodes'}, indent=2))


if __name__ == "__main__":
    main()

