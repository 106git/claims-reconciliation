"""Fresh-process repeated integrated-main trials with a formula-derived full claim oracle."""

import argparse
import hashlib
import json
import os
import random
import subprocess
import sys
import time
from pathlib import Path

from scale_assessment import digest, save


def independent_claim_rows(n):
    states = ["NSW", "QLD", "VIC", "WA", "SA", "ACT"]
    customer_count = (n + 2) // 3
    policy_count = (n + 1) // 2
    rows = []
    for i in range(1, n + 1):
        policy = (i - 1) % policy_count + 1
        customer = (policy - 1) % customer_count + 1
        revised = (i - 1) % 20 == 0
        valuation = "2026-02-15" if revised else f"2026-01-{10 + i % 18:02}"
        revision = 2 if revised else 1
        amount = 50000 + (i * 7919) % 1950000
        incurred = amount + (25000 if revised else 0)
        if i == 1:
            revision += 1
            valuation = "2026-03-01"
            incurred += 10000
        customer_revision = (
            2 if (customer - 1) % 20 == 0 and valuation >= "2026-02-01" else 1
        )
        policy_revision = (
            2 if (policy - 1) % 25 == 0 and valuation >= "2026-02-01" else 1
        )
        state = (
            states[(customer + 1) % 6]
            if customer_revision == 2
            else states[customer % 6]
        )
        status = "closed" if i % 5 == 0 else "open"
        payment = amount if i % 5 == 0 else amount // 3
        if i % 97 == 0:
            payment = amount + 30000
        if i % 75 == 0:
            payment = 0
        rows.append(
            [
                f"CLM-{i:05}",
                revision,
                status,
                valuation,
                incurred,
                f"CUS-{customer:05}",
                customer_revision,
                state,
                f"POL-{policy:05}",
                policy_revision,
                "Home" if policy % 2 else "Motor",
                payment,
                incurred - payment,
            ]
        )
    return rows


def verify_full_claim_oracle(folder, n):
    import duckdb

    with duckdb.connect(str(folder / "warehouse.duckdb"), read_only=True) as db:
        actual = db.execute(
            "SELECT f.claim_id,f.revision,f.status,f.valuation_date::VARCHAR,f.incurred_cents,"
            "c.customer_id,c.revision,c.state,p.policy_id,p.revision,p.product,b.net_paid_cents,b.outstanding_cents "
            "FROM analytics.fact_claim f JOIN analytics.dim_customer c USING(customer_key) "
            "JOIN analytics.dim_policy p USING(policy_key) JOIN analytics.mart_claim_balance b USING(claim_key)"
        ).fetchall()
    expected = independent_claim_rows(n)
    expected_digest = digest(expected)
    actual_digest = digest(actual)
    assert expected_digest == actual_digest, (
        "Independent full claim/customer/policy/payment attribution mismatch"
    )
    proof = {
        "status": "passed",
        "rows": n,
        "columns": 13,
        "sha256": actual_digest,
        "method": "Independent generator formula, including latest claim changes, temporal customer/policy revisions, state, product and signed payment balances; does not query operational SQL for expected values",
    }
    save(folder / "independent-full-claim-oracle.json", proof)
    return proof


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--project", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--baseline-run", type=Path)
    a = p.parse_args()
    a.output = a.output.resolve()
    a.output.mkdir(parents=True, exist_ok=False)
    scripts = Path(__file__).parent
    save(
        a.output / "protocol.json",
        {
            "sizes": [1200, 12000, 120000],
            "runtime": "Integrated main pipeline, original live HTTP server, page size 1000; no candidate monkeypatch or frozen feed",
            "repetitions": 3,
            "ordering": "ascending size; seeded randomized repetition labels; sequential workers",
            "cold_definition": "Fresh process and databases, not cold OS/disk cache",
            "phase_limit_seconds": 180,
            "resource_boundary": "Worker peak RSS excludes separate dbt subprocesses; parent process CPU excludes dbt CPU",
            "original_run_stopping_rule": "Original pipeline exceeded 180s at 12000; identical upstream bulk runs stopped. No extrapolated baseline timings.",
            "script_sha256": {
                p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                for p in scripts.glob("*.py")
            },
        },
    )
    results = []
    for n in (1200, 12000, 120000):
        order = [1, 2, 3]
        random.Random(n).shuffle(order)
        for repeat in order:
            folder = a.output / f"{n}-main-{repeat}"
            cmd = [
                sys.executable,
                str(scripts / "scale_assessment.py"), "--worker", "--variant", "baseline", "--page-size", "1000",
                "--project",
                str(a.project),
                "--output",
                str(folder),
                "--claims",
                str(n),
            ]
            with (a.output / (folder.name + ".log")).open("w", encoding="utf-8") as log:
                proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
                while proc.poll() is None:
                    time.sleep(2)
                    path = folder / "result.json"
                    if not path.exists():
                        continue
                    try:
                        state = json.loads(path.read_text())
                    except json.JSONDecodeError:
                        continue
                    if (
                        state["status"] == "running"
                        and time.time() - state["active_phase_started_epoch"] > 180
                    ):
                        if os.name == "nt":
                            subprocess.run(
                                ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                                capture_output=True,
                            )
                        else:
                            proc.kill()
                        proc.wait()
                        state.update(
                            status="timeout",
                            timeout_phase=state["active_phase"],
                            phase_limit_seconds=180,
                        )
                        save(path, state)
                        break
                result = json.loads((folder / "result.json").read_text())
                if result["status"] == "passed":
                    result["independent_full_claim_oracle"] = verify_full_claim_oracle(
                        folder, n
                    )
                result["variant"] = "main_integrated_live_http"
                save(folder / "result.json", result)
                results.append(
                    {"folder": folder.name, "exit_code": proc.returncode, **result}
                )
                save(a.output / "results.json", results)
                print(folder.name, result["status"], flush=True)
                if result["status"] != "passed":
                    raise RuntimeError(
                        "Stop candidate trials on failure; preserve evidence"
                    )
        same = [r for r in results if r["claims_requested"] == n]
        assert all(
            r["business_fingerprints"] == same[0]["business_fingerprints"] for r in same
        )
    baseline_path = (a.baseline_run or scripts / "scale-run-20261104") / "results.json"
    baseline = json.loads(baseline_path.read_text())
    original = next(
        r
        for r in baseline
        if r.get("claims_requested") == 1200
        and r["variant"] == "baseline"
        and r["status"] == "passed"
    )
    candidate = next(r for r in results if r["claims_requested"] == 1200)
    assert original["business_fingerprints"] == candidate["business_fingerprints"]
    save(
        a.output / "cross-variant-parity.json",
        {
            "all_seven_business_tables_match_original_at_1200": True,
            "repeated_candidate_tables_match_at_all_scales": True,
            "full_13_column_generator_oracle_at_all_scales": True,
        },
    )


if __name__ == "__main__":
    main()
