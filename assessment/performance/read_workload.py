"""Read-only query concurrency and an isolated index-ablation experiment."""

import argparse
import hashlib
import json
import random
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from scale_assessment import distribution, save

QUERY = "SELECT entity_id FROM silver WHERE source='payments' AND json_extract(payload,'$.reference')=?"
QUERIES = [
    "SELECT count(*),sum(incurred_cents),sum(net_paid_cents) FROM analytics.mart_claim_balance",
    "SELECT p.product,c.state,count(*),sum(f.incurred_cents) FROM analytics.fact_claim f "
    "JOIN analytics.dim_customer c USING(customer_key) JOIN analytics.dim_policy p USING(policy_key) GROUP BY 1,2 ORDER BY 1,2",
    "SELECT claim_id,outstanding_cents FROM analytics.mart_claim_balance "
    "WHERE outstanding_cents<0 ORDER BY outstanding_cents,claim_id LIMIT 30",
    "SELECT claim_id,revision,incurred_cents FROM analytics.fact_claim WHERE claim_id='CLM-00001'",
]


def fingerprint(value):
    return hashlib.sha256(
        json.dumps(value, default=str, separators=(",", ":")).encode()
    ).hexdigest()


def concurrency(folder, clients):
    import duckdb

    ready = threading.Barrier(clients + 1)
    with duckdb.connect(str(folder / "warehouse.duckdb"), read_only=True) as db:
        expected = [fingerprint(db.execute(q).fetchall()) for q in QUERIES]

    def client(index):
        with duckdb.connect(str(folder / "warehouse.duckdb"), read_only=True) as db:
            db.execute("SET threads=2")
            for q in QUERIES:
                db.execute(q).fetchall()
            ready.wait()
            samples = []
            for sequence in range(100):
                qindex = (sequence + index) % len(QUERIES)
                start = time.perf_counter()
                result = db.execute(QUERIES[qindex]).fetchall()
                elapsed = time.perf_counter() - start
                assert fingerprint(result) == expected[qindex]
                samples.append({"query_index": qindex, "seconds": elapsed})
            return samples

    with ThreadPoolExecutor(max_workers=clients) as pool:
        tasks = [pool.submit(client, i) for i in range(clients)]
        start = time.perf_counter()
        ready.wait()
        measurement_start = time.perf_counter()
        samples = [r for task in tasks for r in task.result()]
        elapsed = time.perf_counter() - measurement_start
    return {
        "clients": clients,
        "elapsed_seconds": elapsed,
        "setup_and_warmup_seconds": measurement_start - start,
        "completed_requests": len(samples),
        "requests_per_second": len(samples) / elapsed,
        "latency": distribution([r["seconds"] for r in samples]),
        "raw_samples": samples,
        "scope": "In-process read-only DuckDB clients; 100 requests each; not HTTP or a production load test",
        "all_results_match_single_reader": True,
    }


def index_ablation(folder, n):
    rng = random.Random(177)
    ids = [rng.randint(1, n) for _ in range(160)]
    parameters = [f"BANK-{i:06}" for i in ids] + [f"ABSENT-{i}" for i in range(40)]
    rng.shuffle(parameters)
    trials = []
    with sqlite3.connect(
        (folder / "operational.sqlite").resolve().as_uri() + "?mode=ro", uri=True
    ) as source:
        expected = [source.execute(QUERY, (v,)).fetchall() for v in parameters]
        for repeat in range(3):
            for indexed in [False, True] if repeat % 2 == 0 else [True, False]:
                with sqlite3.connect(":memory:") as db:
                    source.backup(db)
                    if not indexed:
                        db.execute("DROP INDEX silver_bank_reference")
                    plans = [
                        r[3]
                        for r in db.execute(
                            "EXPLAIN QUERY PLAN " + QUERY, (parameters[0],)
                        )
                    ]
                    for v in parameters[:5]:
                        db.execute(QUERY, (v,)).fetchall()
                    samples = []
                    for parameter, reference in zip(parameters, expected):
                        start = time.perf_counter()
                        actual = db.execute(QUERY, (parameter,)).fetchall()
                        samples.append(time.perf_counter() - start)
                        assert actual == reference
                    trials.append(
                        {
                            "repeat": repeat + 1,
                            "indexed": indexed,
                            "raw_seconds": samples,
                            "latency": distribution(samples),
                            "query_plan": plans,
                            "all_results_identical": True,
                        }
                    )
    return {
        "scope": "Existing production-demo index ablated only in new in-memory copies; not a newly delivered speedup",
        "query": QUERY,
        "hit_requests": 160,
        "miss_requests": 40,
        "parameters": parameters,
        "trials": trials,
    }


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--scale-run", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    a = p.parse_args()
    a.output.mkdir(parents=True, exist_ok=False)
    results = json.loads((a.scale_run / "results.json").read_text())
    summary = []
    for n in (1200, 12000, 120000):
        candidates = [
            r
            for r in results
            if r["claims_requested"] == n
            and r["status"] == "passed"
            and r["variant"] in ("bulk", "tuned_candidate", "main_integrated_live_http")
        ]
        if not candidates:
            continue
        folder = a.scale_run / candidates[0]["folder"]
        observations = {
            "claims": n,
            "source_trial": folder.name,
            "concurrency": [],
            "index_ablation": index_ablation(folder, n),
        }
        for repeat in range(3):
            for clients in [1, 4] if repeat % 2 == 0 else [4, 1]:
                observations["concurrency"].append(
                    {"repeat": repeat + 1, **concurrency(folder, clients)}
                )
        save(a.output / f"{n}-read-workload.json", observations)
        summary.append(observations)
        print(n, "read-only workload passed", flush=True)
    save(a.output / "read-workload-results.json", summary)


if __name__ == "__main__":
    main()
