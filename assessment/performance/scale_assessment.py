"""Isolated Meridian scale experiment. Never publishes to the existing app or Power BI."""

import argparse
import ctypes
import hashlib
import json
import math
import os
import platform
import random
import statistics
import subprocess
import sys
import threading
import time
from contextlib import closing
from datetime import date, datetime, timezone
from pathlib import Path


def save(path, value):
    path.write_text(json.dumps(value, indent=2), encoding="utf-8")


def digest(rows):
    def clean(v):
        return v.isoformat() if isinstance(v, (date, datetime)) else v

    values = sorted(
        json.dumps([clean(v) for v in row], separators=(",", ":")) for row in rows
    )
    return hashlib.sha256("\n".join(values).encode()).hexdigest()


def distribution(values):
    values = sorted(values)
    return {
        "n": len(values),
        "min_seconds": values[0],
        "median_seconds": statistics.median(values),
        "p95_seconds": values[max(0, math.ceil(0.95 * len(values)) - 1)],
        "max_seconds": values[-1],
    }


def peak_rss():
    if os.name != "nt":
        import resource

        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024

    class Counters(ctypes.Structure):
        _fields_ = [
            ("cb", ctypes.c_ulong),
            ("PageFaultCount", ctypes.c_ulong),
            ("PeakWorkingSetSize", ctypes.c_size_t),
            ("WorkingSetSize", ctypes.c_size_t),
            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
            ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
            ("PagefileUsage", ctypes.c_size_t),
            ("PeakPagefileUsage", ctypes.c_size_t),
        ]

    c = Counters()
    c.cb = ctypes.sizeof(c)
    kernel = ctypes.windll.kernel32
    kernel.GetCurrentProcess.restype = ctypes.c_void_p
    get_memory = ctypes.windll.psapi.GetProcessMemoryInfo
    get_memory.argtypes = [ctypes.c_void_p, ctypes.POINTER(Counters), ctypes.c_ulong]
    if not get_memory(kernel.GetCurrentProcess(), ctypes.byref(c), c.cb):
        raise ctypes.WinError()
    return c.PeakWorkingSetSize


def oracle(n):
    incurred = paid = 0
    for i in range(1, n + 1):
        amount = 50000 + (i * 7919) % 1950000
        incurred += amount + (25000 if (i - 1) % 20 == 0 else 0)
        payment = amount if i % 5 == 0 else amount // 3
        if i % 97 == 0:
            payment = amount + 30000
        if i % 75:
            paid += payment
    return {
        "claims": n,
        "incurred_cents": incurred,
        "net_paid_cents": paid,
        "outstanding_cents": incurred - paid,
    }


def bulk_prepare(source_path, warehouse_path, handoff):
    import duckdb
    from modernisation.pipeline import connect, quality_gate

    with closing(connect(source_path)) as source:
        quality_gate(source)
        rows = source.execute(
            "SELECT b.raw_id,b.source,b.payload AS original_payload,coalesce(s.payload,b.payload) AS effective_payload,"
            "s.raw_id IS NOT NULL AS accepted,q.reason AS rejection_reason,b.digest FROM bronze b "
            "LEFT JOIN silver s USING(raw_id) LEFT JOIN quarantine q USING(raw_id) ORDER BY b.raw_id"
        )
        count = accepted = 0
        with handoff.open("w", encoding="utf-8") as f:
            for row in rows:
                record = dict(row)
                record["accepted"] = bool(record["accepted"])
                f.write(json.dumps(record, separators=(",", ":")) + "\n")
                count += 1
                accepted += record["accepted"]
    with duckdb.connect(str(warehouse_path)) as db:
        db.execute("CREATE SCHEMA IF NOT EXISTS raw")
        db.execute(
            "CREATE OR REPLACE TABLE raw.bronze AS SELECT raw_id,source,original_payload::JSON "
            "AS original_payload,effective_payload::JSON AS effective_payload,accepted,rejection_reason,digest "
            "FROM read_json(?,columns={raw_id:'BIGINT',source:'VARCHAR',original_payload:'VARCHAR',"
            "effective_payload:'VARCHAR',accepted:'BOOLEAN',rejection_reason:'VARCHAR',digest:'VARCHAR'})",
            [str(handoff)],
        )
    return {"raw_records": count, "accepted_versions": accepted}


def worker(args):
    sys.path.insert(0, str(args.project))
    import duckdb
    from modernisation.fixtures import generate_operations
    from modernisation.pipeline import connect, land, run, transform
    from modernisation.source_api import make_server
    from scripts.reporting import export, prepare

    folder = args.output
    folder.mkdir(parents=True, exist_ok=False)
    result = {
        "status": "running",
        "claims_requested": args.claims,
        "variant": args.variant,
        "page_size": args.page_size,
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "phases": [],
    }

    def stage(name, action):
        result["active_phase"] = name
        result["active_phase_started_epoch"] = time.time()
        save(folder / "result.json", result)
        start = time.perf_counter()
        cpu = time.process_time()
        value = action()
        result["phases"].append(
            {
                "name": name,
                "seconds": time.perf_counter() - start,
                "process_cpu_seconds": time.process_time() - cpu,
                "peak_process_rss_bytes": peak_rss(),
            }
        )
        save(folder / "result.json", result)
        return value

    try:
        source = folder / "sources"
        operational = folder / "operational.sqlite"
        warehouse = folder / "warehouse.duckdb"
        stage("generate", lambda: generate_operations(source, args.claims))
        result["source_hashes"] = {
            p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in source.iterdir()
        }
        result["source_bytes"] = sum(p.stat().st_size for p in source.iterdir())
        server = make_server(source, 0, page_size=args.page_size)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{server.server_port}"
            first = stage("pipeline_initial", lambda: run(operational, source, url))
            replay = stage(
                "pipeline_noop_replay", lambda: run(operational, source, url)
            )
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
        assert all(
            first[k] == replay[k]
            for k in ("claims", "incurred_cents", "bronze_records")
        )
        result["pipeline"] = {
            k: first[k]
            for k in (
                "claims",
                "incurred_cents",
                "bronze_records",
                "quarantined_records",
            )
        }
        expected = oracle(args.claims)
        result["independent_generator_oracle"] = expected.copy()
        assert (
            first["claims"] == expected["claims"]
            and first["incurred_cents"] == expected["incurred_cents"]
        )

        def handoff():
            if args.variant == "baseline":
                return prepare(operational, warehouse)
            return bulk_prepare(operational, warehouse, folder / "raw-handoff.ndjson")

        result["handoff"] = stage("warehouse_handoff", handoff)
        profiles = folder / "profiles"
        profiles.mkdir()
        (profiles / "profiles.yml").write_text(
            "meridian_insurance:\n  target: local\n  outputs:\n    local:\n"
            "      type: duckdb\n      path: \"{{ env_var('MERIDIAN_WAREHOUSE_PATH') }}\"\n"
            "      schema: analytics\n      threads: 2\n      settings:\n        threads: 2\n"
            "        memory_limit: 2GB\n",
            encoding="utf-8",
        )
        os.environ.update(
            MERIDIAN_WAREHOUSE_PATH=str(warehouse),
            DBT_SEND_ANONYMOUS_USAGE_STATS="false",
            DO_NOT_TRACK="1",
            DBT_LOG_PATH=str(folder / "dbt-logs"),
        )

        def build(label, full=False):
            target = folder / ("dbt-" + label)
            cmd = [
                "build",
                "--project-dir",
                str(args.project / "reporting"),
                "--profiles-dir",
                str(profiles),
                "--target-path",
                str(target),
                "--log-path",
                str(folder / "dbt-logs"),
            ]
            if full:
                cmd.append("--full-refresh")
            entry = "from dbt.cli.main import dbtRunner;import sys;r=dbtRunner().invoke(sys.argv[1:]);sys.exit(0 if r.success else 1)"
            with (folder / ("dbt-" + label + ".log")).open(
                "w", encoding="utf-8"
            ) as log:
                built = subprocess.run(
                    [sys.executable, "-c", entry, *cmd],
                    stdout=log,
                    stderr=subprocess.STDOUT,
                )
            if built.returncode:
                raise RuntimeError(f"dbt {label} failed; see isolated log")
            nodes = json.loads((target / "run_results.json").read_text())["results"]
            assert all(n["status"] in ("success", "pass") for n in nodes)
            return {
                "models": sum(n["unique_id"].startswith("model.") for n in nodes),
                "data_tests": sum(n["unique_id"].startswith("test.") for n in nodes),
            }

        result["dbt_full"] = stage("dbt_full", lambda: build("full", True))

        def controls():
            with duckdb.connect(str(warehouse), read_only=True) as db:
                row = db.execute(
                    "SELECT count(*),sum(incurred_cents),sum(net_paid_cents),sum(outstanding_cents) "
                    "FROM analytics.mart_claim_balance"
                ).fetchone()
                return dict(zip(expected, row))

        assert controls() == expected

        def fact_state():
            with duckdb.connect(str(warehouse), read_only=True) as db:
                return digest(
                    db.execute(
                        "SELECT claim_key,revision,incurred_cents,model_updated_at "
                        "FROM analytics.fact_claim"
                    ).fetchall()
                )

        before = fact_state()
        result["dbt_noop"] = stage("dbt_noop", lambda: build("noop"))
        assert fact_state() == before
        with closing(connect(operational)) as db:
            rows = db.execute(
                "SELECT * FROM silver WHERE source='claims' AND entity_id='CLM-00001' "
                "ORDER BY revision DESC LIMIT 1"
            ).fetchone()
            change = json.loads(rows["payload"])
            change.update(
                revision=change["revision"] + 1,
                effective_at="2026-03-01",
                incurred_cents=change["incurred_cents"] + 10000,
            )
            stage(
                "changed_source_publish",
                lambda: (land(db, "claims", [change]), db.commit(), transform(db)),
            )
        stage("changed_source_handoff", handoff)
        result["dbt_changed"] = stage("dbt_changed", lambda: build("changed"))
        expected["incurred_cents"] += 10000
        expected["outstanding_cents"] += 10000
        assert controls() == expected
        result["export"] = stage(
            "csv_export", lambda: export(warehouse, folder / "report-csv")
        )
        queries = {
            "portfolio": "SELECT count(*),sum(incurred_cents),sum(net_paid_cents) FROM analytics.mart_claim_balance",
            "product_state": "SELECT p.product,c.state,count(*),sum(f.incurred_cents) FROM analytics.fact_claim f "
            "JOIN analytics.dim_customer c USING(customer_key) JOIN analytics.dim_policy p USING(policy_key) GROUP BY 1,2",
            "exceptions": "SELECT claim_id,outstanding_cents FROM analytics.mart_claim_balance "
            "WHERE outstanding_cents<0 ORDER BY outstanding_cents,claim_id LIMIT 30",
            "claim_lookup": "SELECT * FROM analytics.fact_claim WHERE claim_id='CLM-00001'",
        }
        samples = {}
        plans = {}
        with duckdb.connect(str(warehouse), read_only=True) as db:
            db.execute("SET threads=2")
            for name, q in queries.items():
                plans[name] = db.execute("EXPLAIN ANALYZE " + q).fetchall()
                reference = digest(db.execute(q).fetchall())
                for _ in range(3):
                    db.execute(q).fetchall()
                elapsed = []
                for _ in range(25):
                    started = time.perf_counter()
                    actual = db.execute(q).fetchall()
                    elapsed.append(time.perf_counter() - started)
                    assert digest(actual) == reference
                samples[name] = {
                    "raw_seconds": elapsed,
                    **distribution(elapsed),
                    "row_digest": reference,
                }
        result["query_warm_single_reader"] = samples
        save(folder / "query-plans.json", plans)
        with duckdb.connect(str(warehouse), read_only=True) as db:
            fingerprints = {}
            for name in result["export"]["tables"]:
                columns = [
                    r[0]
                    for r in db.execute("DESCRIBE analytics." + name).fetchall()
                    if r[0] != "model_updated_at"
                ]
                fingerprints[name] = digest(
                    db.execute(
                        "SELECT " + ",".join(columns) + " FROM analytics." + name
                    ).fetchall()
                )
        result["business_fingerprints"] = fingerprints
        result["status"] = "passed"
        result["warehouse_bytes"] = warehouse.stat().st_size
        result["operational_bytes"] = operational.stat().st_size
        result["final_controls"] = controls()
        result["peak_process_rss_bytes"] = peak_rss()
    except Exception as error:
        result["status"] = "failed"
        result["error"] = f"{type(error).__name__}: {error}"
        raise
    finally:
        result["finished_utc"] = datetime.now(timezone.utc).isoformat()
        save(folder / "result.json", result)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--project", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--claims", type=int, default=1200)
    p.add_argument("--variant", choices=["baseline", "bulk"], default="baseline")
    p.add_argument("--page-size", type=int, default=1000)
    p.add_argument("--sizes", type=int, nargs="+", default=[1200, 12000, 120000])
    p.add_argument("--stop-on-timeout", action="store_true")
    p.add_argument("--worker", action="store_true")
    args = p.parse_args()
    args.project = args.project.resolve()
    args.output = args.output.resolve()
    if args.worker:
        worker(args)
        return
    args.output.mkdir(parents=True, exist_ok=False)
    save(
        args.output / "environment.json",
        {
            "python": sys.version,
            "platform": platform.platform(),
            "cpu_count": os.cpu_count(),
            "protocol": "Fresh databases per trial; OS cache uncontrolled; sequential isolated workers; two dbt/DuckDB query threads; 2GB dbt memory limit; no production SLA claim",
            "source_sha256": {
                str(f.relative_to(args.project)): hashlib.sha256(
                    f.read_bytes()
                ).hexdigest()
                for area in ("modernisation", "reporting/models", "reporting/tests")
                for f in (args.project / area).rglob("*")
                if f.is_file() and f.suffix in (".py", ".sql", ".yml")
            },
        },
    )
    rng = random.Random(20261104)
    jobs = []
    for n in args.sizes:
        block = [(n, v, trial) for trial in range(1, 4) for v in ("baseline", "bulk")]
        rng.shuffle(block)
        jobs.extend(block)
    results = []
    for n, v, trial in jobs:
        if any(
            r.get("claims_requested") == n
            and r.get("variant") == v
            and r["status"] == "timeout"
            for r in results
        ):
            results.append(
                {
                    "folder": f"{n}-{v}-{trial}",
                    "claims_requested": n,
                    "variant": v,
                    "status": "skipped_after_timeout",
                    "reason": "Same workload exceeded phase budget; no invented pass",
                }
            )
            save(args.output / "results.json", results)
            continue
        folder = args.output / f"{n}-{v}-{trial}"
        cmd = [
            sys.executable,
            __file__,
            "--worker",
            "--project",
            str(args.project),
            "--output",
            str(folder),
            "--claims",
            str(n),
            "--variant",
            v,
            "--page-size",
            str(args.page_size),
        ]
        with (args.output / f"{folder.name}.log").open("w", encoding="utf-8") as log:
            proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
            timed_out = False
            while proc.poll() is None:
                time.sleep(2)
                f = folder / "result.json"
                if f.exists():
                    try:
                        state = json.loads(f.read_text())
                    except json.JSONDecodeError:
                        continue
                    if time.time() - state["active_phase_started_epoch"] > 180:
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
                        save(f, state)
                        timed_out = True
                        break
            result = (
                json.loads((folder / "result.json").read_text())
                if (folder / "result.json").exists()
                else {"status": "crashed"}
            )
            results.append(
                {
                    "folder": folder.name,
                    "exit_code": proc.returncode,
                    "timed_out": timed_out,
                    **result,
                }
            )
            save(args.output / "results.json", results)
            print(folder.name, result["status"], flush=True)
            if timed_out and args.stop_on_timeout:
                break
    for n in args.sizes:
        passed = [
            r for r in results if r["claims_requested"] == n and r["status"] == "passed"
        ]
        if passed:
            assert all(
                r["business_fingerprints"] == passed[0]["business_fingerprints"]
                for r in passed
            )


if __name__ == "__main__":
    main()
