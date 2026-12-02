"""Summarise retained observations without extrapolating censored timings or human savings."""

import argparse
import json
import statistics
from datetime import datetime
from pathlib import Path

from scale_assessment import save


def stats(values):
    return {
        "n": len(values),
        "median": statistics.median(values),
        "min": min(values),
        "max": max(values),
    }


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--folder", type=Path, required=True)
    a = p.parse_args()
    root = a.folder
    original = json.loads((root / "scale-run-20261104/results.json").read_text())
    tuned = json.loads((root / "tuned-run-20261104/results.json").read_text())
    reads = json.loads(
        (root / "read-workloads-20261104-r2/read-workload-results.json").read_text()
    )
    assert len(reads) == 3, (
        "All three workload scales must be measured before reporting read latency"
    )
    parity = json.loads(
        (root / "tuned-run-20261104/cross-variant-parity.json").read_text()
    )
    assert all(r["status"] == "passed" for r in tuned) and len(tuned) == 9
    groups = []
    for variant, rows in [
        ("baseline", original),
        ("bulk", original),
        ("tuned_candidate", tuned),
    ]:
        for n in (1200, 12000, 120000):
            selected = [
                r
                for r in rows
                if r.get("variant") == variant
                and r["claims_requested"] == n
                and r["status"] == "passed"
            ]
            if not selected:
                continue
            phase_names = [x["name"] for x in selected[0]["phases"]]
            phases = {
                name: stats(
                    [
                        next(p["seconds"] for p in r["phases"] if p["name"] == name)
                        for r in selected
                    ]
                )
                for name in phase_names
            }
            total = [
                (
                    datetime.fromisoformat(r["finished_utc"])
                    - datetime.fromisoformat(r["started_utc"])
                ).total_seconds()
                for r in selected
            ]
            groups.append(
                {
                    "variant": variant,
                    "claims": n,
                    "trials": len(selected),
                    "phases": phases,
                    "full_assessment_wall_seconds": stats(total),
                    "peak_worker_rss_bytes": stats(
                        [r["peak_process_rss_bytes"] for r in selected]
                    ),
                    "bronze_records": selected[0]["pipeline"]["bronze_records"],
                    "operational_bytes": stats(
                        [r["operational_bytes"] for r in selected]
                    ),
                    "warehouse_bytes": stats([r["warehouse_bytes"] for r in selected]),
                }
            )
    read_summaries = []
    for entry in reads:
        for clients in (1, 4):
            trials = [r for r in entry["concurrency"] if r["clients"] == clients]
            latency = sorted(s["seconds"] for r in trials for s in r["raw_samples"])
            read_summaries.append(
                {
                    "claims": entry["claims"],
                    "clients": clients,
                    "trials": len(trials),
                    "requests": len(latency),
                    "median_throughput_requests_per_second": statistics.median(
                        r["requests_per_second"] for r in trials
                    ),
                    "pooled_p50_seconds": statistics.median(latency),
                    "pooled_p95_seconds": latency[(95 * len(latency) + 99) // 100 - 1],
                }
            )
    summary = {
        "date_brisbane": "2026-11-04",
        "status": "nine tuned scale trials passed",
        "baseline_timeouts": [r for r in original if r["status"] == "timeout"],
        "groups": groups,
        "read_workloads": read_summaries,
        "semantic_parity": parity,
        "native_sql_server_scale": {
            "timing": json.loads(
                (root / "native-sql-120000/native-scale-timing.json").read_text()
            ),
            "verification": json.loads(
                (
                    root / "native-sql-120000/evidence/sqlserver-assessment.json"
                ).read_text()
            ),
        },
        "human_reporting_effort": {
            "status": "protocol and verified task pair prepared; no completed participant observations",
            "human_hours_saved": None,
            "percent_human_time_saved": None,
        },
        "limits": [
            "Synthetic single-workstation assessment; no production throughput, availability or SLA claim",
            "Three fresh-process trials per size; OS cache uncontrolled; no meaningful phase p95 from n=3",
            "Query percentiles are warm in-process read-only requests, not HTTP, network or write concurrency",
            "Peak worker RSS and CPU exclude separate dbt subprocesses; 2GB is a configured dbt limit, not observed peak",
            "Original default HTTP page size is 4; this study configures both measured paths to 1000",
            "The original pipeline timed out at 12000; original 120000 was not run, and no timings are extrapolated",
            "Candidate lookup snapshots change operational view maintenance; rebuilt inside the publication transaction",
            "Frozen HTTP candidate assumes immutable per-run source; no distributed leases or live-CDC claim",
            "Human effort remains unmeasured; machine elapsed time is never reported as human savings",
            "Deterministic low-skew fixture; six seeded quarantined records at each scale, not a constant production error rate",
            "Replay is tested at scale; killed-process recovery and multi-writer operation are not tested at 120000 claims",
        ],
        "hardware": json.loads(
            (root / "hardware.json").read_text(encoding="utf-8-sig")
        ),
        "tool_versions": json.loads((root / "tool-versions.json").read_text()),
        "tested_candidate_existing_behaviour_tests": 37,
        "targeted_harness_tests": 7,
        "new_services_or_licence_cost_aud": 0,
    }
    save(root / "performance-summary-20261104.json", summary)
    lines = [
        "# Meridian scale and reporting-effort assessment — 4 November 2026",
        "",
        "The existing demo was preserved. This report separates the original pipeline from an isolated tuned candidate.",
        "The original path exceeded the 180-second initial-pipeline budget at 12,000 claims. Further identical upstream runs were stopped; 120,000-claim original timings are not invented.",
        "The tuned candidate passed three fresh-process trials at each size, retaining the original validation and dbt transformations.",
        "",
        "| Candidate claims | Bronze records | Initial pipeline median (range), s | Handoff median, s | Full dbt median, s | Full assessment median, s |",
        "|---|---|---|---|---|---|",
    ]
    for g in groups:
        if g["variant"] != "tuned_candidate":
            continue
        t = g["phases"]["pipeline_initial"]
        lines.append(
            f"| {g['claims']:,} | {g['bronze_records']:,} | {t['median']:.3f} ({t['min']:.3f}–{t['max']:.3f}) | {g['phases']['warehouse_handoff']['median']:.3f} | {g['phases']['dbt_full']['median']:.3f} | {g['full_assessment_wall_seconds']['median']:.3f} |"
        )
    lines += [
        "",
        "Full assessment wall time includes replay, three dbt builds, changed-source publication, export, repeated query checks and full fingerprints; it is not a production refresh SLA.",
        "",
        "Native SQL Server 17.0.1000.7 also passed at 120,000 claims: all seven tables match independent dbt business rows; reader allow/deny checks and the one-cent rollback passed. The single complete validation observation took 160.400 seconds, including data handoff, execution, typed exports and comparisons. This is not a repeated SQL Server benchmark, and its retained SQL Server plan is estimated.",
        "",
        "## Controlled 1,200-claim comparison",
        "",
        "| Path | Initial pipeline median, s | Warehouse handoff median, s | Repetitions |",
        "|---|---|---|---|",
    ]
    for g in groups:
        if g["claims"] == 1200:
            lines.append(
                f"| {g['variant']} | {g['phases']['pipeline_initial']['median']:.3f} | {g['phases']['warehouse_handoff']['median']:.3f} | {g['trials']} |"
            )
    lines += [
        "",
        "The bulk-only path retains the original upstream pipeline. The tuned candidate also indexes reversal lookup, materialises/indexes transaction-owned customer/policy/payment lookups and freezes the per-run synthetic HTTP feed. These are candidate adapters, not silently installed production changes.",
        "",
        "## Correctness and failure evidence",
        "",
        "- All 11 dbt models and 36 data tests passed on full, no-op and changed-source builds in every completed tuned trial.",
        "- No-op fact fingerprints preserve load timestamps. A single changed claim increases incurred/outstanding by exactly 10,000 cents while payment totals remain unchanged.",
        "- All seven business tables match the original at 1,200 claims and match across repeats at every candidate scale.",
        "- Every candidate trial matches an independent 13-column generator oracle for claim revision, valuation, customer/policy history, state/product and signed payment balances.",
        "- The existing 37-test behavioural suite passed against candidate lookup/publication changes with the original live HTTP adapter. The frozen benchmark adapter has a narrower immutable-snapshot contract.",
        "",
        "## Warm read-only query workload",
        "",
        "| Claims | Clients | Requests across three repeats | Median requests/s | Pooled p50, ms | Pooled p95, ms |",
        "|---|---|---|---|---|---|",
    ]
    for r in read_summaries:
        lines.append(
            f"| {r['claims']:,} | {r['clients']} | {r['requests']:,} | {r['median_throughput_requests_per_second']:.1f} | {r['pooled_p50_seconds'] * 1000:.3f} | {r['pooled_p95_seconds'] * 1000:.3f} |"
        )
    lines += [
        "",
        "Each request is one of four actual portfolio, product/state, exception or claim-lookup queries. Results match a single-reader reference. These are local DuckDB clients, not API users. Index-ablation raw samples and EXPLAIN plans are retained separately; that experiment validates an existing demo index rather than claiming a newly implemented speedup.",
        "",
        "## Reporting-effort study",
        "",
        "A matched pair of validated 120-claim tasks, raw CSVs, prepared reports, independent answer checks, hashes, timers and scoring tools is ready. No completed participant measurements exist. No human hours-saved or productivity percentage is claimed. The pilot protocol records fixed-order learning/fatigue and single-participant limits; a credible general claim requires counterbalanced repeated tasks across multiple participants.",
        "",
        "## Reproduction and limits",
        "",
        "Use the existing pinned project environment. Run the retained harnesses with --project pointing to the original checkout and --output pointing to a new directory. Existing output directories are rejected. Retain raw logs, results, actual plans, source hashes and failed attempts. The original baseline run was intentionally stopped after its timeout; use the stopping record rather than claiming all originally planned trials ran.",
        "",
        *["- " + s for s in summary["limits"]],
        "",
        "The hardware record describes Athena and its existing Balanced power plan. No OS settings, Windows groups, cloud resources, public sharing or recurring schedules were changed.",
    ]
    (root / "performance-report-20261104.md").write_text(
        "\n".join(lines) + "\n", encoding="utf-8"
    )
    print(
        json.dumps(
            {
                "groups": [
                    {k: g[k] for k in ("variant", "claims", "trials")} for g in groups
                ],
                "candidate_trial_count": len(tuned),
                "raw_read_workload_groups": len(read_summaries),
            }
        )
    )


if __name__ == "__main__":
    main()
