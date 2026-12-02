"""Prepare and score a voluntary single-participant reporting-effort pilot."""

import argparse
import csv
import hashlib
import json
import sys
import threading
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

METRICS = [
    "claims",
    "incurred_aud",
    "net_paid_aud",
    "outstanding_aud",
    "overpaid_claims",
    "home_outstanding_aud",
]


def write(path, value):
    path.write_text(json.dumps(value, indent=2), encoding="utf-8")


def csv_file(path, rows):
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def prepare(args):
    sys.path.insert(0, str(args.project))
    from modernisation.fixtures import generate_operations
    from modernisation.pipeline import connect, run
    from modernisation.source_api import make_server

    args.folder.mkdir(parents=True, exist_ok=False)
    keys = {}
    inventory = {}
    for label in ("A", "B"):
        folder = args.folder / ("task-" + label)
        folder.mkdir()
        source = folder / "sources"
        generate_operations(source, 120)
        if label == "B":
            for filename, field, delta in [
                ("claims.json", "incurred_cents", 7777),
                ("payments.json", "amount_cents", 8888),
            ]:
                rows = json.loads((source / filename).read_text())
                for row in rows:
                    if row[field] > 0:
                        row[field] += delta
                (source / filename).write_text(json.dumps(rows), encoding="utf-8")
        server = make_server(source, 0, page_size=1000)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            run(
                folder / "operational.sqlite",
                source,
                f"http://127.0.0.1:{server.server_port}",
            )
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
        with closing(connect(folder / "operational.sqlite")) as db:
            claims = [
                dict(r)
                for r in db.execute(
                    "SELECT claim_id,product,state,status,incurred_cents "
                    "FROM fact_claim ORDER BY claim_id"
                )
            ]
            payments = [
                dict(r)
                for r in db.execute(
                    "SELECT payment_id,claim_id,kind,net_cents "
                    "FROM fact_payment ORDER BY payment_id"
                )
            ]
            sql = dict(db.execute("SELECT * FROM gold_finance").fetchone())
            home = db.execute(
                "SELECT sum(outstanding_cents) FROM claim_balances WHERE product='Home'"
            ).fetchone()[0]
        csv_file(folder / "claims.csv", claims)
        csv_file(folder / "payments.csv", payments)
        paid = defaultdict(int)
        for row in payments:
            paid[row["claim_id"]] += row["net_cents"]
        incurred = sum(r["incurred_cents"] for r in claims)
        net = sum(paid.values())
        overpaid = sum(paid[r["claim_id"]] > r["incurred_cents"] for r in claims)
        home_independent = sum(
            r["incurred_cents"] - paid[r["claim_id"]]
            for r in claims
            if r["product"] == "Home"
        )
        assert (len(claims), incurred, net, incurred - net) == tuple(
            sql[k]
            for k in ("claims", "incurred_cents", "net_paid_cents", "outstanding_cents")
        )
        assert home == home_independent
        answer = {
            "claims": len(claims),
            "incurred_aud": str(Decimal(incurred) / 100),
            "net_paid_aud": str(Decimal(net) / 100),
            "outstanding_aud": str(Decimal(incurred - net) / 100),
            "overpaid_claims": overpaid,
            "home_outstanding_aud": str(Decimal(home) / 100),
        }
        keys[label] = answer
        csv_file(folder / "assisted-report.csv", [answer])
        for filename in ("claims.csv", "payments.csv", "assisted-report.csv"):
            path = folder / filename
            inventory[str(path.relative_to(args.folder))] = hashlib.sha256(
                path.read_bytes()
            ).hexdigest()
    write(args.folder / "answer-key.json", keys)
    write(args.folder / "input-hashes.json", inventory)
    write(
        args.folder / "answer-template.json",
        {k: "" for k in METRICS}
        | {
            "active_seconds": None,
            "interruptions_seconds": 0,
            "tools_used": "",
            "notes": "",
        },
    )
    write(
        args.folder / "protocol.json",
        {
            "status": "prepared; no human observations collected",
            "participant": "owner; voluntary single-participant pilot",
            "sequence": ["manual:A", "assisted:B"],
            "scope": "Aggregation/report preparation from validated extracts; excludes ingestion, engineering build time and production support",
            "tasks": METRICS,
            "correctness_required": "All six answers exactly correct; money compared in integer cents",
            "manual_tools": "Usual spreadsheet, SQL or calculator tools allowed; do not open the assisted report or answer key",
            "assisted_tools": "Use the precomputed report; report generation time is recorded separately, not human effort",
            "timing": "Participant stopwatch active time is primary; start/submit timestamps are supplementary and include communication delays",
            "limits": [
                "One participant and one task pair cannot estimate population savings",
                "Fixed manual-first order can create learning/fatigue effects",
                "Task sets have equal row counts but are not statistically calibrated",
                "No customer outcome, causal effect, FTE saving or universal productivity claim",
            ],
            "recommended_followup": "Counterbalance order across multiple participants and repeated matched tasks before generalising",
        },
    )
    print(
        "Prepared task A and B, source/report hashes, independent answer checks, protocol and blank answer template."
    )


def verify_inputs(folder):
    inventory = json.loads((folder / "input-hashes.json").read_text())
    for name, expected in inventory.items():
        path = (folder / name).resolve()
        if not path.is_relative_to(folder.resolve()):
            raise ValueError("Input manifest leaves the study folder")
        if hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise ValueError(
                "Study input changed; retain this attempt rather than claim a comparable result"
            )


def start(args):
    verify_inputs(args.folder)
    record = args.folder / (args.arm + "-timing.json")
    if record.exists():
        raise ValueError(
            "Timing record already exists; preserve it and use a new attempt directory"
        )
    write(
        record,
        {
            "arm": args.arm,
            "task": "A" if args.arm == "manual" else "B",
            "started_utc": datetime.now(timezone.utc).isoformat(),
            "status": "started",
        },
    )
    print("Timer start recorded. Use a stopwatch for active time; note interruptions.")


def submit(args):
    verify_inputs(args.folder)
    path = args.folder / (args.arm + "-timing.json")
    record = json.loads(path.read_text())
    if record["status"] != "started":
        raise ValueError("Attempt already submitted")
    answers = json.loads(args.answers.read_text())
    expected = json.loads((args.folder / "answer-key.json").read_text())[record["task"]]
    correct = {}
    for metric in METRICS:
        if metric in ("claims", "overpaid_claims"):
            correct[metric] = (
                type(answers[metric]) is int and answers[metric] == expected[metric]
            )
        else:
            value = Decimal(str(answers[metric]))
            truth = Decimal(expected[metric])
            correct[metric] = (
                value == truth and value * 100 == (value * 100).to_integral_value()
            )
    active = answers.get("active_seconds")
    if active is not None and (type(active) not in (int, float) or active <= 0):
        raise ValueError("Active seconds must be positive")
    ended = datetime.now(timezone.utc)
    record.update(
        status="submitted",
        ended_utc=ended.isoformat(),
        wall_seconds=(
            ended - datetime.fromisoformat(record["started_utc"])
        ).total_seconds(),
        self_reported_active_seconds=active,
        answers=answers,
        correctness=correct,
        all_correct=all(correct.values()),
    )
    write(path, record)
    print(
        json.dumps(
            {
                "arm": args.arm,
                "all_six_correct": record["all_correct"],
                "active_seconds": active,
                "wall_seconds_includes_communication": record["wall_seconds"],
            }
        )
    )
    records = [args.folder / (arm + "-timing.json") for arm in ("manual", "assisted")]
    if all(
        p.exists() and json.loads(p.read_text())["status"] == "submitted"
        for p in records
    ):
        m, a = [json.loads(p.read_text()) for p in records]
        valid = all(
            r["all_correct"] and r["self_reported_active_seconds"] is not None
            for r in (m, a)
        )
        result = {
            "status": "observed single-participant pilot"
            if valid
            else "incomplete or correctness failed",
            "valid_comparison": valid,
            "manual": m,
            "assisted": a,
            "generalisable_savings_claim": False,
        }
        if valid:
            result["observed_active_seconds_difference"] = (
                m["self_reported_active_seconds"] - a["self_reported_active_seconds"]
            )
            result["observed_percent_difference"] = 100 * (
                1
                - a["self_reported_active_seconds"] / m["self_reported_active_seconds"]
            )
        write(args.folder / "human-study-results.json", result)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("action", choices=["prepare", "start", "submit"])
    p.add_argument("--folder", type=Path, required=True)
    p.add_argument("--project", type=Path)
    p.add_argument("--arm", choices=["manual", "assisted"])
    p.add_argument("--answers", type=Path)
    args = p.parse_args()
    args.folder = args.folder.resolve()
    {"prepare": prepare, "start": start, "submit": submit}[args.action](args)


if __name__ == "__main__":
    main()
