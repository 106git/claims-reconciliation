"""Larger, deterministic operational casebook; all identities and transactions are fictional."""

import csv
import json
from pathlib import Path
from typing import Any


def generate_operations(root: Path, claim_count: int = 1200) -> None:
    if claim_count < 40:
        raise ValueError("Operational fixture needs at least 40 claims")
    root.mkdir(parents=True, exist_ok=True)
    given = ["Avery", "Jordan", "Morgan", "Taylor", "Casey", "Riley", "Alex", "Jamie"]
    surnames = ["Carter", "Nguyen", "Patel", "Wilson", "Chen", "Williams", "Singh", "Brown"]
    states = ["NSW", "QLD", "VIC", "WA", "SA", "ACT"]
    customer_count = (claim_count + 2) // 3
    policy_count = (claim_count + 1) // 2
    customers: list[dict[str, Any]] = [
        {"customer_id": f"CUS-{i:05}", "revision": 1, "effective_at": "2026-01-01",
         "name": f"{given[i % 8]} {surnames[(i // 8) % 8]} · Synthetic {i:04}", "state": states[i % 6]}
        for i in range(1, customer_count + 1)
    ]
    customers.extend([{**customers[i], "revision": 2, "effective_at": "2026-02-01",
                       "state": states[(i + 2) % 6]} for i in range(0, customer_count, 20)])
    policies: list[dict[str, Any]] = [
        {"policy_id": f"POL-{i:05}", "customer_id": f"CUS-{(i - 1) % customer_count + 1:05}",
         "revision": 1, "effective_at": "2026-01-01", "product": ["Motor", "Home"][i % 2],
         "premium_cents": 80000 + (i * 137) % 240000}
        for i in range(1, policy_count + 1)
    ]
    policies.extend([{**policies[i], "revision": 2, "effective_at": "2026-02-01",
                      "premium_cents": policies[i]["premium_cents"] + 12000}
                     for i in range(0, policy_count, 25)])
    claims: list[dict[str, Any]] = [
        {"claim_id": f"CLM-{i:05}", "policy_id": f"POL-{(i - 1) % policy_count + 1:05}",
         "revision": 1, "effective_at": f"2026-01-{10 + i % 18:02}",
         "status": "closed" if i % 5 == 0 else "open", "incurred_cents": 50000 + (i * 7919) % 1950000}
        for i in range(1, claim_count + 1)
    ]
    claims.extend([{**claims[i], "revision": 2, "effective_at": "2026-02-15",
                    "incurred_cents": claims[i]["incurred_cents"] + 25000}
                   for i in range(0, claim_count, 20)])
    payments: list[dict[str, Any]] = []
    for i, claim in enumerate(claims[:claim_count], 1):
        amount = claim["incurred_cents"] if claim["status"] == "closed" else claim["incurred_cents"] // 3
        if i % 97 == 0:
            amount = claim["incurred_cents"] + 30000
        payment = {"payment_id": f"PAY-{i:05}", "claim_id": claim["claim_id"], "revision": 1,
                   "effective_at": "2026-02-20", "kind": "payment", "amount_cents": amount,
                   "reference": f"BANK-{i:06}", "reverses_payment_id": ""}
        payments.append(payment)
        if i % 75 == 0:
            payments.append({**payment, "payment_id": f"REV-{i:05}", "effective_at": "2026-02-21",
                             "kind": "reversal", "reference": f"REV-BANK-{i:06}",
                             "reverses_payment_id": payment["payment_id"]})
    claims.extend([
        {**claims[0], "claim_id": "CLM-REVIEW-001", "incurred_cents": -125000},
        {**claims[1], "claim_id": "CLM-REVIEW-002", "policy_id": "POL-MISSING"},
        {**claims[2], "claim_id": "CLM-SCHEMA-001", "new_supplier_field": "unexpected"},
        claims[10].copy(),
    ])
    payments.extend([
        {**payments[0], "payment_id": "PAY-DUPLICATE-001"},
        {**payments[1], "payment_id": "PAY-ORPHAN-001", "reference": "BANK-ORPHAN", "claim_id": "CLM-MISSING"},
        {**payments[2], "payment_id": "PAY-REVIEW-001", "reference": "BANK-REVIEW", "amount_cents": -50000},
        payments[5].copy(),
    ])
    customers.append(customers[3].copy())
    (root / "customers.json").write_text(json.dumps(customers), encoding="utf-8")
    (root / "claims.json").write_text(json.dumps(claims), encoding="utf-8")
    (root / "payments.json").write_text(json.dumps(payments), encoding="utf-8")
    with (root / "policies.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(policies[0]))
        writer.writeheader()
        writer.writerows(policies)
