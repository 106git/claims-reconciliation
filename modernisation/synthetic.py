"""Deterministic source fixtures. No real people, customers, or insurance records."""

import csv
import json
from pathlib import Path
from typing import Any


def generate(root: Path, wave: int = 1) -> None:
    root.mkdir(parents=True, exist_ok=True)
    customers = [
        {"customer_id": f"CUS-{i:03}", "revision": 1, "effective_at": "2026-01-01",
         "name": f"Synthetic Member {i:03}", "state": ["NSW", "QLD", "VIC"][i % 3]}
        for i in range(1, 13)
    ]
    if wave == 2:
        customers.append({**customers[0], "revision": 2, "effective_at": "2026-02-01", "state": "NSW"})
    customers.append(customers[2].copy())
    customers.append({"customer_id": "CUS-BAD", "revision": 1, "effective_at": "2026-01-01",
                      "name": "Invalid synthetic member", "state": "XX"})
    (root / "customers.json").write_text(json.dumps(customers, indent=2), encoding="utf-8")
    policies = [
        {"policy_id": f"POL-{i:03}", "customer_id": f"CUS-{i:03}", "revision": 1,
         "effective_at": "2026-01-01", "product": ["Motor", "Home"][i % 2],
         "premium_cents": 100000 + i * 5000}
        for i in range(1, 13)
    ]
    policies.append({**policies[0], "policy_id": "POL-BAD", "customer_id": "CUS-999"})
    with (root / "policies.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(policies[0]))
        writer.writeheader()
        writer.writerows(policies)
    claims: list[dict[str, Any]] = [
        {"claim_id": f"CLM-{i:03}", "policy_id": f"POL-{i:03}", "revision": 1,
         "effective_at": "2026-01-15", "status": "open", "incurred_cents": i * 10000}
        for i in range(1, 13)
    ]
    claims.extend([
        claims[0].copy(),
        {**claims[1], "claim_id": "CLM-NEG", "incurred_cents": -1},
        {**claims[1], "claim_id": "CLM-ORPHAN", "policy_id": "POL-999"},
    ])
    if wave == 2:
        claims.extend([
            {**claims[0], "revision": 2, "effective_at": "2026-02-02", "status": "closed",
             "incurred_cents": 15000},
            {**claims[1], "claim_id": "CLM-013", "effective_at": "2026-02-03",
             "incurred_cents": 25000},
        ])
    (root / "claims.json").write_text(json.dumps(claims, indent=2), encoding="utf-8")

