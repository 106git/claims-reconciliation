"""External flat-CSV adapter mapping client-format extracts to canonical pipeline sources."""

from __future__ import annotations

import csv
import json
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Any

REQUIRED_COLUMNS = frozenset({
    "customer_id",
    "customer_name",
    "state",
    "policy_id",
    "product",
    "annual_premium",
    "policy_effective_date",
    "claim_id",
    "claim_status",
    "incurred_amount",
    "claim_date",
})

DATE_FORMATS = ("%Y-%m-%d", "%d/%m/%Y", "%Y/%m/%d", "%d-%m-%Y")


def parse_currency_cents(raw: str) -> int:
    """Convert a formatted currency string (e.g. '$1,250.50' or '-$50.00') into integer cents."""
    cleaned = raw.strip().replace("$", "").replace(",", "").replace(" ", "")
    if not cleaned:
        raise ValueError("currency value is empty")
    try:
        amount = Decimal(cleaned)
    except InvalidOperation as error:
        raise ValueError(f"invalid currency amount: {raw!r}") from error
    cents = (amount * Decimal("100")).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    return int(cents)


def normalise_date(raw: str) -> str:
    """Normalise common Australian/ISO date strings into canonical YYYY-MM-DD."""
    cleaned = raw.strip()
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(cleaned, fmt).date().isoformat()
        except ValueError:
            continue
    return cleaned


def normalise_product(raw: str) -> str:
    cleaned = raw.strip().lower()
    if cleaned == "motor":
        return "Motor"
    if cleaned == "home":
        return "Home"
    return raw.strip()


def adapt_external_csv(csv_path: Path, output_root: Path) -> dict[str, Any]:
    """Stage a messy external flat CSV into canonical customers/policies/claims files.

    Whitespace, case, currency strings and common date formats are normalised cleanly, while
    domain rule violations (invalid states, negative incurred amounts, missing parents) are
    intentionally preserved so the downstream Bronze -> Silver quarantine handles and reports them.
    """
    output_root.mkdir(parents=True, exist_ok=True)
    customers: list[dict[str, Any]] = []
    policies: list[dict[str, Any]] = []
    claims: list[dict[str, Any]] = []
    rows_read = 0

    with csv_path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None or not REQUIRED_COLUMNS.issubset(set(reader.fieldnames)):
            missing = sorted(REQUIRED_COLUMNS - set(reader.fieldnames or ()))
            raise ValueError(f"External CSV missing required columns: {missing}")

        for row in reader:
            rows_read += 1
            revision = int((row.get("revision") or "1").strip())
            customer_id = row["customer_id"].strip()
            policy_id = row["policy_id"].strip()
            claim_id = row["claim_id"].strip()
            policy_date = normalise_date(row["policy_effective_date"])
            claim_date = normalise_date(row["claim_date"])
            premium_cents = parse_currency_cents(row["annual_premium"])
            incurred_cents = parse_currency_cents(row["incurred_amount"])

            customers.append({
                "customer_id": customer_id,
                "revision": revision,
                "effective_at": policy_date,
                "name": " ".join(row["customer_name"].split()),
                "state": row["state"].strip().upper(),
            })
            policies.append({
                "policy_id": policy_id,
                "customer_id": customer_id,
                "revision": revision,
                "effective_at": policy_date,
                "product": normalise_product(row["product"]),
                "premium_cents": premium_cents,
            })
            claims.append({
                "claim_id": claim_id,
                "policy_id": policy_id,
                "revision": revision,
                "effective_at": claim_date,
                "status": row["claim_status"].strip().lower(),
                "incurred_cents": incurred_cents,
            })

    (output_root / "customers.json").write_text(json.dumps(customers, indent=2), encoding="utf-8")
    policy_fields = ["policy_id", "customer_id", "revision", "effective_at", "product", "premium_cents"]
    with (output_root / "policies.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=policy_fields)
        writer.writeheader()
        writer.writerows(policies)
    (output_root / "claims.json").write_text(json.dumps(claims, indent=2), encoding="utf-8")

    manifest: dict[str, Any] = {
        "source_csv": str(csv_path),
        "output_root": str(output_root),
        "rows_read": rows_read,
        "staged_customers": len(customers),
        "staged_policies": len(policies),
        "staged_claims": len(claims),
    }
    (output_root / "adapter_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest
