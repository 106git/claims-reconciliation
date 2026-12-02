# Architecture and data contracts

**Historical Stage 1 design.** The current release adds policy SCD2, payments, correction orchestration, actual dbt and Power BI. See [the current architecture](control-centre-architecture.md) for the implemented 0.2 platform. The details below describe the original small exercise.

```mermaid
flowchart LR
    J[Customer JSON snapshot] --> I[Python ingestion]
    C[Policy CSV snapshot] --> I
    A[Local claims HTTP API\nappend-only paginated journal] --> I
    I -->|one transaction per API page| B[(Bronze unique payload journal)]
    I -->|same page transaction| CP[(API offset checkpoint)]
    B --> V[Strict schema and domain validation\nparent lookup and revision ordering]
    V --> Q[(Quarantine with raw lineage)]
    V --> S[(Silver entity revisions)]
    S --> D[SQL customer SCD2\ncurrent policy dimension]
    D --> F[Latest claim valuation fact\nas-of customer key]
    F --> G[Gold state/status aggregates]
    B --> R[Count reconciliation]
    S --> R
    Q --> R
    S --> M[Latest valuation count and amount gate]
    F --> M
    G --> H[Read-only analytics HTTP service]
    R --> H
    Q --> H
    RUN[(Run status and errors)] --> H
    I --> RUN
    M --> P[Commit or rollback model publication]
```

All persistence is in one local SQLite database. Silver, quarantine and Gold view replacement happen in a single transaction. SQL is the locally runnable dbt equivalent: checked-in model definitions, ordered dependencies, automated checks and an atomic publication gate. It does not claim dbt adapter or dbt manifest compatibility. SQLite was chosen to make assessment reproducible without external services.

## Sources and identities

Customer `CUS-nnn` → policy `POL-nnn` → claim `CLM-nnn`. Names are explicitly synthetic. Currency is AUD represented by integer cents; monetary totals never depend on floating-point arithmetic. There are 12 customer identities, 12 valid policy identities, and 12 initial valid claims. Bad records include an invalid state, missing customer, missing policy and negative incurred amount. Exact customer and claim duplicates are deliberately included.

Wave 2 appends a new customer version (CUS-001, QLD → NSW, effective 2026-02-01), revised claim CLM-001 (10,000 → 15,000 cents, closed, effective 2026-02-02) and new claim CLM-013 (25,000 cents). The claim fixture is a revision journal rather than an API returning only current state. `effective_at` is the business-effective valuation date, not loss date or ingestion time.

## Layer contracts

| Object | Grain/key | Meaning |
|---|---|---|
| `bronze` | source + SHA-256 of canonical parsed payload | Immutable unique raw content, original parsed field values, UTC ingestion timestamp |
| `checkpoints` | source | Next committed API offset, updated atomically with page records |
| `silver` | source + entity ID + revision | Valid historical entity versions, normalised integer fields, Bronze raw ID lineage |
| `quarantine` | Bronze raw ID | Current validation rejection reason; re-evaluated on replay |
| `dim_customer` | customer ID + revision | Type 2 effective intervals `[valid_from, valid_to)` and current flag |
| `dim_policy` | policy ID | Latest valid policy version and premium; historical revisions remain in Silver |
| `fact_claim` | claim ID | Latest accepted valuation, with customer history joined at valuation date |
| `gold_operations` | state + status | Current claim count and incurred valuation; revisions are not double-counted |
| `reconciliation` | source | Unique Bronze count = accepted versions + quarantined records |
| `runs` | generated run ID | Start/end UTC, status and failure reason |

Bronze is record-level canonical JSON, not an exact byte archive of CSV files or HTTP responses. Deduplication excludes repeated delivery counts; 42 baseline delivered source rows become 40 unique payloads. CSV string integers remain strings in Bronze and become integers in Silver.

Field sets are exact: additive or missing record fields go to quarantine. Unexpected API envelope versions or malformed pagination fail the run without advancing that page. Dates must be canonical YYYY-MM-DD. Required strings, enum domains, integer types, positive revisions, nonnegative money and effective parent existence are checked. Boolean and fractional values cannot become integer amounts.

Same-key conflicting revisions use the first accepted version; the conflicting record is quarantined for human resolution. Revisions must increase with strictly increasing business dates. This intentionally disallows multiple revisions on the same day. Parent entities are processed before child entities. A late-arriving parent can make a previously rejected child valid on the next model rebuild.

## Recovery and operational guarantees

- API has a stable append-only offset contract while ingestion is running. Three bounded attempts with exponential delays are used for 429, selected 5xx, network and timeout errors. Other HTTP failures are terminal. Timeout is five seconds per request. This local fixture does not implement Retry-After or jitter.
- A crash before page commit leaves both records and cursor uncommitted. A crash after commit resumes at the next offset. Replay from zero remains idempotent through source/content uniqueness.
- File snapshots are rescanned and content-deduplicated; API extraction is incremental. Silver and Gold are deterministic full rebuilds from retained Bronze, which simplifies recovery and late-parent handling for the local scale.
- A model failure leaves the prior published facts and dimensions intact. Bronze and checkpoints already committed remain available for retry. Bronze reconciliation may show pending unexplained rows until publication succeeds; this is operational evidence, not a financial Gold total.
- Latest Silver claim counts and integer monetary totals must equal Gold facts. Missing or multiplying joins block publication. Counts also reconcile every unique Bronze record to acceptance or rejection.
- A hard process kill can leave a run marked `running`; page durability still supports rerun. Terminal failures caught by Python are marked `failed`. Run-table stale-state automation is deferred.
- One ingestion writer is the supported operating mode. A normal SQLite transaction protects publication; distributed orchestration and multi-writer exactly-once processing are not claimed.

The interface performs parameter-free fixed queries, uses read-only SQLite, escapes displayed values via DOM `textContent`, and binds to 127.0.0.1. It is a local assessment tool, without authentication or internet deployment hardening.
