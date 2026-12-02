# Control centre architecture — release 0.2

## Isolated contractor assessment and native reporting gate

```mermaid
flowchart LR
  CLI[Single assessment command] --> SRC[Synthetic HTTP failure and retry]
  SRC --> O[(Isolated operational SQLite)]
  O --> B[Baseline dbt build and frozen CSVs]
  B --> C[Operator proposal and independent review]
  C --> D[Incremental dbt and corrected CSVs]
  D --> S[Spark exact-row comparison and replay]
  D --> L[Delta migration, alert and restore]
  D --> P[Power BI explicit before and after refresh]
  P --> V[Observed native DAX versus operational SQL controls]
  S --> E[Dated hashed evidence pack]
  L --> E
  V --> E
```

The command also executes access and regression tests. An unsuccessful command records a failed pack. Power BI Desktop is a separate observed gate, never an automatic pass. Published report data is copied locally after validation; the prior reporting warehouse is retained and operational app state is preserved. File-by-file CSV publication requires refreshing Desktop only after the command completes. Frozen historical extracts support replaying the same demonstrated before/after transition without pretending the report is a live cloud connection.

```mermaid
flowchart LR
    J[Customer JSON] --> I[Typed Python ingestion]
    C[Policy CSV] --> I
    A[Paginated claims HTTP API] --> I
    P[Payment JSON ledger] --> I
    I --> B[(SQLite Bronze\ncontent hash + original payload)]
    I --> CP[(Atomic page checkpoints)]
    B --> V[Strict schema, domain and parent controls]
    V --> Q[(Quarantine)]
    Q --> W[Exception workbench\noperator proposal → reviewer decision]
    W --> O[(Approved correction overlays\noriginal Bronze retained)]
    O --> V
    V --> S[(Silver entity revisions)]
    S --> D[Customer + policy SCD2\nclaim and payment facts]
    D --> F[Count + financial gates\natomic operational publication]
    F --> U[Control centre\nclaims, balances, source lineage]
    S --> X[Validated original/effective snapshot]
    B --> X
    X --> R[(DuckDB raw schema)]
    R --> DBT[Actual dbt staging and star models\n2 incremental facts + automated data tests]
    DBT --> E[Reporting CSV exports]
    E --> PQ[Power Query typed imports]
    PQ --> BI[Power BI semantic model\n8 relationships + 12 DAX measures]
    BI --> PBIX[Native PBIX\noverview, claims, drill-through]
    I --> EV[(Persisted execution journal)]
    W --> AU[(Decision audit log)]
    EV --> AN[Live view / recorded event animation]
    AU --> U
```

The operational database and reporting warehouse serve different purposes. SQLite owns durable ingestion and transactionally applied corrections. DuckDB owns the dbt analytical star. Reporting is an explicit validated handoff, not a claim that Power BI automatically updates when an operator clicks Replay.

## Actual dbt dependency graph

`raw.bronze` → four `stg_*` views → `dim_customer`, `dim_policy`, `dim_date`, `dim_claim` → incremental `fact_claim` → incremental `fact_payment` → `mart_claim_balance`. The reporting mart also uses ranking and cumulative window calculations. Built-in not-null, uniqueness, accepted-value and relationship tests sit alongside SQL count, amount, interval and reversal reconciliations.

| Reporting model | Grain / surrogate key | Behaviour |
|---|---|---|
| `dim_customer` | Customer business ID + revision / deterministic hashed key | SCD2 effective intervals and one current row |
| `dim_policy` | Policy business ID + revision / deterministic hashed key | SCD2 effective intervals and one current row |
| `dim_claim` | Claim business ID / deterministic hashed key | Shared claim filter dimension for both facts |
| `dim_date` | Calendar day / YYYYMMDD integer key | Valuation and payment date roles |
| `fact_claim` | Latest accepted claim valuation / hashed claim key | Incremental upsert when source or effective dimension keys change |
| `fact_payment` | Immutable payment or reversal / hashed payment key | Incremental changed-hash processing; signed net amount |
| `mart_claim_balance` | Claim | Liability, paid, outstanding, exception state, exposure rank and cumulative product amount |

Power BI imports the four dimensions and two facts. Each fact has four many-to-one, single-direction relationships to the shared dimensions. Facts are not directly joined in the semantic model, avoiding ambiguous filter paths and payment multiplication. The shared claim dimension drives drill-through. Payment dimensions deliberately follow claim valuation cohort attribution; transaction date remains separate.

## Correction transaction

The `corrections` table stores the proposed effective payload, justification, proposer, reviewer and lifecycle timestamps. Only `applied` overlays participate in model rebuilds. Approval alone does not change reporting. Replay marks the overlay applied and builds the complete operational models inside the same SQLite transaction; any validation/reconciliation failure rolls back that status and all model changes. A failure audit event is then committed separately. Repeated successful replay returns the existing published result rather than applying twice.

The original source's raw ID, canonical payload and SHA-256 digest never change. Claim trace shows original content and correction history alongside effective facts. This is traceability, not cryptographic protection from a database administrator.

## Runtime and presentation

The control centre exposes fixed parameterised queries and paginated search. Its one writer lock serialises demo jobs and correction actions inside one server process. Read endpoints use a read-only SQLite connection and explicit read transaction for a consistent snapshot. State-changing endpoints require a local session token, expected host, same-origin browser requests and a permitted demo role. No CORS permission is emitted.

Animation reads the persisted `pipeline_events` journal. A synthetic journal demonstration explicitly rewinds only the claims cursor, with an audit event, then exercises real HTTP page processing and deduplication. Recovery deliberately fails after a page commit and resumes; retry injects two real HTTP 503 responses. Replay controls animate recorded events and never issue business writes.

## Optimisation evidence

The payment bank-reference validation query uses a partial expression index on `silver(json_extract(payload,'$.reference')) WHERE source='payments'`. An isolated in-memory database copy measures the identical query before and after that index. The saved plan changes from a source-only lookup to an expression-key lookup; identical result sets are asserted. Timing is a fixture micro-experiment only. See `evidence/reporting-build.json` for exact plans, query, parameter, repetition count and observed duration.

SQLite publication is atomic; a multi-model dbt build is not globally atomic. The export script refuses to proceed on a failed dbt build, but production serving would require versioned schemas plus a published-manifest switch. No such cloud implementation is claimed.
