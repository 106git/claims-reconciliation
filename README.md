# Insurance claims reconciliation

Joins customer, policy, claim and payment records in a local warehouse. It preserves source payloads, quarantines invalid records, validates payments and reconciles claim counts and financial totals before publishing reporting models.

## Local execution

The control centre uses Python 3.12+ and the standard library. From the repository root:

```sh
python -m modernisation control
```

Open `http://127.0.0.1:8088`. The first launch creates a demonstration database under `data/control-centre/`. [The walkthrough](docs/five-minute-demonstration.md) covers corrections, replay and evidence inspection.

For the dbt/DuckDB reporting path and complete Python checks, use Python 3.12, matching CI. On Windows:

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements-lock.txt
.\.venv\Scripts\python -m unittest discover -s tests -v
.\.venv\Scripts\python -m ruff check .
.\.venv\Scripts\python -m mypy modernisation
```

On other platforms use `.venv/bin/python`. Spark/Delta, SQL Server, Azure Databricks and Power BI have separate prerequisites; the lock above does not configure those services. See [CI](.github/workflows/validate.yml) for the local pipeline and reporting commands.

## External CSV ingestion

[`modernisation/adapters.py`](modernisation/adapters.py) maps messy flat external CSV extracts (formatted currency strings such as `$1,250.50`, mixed Australian/ISO date formats, case/whitespace drift and duplicate rows) into the canonical `customers.json`, `policies.csv` and `claims.json` source contract—while letting genuine domain violations flow through to Bronze → Silver quarantine:

```sh
python -m modernisation adapt --input examples/sample_claims_feed.csv --root data/external-staged --execute
```

Any external or anonymised client CSV matching the documented columns can be adapted and reconciled using the same command.

## Data flow and constraints

[`modernisation/pipeline.py`](modernisation/pipeline.py) reads JSON/CSV snapshots and a paginated HTTP claims journal. Each claims page and cursor commit together. Payload hashes make landing replay-safe. Validation rebuilds accepted records and quarantine, then SQL creates effective-dated customer/policy dimensions, claim facts and payment balances within the publication transaction.

Amounts use integer cents. Reversals must offset an original payment on the same claim; duplicate references and repeated reversals are rejected. Corrections preserve original payloads and require separate local proposer/reviewer personas. These personas exercise role rules; they do not authenticate real users.

[`scripts/reporting.py`](scripts/reporting.py) transfers a consistent source snapshot into DuckDB and runs the [dbt models](reporting/models). [`scripts/publication.py`](scripts/publication.py) can validate an immutable reporting version before atomically activating its pointer. Power BI's existing flat CSV imports have not adopted that version-pinning protocol.

Ingestion is incremental for the append-only claims journal; file inputs are rescanned and operational models rebuilt. This is not general CDC or distributed exactly-once processing. The writer guard coordinates cooperating processes on one host. Production identity, source deletions and multi-host writers remain outside scope. [Current gaps](docs/current-gaps.md) records the detailed boundaries.

## Release scope

The repository contains the local application, external CSV adapter, generated fixtures, SQL and dbt models, and validation tools. Power BI project files and retained deployment receipts are excluded from this source distribution. Cloud templates and adapter checks are provided for technical inspection. The local validation workflow does not deploy to a cloud account. See [LICENSE](LICENSE) for evaluation and review terms.
