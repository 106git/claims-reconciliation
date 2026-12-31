# Capabilities and deployment work

Status recorded on 4 November 2026. Dated execution records supersede earlier Stage 1 assessments.

| Area | Verified behaviour | Remaining work or constraint |
|---|---|---|
| Local assessment | Ten-stage assessment and native Power BI before/after refresh completed. | Desktop refresh requires observation on each run. Legacy CSV publication is file-by-file; refresh after publication completes. Hashes provide integrity checks, not third-party attestation. |
| Lakehouse | Local Spark/Delta and the 3 November Azure Databricks assessment exercised reconciliation, replay, physical restore, separate identities, reporting denials and failure notifications. | The temporary Azure deployment was removed. Snowflake is an unexecuted candidate. The local Java adapter lacks symlink, sticky-bit and multi-host writer support. |
| Identity | Selectable local personas exercise role rules and separation of duties. | Production authentication, Entra sign-in, verified reviewer identities and centrally protected audit logs are not implemented. |
| Source changes | Append-only HTTP journal, full file scans and operational rebuilds; dbt facts support updates and additions. | Source CDC deletion, arbitrary same-day revisions and distributed exactly-once processing are outside the current implementation. Intentional removal of source entities requires full refresh. |
| Writers | Local CLI, HTTP, correction and reporting paths share a non-blocking OS writer guard released on process death. | The guard is advisory and single-host. Raw SQLite clients and custom transactions must cooperate; distributed coordination remains open. |
| Publication | Opt-in publication validates immutable versions, activates a current pointer atomically and supports verified rollback. | Readers must resolve once and pin a version. Power BI has not adopted the new reader path. Legacy flat CSV and Desktop/Service bindings remain snapshots. dbt models commit separately inside an unpublished candidate. |
| BI and SQL Server | Native LocalDB verification matched seven tables to independent dbt rows, checked reader permissions and rolled back a one-cent discrepancy. Owner-only Service refresh and zero-variance DAX have dated evidence. | SQL Server incremental dbt execution, shared-workspace roles, RLS and multi-user access have not been demonstrated. |
| Financial model | Claim valuations and payment/reversal controls. | General-ledger processing, actuarial reserving, coverage adjudication and real payment integration are outside scope. |
| Capacity | Nine fresh-process HTTP trials passed at 1,200, 12,000 and 120,000 claims, reaching 352,006 Bronze rows. Independent 13-column checks and seven-table parity passed. The corrected 1,201-claim demo retained its existing rows during upgrade. | These are controlled local workloads. SQL Server retains its separate prior 120,000-claim validation; the unchanged adapter was not rerun. Production/cloud capacity and reporting-effort savings are unmeasured. |
| Delivery | Hosted Windows/Ubuntu validation and Spark/Delta/Bicep integration passed for retained commits. Azure Databricks was deployed, exercised and removed. | Cloud releases used manual approval. Automated deployment and the alternative Container Apps proposal remain unimplemented. |

## Supporting records

The 1 December 2026 reporting update uses dbt-core 1.11.17 with sqlparse 0.6.0, resolving the earlier parser restriction without overriding dependency constraints. The [upstream sqlparse advisory](https://github.com/andialbrecht/sqlparse/security/advisories/GHSA-f2ff-p2ww-7p4p) identifies 0.6.0 as patched. The pinned environment passes dependency consistency and advisory checks, Python tests and full/incremental dbt verification, including the one-cent negative control. Reporting still executes trusted repository models; these checks do not approve arbitrary untrusted SQL or a production deployment.

The optional lakehouse requirements also pin pyarrow 21.0.0. The scanner flags [CVE-2026-25087](https://github.com/advisories/GHSA-rgxp-2hwp-jwgg), patched in Arrow 23.0.1. The advisory explicitly states that the affected C++ IPC pre-buffering API is not exposed through Python bindings. No use of that API was found in this repository, so this is an inventory finding rather than a demonstrated vulnerability in the reviewed Python lakehouse path. Historical assessment success alone does not establish dependency security.

## Related documentation

- [Architecture overview](architecture.md)
- [Control centre architecture](control-centre-architecture.md)
- [Five-minute demonstration](five-minute-demonstration.md)
