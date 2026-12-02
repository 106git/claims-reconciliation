# Infrastructure execution status

The separately approved [Azure Databricks assessment](../docs/azure-databricks-assessment.md) was executed and removed. The Container Apps foundation below remains an unexecuted alternative.

`main.bicep` compiled with official Bicep CLI 0.47.16. The compiler output is `evidence/bicep-compiled.json`; compiler version is in `evidence/bicep-build.txt`. Compilation is not Azure what-if, deployment, image execution, cloud access verification or alert delivery.

The batch foundation defines HNS-enabled private Blob containers, TLS 1.2+, disabled public blob access/shared-key authentication, managed identity, identity-based registry pull, a manual Container Apps job, bounded Log Analytics ingestion and a disabled-by-default alert/action group. No web ingress is defined. Storage's network endpoint is public with identity authorization; private networking is not claimed. The pipeline identity has Blob Data Contributor on this dedicated account and AcrPull on this dedicated registry. Serving workloads require separate reader identities and narrower container scopes.

This HNS design uses soft deletion and does not enable Azure Blob versioning. Delta transaction versions are different from Blob versions. Cloud backup retention, immutability and restoration remain deployment work; this supersedes those details in the original non-HNS storage inventory.

```powershell
bicep build infra/main.bicep --outfile artifacts/main.arm.json
```

Compilation needs no login. Before deployment, obtain approval for subscription, dedicated resource group, Australia East, identities, costs and image publication. Run what-if and Azure Policy validation. `imageDigest` must be a reviewed `sha256:...` image in the created registry. The image and cloud storage adapter are not supplied as a supposedly working deployment. Do not execute the manual job before they are ready.

Live acceptance still requires:

- A hardened job image, Blob lease renewal, versioned snapshots and an atomic ETag manifest switch.
- Observed allow/deny tests using actual pipeline and reporting identities, including denied raw access and denied reporting writes.
- An injected reconciliation failure reaching Log Analytics, successful scheduled-query evaluation and notification to an approved recipient. Alert enablement is opt-in. Verify the actual console-log schema before enabling the candidate KQL rule.
- A backup restored into a new cloud prefix, full-row/financial verification and safe manifest publication. The local restore is not an Azure restore test.
- Recorded deployment IDs, job execution history, image digest, principals, alert results and a reviewed teardown/retention procedure.

The prior AUD 10â€“20/month planning allowance is for the original small demonstration assumptions. It is not a quote for Databricks, Snowflake, Power BI Service, private endpoints or additional alert rules. Re-price the selected deployment before approval. No Container Apps resources or charges were created by this candidate; Databricks assessment costs and teardown are recorded separately.

References: [Container Apps jobs schema](https://learn.microsoft.com/en-us/azure/templates/microsoft.app/jobs), [scheduled query rules schema](https://learn.microsoft.com/en-us/azure/templates/microsoft.insights/scheduledqueryrules), [official Bicep compiler](https://github.com/MicrosoftDocs/azure-docs/blob/main/articles/azure-resource-manager/bicep/install.md).
