-- REVIEW ONLY. Do not run before target, principals and costs are approved.
-- Proposed isolated catalog: meridian_portfolio. No ORATS objects referenced.
-- Admin first creates the catalog/schemas and managed input/evidence volumes,
-- using the dedicated access connector and dedicated storage container.
-- Replace PIPELINE_APP_ID, REPORTING_APP_ID and UPLOADER with verified identities.

GRANT USE CATALOG ON CATALOG meridian_portfolio TO `PIPELINE_APP_ID`;
GRANT USE CATALOG ON CATALOG meridian_portfolio TO `REPORTING_APP_ID`;
GRANT USE SCHEMA ON SCHEMA meridian_portfolio.work TO `PIPELINE_APP_ID`;
GRANT USE SCHEMA ON SCHEMA meridian_portfolio.backups TO `PIPELINE_APP_ID`;
GRANT USE SCHEMA ON SCHEMA meridian_portfolio.published TO `PIPELINE_APP_ID`;
GRANT CREATE TABLE ON SCHEMA meridian_portfolio.work TO `PIPELINE_APP_ID`;
GRANT CREATE TABLE ON SCHEMA meridian_portfolio.backups TO `PIPELINE_APP_ID`;
GRANT CREATE TABLE ON SCHEMA meridian_portfolio.published TO `PIPELINE_APP_ID`;
GRANT USE SCHEMA ON SCHEMA meridian_portfolio.inputs TO `PIPELINE_APP_ID`;
GRANT READ VOLUME ON VOLUME meridian_portfolio.inputs.handoff TO `PIPELINE_APP_ID`;
GRANT USE SCHEMA ON SCHEMA meridian_portfolio.audit_pipeline TO `PIPELINE_APP_ID`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME meridian_portfolio.audit_pipeline.evidence TO `PIPELINE_APP_ID`;

-- Reporting must resolve the raw/backup identifiers so its failure is an actual
-- data-access denial, not a missing namespace. USE SCHEMA grants no data access.
GRANT USE SCHEMA ON SCHEMA meridian_portfolio.work TO `REPORTING_APP_ID`;
GRANT USE SCHEMA ON SCHEMA meridian_portfolio.backups TO `REPORTING_APP_ID`;
GRANT USE SCHEMA ON SCHEMA meridian_portfolio.published TO `REPORTING_APP_ID`;
GRANT USE SCHEMA ON SCHEMA meridian_portfolio.audit_reporting TO `REPORTING_APP_ID`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME meridian_portfolio.audit_reporting.evidence TO `REPORTING_APP_ID`;
-- After successful assessment creates its fresh output table, the admin grants
-- SELECT only on that table; no MODIFY/INSERT/CREATE TABLE or raw/backup SELECT.
GRANT SELECT ON TABLE meridian_portfolio.published.meridian_assessment_20261103_claims TO `REPORTING_APP_ID`;

-- The approved human uploader gets USE CATALOG/USE SCHEMA plus READ/WRITE VOLUME
-- only on inputs.handoff. No storage keys, PATs or new persistent secrets needed.
-- Existing inherited/group/ownership privileges must be inspected first: omitting
-- a grant here does not revoke access already inherited elsewhere.
