-- Meridian: isolated SQL Server assessment only. Not a production deployment.
SET NOCOUNT ON;
SET XACT_ABORT ON;
IF SCHEMA_ID('raw') IS NULL EXEC('CREATE SCHEMA raw');
IF SCHEMA_ID('analytics') IS NULL EXEC('CREATE SCHEMA analytics');
IF OBJECT_ID('raw.bronze') IS NULL
CREATE TABLE raw.bronze (
 raw_id bigint NOT NULL PRIMARY KEY, source varchar(20) NOT NULL,
 original_payload nvarchar(max) NOT NULL CHECK(ISJSON(original_payload)=1),
 effective_payload nvarchar(max) NOT NULL CHECK(ISJSON(effective_payload)=1),
 accepted bit NOT NULL, rejection_reason nvarchar(2000) NULL, digest varchar(64) NOT NULL
);
GO
CREATE OR ALTER VIEW raw.customers AS
SELECT raw_id,JSON_VALUE(effective_payload,'$.customer_id') customer_id,
 CONVERT(int,JSON_VALUE(effective_payload,'$.revision')) revision,
 CONVERT(date,JSON_VALUE(effective_payload,'$.effective_at')) effective_at,
 JSON_VALUE(effective_payload,'$.name') customer_name,JSON_VALUE(effective_payload,'$.state') state
FROM raw.bronze WHERE source='customers' AND accepted=1;
GO
CREATE OR ALTER VIEW raw.policies AS
SELECT raw_id,JSON_VALUE(effective_payload,'$.policy_id') policy_id,
 JSON_VALUE(effective_payload,'$.customer_id') customer_id,
 CONVERT(int,JSON_VALUE(effective_payload,'$.revision')) revision,
 CONVERT(date,JSON_VALUE(effective_payload,'$.effective_at')) effective_at,
 JSON_VALUE(effective_payload,'$.product') product,
 CONVERT(bigint,JSON_VALUE(effective_payload,'$.premium_cents')) premium_cents
FROM raw.bronze WHERE source='policies' AND accepted=1;
GO
CREATE OR ALTER VIEW raw.claims AS
SELECT raw_id,JSON_VALUE(effective_payload,'$.claim_id') claim_id,
 JSON_VALUE(effective_payload,'$.policy_id') policy_id,
 CONVERT(int,JSON_VALUE(effective_payload,'$.revision')) revision,
 CONVERT(date,JSON_VALUE(effective_payload,'$.effective_at')) effective_at,
 JSON_VALUE(effective_payload,'$.status') status,
 CONVERT(bigint,JSON_VALUE(effective_payload,'$.incurred_cents')) incurred_cents,
 digest
FROM raw.bronze WHERE source='claims' AND accepted=1;
GO
CREATE OR ALTER VIEW raw.payments AS
SELECT raw_id,JSON_VALUE(effective_payload,'$.payment_id') payment_id,
 JSON_VALUE(effective_payload,'$.claim_id') claim_id,
 CONVERT(date,JSON_VALUE(effective_payload,'$.effective_at')) effective_at,
 JSON_VALUE(effective_payload,'$.kind') kind,
 JSON_VALUE(effective_payload,'$.reference') bank_reference,
 JSON_VALUE(effective_payload,'$.reverses_payment_id') reverses_payment_id,
 CONVERT(bigint,JSON_VALUE(effective_payload,'$.amount_cents')) amount_cents,
 digest
FROM raw.bronze WHERE source='payments' AND accepted=1;
GO
