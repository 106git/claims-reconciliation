-- Native Snowflake SQL candidate. Parsed locally; NOT executed on Snowflake.
-- Prerequisite: RAW.BRONZE(raw_id NUMBER, source VARCHAR, effective_payload VARIANT,
-- accepted BOOLEAN, digest VARCHAR), populated from the validated synthetic handoff.
-- Run inside a dedicated, approved database/schema under its deployment owner role.
CREATE SCHEMA IF NOT EXISTS ANALYTICS;

CREATE OR REPLACE TABLE ANALYTICS.DIM_CUSTOMER AS
WITH versions AS (
 SELECT raw_id, effective_payload:customer_id::VARCHAR AS customer_id,
        effective_payload:revision::NUMBER AS revision,
        effective_payload:name::VARCHAR AS customer_name,
        effective_payload:state::VARCHAR AS state,
        effective_payload:effective_at::DATE AS valid_from
 FROM RAW.BRONZE WHERE source='customers' AND accepted
), history AS (
 SELECT *, LEAD(valid_from) OVER (PARTITION BY customer_id ORDER BY revision) AS valid_to
 FROM versions
)
SELECT SHA2(customer_id || ':' || revision::VARCHAR, 256) AS customer_key, *,
       valid_to IS NULL AS is_current
FROM history;

CREATE OR REPLACE TABLE ANALYTICS.DIM_POLICY AS
WITH versions AS (
 SELECT raw_id, effective_payload:policy_id::VARCHAR AS policy_id,
        effective_payload:customer_id::VARCHAR AS customer_id,
        effective_payload:revision::NUMBER AS revision,
        effective_payload:product::VARCHAR AS product,
        effective_payload:effective_at::DATE AS valid_from
 FROM RAW.BRONZE WHERE source='policies' AND accepted
)
SELECT SHA2(policy_id || ':' || revision::VARCHAR, 256) AS policy_key, *,
       LEAD(valid_from) OVER (PARTITION BY policy_id ORDER BY revision) AS valid_to
FROM versions;

CREATE OR REPLACE TABLE ANALYTICS.FACT_CLAIM AS
WITH latest AS (
 SELECT raw_id, SHA2(TO_JSON(effective_payload),256) AS digest, effective_payload:claim_id::VARCHAR AS claim_id,
        effective_payload:policy_id::VARCHAR AS policy_id,
        effective_payload:revision::NUMBER AS revision,
        effective_payload:effective_at::DATE AS valuation_date,
        effective_payload:incurred_cents::NUMBER(38,0) AS incurred_cents
 FROM RAW.BRONZE WHERE source='claims' AND accepted
 QUALIFY ROW_NUMBER() OVER (PARTITION BY claim_id ORDER BY revision DESC, raw_id DESC)=1
)
SELECT SHA2(c.claim_id,256) AS claim_key, c.*, p.policy_key, d.customer_key, d.state
FROM latest c
JOIN ANALYTICS.DIM_POLICY p ON c.policy_id=p.policy_id AND c.valuation_date>=p.valid_from
 AND (p.valid_to IS NULL OR c.valuation_date<p.valid_to)
JOIN ANALYTICS.DIM_CUSTOMER d ON p.customer_id=d.customer_id AND c.valuation_date>=d.valid_from
 AND (d.valid_to IS NULL OR c.valuation_date<d.valid_to);

-- Exact count + amount comparison to detect temporal joins dropping or multiplying rows.
WITH source_latest AS (
 SELECT effective_payload:claim_id::VARCHAR AS claim_id,
        effective_payload:incurred_cents::NUMBER(38,0) AS incurred_cents
 FROM RAW.BRONZE WHERE source='claims' AND accepted
 QUALIFY ROW_NUMBER() OVER(PARTITION BY claim_id ORDER BY effective_payload:revision::NUMBER DESC)=1
)
SELECT 'source' AS layer, COUNT(*) AS claims, SUM(incurred_cents) AS incurred_cents FROM source_latest
UNION ALL
SELECT 'warehouse', COUNT(*), SUM(incurred_cents) FROM ANALYTICS.FACT_CLAIM;

-- Incremental candidate: precondition STAGING.FACT_CLAIM has exactly one row per claim_key.
MERGE INTO ANALYTICS.FACT_CLAIM t USING STAGING.FACT_CLAIM s ON t.claim_key=s.claim_key
WHEN MATCHED AND (t.digest<>s.digest OR t.policy_key<>s.policy_key OR t.customer_key<>s.customer_key
                 OR t.state<>s.state) THEN UPDATE SET
 revision=s.revision, incurred_cents=s.incurred_cents, digest=s.digest,
 valuation_date=s.valuation_date, policy_key=s.policy_key, customer_key=s.customer_key, state=s.state,
 raw_id=s.raw_id, policy_id=s.policy_id
WHEN NOT MATCHED THEN INSERT
 (claim_key,raw_id,digest,claim_id,policy_id,revision,valuation_date,incurred_cents,policy_key,customer_key,state)
 VALUES(s.claim_key,s.raw_id,s.digest,s.claim_id,s.policy_id,s.revision,s.valuation_date,s.incurred_cents,
        s.policy_key,s.customer_key,s.state);
