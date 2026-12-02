-- Customer and policy history, claim valuations and ingestion reconciliation.
-- pipeline.drop_publication_objects owns replacement in the caller transaction.
CREATE TABLE dim_customer AS
SELECT entity_id AS customer_id, revision, entity_id || ':' || revision AS customer_key,
       effective_at AS valid_from,
       lead(effective_at) OVER (PARTITION BY entity_id ORDER BY effective_at, revision) AS valid_to,
       CASE WHEN row_number() OVER (PARTITION BY entity_id ORDER BY effective_at DESC, revision DESC)=1
            THEN 1 ELSE 0 END AS is_current,
       json_extract(payload, '$.name') AS name, json_extract(payload, '$.state') AS state
FROM silver WHERE source='customers';
CREATE INDEX customer_history_lookup ON dim_customer(customer_id,valid_from);
CREATE TABLE dim_policy AS
SELECT entity_id AS policy_id, revision, entity_id || ':' || revision AS policy_key,
       json_extract(payload, '$.customer_id') AS customer_id,
       json_extract(payload, '$.product') AS product,
       json_extract(payload, '$.premium_cents') AS premium_cents, raw_id,
       effective_at AS valid_from,
       lead(effective_at) OVER (PARTITION BY entity_id ORDER BY effective_at, revision) AS valid_to,
       CASE WHEN row_number() OVER (PARTITION BY entity_id ORDER BY effective_at DESC, revision DESC)=1
            THEN 1 ELSE 0 END AS is_current
FROM silver WHERE source='policies';
CREATE INDEX policy_history_lookup ON dim_policy(policy_id,valid_from);
CREATE VIEW fact_claim AS
SELECT s.entity_id AS claim_id, s.revision, s.effective_at AS valuation_date,
       json_extract(s.payload, '$.policy_id') AS policy_id, p.policy_key, p.product,
       d.customer_key, d.customer_id, d.name AS customer_name, d.state, s.raw_id,
       json_extract(s.payload, '$.status') AS status,
       json_extract(s.payload, '$.incurred_cents') AS incurred_cents
FROM silver s JOIN dim_policy p ON p.policy_id=json_extract(s.payload, '$.policy_id')
 AND s.effective_at>=p.valid_from AND (p.valid_to IS NULL OR s.effective_at<p.valid_to)
JOIN dim_customer d ON d.customer_id=p.customer_id
 AND s.effective_at>=d.valid_from AND (d.valid_to IS NULL OR s.effective_at<d.valid_to)
WHERE s.source='claims' AND s.revision=(
    SELECT max(revision) FROM silver t WHERE t.source=s.source AND t.entity_id=s.entity_id);
CREATE VIEW gold_operations AS
SELECT state, status, count(*) AS claim_count, sum(incurred_cents) AS incurred_cents
FROM fact_claim GROUP BY state,status;
CREATE VIEW reconciliation AS
SELECT b.source, count(*) AS bronze_count,
       sum(CASE WHEN q.raw_id IS NOT NULL THEN 1 ELSE 0 END) AS rejected_count,
       sum(CASE WHEN s.raw_id IS NOT NULL THEN 1 ELSE 0 END) AS accepted_count,
       count(*) - count(q.raw_id) - count(s.raw_id) AS unexplained_count
FROM bronze b LEFT JOIN quarantine q USING(raw_id) LEFT JOIN silver s USING(raw_id)
GROUP BY b.source;
