DROP VIEW IF EXISTS gold_finance;
DROP VIEW IF EXISTS claim_balances;
DROP VIEW IF EXISTS fact_payment;
DROP VIEW IF EXISTS fact_claim;
DROP VIEW IF EXISTS dim_policy;
CREATE VIEW dim_policy AS
SELECT entity_id AS policy_id, revision, entity_id || ':' || revision AS policy_key,
       json_extract(payload, '$.customer_id') AS customer_id,
       json_extract(payload, '$.product') AS product,
       json_extract(payload, '$.premium_cents') AS premium_cents, raw_id,
       effective_at AS valid_from,
       lead(effective_at) OVER (PARTITION BY entity_id ORDER BY effective_at, revision) AS valid_to,
       CASE WHEN row_number() OVER (PARTITION BY entity_id ORDER BY effective_at DESC, revision DESC)=1
            THEN 1 ELSE 0 END AS is_current
FROM silver WHERE source='policies';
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
CREATE VIEW fact_payment AS
SELECT entity_id AS payment_id, json_extract(payload,'$.claim_id') AS claim_id,
       effective_at AS payment_date, json_extract(payload,'$.kind') AS kind,
       json_extract(payload,'$.reference') AS reference,
       json_extract(payload,'$.reverses_payment_id') AS reverses_payment_id,
       json_extract(payload,'$.amount_cents') AS amount_cents,
       CASE WHEN json_extract(payload,'$.kind')='reversal' THEN -1 ELSE 1 END
       * json_extract(payload,'$.amount_cents') AS net_cents, raw_id
FROM silver s WHERE source='payments' AND revision=(
    SELECT max(revision) FROM silver t WHERE t.source=s.source AND t.entity_id=s.entity_id);
CREATE VIEW claim_balances AS
SELECT f.*, coalesce(p.net_paid_cents,0) AS net_paid_cents,
       f.incurred_cents-coalesce(p.net_paid_cents,0) AS outstanding_cents,
       CASE WHEN coalesce(p.net_paid_cents,0)>f.incurred_cents THEN 'overpaid'
            WHEN f.status='closed' AND f.incurred_cents!=coalesce(p.net_paid_cents,0) THEN 'closed_unsettled'
            ELSE 'balanced' END AS financial_status
FROM fact_claim f LEFT JOIN (
    SELECT claim_id,sum(net_cents) AS net_paid_cents FROM fact_payment GROUP BY claim_id
) p USING(claim_id);
CREATE VIEW gold_finance AS
SELECT count(*) AS claims, coalesce(sum(incurred_cents),0) AS incurred_cents,
       coalesce(sum(net_paid_cents),0) AS net_paid_cents,
       coalesce(sum(outstanding_cents),0) AS outstanding_cents,
       coalesce(sum(CASE WHEN financial_status!='balanced' THEN 1 ELSE 0 END),0) AS financial_exceptions
FROM claim_balances;
