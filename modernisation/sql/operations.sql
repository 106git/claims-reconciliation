-- Payment ledger and claim balances over the Gold claim model.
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
CREATE TABLE report_payment_totals AS SELECT claim_id,sum(net_cents) AS net_paid_cents FROM fact_payment GROUP BY claim_id;
CREATE UNIQUE INDEX payment_claim_lookup ON report_payment_totals(claim_id);
CREATE VIEW claim_balances AS
SELECT f.*, coalesce(p.net_paid_cents,0) AS net_paid_cents,
       f.incurred_cents-coalesce(p.net_paid_cents,0) AS outstanding_cents,
       CASE WHEN coalesce(p.net_paid_cents,0)>f.incurred_cents THEN 'overpaid'
            WHEN f.status='closed' AND f.incurred_cents!=coalesce(p.net_paid_cents,0) THEN 'closed_unsettled'
            ELSE 'balanced' END AS financial_status
FROM fact_claim f LEFT JOIN report_payment_totals p USING(claim_id);
CREATE VIEW gold_finance AS
SELECT count(*) AS claims, coalesce(sum(incurred_cents),0) AS incurred_cents,
       coalesce(sum(net_paid_cents),0) AS net_paid_cents,
       coalesce(sum(outstanding_cents),0) AS outstanding_cents,
       coalesce(sum(CASE WHEN financial_status!='balanced' THEN 1 ELSE 0 END),0) AS financial_exceptions
FROM claim_balances;
