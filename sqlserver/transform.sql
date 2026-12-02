-- A bounded, atomic full-snapshot port. dbt remains the incremental implementation.
-- Staged separately from immutable source; failed reconciliation rolls back publication.
SET NOCOUNT ON;
SET XACT_ABORT ON;
BEGIN TRANSACTION;
DROP TABLE IF EXISTS analytics.mart_claim_balance;
DROP TABLE IF EXISTS analytics.fact_payment;
DROP TABLE IF EXISTS analytics.fact_claim;
DROP TABLE IF EXISTS analytics.dim_claim;
DROP TABLE IF EXISTS analytics.dim_date;
DROP TABLE IF EXISTS analytics.dim_policy;
DROP TABLE IF EXISTS analytics.dim_customer;
SELECT LOWER(CONVERT(varchar(32),HASHBYTES('MD5',CONVERT(varchar(100),CONCAT(customer_id,':',revision))),2)) customer_key,
 customer_id,revision,customer_name,state,raw_id,effective_at valid_from,
 LEAD(effective_at) OVER(PARTITION BY customer_id ORDER BY effective_at,revision) valid_to,
 CONVERT(bit,CASE WHEN ROW_NUMBER() OVER(PARTITION BY customer_id ORDER BY effective_at DESC,revision DESC)=1 THEN 1 ELSE 0 END) is_current
INTO analytics.dim_customer FROM raw.customers;
CREATE UNIQUE CLUSTERED INDEX PK_dim_customer ON analytics.dim_customer(customer_key);
CREATE UNIQUE INDEX UX_customer_version ON analytics.dim_customer(customer_id,revision);
SELECT LOWER(CONVERT(varchar(32),HASHBYTES('MD5',CONVERT(varchar(100),CONCAT(policy_id,':',revision))),2)) policy_key,
 policy_id,customer_id,revision,product,premium_cents,raw_id,effective_at valid_from,
 LEAD(effective_at) OVER(PARTITION BY policy_id ORDER BY effective_at,revision) valid_to,
 CONVERT(bit,CASE WHEN ROW_NUMBER() OVER(PARTITION BY policy_id ORDER BY effective_at DESC,revision DESC)=1 THEN 1 ELSE 0 END) is_current
INTO analytics.dim_policy FROM raw.policies;
CREATE UNIQUE CLUSTERED INDEX PK_dim_policy ON analytics.dim_policy(policy_key);
CREATE UNIQUE INDEX UX_policy_version ON analytics.dim_policy(policy_id,revision);
WITH days AS (SELECT CONVERT(date,'20250101') calendar_date UNION ALL
 SELECT DATEADD(day,1,calendar_date) FROM days WHERE calendar_date<'20271231')
SELECT CONVERT(int,CONVERT(char(8),calendar_date,112)) date_key,calendar_date,
 YEAR(calendar_date) [year],MONTH(calendar_date) month_number,DATENAME(month,calendar_date) month_name,
 DATEPART(quarter,calendar_date) quarter,CONVERT(char(7),calendar_date,126) year_month
INTO analytics.dim_date FROM days OPTION(MAXRECURSION 1100);
CREATE UNIQUE CLUSTERED INDEX PK_dim_date ON analytics.dim_date(date_key);
WITH ranked AS (SELECT *,ROW_NUMBER() OVER(PARTITION BY claim_id ORDER BY revision DESC) latest_rank FROM raw.claims)
SELECT LOWER(CONVERT(varchar(32),HASHBYTES('MD5',CONVERT(varchar(100),claim_id)),2)) claim_key,claim_id,status,revision
INTO analytics.dim_claim FROM ranked WHERE latest_rank=1;
CREATE UNIQUE CLUSTERED INDEX PK_dim_claim ON analytics.dim_claim(claim_key);
WITH ranked AS (SELECT *,ROW_NUMBER() OVER(PARTITION BY claim_id ORDER BY revision DESC) latest_rank FROM raw.claims)
SELECT LOWER(CONVERT(varchar(32),HASHBYTES('MD5',CONVERT(varchar(100),c.claim_id)),2)) claim_key,
 c.claim_id,c.revision,c.status,c.raw_id,p.policy_key,d.customer_key,
 CONVERT(int,CONVERT(char(8),c.effective_at,112)) date_key,c.effective_at valuation_date,c.incurred_cents
INTO analytics.fact_claim FROM ranked c
JOIN analytics.dim_policy p ON c.policy_id=p.policy_id AND c.effective_at>=p.valid_from AND (p.valid_to IS NULL OR c.effective_at<p.valid_to)
JOIN analytics.dim_customer d ON p.customer_id=d.customer_id AND c.effective_at>=d.valid_from AND (d.valid_to IS NULL OR c.effective_at<d.valid_to)
WHERE c.latest_rank=1;
CREATE UNIQUE CLUSTERED INDEX PK_fact_claim ON analytics.fact_claim(claim_key);
CREATE INDEX IX_claim_policy_date ON analytics.fact_claim(policy_key,date_key) INCLUDE(incurred_cents,customer_key);
SELECT LOWER(CONVERT(varchar(32),HASHBYTES('MD5',CONVERT(varchar(100),p.payment_id)),2)) payment_key,
 p.payment_id,c.claim_key,c.claim_id,c.customer_key,c.policy_key,
 CONVERT(int,CONVERT(char(8),p.effective_at,112)) date_key,p.effective_at payment_date,
 p.kind,p.bank_reference,p.reverses_payment_id,p.raw_id,p.amount_cents,
 CASE WHEN p.kind='reversal' THEN -p.amount_cents ELSE p.amount_cents END net_cents
INTO analytics.fact_payment FROM raw.payments p JOIN analytics.fact_claim c ON p.claim_id=c.claim_id;
CREATE UNIQUE CLUSTERED INDEX PK_fact_payment ON analytics.fact_payment(payment_key);
CREATE UNIQUE INDEX UX_payment_bank_reference ON analytics.fact_payment(bank_reference);
CREATE INDEX IX_payment_claim ON analytics.fact_payment(claim_key) INCLUDE(net_cents);
WITH paid AS (SELECT claim_key,SUM(net_cents) net_paid_cents,COUNT(*) payment_count FROM analytics.fact_payment GROUP BY claim_key)
SELECT c.*,d.state,d.customer_name,p.product,p.policy_id,COALESCE(b.net_paid_cents,0) net_paid_cents,
 c.incurred_cents-COALESCE(b.net_paid_cents,0) outstanding_cents,COALESCE(b.payment_count,0) payment_count,
 CASE WHEN COALESCE(b.net_paid_cents,0)>c.incurred_cents THEN 'overpaid'
 WHEN c.status='closed' AND c.incurred_cents<>COALESCE(b.net_paid_cents,0) THEN 'closed_unsettled' ELSE 'balanced' END financial_status,
 DENSE_RANK() OVER(PARTITION BY p.product ORDER BY c.incurred_cents DESC) exposure_rank_in_product,
 SUM(c.incurred_cents) OVER(PARTITION BY p.product ORDER BY c.valuation_date,c.claim_id ROWS UNBOUNDED PRECEDING) cumulative_product_incurred_cents
INTO analytics.mart_claim_balance FROM analytics.fact_claim c
JOIN analytics.dim_customer d ON c.customer_key=d.customer_key
JOIN analytics.dim_policy p ON c.policy_key=p.policy_key LEFT JOIN paid b ON c.claim_key=b.claim_key;
-- Reject lost joins, duplicates and incorrect amounts before COMMIT.
IF (SELECT COUNT(*) FROM analytics.fact_claim)<>(SELECT COUNT(DISTINCT claim_id) FROM raw.claims) THROW 51000,'Claim join/count reconciliation failed',1;
IF (SELECT COUNT(*) FROM analytics.fact_payment)<>(SELECT COUNT(*) FROM raw.payments) THROW 51001,'Payment join/count reconciliation failed',1;
IF EXISTS(SELECT 1 FROM analytics.dim_customer WHERE valid_to<=valid_from) THROW 51002,'Customer interval invalid',1;
IF EXISTS(SELECT 1 FROM analytics.dim_policy WHERE valid_to<=valid_from) THROW 51003,'Policy interval invalid',1;
IF EXISTS(SELECT 1 FROM analytics.fact_claim WHERE incurred_cents<0) THROW 51004,'Negative accepted claim',1;
IF EXISTS(SELECT 1 FROM analytics.mart_claim_balance WHERE incurred_cents-net_paid_cents<>outstanding_cents) THROW 51005,'Financial equation failed',1;
-- Runner injects independent SQLite controls as parameters, never recomputes them from this port.
IF (SELECT COUNT(*) FROM analytics.fact_claim)<>@expected_claims THROW 51006,'Independent claim count failed',1;
IF (SELECT SUM(incurred_cents) FROM analytics.fact_claim)<>@expected_incurred THROW 51007,'Independent incurred total failed',1;
IF (SELECT SUM(net_cents) FROM analytics.fact_payment)<>@expected_paid THROW 51008,'Independent paid total failed',1;
COMMIT;
