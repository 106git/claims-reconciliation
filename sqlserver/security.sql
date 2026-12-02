-- Reporting identities receive SELECT on published analytics only, never raw writes.
IF DATABASE_PRINCIPAL_ID('meridian_report_reader') IS NULL CREATE ROLE meridian_report_reader;
GRANT SELECT ON SCHEMA::analytics TO meridian_report_reader;
DENY SELECT,INSERT,UPDATE,DELETE ON SCHEMA::raw TO meridian_report_reader;
DENY INSERT,UPDATE,DELETE ON SCHEMA::analytics TO meridian_report_reader;
-- No login/user assignment is made here. Execute-as tests are database authorization tests,
-- not evidence of Entra sign-in or actual Power BI Service identity permissions.
IF DATABASE_PRINCIPAL_ID('assessment_reader') IS NULL CREATE USER assessment_reader WITHOUT LOGIN;
ALTER ROLE meridian_report_reader ADD MEMBER assessment_reader;
