-- Medicare Prescription Drug Plan (PDP) Formulary and Network Database schema, plus a read-only login for the ETL jobs. Runs as the
-- RDS master user on every loadgen start, so every statement is idempotent.

CREATE TABLE IF NOT EXISTS plan
(
    id                   SERIAL PRIMARY KEY,
    contract_id          CHAR(5),
    plan_id              CHAR(3),
    segment_id           CHAR(3),
    contract_name        TEXT,
    plan_name            VARCHAR(80),
    formulary_id         CHAR(8),

    premium              NUMERIC(12,2),
    deductible           NUMERIC(12,2),

    ma_region_code       CHAR(2),
    pdp_region_code      CHAR(2),
    state                CHAR(2),
    county_code          CHAR(5),

    snp                  CHAR(1),
    plan_suppressed_yn   CHAR(1)

);

CREATE TABLE IF NOT EXISTS cost
(
    id                       SERIAL PRIMARY KEY,
    contract_id              CHAR(5), 
    plan_id                  CHAR(3), 
    segment_id               CHAR(3),

    coverage_level           SMALLINT,
    tier                     SMALLINT,
    days_supply              SMALLINT,

    cost_type_pref           SMALLINT,
    cost_amt_pref            NUMERIC(12,2),
    cost_min_amt_pref        NUMERIC(12,2),
    cost_max_amt_pref        NUMERIC(12,2),

    cost_type_nonpref        SMALLINT,
    cost_amt_nonpref         NUMERIC(12,2),
    cost_min_amt_nonpref     NUMERIC(12,2),
    cost_max_amt_nonpref     NUMERIC(12,2),

    cost_type_mail_pref      SMALLINT,
    cost_amt_mail_pref       NUMERIC(12,2),
    cost_min_amt_mail_pref   NUMERIC(12,2),
    cost_max_amt_mail_pref   NUMERIC(12,2),

    cost_type_mail_nonpref   SMALLINT,
    cost_amt_mail_nonpref    NUMERIC(12,2),
    cost_min_amt_mail_nonpref NUMERIC(12,2),
    cost_max_amt_mail_nonpref NUMERIC(12,2),

    tier_specialty_yn        CHAR(1),
    ded_applies_yn           CHAR(1)

);

CREATE TABLE IF NOT EXISTS formulary
(   
    id                       SERIAL PRIMARY KEY,
    formulary_id             CHAR(8),
    formulary_version        VARCHAR(5),
    contract_year            CHAR(4),
    rxcui                    CHAR(8),
    ndc                      CHAR(11),
    tier_level_value         SMALLINT,
    quantity_limit_yn        CHAR(1),
    quantity_limit_amount    CHAR(7),
    quantity_limit_days      CHAR(3),
    prior_authorization_yn   CHAR(1),
    step_therapy_yn          CHAR(1)

);

-- etluser can connect and SELECT, nothing else: a leaked ETL credential or a
-- buggy job cannot modify the source system.
DO
$$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'readonly') THEN
        CREATE ROLE readonly;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'etluser') THEN
        CREATE USER etluser WITH PASSWORD 'etlpassword';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE formularynetwork TO readonly;
GRANT USAGE ON SCHEMA public TO readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO readonly;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO readonly;
GRANT readonly TO etluser;
