-- Project 1, Group 17: demo queries for the 5 business questions
-- Runs against the dbt star schema in public_dwh:
--   dim_sector      (sector_id, sector_name)                  sector = EMTAK section from EMTA data
--   dim_field       (field_id, field_name)                    field  = detailed EMTAK activity
--   dim_company     (company_id, company_name, registration_code, registration_date,
--                    sector_id, field_id, valid_from, valid_to, is_current)
--   dim_date        (date_id, date, year, quarter)
--   dim_procurement (procurement_id, procurement_contract_id, eu_funded, is_framework_agreement)
--   fact_company    (company_id, date_id, revenue, employee_count)          one row per company per quarter
--   fact_procurement(record_id, company_id, date_id, procurement_id, awarded_contract_amount)
--
-- Run: docker compose exec -T project-db psql < queries/02_demo_queries.sql

\echo '=== Q1. Which sectors and fields depend the most on public procurement? ==='
-- Dependency rate = procurement amount won / declared turnover, per sector, field and year.
-- Framework agreements are excluded because their amount is a ceiling, not actual spending.
WITH procurement AS (
    SELECT s.sector_name, f.field_name, d.year,
           SUM(fp.awarded_contract_amount) AS procurement_amount
    FROM public_dwh.fact_procurement fp
    JOIN public_dwh.dim_procurement p ON p.procurement_id = fp.procurement_id
    JOIN public_dwh.dim_company     c ON c.company_id = fp.company_id
    JOIN public_dwh.dim_sector      s ON s.sector_id = c.sector_id
    JOIN public_dwh.dim_field       f ON f.field_id = c.field_id
    JOIN public_dwh.dim_date        d ON d.date_id = fp.date_id
    WHERE p.is_framework_agreement IS NOT TRUE
    GROUP BY s.sector_name, f.field_name, d.year
),
turnover AS (
    SELECT s.sector_name, f.field_name, d.year,
           SUM(fc.revenue) AS turnover
    FROM public_dwh.fact_company fc
    JOIN public_dwh.dim_company c ON c.company_id = fc.company_id
    JOIN public_dwh.dim_sector  s ON s.sector_id = c.sector_id
    JOIN public_dwh.dim_field   f ON f.field_id = c.field_id
    JOIN public_dwh.dim_date    d ON d.date_id = fc.date_id
    GROUP BY s.sector_name, f.field_name, d.year
)
SELECT t.sector_name,
       t.field_name,
       t.year,
       ROUND(p.procurement_amount, 2)                                         AS procurement_amount,
       ROUND(t.turnover::numeric, 2)                                          AS turnover,
       ROUND(p.procurement_amount / NULLIF(t.turnover, 0) * 100, 2)           AS dependency_rate_pct
FROM turnover t
JOIN procurement p USING (sector_name, field_name, year)
WHERE t.turnover > 0
ORDER BY dependency_rate_pct DESC NULLS LAST
LIMIT 25;


\echo '=== Q2. Where is turnover rising while employees fall (efficiency gain), and the opposite (efficiency loss)? ==='
-- Year over year per sector and field. Averages per reported quarter are used so a partial
-- current year is comparable with full years.
WITH yearly AS (
    SELECT s.sector_name, f.field_name, d.year,
           SUM(fc.revenue)        / COUNT(DISTINCT d.quarter) AS avg_quarterly_revenue,
           SUM(fc.employee_count) / COUNT(DISTINCT d.quarter) AS avg_quarterly_employees
    FROM public_dwh.fact_company fc
    JOIN public_dwh.dim_company c ON c.company_id = fc.company_id
    JOIN public_dwh.dim_sector  s ON s.sector_id = c.sector_id
    JOIN public_dwh.dim_field   f ON f.field_id = c.field_id
    JOIN public_dwh.dim_date    d ON d.date_id = fc.date_id
    GROUP BY s.sector_name, f.field_name, d.year
),
changes AS (
    SELECT sector_name, field_name, year,
           avg_quarterly_revenue
             - LAG(avg_quarterly_revenue)   OVER w AS revenue_change,
           avg_quarterly_employees
             - LAG(avg_quarterly_employees) OVER w AS employee_change
    FROM yearly
    WINDOW w AS (PARTITION BY sector_name, field_name ORDER BY year)
)
SELECT sector_name,
       field_name,
       year,
       ROUND(revenue_change::numeric, 2)  AS revenue_change,
       ROUND(employee_change::numeric, 2) AS employee_change,
       CASE WHEN revenue_change > 0 AND employee_change < 0 THEN 'efficiency gain'
            WHEN revenue_change < 0 AND employee_change > 0 THEN 'efficiency loss'
       END AS efficiency_signal
FROM changes
WHERE (revenue_change > 0 AND employee_change < 0)
   OR (revenue_change < 0 AND employee_change > 0)
ORDER BY efficiency_signal, year DESC, ABS(revenue_change) DESC;


\echo '=== Q3. Are procurements won by companies with no registered employees or no prior business activity? ==='
-- employees_at_award: winner's employee count in EMTA data for the award quarter (missing = 0)
-- prior_activity:     winner has a quarter with revenue > 0 before the award quarter
-- NB: EMTA data starts from 2022, so "prior activity" only looks back to 2022.
WITH wins AS (
    SELECT fp.record_id,
           s.sector_name,
           f.field_name,
           c.registration_code,
           fp.awarded_contract_amount,
           date_trunc('quarter', d.date)::date AS award_quarter
    FROM public_dwh.fact_procurement fp
    JOIN public_dwh.dim_company c ON c.company_id = fp.company_id
    JOIN public_dwh.dim_sector  s ON s.sector_id = c.sector_id
    JOIN public_dwh.dim_field   f ON f.field_id = c.field_id
    JOIN public_dwh.dim_date    d ON d.date_id = fp.date_id
    WHERE fp.company_id <> '-1'
),
-- EMTA quarters of winning companies only
emta AS (
    SELECT c.registration_code, d.date AS quarter_start, fc.revenue, fc.employee_count
    FROM public_dwh.fact_company fc
    JOIN public_dwh.dim_company c ON c.company_id = fc.company_id
    JOIN public_dwh.dim_date    d ON d.date_id = fc.date_id
    WHERE c.registration_code IN (SELECT registration_code FROM wins)
),
first_active AS (
    SELECT registration_code, MIN(quarter_start) AS first_active_quarter
    FROM emta
    WHERE revenue > 0
    GROUP BY registration_code
),
flagged AS (
    SELECT w.*,
           COALESCE(e.employee_count, 0)                          AS employees_at_award,
           COALESCE(fa.first_active_quarter < w.award_quarter, false) AS prior_activity
    FROM wins w
    LEFT JOIN emta e
           ON e.registration_code = w.registration_code
          AND e.quarter_start = w.award_quarter
    LEFT JOIN first_active fa
           ON fa.registration_code = w.registration_code
)
SELECT sector_name,
       field_name,
       COUNT(*)                                                         AS contracts_won,
       COUNT(*) FILTER (WHERE employees_at_award = 0)                   AS won_with_no_employees,
       COUNT(*) FILTER (WHERE NOT prior_activity)                       AS won_with_no_prior_activity,
       COUNT(*) FILTER (WHERE employees_at_award = 0 OR NOT prior_activity) AS anomalous_wins,
       ROUND(SUM(awarded_contract_amount) FILTER (WHERE employees_at_award = 0 OR NOT prior_activity)
             / NULLIF(SUM(awarded_contract_amount), 0) * 100, 2)        AS anomalous_win_amount_pct
FROM flagged
GROUP BY sector_name, field_name
HAVING COUNT(*) FILTER (WHERE employees_at_award = 0 OR NOT prior_activity) > 0
ORDER BY anomalous_wins DESC
LIMIT 25;


\echo '=== Q4. In which sectors and fields, and to what extent, are won procurements co-funded by the EU? ==='
SELECT s.sector_name,
       f.field_name,
       COUNT(*)                                                    AS contracts_won,
       COUNT(*) FILTER (WHERE p.eu_funded)                         AS eu_funded_contracts,
       COUNT(*) FILTER (WHERE p.eu_funded IS NULL)                 AS funding_not_reported,
       ROUND(SUM(fp.awarded_contract_amount) FILTER (WHERE p.eu_funded), 2) AS eu_funded_amount,
       ROUND(SUM(fp.awarded_contract_amount) FILTER (WHERE p.eu_funded)
             / NULLIF(SUM(fp.awarded_contract_amount), 0) * 100, 2) AS eu_funded_share_pct
FROM public_dwh.fact_procurement fp
JOIN public_dwh.dim_procurement p ON p.procurement_id = fp.procurement_id
JOIN public_dwh.dim_company     c ON c.company_id = fp.company_id
JOIN public_dwh.dim_sector      s ON s.sector_id = c.sector_id
JOIN public_dwh.dim_field       f ON f.field_id = c.field_id
GROUP BY s.sector_name, f.field_name
HAVING COUNT(*) FILTER (WHERE p.eu_funded) > 0
ORDER BY eu_funded_amount DESC NULLS LAST
LIMIT 25;


\echo '=== Q5. Are recently established companies (< 12 months old at signing) winning procurements, and where? ==='
SELECT s.sector_name,
       f.field_name,
       COUNT(*)                                            AS won_by_new_companies,
       COUNT(DISTINCT c.registration_code)                 AS new_companies,
       ROUND(SUM(fp.awarded_contract_amount), 2)           AS amount_won_by_new_companies
FROM public_dwh.fact_procurement fp
JOIN public_dwh.dim_company c ON c.company_id = fp.company_id
JOIN public_dwh.dim_sector  s ON s.sector_id = c.sector_id
JOIN public_dwh.dim_field   f ON f.field_id = c.field_id
JOIN public_dwh.dim_date    d ON d.date_id = fp.date_id
WHERE c.registration_date IS NOT NULL
  AND d.date >= c.registration_date
  AND d.date <  c.registration_date + INTERVAL '12 months'
GROUP BY s.sector_name, f.field_name
ORDER BY won_by_new_companies DESC
LIMIT 25;

