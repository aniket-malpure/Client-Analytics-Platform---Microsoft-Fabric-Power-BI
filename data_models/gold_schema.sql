-- =============================================================
-- gold_schema.sql
-- Gold layer schema definitions — Power BI semantic model source
-- All tables stored as Delta in OneLake under Tables/gold/
-- =============================================================

-- ── dim_date ─────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS gold.dim_date (
    date_key          INT           NOT NULL,   -- YYYYMMDD surrogate key
    full_date         DATE          NOT NULL,
    day_of_week       INT           NOT NULL,   -- 1=Sunday ... 7=Saturday
    day_name          STRING        NOT NULL,
    day_of_month      INT           NOT NULL,
    day_of_year       INT           NOT NULL,
    week_of_year      INT           NOT NULL,
    month_num         INT           NOT NULL,
    month_name        STRING        NOT NULL,
    month_short       STRING        NOT NULL,   -- Jan, Feb, ...
    quarter           INT           NOT NULL,
    quarter_label     STRING        NOT NULL,   -- Q1, Q2, Q3, Q4
    year              INT           NOT NULL,
    year_month        STRING        NOT NULL,   -- yyyy-MM
    is_weekend        BOOLEAN       NOT NULL,
    is_business_day   BOOLEAN       NOT NULL,
    fiscal_year       INT           NOT NULL,   -- Fiscal year (April start)
    fiscal_quarter    STRING        NOT NULL,   -- FQ1–FQ4
    _gold_loaded_at   TIMESTAMP     NOT NULL
)
USING DELTA
COMMENT 'Date dimension — pre-populated 2020–2030. Fiscal year starts April.';


-- ── dim_customer ─────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS gold.dim_customer (
    customer_id           BIGINT        NOT NULL,
    email                 STRING        NOT NULL,
    full_name             STRING,
    status                STRING,                 -- active | inactive | churned | unknown
    region                STRING,
    customer_tier         STRING,                 -- enterprise | growth | starter
    customer_segment      STRING,                 -- Platinum | Gold | Silver | Bronze
    customer_age_days     INT,
    is_active             BOOLEAN,
    is_at_risk            BOOLEAN,                -- active but no order in 90+ days
    total_orders          INT,
    lifetime_value        DECIMAL(18,2),
    avg_order_value       DECIMAL(18,2),
    first_order_date      DATE,
    last_order_date       DATE,
    days_since_last_order INT,
    reporting_month       STRING,                 -- yyyy-MM partition key
    _silver_loaded_at     TIMESTAMP,
    _gold_loaded_at       TIMESTAMP     NOT NULL
)
USING DELTA
PARTITIONED BY (customer_segment)
COMMENT 'Enriched customer dimension with lifetime metrics and segment classification.';


-- ── dim_product ──────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS gold.dim_product (
    product_id        STRING        NOT NULL,
    product_name      STRING        NOT NULL,
    category          STRING,
    sub_category      STRING,
    unit_cost         DECIMAL(18,4),
    unit_price        DECIMAL(18,4),
    margin_pct        DECIMAL(8,4)  GENERATED ALWAYS AS
                          ((unit_price - unit_cost) / unit_price * 100),
    is_active         BOOLEAN,
    launched_date     DATE,
    _gold_loaded_at   TIMESTAMP     NOT NULL
)
USING DELTA
COMMENT 'Product dimension sourced from Sales API product catalog.';


-- ── fact_orders ───────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS gold.fact_orders (
    order_id          STRING        NOT NULL,
    customer_id       BIGINT        NOT NULL,    -- FK → dim_customer
    product_id        STRING        NOT NULL,    -- FK → dim_product
    date_key          INT           NOT NULL,    -- FK → dim_date
    order_date        DATE          NOT NULL,
    order_year        INT           NOT NULL,
    order_month       INT           NOT NULL,
    quantity          INT           NOT NULL,
    unit_price        DECIMAL(18,4) NOT NULL,
    line_total        DECIMAL(18,4) NOT NULL,
    discount_amount   DECIMAL(18,4) NOT NULL DEFAULT 0,
    net_revenue       DECIMAL(18,4) NOT NULL,
    status            STRING,
    is_completed      BOOLEAN,
    fiscal_year       INT,
    fiscal_quarter    STRING,
    reporting_month   STRING        NOT NULL,    -- yyyy-MM partition key
    _gold_loaded_at   TIMESTAMP     NOT NULL
)
USING DELTA
PARTITIONED BY (reporting_month)
COMMENT 'Conformed order fact table. Partitioned by reporting_month for Power BI incremental refresh.';


-- ── fact_revenue_monthly (materialized rollup) ────────────────────────────────

CREATE TABLE IF NOT EXISTS gold.fact_revenue_monthly (
    reporting_month       STRING        NOT NULL,   -- yyyy-MM
    customer_segment      STRING        NOT NULL,
    region                STRING        NOT NULL,
    fiscal_year           INT,
    fiscal_quarter        STRING,
    order_count           BIGINT        NOT NULL,
    total_net_revenue     DECIMAL(18,2) NOT NULL,
    avg_order_revenue     DECIMAL(18,2),
    active_customers      BIGINT        NOT NULL,
    revenue_per_customer  DECIMAL(18,2),
    _gold_loaded_at       TIMESTAMP     NOT NULL
)
USING DELTA
PARTITIONED BY (reporting_month)
COMMENT 'Pre-aggregated monthly revenue rollup. Power BI Import mode target for Executive KPI Dashboard.';


-- ── dq_results (monitoring) ───────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS gold._dq_reports__dq_results (
    rule              STRING,
    table             STRING,
    column            STRING,
    passed            BOOLEAN,
    details           STRING,
    severity          STRING,    -- error | warning | info
    checked_at        STRING
)
USING DELTA
COMMENT 'Data quality check results — Power BI pipeline monitoring dashboard source.';


-- =============================================================
-- Useful ad-hoc analytics queries
-- =============================================================

-- Monthly revenue trend by customer segment
SELECT
    r.reporting_month,
    r.customer_segment,
    r.total_net_revenue,
    r.active_customers,
    r.revenue_per_customer,
    r.fiscal_quarter
FROM gold.fact_revenue_monthly r
ORDER BY r.reporting_month DESC, r.total_net_revenue DESC;

-- At-risk customer list (active but no order in 90+ days)
SELECT
    c.customer_id,
    c.full_name,
    c.email,
    c.region,
    c.customer_segment,
    c.lifetime_value,
    c.days_since_last_order
FROM gold.dim_customer c
WHERE c.is_at_risk = TRUE
ORDER BY c.lifetime_value DESC;

-- Product performance this quarter
SELECT
    p.product_name,
    p.category,
    SUM(f.quantity)     AS units_sold,
    SUM(f.net_revenue)  AS net_revenue,
    AVG(f.unit_price)   AS avg_selling_price
FROM gold.fact_orders f
JOIN gold.dim_product p ON f.product_id = p.product_id
JOIN gold.dim_date    d ON f.date_key    = d.date_key
WHERE d.fiscal_quarter = 'FQ2'
  AND d.fiscal_year    = 2025
GROUP BY p.product_name, p.category
ORDER BY net_revenue DESC
LIMIT 20;

-- DQ pass rate last 7 days
SELECT
    DATE(checked_at)          AS check_date,
    COUNT(*)                  AS total_checks,
    SUM(CASE WHEN passed THEN 1 ELSE 0 END) AS passed,
    ROUND(SUM(CASE WHEN passed THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS pass_rate_pct
FROM gold._dq_reports__dq_results
WHERE checked_at >= DATEADD(DAY, -7, CURRENT_TIMESTAMP)
GROUP BY DATE(checked_at)
ORDER BY check_date DESC;
