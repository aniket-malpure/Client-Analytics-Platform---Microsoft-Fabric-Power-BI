# Client Analytics Platform — Data Dictionary

**Platform:** Microsoft Fabric (OneLake, Lakehouse, Notebooks, Pipelines)  
**Architecture:** Medallion (Bronze → Silver → Gold)  
**Last Updated:** August 2025  
**Owner:** Aniket Malpure

---

## Gold Layer Tables (Power BI Sources)

### `gold.dim_customer`

Enriched customer dimension. Source: MySQL CRM → Bronze → Silver → Gold.  
**Grain:** One row per unique `customer_id`.  
**Partition:** `customer_segment`

| Column | Type | Description | PII |
|---|---|---|---|
| `customer_id` | BIGINT | Unique customer key (from CRM source) | No |
| `email` | STRING | Customer email address — masked in non-prod environments | ✅ Yes |
| `full_name` | STRING | Full name (title-cased, trimmed) | ✅ Yes |
| `status` | STRING | CRM status: `active`, `inactive`, `churned`, `unknown` | No |
| `region` | STRING | Geographic region (e.g. `US`, `EU`, `APAC`) | No |
| `customer_tier` | STRING | Age-based tier: `enterprise` (≥2yr), `growth` (1–2yr), `starter` (<1yr) | No |
| `customer_segment` | STRING | LTV-based: `Platinum` (≥$50K), `Gold` (≥$10K), `Silver` (≥$1K), `Bronze` (<$1K) | No |
| `customer_age_days` | INT | Days since account creation | No |
| `is_active` | BOOLEAN | True if `status = 'active'` | No |
| `is_at_risk` | BOOLEAN | True if `is_active = True` AND `days_since_last_order > 90` | No |
| `total_orders` | INT | Lifetime completed order count | No |
| `lifetime_value` | DECIMAL(18,2) | Lifetime net revenue from completed orders (USD) | No |
| `avg_order_value` | DECIMAL(18,2) | `lifetime_value / total_orders` | No |
| `first_order_date` | DATE | Date of first completed order | No |
| `last_order_date` | DATE | Date of most recent completed order | No |
| `days_since_last_order` | INT | Days between `last_order_date` and today | No |
| `reporting_month` | STRING | yyyy-MM of Gold build run | No |
| `_gold_loaded_at` | TIMESTAMP | UTC timestamp of last Gold write | No |

---

### `gold.dim_product`

Product catalog dimension. Source: Sales REST API.  
**Grain:** One row per unique `product_id`.

| Column | Type | Description |
|---|---|---|
| `product_id` | STRING | Product identifier from Sales API |
| `product_name` | STRING | Display name |
| `category` | STRING | Top-level category (e.g. `Software`, `Hardware`) |
| `sub_category` | STRING | Sub-category |
| `unit_cost` | DECIMAL(18,4) | Cost of goods (USD) |
| `unit_price` | DECIMAL(18,4) | Standard selling price (USD) |
| `margin_pct` | DECIMAL(8,4) | `(unit_price - unit_cost) / unit_price × 100` — generated column |
| `is_active` | BOOLEAN | Whether product is currently sold |
| `launched_date` | DATE | Product launch date |

---

### `gold.dim_date`

Date dimension covering 2020–2030. Pre-populated at build time.  
**Grain:** One row per calendar day.  
**Fiscal Year:** Starts April 1 (FQ1 = Apr–Jun).

| Column | Type | Description |
|---|---|---|
| `date_key` | INT | Surrogate key in YYYYMMDD format (e.g. `20250715`) |
| `full_date` | DATE | Calendar date |
| `day_of_week` | INT | 1=Sunday … 7=Saturday |
| `day_name` | STRING | e.g. `Monday` |
| `month_num` | INT | 1–12 |
| `month_name` | STRING | e.g. `January` |
| `quarter` | INT | 1–4 |
| `quarter_label` | STRING | `Q1`–`Q4` |
| `year` | INT | Calendar year |
| `year_month` | STRING | `yyyy-MM` format |
| `is_weekend` | BOOLEAN | True for Saturday/Sunday |
| `is_business_day` | BOOLEAN | True for Mon–Fri |
| `fiscal_year` | INT | Fiscal year (April start) |
| `fiscal_quarter` | STRING | `FQ1`–`FQ4` |

---

### `gold.fact_orders`

Conformed order fact table.  
**Grain:** One row per order line (order_id × product_id).  
**Partition:** `reporting_month`

| Column | Type | Description |
|---|---|---|
| `order_id` | STRING | Source order identifier |
| `customer_id` | BIGINT | FK → `gold.dim_customer` |
| `product_id` | STRING | FK → `gold.dim_product` |
| `date_key` | INT | FK → `gold.dim_date` |
| `order_date` | DATE | Order placement date |
| `quantity` | INT | Units ordered |
| `unit_price` | DECIMAL(18,4) | Selling price at time of order |
| `line_total` | DECIMAL(18,4) | `quantity × unit_price` |
| `discount_amount` | DECIMAL(18,4) | Applied discount (USD) |
| `net_revenue` | DECIMAL(18,4) | `line_total − discount_amount` |
| `status` | STRING | `pending`, `shipped`, `delivered`, `cancelled`, `returned` |
| `is_completed` | BOOLEAN | True for `shipped` or `delivered` |
| `fiscal_year` | INT | Fiscal year from dim_date join |
| `fiscal_quarter` | STRING | Fiscal quarter from dim_date join |
| `reporting_month` | STRING | yyyy-MM partition key |

---

### `gold.fact_revenue_monthly`

Pre-aggregated monthly revenue rollup. Optimized for Power BI Import mode.  
**Grain:** One row per `reporting_month × customer_segment × region`.  
**Partition:** `reporting_month`

| Column | Type | Description |
|---|---|---|
| `reporting_month` | STRING | yyyy-MM |
| `customer_segment` | STRING | `Platinum`, `Gold`, `Silver`, `Bronze` |
| `region` | STRING | Geographic region |
| `fiscal_year` | INT | Fiscal year |
| `fiscal_quarter` | STRING | FQ1–FQ4 |
| `order_count` | BIGINT | Total orders in period |
| `total_net_revenue` | DECIMAL(18,2) | Sum of net revenue (USD) |
| `avg_order_revenue` | DECIMAL(18,2) | Average net revenue per order |
| `active_customers` | BIGINT | Distinct customers with ≥1 order |
| `revenue_per_customer` | DECIMAL(18,2) | `total_net_revenue / active_customers` |

---

## Business Glossary

| Term | Definition |
|---|---|
| **Lifetime Value (LTV)** | Total net revenue from all completed orders for a customer |
| **At-Risk Customer** | An active customer with no order in the past 90 days |
| **Net Revenue** | Gross order value minus applied discounts |
| **Reporting Month** | Calendar month in `yyyy-MM` format — primary partition key |
| **Customer Segment** | LTV-based tier: Platinum ≥$50K, Gold ≥$10K, Silver ≥$1K, Bronze <$1K |
| **Fiscal Quarter** | FQ1=Apr–Jun, FQ2=Jul–Sep, FQ3=Oct–Dec, FQ4=Jan–Mar |
| **Bronze Layer** | Raw ingestion zone — append-only, no transformations |
| **Silver Layer** | Cleansed, deduplicated, standardized — source of truth |
| **Gold Layer** | Aggregated, business-ready — Power BI and analytics target |
| **Medallion Architecture** | Three-layer data pattern (Bronze → Silver → Gold) used in this platform |

---

## Power BI Connection Guide

### Import Mode (fast dashboards)
Connect Power BI to: `gold.fact_revenue_monthly`, `gold.dim_customer`, `gold.dim_date`, `gold.dim_product`

### DirectQuery Mode (real-time)
Connect Power BI to: `gold.fact_orders`  
Note: Ensure Fabric capacity is F64+ for acceptable DirectQuery performance.

### Incremental Refresh
Configured on `fact_orders` and `fact_revenue_monthly` — uses `reporting_month` as the range key.  
Range: 12 months lookback, 1 month hot range.

### Recommended Star Schema
```
fact_orders ──── dim_customer   (customer_id)
           ──── dim_product     (product_id)
           ──── dim_date        (date_key)
```
For aggregated dashboards, replace `fact_orders` with `fact_revenue_monthly`.
