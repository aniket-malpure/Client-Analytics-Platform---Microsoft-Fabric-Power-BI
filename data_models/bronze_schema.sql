-- =============================================================
-- bronze_schema.sql
-- Raw landing schema — Bronze layer in OneLake
-- All tables are append-only Delta tables with audit columns
-- =============================================================

CREATE TABLE IF NOT EXISTS bronze.mysql_crm_raw (
    -- CRM source columns (as-is, no transformations)
    customer_id         STRING,
    email               STRING,
    full_name           STRING,
    created_at          STRING,
    updated_at          STRING,
    status              STRING,
    region              STRING,
    phone               STRING,
    -- Audit columns (added by source_connectors.py)
    _source_name        STRING        NOT NULL,
    _source_table       STRING        NOT NULL,
    _ingestion_timestamp STRING       NOT NULL,
    _ingestion_date     STRING        NOT NULL,
    _record_hash        STRING        NOT NULL
)
USING DELTA
PARTITIONED BY (_ingestion_date)
COMMENT 'Raw CRM data from MySQL — append-only landing zone';


CREATE TABLE IF NOT EXISTS bronze.rest_api_sales_raw (
    order_id            STRING,
    customer_id         STRING,
    product_id          STRING,
    quantity            STRING,
    unit_price          STRING,
    order_date          STRING,
    status              STRING,
    shipping_address    STRING,
    -- Audit columns
    _source_name        STRING        NOT NULL,
    _source_endpoint    STRING        NOT NULL,
    _ingestion_timestamp STRING       NOT NULL,
    _ingestion_date     STRING        NOT NULL,
    _record_hash        STRING        NOT NULL
)
USING DELTA
PARTITIONED BY (_ingestion_date)
COMMENT 'Raw orders from Sales REST API — append-only landing zone';


CREATE TABLE IF NOT EXISTS bronze.sharepoint_finance_raw (
    -- Finance file columns (flexible — varies per file)
    report_date         STRING,
    cost_center         STRING,
    department          STRING,
    amount              STRING,
    currency            STRING,
    description         STRING,
    -- Audit columns
    _source_name        STRING        NOT NULL,
    _source_filename    STRING        NOT NULL,
    _ingestion_timestamp STRING       NOT NULL,
    _ingestion_date     STRING        NOT NULL,
    _record_hash        STRING        NOT NULL
)
USING DELTA
PARTITIONED BY (_ingestion_date)
TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
COMMENT 'Raw Finance data from SharePoint — append-only, schema-on-read friendly';


CREATE TABLE IF NOT EXISTS bronze.flat_file_raw (
    -- Generic flat file landing — column names normalized at Silver
    col_01 STRING, col_02 STRING, col_03 STRING, col_04 STRING,
    col_05 STRING, col_06 STRING, col_07 STRING, col_08 STRING,
    -- Audit columns
    _source_name        STRING        NOT NULL,
    _source_filename    STRING        NOT NULL,
    _ingestion_timestamp STRING       NOT NULL,
    _ingestion_date     STRING        NOT NULL,
    _record_hash        STRING        NOT NULL
)
USING DELTA
PARTITIONED BY (_ingestion_date)
TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
COMMENT 'Generic flat file landing — columns normalized during Silver transformation';
