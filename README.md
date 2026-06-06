# 📚 Snowflake & Data Engineering — Interview Cheat Sheet

> A curated reference of real-world Snowflake patterns, SQL techniques, and data engineering concepts for technical interviews.

---

## 📑 Table of Contents
1. [Snowflake Architecture](#snowflake-architecture)
2. [Loading Data](#loading-data)
3. [Streams & Tasks (CDC)](#streams--tasks)
4. [Performance Tuning](#performance-tuning)
5. [DBT Patterns](#dbt-patterns)
6. [Data Modeling](#data-modeling)
7. [Semi-structured Data](#semi-structured-data)
8. [Common Interview Questions](#common-interview-questions)

---

## Snowflake Architecture

### Key Concepts
- **Virtual Warehouse** — Independent compute cluster. Scales up/out without affecting other workloads.
- **Storage Layer** — Columnar, compressed, micro-partitioned. Decoupled from compute.
- **Cloud Services Layer** — Query optimization, metadata, security, transaction management.
- **Multi-cluster** — Multiple warehouses can query same data simultaneously. No resource contention.

### Warehouse Sizing — When to use what
| Size | Use Case |
|------|----------|
| XS / S | Dev, testing, small ad-hoc queries |
| M / L | Production ELT, complex joins |
| XL / 2XL | Heavy transformations, large data scans |
| Multi-cluster | High concurrency, many simultaneous BI users |

---

## Loading Data

### Snowpipe vs COPY INTO
```sql
-- COPY INTO — Batch load, manual trigger
COPY INTO my_table
FROM @my_stage/path/
FILE_FORMAT = (TYPE = 'CSV' SKIP_HEADER = 1)
ON_ERROR = 'CONTINUE';

-- Snowpipe — Continuous, event-driven (SQS/SNS notification from S3)
CREATE OR REPLACE PIPE my_pipe
AUTO_INGEST = TRUE
AS COPY INTO my_table FROM @my_stage;
```

### Stage Types
```sql
-- Internal stage
CREATE STAGE my_internal_stage;

-- External stage (S3)
CREATE STAGE my_s3_stage
URL = 's3://my-bucket/path/'
CREDENTIALS = (AWS_KEY_ID='...' AWS_SECRET_KEY='...');

-- Named file format
CREATE FILE FORMAT my_csv_format
TYPE = 'CSV' FIELD_DELIMITER = ',' SKIP_HEADER = 1 NULL_IF = ('NULL', '');
```

---

## Streams & Tasks

### Change Data Capture Pattern
```sql
-- Step 1: Create stream on source table
CREATE OR REPLACE STREAM orders_stream ON TABLE raw.orders;

-- Step 2: Check if stream has data
SELECT SYSTEM$STREAM_HAS_DATA('orders_stream');

-- Step 3: Task to process changes
CREATE OR REPLACE TASK process_orders_task
    WAREHOUSE = ELT_WH
    SCHEDULE = '10 MINUTE'
WHEN SYSTEM$STREAM_HAS_DATA('orders_stream')
AS
MERGE INTO ods.orders tgt
USING orders_stream src ON tgt.order_id = src.order_id
WHEN MATCHED AND src.METADATA$ACTION = 'INSERT' THEN
    UPDATE SET tgt.status = src.status, tgt.updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED AND src.METADATA$ACTION = 'INSERT' THEN
    INSERT (order_id, customer_id, status, created_at)
    VALUES (src.order_id, src.customer_id, src.status, src.created_at);

-- Step 4: Resume task (tasks start SUSPENDED)
ALTER TASK process_orders_task RESUME;
```

---

## Performance Tuning

### Clustering Keys
```sql
-- Add clustering to improve micro-partition pruning on large tables
ALTER TABLE fct_sales CLUSTER BY (sale_date, region_id);

-- Check clustering depth
SELECT SYSTEM$CLUSTERING_INFORMATION('fct_sales', '(sale_date, region_id)');
```

### Query Optimization Tips
```sql
-- Use QUALIFY instead of subquery for window function filtering
SELECT *
FROM sales
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY sale_date DESC) = 1;

-- Avoid SELECT * — project only needed columns
-- Use WHERE filters on clustered columns first
-- Use LIMIT for exploratory queries
-- Use RESULT_SCAN to re-use previous query results
SELECT * FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
```

---

## DBT Patterns

### Incremental Model (Most Important Pattern)
```sql
-- models/marts/fct_sales.sql
{{ config(
    materialized='incremental',
    unique_key='sale_id',
    on_schema_change='sync_all_columns'
) }}

SELECT
    sale_id,
    customer_id,
    product_id,
    sale_amount,
    sale_date,
    CURRENT_TIMESTAMP() AS dbt_updated_at
FROM {{ ref('int_sales_enriched') }}

{% if is_incremental() %}
    WHERE sale_date >= (SELECT MAX(sale_date) FROM {{ this }})
{% endif %}
```

### Snapshot (SCD Type 2)
```sql
-- snapshots/dim_product_snapshot.sql
{% snapshot dim_product_snapshot %}
{{
    config(
      target_schema='snapshots',
      unique_key='product_id',
      strategy='timestamp',
      updated_at='updated_at'
    )
}}
SELECT * FROM {{ source('raw', 'products') }}
{% endsnapshot %}
```

### Reusable Macro
```sql
-- macros/generate_surrogate_key.sql
{% macro surrogate_key(fields) %}
    MD5(CONCAT_WS('||', {% for f in fields %}COALESCE(CAST({{f}} AS STRING), ''){% if not loop.last %}, {% endif %}{% endfor %}))
{% endmacro %}

-- Usage in model:
SELECT {{ surrogate_key(['customer_id', 'order_date']) }} AS sk_order, ...
```

---

## Data Modeling

### Star Schema
```
             dim_date
                │
dim_product ──► fct_sales ◄── dim_store
                │
             dim_customer
```

### SCD Type 2 — Tracking History
```sql
-- Slowly Changing Dimension Type 2 columns
customer_sk     INT           -- surrogate key
customer_id     VARCHAR       -- natural/business key
customer_name   VARCHAR
effective_from  DATE
effective_to    DATE          -- NULL = current record
is_current      BOOLEAN
```

---

## Semi-Structured Data

```sql
-- Parse nested JSON stored as VARIANT
SELECT
    v:order_id::INT                           AS order_id,
    v:customer:name::STRING                   AS customer_name,
    v:customer:address:city::STRING           AS city,
    item.value:product_code::STRING           AS product_code,
    item.value:quantity::INT                  AS quantity
FROM raw_orders,
LATERAL FLATTEN(input => v:line_items) item;

-- Check JSON keys dynamically
SELECT OBJECT_KEYS(v) FROM raw_orders LIMIT 5;
```

---

## Common Interview Questions

### Q: What is the difference between Snowpipe and COPY INTO?
**A:** `COPY INTO` is a manual/scheduled batch load command. `Snowpipe` is event-driven and continuously loads files as they arrive in a stage (triggered by cloud event notifications like AWS SQS).

### Q: How do Snowflake Streams work?
**A:** A Stream is a CDC object that records DML changes (INSERT, UPDATE, DELETE) to a table. It exposes `METADATA$ACTION`, `METADATA$ISUPDATE`, and `METADATA$ROW_ID` columns. Once consumed by a DML statement in a transaction, the stream offset advances.

### Q: What is the difference between `materialized='table'` and `materialized='incremental'` in DBT?
**A:** A `table` model rebuilds the entire table on every run. An `incremental` model only processes new/changed records using a filter (typically on a timestamp or ID), making it far more efficient for large fact tables.

### Q: Explain Star Schema vs Snowflake Schema.
**A:** Star Schema has a central fact table connected to fully denormalized dimension tables (faster queries, more storage). Snowflake Schema normalizes dimension tables into sub-dimensions (less storage, more joins). For analytics, Star Schema is generally preferred.

### Q: How do you handle late-arriving data in an incremental pipeline?
**A:** Use a lookback window — subtract a buffer (e.g., 3 days) from the max date watermark to re-process recent records. In DBT, parameterize with `var('lookback_days', 3)`.

### Q: What is RBAC in Snowflake?
**A:** Role-Based Access Control. Roles are granted privileges (not users directly). Users are assigned roles. Standard hierarchy: SYSADMIN → custom roles → functional roles → users. Best practice: never grant privileges directly to users.
