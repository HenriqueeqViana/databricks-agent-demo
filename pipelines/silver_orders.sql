-- =============================================================================
-- Bronze -> Silver : orders
-- =============================================================================
-- Source : parquet.`/Volumes/meetup_demo/bronze/landing/orders.parquet` (5,030 rows)
-- Targets: meetup_demo.silver.orders            (clean, typed, deduplicated)
--          meetup_demo.silver.orders_quarantine (rejected rows + reject_reason)
--
-- The rules below were INFERRED from scripts/verify.sql because the contract
-- table meetup_demo.bronze.data_contracts does not exist in this workspace.
-- Each verify.sql check maps to exactly one rule; nothing beyond verify.sql is
-- invented. Dispositions are chosen so no row is ever silently dropped:
-- silver + quarantine always equals the source row count.
--
--   verify.sql check   | column(s)                | disposition | reject_reason
--   -------------------|--------------------------|-------------|----------------------------
--   orphan_orders      | customer_id IS NULL      | quarantine  | customer_id_null
--   bad_price          | price IS NULL OR <= 0    | quarantine  | price_null_or_nonpositive
--   future_dates       | order_purchase_timestamp | quarantine  | future_purchase_timestamp
--                      |   > current_timestamp()  |             |
--   dup_ids            | duplicate order_id       | quarantine  | duplicate_order_id
--   bad_uf_case        | customer_state casing    | fix         | (upper-cased, kept in silver)
--   bad_status_case    | order_status casing      | fix         | (lower-cased, kept in silver)
--
-- Typing (from tasks/silver_orders.md):
--   * the four *_timestamp / *_date / *_at columns : STRING -> TIMESTAMP
--   * price, freight_value                         : STRING/DOUBLE -> DECIMAL(10,2)
--
-- Lineage columns added to every row: _ingested_at, _source_file.
--
-- Idempotency: every statement is CREATE OR REPLACE, so a re-run fully rebuilds
-- the view and both tables from source. Running twice cannot duplicate a row.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS meetup_demo.silver;

-- Single source of truth for the transform. Both target tables are projections
-- of this view, so the reject logic lives in exactly one place.
CREATE OR REPLACE VIEW meetup_demo.silver._orders_transformed AS
WITH typed AS (
  SELECT
    order_id,
    customer_id,
    lower(order_status)                              AS order_status,   -- fix: bad_status_case
    upper(customer_state)                            AS customer_state, -- fix: bad_uf_case
    CAST(order_purchase_timestamp      AS TIMESTAMP) AS order_purchase_timestamp,
    CAST(order_approved_at             AS TIMESTAMP) AS order_approved_at,
    CAST(order_delivered_customer_date AS TIMESTAMP) AS order_delivered_customer_date,
    CAST(order_estimated_delivery_date AS TIMESTAMP) AS order_estimated_delivery_date,
    payment_type,
    payment_installments,
    CAST(price         AS DECIMAL(10,2))             AS price,
    CAST(freight_value AS DECIMAL(10,2))             AS freight_value,
    product_category,
    seller_state,
    _metadata.file_path                              AS _source_file
  FROM parquet.`/Volumes/meetup_demo/bronze/landing/orders.parquet`
),
-- First-match rule violations (order = priority). NULL => passes every rule.
flagged AS (
  SELECT
    *,
    CASE
      WHEN customer_id IS NULL                            THEN 'customer_id_null'
      WHEN price IS NULL OR price <= 0                     THEN 'price_null_or_nonpositive'
      WHEN order_purchase_timestamp > current_timestamp() THEN 'future_purchase_timestamp'
      ELSE NULL
    END AS _rule_reject_reason
  FROM typed
),
-- Deduplicate on order_id. Rows that pass every rule are ranked first (so a
-- clean row always wins over a rule-violating twin), then most-recent purchase
-- timestamp wins, with deterministic tie-breakers for a stable re-run.
ranked AS (
  SELECT
    *,
    row_number() OVER (
      PARTITION BY order_id
      ORDER BY
        CASE WHEN _rule_reject_reason IS NULL THEN 0 ELSE 1 END ASC,
        order_purchase_timestamp DESC NULLS LAST,
        order_approved_at        DESC NULLS LAST,
        price                    DESC NULLS LAST,
        freight_value            DESC NULLS LAST
    ) AS _rn
  FROM flagged
)
SELECT
  order_id,
  customer_id,
  order_status,
  customer_state,
  order_purchase_timestamp,
  order_approved_at,
  order_delivered_customer_date,
  order_estimated_delivery_date,
  payment_type,
  payment_installments,
  price,
  freight_value,
  product_category,
  seller_state,
  current_timestamp() AS _ingested_at,
  _source_file,
  CASE
    WHEN _rule_reject_reason IS NOT NULL THEN _rule_reject_reason
    WHEN _rn > 1                         THEN 'duplicate_order_id'
    ELSE NULL
  END AS reject_reason
FROM ranked;

-- Clean, typed, deduplicated rows (everything that passed every rule).
CREATE OR REPLACE TABLE meetup_demo.silver.orders AS
SELECT
  order_id,
  customer_id,
  order_status,
  customer_state,
  order_purchase_timestamp,
  order_approved_at,
  order_delivered_customer_date,
  order_estimated_delivery_date,
  payment_type,
  payment_installments,
  price,
  freight_value,
  product_category,
  seller_state,
  _ingested_at,
  _source_file
FROM meetup_demo.silver._orders_transformed
WHERE reject_reason IS NULL;

-- Every rejected row, with the reason it failed. Nothing is silently dropped.
CREATE OR REPLACE TABLE meetup_demo.silver.orders_quarantine AS
SELECT
  order_id,
  customer_id,
  order_status,
  customer_state,
  order_purchase_timestamp,
  order_approved_at,
  order_delivered_customer_date,
  order_estimated_delivery_date,
  payment_type,
  payment_installments,
  price,
  freight_value,
  product_category,
  seller_state,
  _ingested_at,
  _source_file,
  reject_reason
FROM meetup_demo.silver._orders_transformed
WHERE reject_reason IS NOT NULL;
