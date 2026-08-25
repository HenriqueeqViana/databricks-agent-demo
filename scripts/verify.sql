-- Definition of done. Every count must be zero.
SELECT
  count(*)                                                     AS total_rows,
  count(*) - count(DISTINCT order_id)                          AS dup_ids,
  sum(CASE WHEN price IS NULL OR price <= 0 THEN 1 ELSE 0 END) AS bad_price,
  sum(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END)         AS orphan_orders,
  sum(CASE WHEN order_purchase_timestamp > current_timestamp()
           THEN 1 ELSE 0 END)                                  AS future_dates,
  sum(CASE WHEN customer_state != upper(customer_state)
           THEN 1 ELSE 0 END)                                  AS bad_uf_case,
  sum(CASE WHEN order_status != lower(order_status)
           THEN 1 ELSE 0 END)                                  AS bad_status_case
FROM meetup_demo.silver.orders;

-- Nothing vanished: silver + quarantine must account for every source row.
SELECT
  (SELECT count(*) FROM meetup_demo.silver.orders)            AS silver,
  (SELECT count(*) FROM meetup_demo.silver.orders_quarantine) AS quarantine,
  -- The volume holds a single file (landing/orders.parquet); the directory form
  -- landing/orders does not resolve in this workspace (PATH_NOT_FOUND).
  (SELECT count(*) FROM parquet.`/Volumes/meetup_demo/bronze/landing/orders.parquet`)
                                                              AS source;

-- Why rows were rejected.
SELECT reject_reason, count(*) AS n
FROM   meetup_demo.silver.orders_quarantine
GROUP  BY reject_reason
ORDER  BY n DESC;
