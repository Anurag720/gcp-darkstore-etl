MERGE `darkstore-monitor.darkstore_core.curr_inventory` T
USING (
  SELECT
    store_id,
    product_id,
    category,
    CAST(stock_qty AS INT64) AS stock_qty,
    CAST(reorder_level AS INT64) AS reorder_level,
    SAFE_CAST(NULLIF(expiry_date, '') AS DATE) AS expiry_date,
    PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', snapshot_ts) AS snapshot_ts,
    run_id
  FROM `darkstore-monitor.darkstore_stg.stg_inventory`
  WHERE store_id IS NOT NULL AND product_id IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY store_id, product_id ORDER BY snapshot_ts DESC
  ) = 1
) S
ON T.store_id = S.store_id AND T.product_id = S.product_id
WHEN MATCHED AND S.snapshot_ts > T.snapshot_ts THEN
  UPDATE SET
    category = S.category,
    stock_qty = S.stock_qty,
    reorder_level = S.reorder_level,
    expiry_date = S.expiry_date,
    snapshot_ts = S.snapshot_ts,
    last_run_id = S.run_id,
    updated_ts = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
  INSERT (store_id, product_id, category, stock_qty, reorder_level,
          expiry_date, snapshot_ts, last_run_id)
  VALUES (S.store_id, S.product_id, S.category, S.stock_qty, S.reorder_level,
          S.expiry_date, S.snapshot_ts, S.run_id)