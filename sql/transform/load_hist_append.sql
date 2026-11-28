MERGE `darkstore-monitor.darkstore_core.hist_inventory` T
USING (
  SELECT
    store_id,
    product_id,
    category,
    CAST(stock_qty AS INT64) AS stock_qty,
    CAST(reorder_level AS INT64) AS reorder_level,
    SAFE_CAST(NULLIF(expiry_date, '') AS DATE) AS expiry_date,
    PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', snapshot_ts) AS snapshot_ts,
    DATE(PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', snapshot_ts)) AS snapshot_date,
    run_id
  FROM `darkstore-monitor.darkstore_stg.stg_inventory`
  WHERE store_id IS NOT NULL AND product_id IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY store_id, product_id, snapshot_ts ORDER BY load_ts DESC
  ) = 1
) S
ON T.store_id = S.store_id
   AND T.product_id = S.product_id
   AND T.snapshot_ts = S.snapshot_ts
   AND T.snapshot_date = S.snapshot_date
WHEN NOT MATCHED THEN
  INSERT (store_id, product_id, category, stock_qty, reorder_level,
          expiry_date, snapshot_ts, snapshot_date, run_id)
  VALUES (S.store_id, S.product_id, S.category, S.stock_qty, S.reorder_level,
          S.expiry_date, S.snapshot_ts, S.snapshot_date, S.run_id)