CREATE TABLE IF NOT EXISTS `darkstore-monitor.darkstore_core.hist_inventory` (
  store_id       STRING NOT NULL,
  product_id     STRING NOT NULL,
  category       STRING,
  stock_qty      INT64,
  reorder_level  INT64,
  expiry_date    DATE,
  snapshot_ts    TIMESTAMP,
  snapshot_date  DATE NOT NULL,
  run_id         STRING,
  loaded_ts      TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY snapshot_date
CLUSTER BY store_id, product_id;