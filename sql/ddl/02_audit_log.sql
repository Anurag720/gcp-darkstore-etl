CREATE TABLE IF NOT EXISTS `darkstore-monitor.darkstore_audit.audit_log` (
  run_id         STRING    NOT NULL,  -- unique ID for one pipeline run
  dag_id         STRING,              -- which DAG handled it
  file_name      STRING,              -- the file that arrived
  file_type      STRING,              -- inventory, orders, ...
  status         STRING    NOT NULL,  -- RECEIVED, LOADING, SUCCESS, FAILED
  rows_read      INT64,               -- rows found in the file
  rows_loaded    INT64,               -- rows that passed checks
  rows_rejected  INT64,               -- rows that failed checks
  start_ts       TIMESTAMP,
  end_ts         TIMESTAMP,
  error_msg      STRING,              -- what went wrong, if anything
  created_ts     TIMESTAMP  DEFAULT CURRENT_TIMESTAMP() NOT NULL
);