CREATE TABLE IF NOT EXISTS predictions (
  transaction_id VARCHAR(40) PRIMARY KEY,
  ts DATETIME(3) NOT NULL,
  amount DOUBLE, merchant VARCHAR(30), country CHAR(2), hour TINYINT,
  is_fraud TINYINT NULL,
  score DOUBLE, is_alert TINYINT, model_version INT,
  latency_ms INT, scored_at DATETIME(3),
  INDEX (scored_at)
);
CREATE TABLE IF NOT EXISTS alerts (
  transaction_id VARCHAR(40) PRIMARY KEY,
  ts DATETIME(3), amount DOUBLE, merchant VARCHAR(30), country CHAR(2),
  score DOUBLE, scored_at DATETIME(3),
  INDEX (scored_at)
);
CREATE TABLE IF NOT EXISTS drift_reports (
  id INT AUTO_INCREMENT PRIMARY KEY,
  checked_at DATETIME, drift_share DOUBLE, drifted TINYINT
);
