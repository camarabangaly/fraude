import os
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
PARAMS = yaml.safe_load((ROOT / "params.yaml").read_text())

MODEL_NAME = "fraud-detector"
EXPERIMENT = "fraude-bancaire"
TOPIC = "transactions"
HOME_COUNTRY = "FR"

NUM_FEATURES = ["amount", "log_amount", "hour", "is_night", "is_foreign"]
CAT_FEATURES = ["merchant", "country"]
FEATURES = NUM_FEATURES + CAT_FEATURES
RAW_COLUMNS = ["transaction_id", "ts", "amount", "merchant", "country", "hour", "is_fraud"]

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
DB_URL = os.getenv("DB_URL", "mysql+pymysql://fraud:fraud@localhost:3306/fraud")
REFERENCE_PATH = ROOT / "data" / "reference.parquet"
