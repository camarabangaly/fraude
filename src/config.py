import os
from pathlib import Path
import yaml

# =====================================================
# CHEMINS DU PROJET
# =====================================================

ROOT = Path(__file__).resolve().parents[1]

# =====================================================
# PARAMÈTRES DU PROJET
# =====================================================

PARAMS = yaml.safe_load(
    (ROOT / "params.yaml").read_text()
)

# =====================================================
# CONFIGURATION MACHINE LEARNING / MLFLOW
# =====================================================

MODEL_NAME = "fraud-detector"
EXPERIMENT = "fraude-bancaire"

# =====================================================
# CONFIGURATION KAFKA
# =====================================================

TOPIC = "transactions"

KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP",
    "localhost:9092"
)

# =====================================================
# CONFIGURATION DES TRANSACTIONS
# =====================================================

HOME_COUNTRY = "FR"

NUM_FEATURES = [
    "amount",
    "log_amount",
    "hour",
    "is_night",
    "is_foreign"
]

CAT_FEATURES = [
    "merchant",
    "country"
]

FEATURES = NUM_FEATURES + CAT_FEATURES

RAW_COLUMNS = [
    "transaction_id",
    "ts",
    "amount",
    "merchant",
    "country",
    "hour",
    "is_fraud"
]

# =====================================================
# CONFIGURATION MYSQL
# =====================================================

DB_URL = os.getenv(
    "DB_URL",
    "mysql+pymysql://fraud:demo@localhost:3307/fraud"
)

# =====================================================
# DONNÉES DE RÉFÉRENCE POUR LA DÉTECTION DE DRIFT
# =====================================================

REFERENCE_PATH = ROOT / "data" / "reference.parquet"
