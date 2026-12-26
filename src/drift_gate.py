"""Code 99 (tâches sautées) si le dernier contrôle n'a pas détecté de dérive."""
import sys

from sqlalchemy import create_engine, text

from src import config

with create_engine(config.DB_URL).connect() as conn:
    drifted = conn.execute(text("SELECT drifted FROM drift_reports ORDER BY id DESC LIMIT 1")).scalar()
print("drifted =", drifted)
if drifted != 1:
    sys.exit(99)
