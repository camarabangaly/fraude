"""Jeu de réentraînement : historique + transactions récentes étiquetées."""
import sys

import pandas as pd
from sqlalchemy import create_engine

from src import config


def main():
    query = (f"SELECT {','.join(config.RAW_COLUMNS)} FROM predictions "
             "WHERE is_fraud IS NOT NULL ORDER BY scored_at DESC LIMIT 10000")
    recent = pd.read_sql(query, create_engine(config.DB_URL))
    if recent.is_fraud.sum() < 50:
        print("Trop peu de fraudes étiquetées")
        sys.exit(99)
    recent["ts"] = pd.to_datetime(recent.ts).dt.strftime("%Y-%m-%d %H:%M:%S.%f").str[:-3]
    history = pd.read_csv(config.ROOT / "data/raw/transactions.csv").tail(20000)
    out = config.ROOT / "data/retrain/raw.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    data = pd.concat([history.assign(source="history"), recent.assign(source="recent")])
    data.to_csv(out, index=False)
    print(f"{len(history)} historiques + {len(recent)} récentes -> {out}")


if __name__ == "__main__":
    main()
