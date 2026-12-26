"""Surveillance du Data Drift avec Evidently et MySQL."""

import logging
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
from evidently import Report
from evidently.presets import DataDriftPreset
from sqlalchemy import create_engine, text

from src.config import (
    DB_URL,
    FEATURES,
    HOME_COUNTRY,
    REFERENCE_PATH,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

ROOT = Path(__file__).resolve().parents[1]
REPORT_DIR = ROOT / "reports"
REPORT_PATH = REPORT_DIR / "drift_report.html"

SAMPLE_SIZE = 10000


def load_reference():
    """Charge les données historiques de référence."""

    df = pd.read_parquet(REFERENCE_PATH)

    return prepare_features(df)


def load_current():
    """Charge les transactions récentes depuis MySQL."""

    engine = create_engine(DB_URL)

    query = text("""
        SELECT
            transaction_id,
            ts,
            amount,
            merchant,
            country,
            hour
        FROM predictions
        WHERE scored_at IS NOT NULL
        ORDER BY scored_at DESC
        LIMIT :limit
    """)

    with engine.connect() as connection:
        df = pd.read_sql(
            query,
            connection,
            params={"limit": SAMPLE_SIZE},
        )

    engine.dispose()

    if df.empty:
        raise ValueError("Aucune transaction disponible dans MySQL.")

    return prepare_features(df)


def prepare_features(df):
    """Reconstruit exactement les variables utilisées par le modèle."""

    df = df.copy()

    df["amount"] = pd.to_numeric(
        df["amount"], errors="coerce"
    )

    df["hour"] = pd.to_numeric(
        df["hour"], errors="coerce"
    )

    df["log_amount"] = np.log1p(
        df["amount"].clip(lower=0)
    )

    df["is_night"] = (
        (df["hour"] < 6) | (df["hour"] >= 22)
    ).astype(int)

    df["is_foreign"] = (
        df["country"].fillna("") != HOME_COUNTRY
    ).astype(int)

    df["merchant"] = df["merchant"].fillna("unknown").astype(str)
    df["country"] = df["country"].fillna("unknown").astype(str)

    # Conservation exclusive des variables du modèle.
    df = df[FEATURES]

    # Suppression des lignes invalides.
    df = df.replace([np.inf, -np.inf], np.nan)
    df = df.dropna()

    return df


def save_drift_result(drift_share):
    """Enregistre le résultat dans MySQL."""

    engine = create_engine(DB_URL)

    drifted = int(drift_share >= 0.3)

    query = text("""
        INSERT INTO drift_reports (
            checked_at,
            drift_share,
            drifted
        )
        VALUES (
            :checked_at,
            :drift_share,
            :drifted
        )
    """)

    with engine.begin() as connection:
        connection.execute(
            query,
            {
                "checked_at": datetime.now(),
                "drift_share": drift_share,
                "drifted": drifted,
            },
        )

    engine.dispose()


def main():
    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    logging.info("Chargement des données de référence...")
    reference = load_reference()

    logging.info("Chargement des transactions récentes...")
    current = load_current()

    logging.info("Référence : %s transactions", len(reference))
    logging.info("Production : %s transactions", len(current))

    if len(current) < 100:
        raise ValueError(
            "Pas assez de transactions récentes pour effectuer "
            "une comparaison fiable (minimum : 100)."
        )

    logging.info("Exécution de l'analyse Data Drift...")

    report = Report(
        metrics=[DataDriftPreset()]
    )

    snapshot = report.run(
        reference_data=reference,
        current_data=current,
    )

    # Extraction du résultat global.
    results = snapshot.dict()

    drift_metric = next(
        metric
        for metric in results["metrics"]
        if metric["metric_name"].startswith("DriftedColumnsCount")
    )

    drift_count = int(drift_metric["value"]["count"])
    drift_share = float(drift_metric["value"]["share"])

    total_features = len(FEATURES)

    # Génération du rapport HTML.
    snapshot.save_html(str(REPORT_PATH))

    # Sauvegarde dans MySQL.
    save_drift_result(drift_share)

    logging.info("=" * 50)
    logging.info("RÉSULTAT DU DATA DRIFT")
    logging.info("=" * 50)
    logging.info("Variables analysées : %s", total_features)
    logging.info("Variables avec drift : %s", drift_count)
    logging.info("Proportion de drift : %.2f%%", drift_share * 100)

    if drift_share >= 0.3:
        logging.warning("ALERTE : DRIFT IMPORTANT DÉTECTÉ !")
    else:
        logging.info("Surveillance normale : aucun drift global important.")

    logging.info("Rapport HTML : %s", REPORT_PATH)


if __name__ == "__main__":
    main()
