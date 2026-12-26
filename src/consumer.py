"""
Consumer Kafka pour la détection de fraude bancaire en temps réel.

Fonctionnalités :
- Lecture des transactions depuis Kafka.
- Chargement du modèle MLflow en production.
- Calcul du score de fraude.
- Enregistrement des prédictions dans MySQL.
- Enregistrement automatique des alertes dans MySQL.
- Gestion des erreurs et validation des offsets Kafka.
"""

import json
import logging
import time

from datetime import datetime, timezone

import pandas as pd
import mlflow
from mlflow import MlflowClient

from kafka import KafkaConsumer

from sqlalchemy import create_engine, text

from src import config


# =====================================================
# CONFIGURATION
# =====================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)

MODEL_URI = f"models:/{config.MODEL_NAME}@production"

engine = create_engine(
    config.DB_URL,
    pool_pre_ping=True
)


# =====================================================
# CHARGEMENT DU MODÈLE
# =====================================================

def load_model():

    client = MlflowClient()

    # Récupération de la version en production
    model_info = client.get_model_version_by_alias(
        config.MODEL_NAME,
        "production"
    )

    model_version = int(model_info.version)

    # Chargement du modèle sklearn
    model = mlflow.sklearn.load_model(
        MODEL_URI
    )

    # Récupération du seuil enregistré dans MLflow
    threshold = float(
        model_info.tags.get("threshold", 0.5)
    )

    logger.info(
        "Modèle chargé | Version=%s | Seuil=%.4f",
        model_version,
        threshold
    )

    return model, threshold, model_version


# =====================================================
# PRÉPARATION DES FEATURES
# =====================================================

def prepare_features(transaction):

    amount = float(transaction["amount"])

    hour = int(transaction["hour"])

    country = transaction["country"]

    features = {
        "amount": amount,
        "log_amount": __import__("math").log1p(amount),
        "hour": hour,
        "is_night": int(hour < 6 or hour >= 23),
        "is_foreign": int(country != config.HOME_COUNTRY),
        "merchant": transaction["merchant"],
        "country": country
    }

    return pd.DataFrame(
        [features],
        columns=config.FEATURES
    )


# =====================================================
# ENREGISTREMENT DES PRÉDICTIONS ET ALERTES
# =====================================================

def save_prediction(
    transaction,
    score,
    is_alert,
    model_version,
    latency_ms
):

    # Requête d'enregistrement des prédictions
    prediction_query = text("""
        INSERT INTO predictions (
            transaction_id,
            ts,
            amount,
            merchant,
            country,
            hour,
            is_fraud,
            score,
            is_alert,
            model_version,
            latency_ms,
            scored_at
        )
        VALUES (
            :transaction_id,
            :ts,
            :amount,
            :merchant,
            :country,
            :hour,
            :is_fraud,
            :score,
            :is_alert,
            :model_version,
            :latency_ms,
            :scored_at
        )
        ON DUPLICATE KEY UPDATE
            score = VALUES(score),
            is_alert = VALUES(is_alert),
            model_version = VALUES(model_version),
            latency_ms = VALUES(latency_ms),
            scored_at = VALUES(scored_at)
    """)

    # Requête d'enregistrement des alertes
    alert_query = text("""
        INSERT INTO alerts (
            transaction_id,
            ts,
            amount,
            merchant,
            country,
            score,
            scored_at
        )
        VALUES (
            :transaction_id,
            :ts,
            :amount,
            :merchant,
            :country,
            :score,
            :scored_at
        )
        ON DUPLICATE KEY UPDATE
            score = VALUES(score),
            scored_at = VALUES(scored_at)
    """)

    # Conversion de la date
    transaction_date = datetime.fromisoformat(
        transaction["ts"]
    )

    # Date UTC sans timezone pour MySQL DATETIME
    scored_at = datetime.now(timezone.utc).replace(
        tzinfo=None
    )

    values = {
        "transaction_id": transaction["transaction_id"],
        "ts": transaction_date,
        "amount": transaction.get("amount"),
        "merchant": transaction.get("merchant"),
        "country": transaction.get("country"),
        "hour": transaction.get("hour"),
        "is_fraud": transaction.get("is_fraud"),
        "score": float(score),
        "is_alert": int(is_alert),
        "model_version": int(model_version),
        "latency_ms": int(latency_ms),
        "scored_at": scored_at
    }

    # Enregistrement atomique dans MySQL
    with engine.begin() as connection:

        # Toujours enregistrer la prédiction
        connection.execute(
            prediction_query,
            values
        )

        if is_alert:

            # Enregistrer la transaction suspecte
            connection.execute(
                alert_query,
                values
            )

            logger.warning(
                "ALERTE ENREGISTRÉE | ID=%s | Score=%.4f",
                transaction["transaction_id"],
                score
            )

        else:

            # Supprimer une ancienne alerte si nécessaire
            connection.execute(
                text("""
                    DELETE FROM alerts
                    WHERE transaction_id = :transaction_id
                """),
                {
                    "transaction_id": transaction["transaction_id"]
                }
            )


# =====================================================
# TRAITEMENT D'UNE TRANSACTION
# =====================================================

def process_transaction(
    transaction,
    model,
    threshold,
    model_version
):

    start = time.perf_counter()

    # Préparation des données
    features = prepare_features(transaction)

    # Calcul des probabilités
    probabilities = model.predict_proba(features)

    # Probabilité de la classe fraude (1)
    score = float(probabilities[0][1])

    # Comparaison avec le seuil
    is_alert = score >= threshold

    # Calcul de la latence
    latency_ms = (
        time.perf_counter() - start
    ) * 1000

    # Enregistrement dans MySQL
    save_prediction(
        transaction=transaction,
        score=score,
        is_alert=is_alert,
        model_version=model_version,
        latency_ms=latency_ms
    )

    if is_alert:

        logger.warning(
            "FRAUDE SUSPECTÉE | ID=%s | Score=%.4f | Seuil=%.4f",
            transaction["transaction_id"],
            score,
            threshold
        )

    else:

        logger.info(
            "Transaction normale | ID=%s | Score=%.4f",
            transaction["transaction_id"],
            score
        )


# =====================================================
# DÉMARRAGE DU CONSUMER KAFKA
# =====================================================

def start_consumer():

    logger.info("Démarrage du consumer Kafka...")

    # Chargement du modèle
    model, threshold, model_version = load_model()

    # Connexion à Kafka
    consumer = KafkaConsumer(
        config.TOPIC,
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        value_deserializer=lambda value: json.loads(
            value.decode("utf-8")
        ),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id="fraud-detection-group"
    )

    logger.info(
        "Consumer connecté | Topic=%s",
        config.TOPIC
    )

    try:

        for message in consumer:

            transaction = message.value

            try:

                process_transaction(
                    transaction,
                    model,
                    threshold,
                    model_version
                )

                # Valider le message uniquement après
                # l'enregistrement réussi dans MySQL.
                consumer.commit()

            except Exception:

                logger.exception(
                    "Erreur pendant le traitement de la transaction : %s",
                    transaction.get("transaction_id", "inconnue")
                )

                # Ne pas valider l'offset :
                # Kafka pourra retraiter le message.
                raise

    except KeyboardInterrupt:

        logger.info("Arrêt du consommateur demandé.")

    finally:

        consumer.close()
        engine.dispose()

        logger.info("Consommateur arrêté.")


# =====================================================
# POINT D'ENTRÉE
# =====================================================

if __name__ == "__main__":

    start_consumer()
