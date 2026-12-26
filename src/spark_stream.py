"""Kafka -> Spark Structured Streaming -> modèle @production -> MySQL."""
import os
import time

import mlflow
import pandas as pd
import pyspark
from mlflow import MlflowClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from sqlalchemy import create_engine, inspect, text

from src import config
from src.features import add_features, valid_rows

SCHEMA = ("transaction_id string, ts string, amount double, merchant string, "
          "country string, hour int, is_fraud int")
PREDICTION_COLUMNS = ["transaction_id", "ts", "amount", "merchant", "country", "hour", "is_fraud",
                      "score", "is_alert", "model_version", "latency_ms", "scored_at"]


class ProductionModel:
    """Recharge le modèle quand l'alias @production change."""

    def __init__(self):
        self.checked, self.version = 0.0, None

    def get(self):
        if time.time() - self.checked >= 30:
            mv = MlflowClient().get_model_version_by_alias(config.MODEL_NAME, "production")
            if mv.version != self.version:
                self.model = mlflow.sklearn.load_model(f"models:/{config.MODEL_NAME}/{mv.version}")
                self.threshold, self.version = float(mv.tags["threshold"]), mv.version
                print(f"Modèle v{self.version} chargé, seuil {self.threshold:.4f}", flush=True)
            self.checked = time.time()
        return self.model, self.threshold, self.version


def insert(conn, table, df):
    if df.empty:
        return
    cols = list(df.columns)
    sql = f"INSERT IGNORE INTO {table} ({','.join(cols)}) VALUES ({','.join(':' + c for c in cols)})"
    conn.execute(text(sql), df.astype(object).where(df.notna(), None).to_dict("records"))


def make_handler(engine, holder):
    alert_columns = [c["name"] for c in inspect(engine).get_columns("alerts")]

    def handle(batch_df, batch_id):
        pdf = add_features(valid_rows(batch_df)).toPandas()
        if pdf.empty:
            return
        model, threshold, version = holder.get()
        pdf["score"] = model.predict_proba(pdf[config.FEATURES])[:, 1]
        pdf["is_alert"] = (pdf.score >= threshold).astype(int)
        pdf["model_version"] = int(version)
        now = pd.Timestamp.now(tz="UTC").tz_localize(None)
        pdf["ts"] = pd.to_datetime(pdf.ts)
        pdf["scored_at"] = now
        pdf["latency_ms"] = ((now - pdf.ts).dt.total_seconds() * 1000).astype(int)
        alerts = pdf.loc[pdf.is_alert == 1, [c for c in pdf.columns if c in alert_columns]]
        with engine.begin() as conn:  # prédictions et alertes dans la même transaction
            insert(conn, "predictions", pdf[PREDICTION_COLUMNS])
            insert(conn, "alerts", alerts)
        print(f"batch {batch_id} : {len(pdf)} transactions, {len(alerts)} alertes", flush=True)

    return handle


def parse(raw):
    return raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e")).select("e.*")


def main():
    holder = ProductionModel()
    holder.get()
    spark = (
        SparkSession.builder.master("local[2]").appName("fraud-scoring")
        .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
        .option("subscribe", config.TOPIC)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 1000)
        .load()
    )
    engine = create_engine(config.DB_URL, pool_pre_ping=True)
    (parse(raw).writeStream.foreachBatch(make_handler(engine, holder))
        .option("checkpointLocation", str(config.ROOT / "data" / "checkpoints" / "spark"))
        .trigger(processingTime="1 second")
        .start()
        .awaitTermination())


if __name__ == "__main__":
    main()
