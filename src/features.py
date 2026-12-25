"""Features Spark, partagées par le batch et le streaming."""
from pyspark.sql import functions as F

from src import config
from src.generator import MERCHANTS


def valid_rows(df):
    return df.filter(
        F.col("transaction_id").isNotNull()
        & F.col("ts").isNotNull()
        & (F.col("amount") > 0)
        & F.col("hour").between(0, 23)
        & F.col("merchant").isin(MERCHANTS)
        & F.col("country").rlike("^[A-Z]{2}$")
    )


def add_features(df):
    return (
        df.withColumn("log_amount", F.log1p("amount"))
        .withColumn("is_night", ((F.col("hour") < 6) | (F.col("hour") >= 23)).cast("int"))
        .withColumn("is_foreign", (F.col("country") != config.HOME_COUNTRY).cast("int"))
    )
