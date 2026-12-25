"""Batch : validation Pandera puis features Spark -> parquet."""
import argparse

import pandas as pd
from pyspark.sql import SparkSession

from src import config
from src.features import add_features
from src.validate import validate


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default=str(config.ROOT / "data/raw/transactions.csv"))
    parser.add_argument("--output", default=str(config.ROOT / "data/features.parquet"))
    args = parser.parse_args()

    df = pd.read_csv(args.input, dtype={"transaction_id": str, "ts": str})
    validate(df[config.RAW_COLUMNS])  # échoue ici si les données sont invalides

    spark = SparkSession.builder.master("local[*]").appName("prepare").config("spark.hadoop.fs.defaultFS", "file:///").getOrCreate()
    sdf = spark.read.csv(args.input, header=True, inferSchema=False)
    sdf = sdf.selectExpr(
        "transaction_id", "ts", "cast(amount as double) amount", "merchant", "country",
        "cast(hour as int) hour", "cast(is_fraud as int) is_fraud",
        *(["source"] if "source" in df.columns else ["'history' as source"]),
    )
    add_features(sdf).write.mode("overwrite").parquet(args.output)
    spark.stop()
    print(f"Features écrites dans {args.output}")


if __name__ == "__main__":
    main()
