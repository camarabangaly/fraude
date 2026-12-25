"""Générateur de transactions (graine fixe, mode dérive)."""
import argparse
import json
import time
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pandas as pd

from src import config

COUNTRIES = ["FR", "ES", "BE", "DE", "IT"]
NEW_COUNTRIES = ["US", "CN", "AE"]
MERCHANTS = ["alimentation", "carburant", "restaurant", "electronique", "voyage", "en_ligne"]


def _hours(rng, n, night_weight):
    weights = np.ones(24)
    weights[8:22] = 6.0
    weights[[23, 0, 1, 2, 3, 4, 5]] = night_weight
    return rng.choice(24, size=n, p=weights / weights.sum())


def make_transactions(n, rng, drift=False, run_id="h", offset=0, start="2026-11-01"):
    fraud = rng.random(n) < 0.02  # environ 2 % de fraudes
    amount = np.where(fraud, rng.lognormal(5.6, 0.9, n), rng.lognormal(3.5, 0.9, n))
    merchant = np.where(
        fraud,
        rng.choice(MERCHANTS, n, p=[0.06, 0.05, 0.05, 0.34, 0.20, 0.30]),
        rng.choice(MERCHANTS, n, p=[0.35, 0.18, 0.18, 0.08, 0.06, 0.15]),
    )
    country = np.where(
        fraud,
        rng.choice(COUNTRIES, n, p=[0.40, 0.15, 0.10, 0.15, 0.20]),
        rng.choice(COUNTRIES, n, p=[0.75, 0.08, 0.07, 0.06, 0.04]),
    )
    hour = np.where(fraud, _hours(rng, n, 9.0), _hours(rng, n, 0.7))
    if drift:  # montants plus élevés et nouveaux pays
        amount = amount * 3
        moved = rng.random(n) < np.where(fraud, 0.7, 0.4)
        country = np.where(moved, rng.choice(NEW_COUNTRIES, n), country)
    ts = pd.date_range(start, periods=n, freq="50s")
    return pd.DataFrame({
        "transaction_id": [f"{run_id}-{offset + i}" for i in range(n)],
        "ts": ts.strftime("%Y-%m-%d %H:%M:%S.%f").str[:-3],
        "amount": amount.round(2).clip(0.5),
        "merchant": merchant,
        "country": country,
        "hour": hour.astype(int),
        "is_fraud": fraud.astype(int),
    })


def utc_now():
    return datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def stream(rate, drift, seed):
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode(),
    )
    rng = np.random.default_rng(seed)
    run_id, offset = f"s{int(time.time())}", 0
    print(f"Envoi de {rate} tx/s, dérive={drift}", flush=True)
    while True:
        batch = make_transactions(rate, rng, drift, run_id, offset)
        for record in batch.to_dict("records"):
            record["ts"] = utc_now()
            producer.send(config.TOPIC, record)
            time.sleep(1 / rate)
        offset += rate


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["history", "stream"])
    parser.add_argument("--drift", action="store_true")
    parser.add_argument("--n", type=int, default=config.PARAMS["data"]["n_history"])
    parser.add_argument("--seed", type=int, default=config.PARAMS["data"]["seed"])
    parser.add_argument("--rate", type=int, default=20)
    parser.add_argument("--out", default=str(config.ROOT / "data" / "raw" / "transactions.csv"))
    args = parser.parse_args()
    if args.mode == "stream":
        stream(args.rate, args.drift, args.seed)
        return
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    df = make_transactions(args.n, np.random.default_rng(args.seed), args.drift)
    df.to_csv(args.out, index=False)
    print(f"{len(df)} transactions, {df.is_fraud.sum()} fraudes -> {args.out}")


if __name__ == "__main__":
    main()
