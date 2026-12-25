"""Optuna + MLflow, quality gate PR-AUC, promotion @production."""
import argparse
import sys

import mlflow
import numpy as np
import optuna
import pandas as pd
from mlflow import MlflowClient
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.metrics import average_precision_score, precision_recall_curve, precision_score, recall_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

from src import config


def split(df):
    """Découpage temporel 60/20/20 par source. Le test porte sur les données récentes si présentes."""
    parts = {"train": [], "valid": [], "test": []}
    for source, group in df.groupby("source"):
        group = group.sort_values("ts")
        a, b = int(len(group) * 0.6), int(len(group) * 0.8)
        parts["train"].append(group.iloc[:a])
        parts["valid"].append((source, group.iloc[a:b]))
        parts["test"].append((source, group.iloc[b:]))

    def pick(items):
        recent = [g for s, g in items if s == "recent"]
        return pd.concat(recent or [g for _, g in items])

    return pd.concat(parts["train"]), pick(parts["valid"]), pick(parts["test"])


def build(params):
    params = dict(params)
    kind = params.pop("model")
    if kind == "rf":
        clf = RandomForestClassifier(class_weight="balanced_subsample", random_state=42, n_jobs=-1, **params)
    else:
        clf = HistGradientBoostingClassifier(random_state=42, **params)
    encoder = OneHotEncoder(handle_unknown="ignore", sparse_output=False)
    pre = ColumnTransformer([("cat", encoder, config.CAT_FEATURES)], remainder="passthrough")
    return Pipeline([("pre", pre), ("clf", clf)])


def suggest(trial):
    if trial.suggest_categorical("model", ["rf", "gbt"]) == "rf":
        return {
            "model": "rf",
            "n_estimators": trial.suggest_int("n_estimators", 50, 200, step=50),
            "max_depth": trial.suggest_int("max_depth", 4, 12),
            "min_samples_leaf": trial.suggest_int("min_samples_leaf", 2, 30),
        }
    return {
        "model": "gbt",
        "learning_rate": trial.suggest_float("learning_rate", 0.01, 0.2, log=True),
        "max_leaf_nodes": trial.suggest_int("max_leaf_nodes", 7, 31),
        "min_samples_leaf": trial.suggest_int("gbt_min_samples_leaf", 20, 100),
        "max_iter": trial.suggest_int("max_iter", 50, 200, step=50),
    }


def score(model, df):
    return model.predict_proba(df[config.FEATURES])[:, 1]


def best_threshold(y, p):
    """Seuil maximisant F2 : une fraude manquée coûte plus qu'une fausse alerte."""
    precision, recall, thresholds = precision_recall_curve(y, p)
    f2 = 5 * precision * recall / np.clip(4 * precision + recall, 1e-9, None)
    return float(thresholds[np.argmax(f2[:-1])])


def passes_gate(pr_auc, champion_pr_auc, min_pr_auc, tolerance):
    if pr_auc < min_pr_auc:
        return False
    return champion_pr_auc is None or pr_auc >= champion_pr_auc - tolerance


def champion():
    try:
        return mlflow.sklearn.load_model(f"models:/{config.MODEL_NAME}@production")
    except mlflow.exceptions.MlflowException:
        return None  # premier entraînement


def train(data_path):
    cfg = config.PARAMS["train"]
    train_df, valid_df, test_df = split(pd.read_parquet(data_path))
    mlflow.set_experiment(config.EXPERIMENT)
    optuna.logging.set_verbosity(optuna.logging.WARNING)

    with mlflow.start_run() as run:
        def objective(trial):
            params = suggest(trial)
            with mlflow.start_run(nested=True):
                model = build(params).fit(train_df[config.FEATURES], train_df.is_fraud)
                value = average_precision_score(valid_df.is_fraud, score(model, valid_df))
                mlflow.log_params(params)
                mlflow.log_metric("valid_pr_auc", value)
            trial.set_user_attr("params", params)
            return value

        study = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=42))
        study.optimize(objective, n_trials=cfg["n_trials"])
        params = study.best_trial.user_attrs["params"]
        model = build(params).fit(train_df[config.FEATURES], train_df.is_fraud)

        threshold = best_threshold(valid_df.is_fraud, score(model, valid_df))
        p_test = score(model, test_df)
        metrics = {
            "test_pr_auc": average_precision_score(test_df.is_fraud, p_test),
            "test_recall": recall_score(test_df.is_fraud, p_test >= threshold),
            "test_precision": precision_score(test_df.is_fraud, p_test >= threshold, zero_division=0),
            "threshold": threshold,
        }
        current = champion()
        champion_pr_auc = None
        if current is not None:
            champion_pr_auc = average_precision_score(test_df.is_fraud, score(current, test_df))
            metrics["champion_test_pr_auc"] = champion_pr_auc
        mlflow.log_params(params)
        mlflow.log_metrics(metrics)
        print({k: round(v, 3) for k, v in metrics.items()}, params)

        if not passes_gate(metrics["test_pr_auc"], champion_pr_auc, cfg["min_pr_auc"], cfg["tolerance"]):
            mlflow.set_tag("quality_gate", "failed")
            print("QUALITY GATE : ÉCHEC, @production inchangé")
            return False

        mlflow.set_tag("quality_gate", "passed")
        info = mlflow.sklearn.log_model(
            model, name="model", registered_model_name=config.MODEL_NAME,
            serialization_format="cloudpickle",
        )
        client = MlflowClient()
        version = info.registered_model_version
        client.set_model_version_tag(config.MODEL_NAME, version, "threshold", str(threshold))
        client.set_model_version_tag(config.MODEL_NAME, version, "run_id", run.info.run_id)
        client.set_registered_model_alias(config.MODEL_NAME, "production", version)

        # Référence de dérive = données apprises par le modèle promu
        recent = train_df[train_df.source == "recent"]
        config.REFERENCE_PATH.parent.mkdir(parents=True, exist_ok=True)
        (recent if len(recent) else train_df).to_parquet(config.REFERENCE_PATH, index=False)
        print(f"QUALITY GATE : OK, version {version} -> @production")
        return True


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", default=str(config.ROOT / "data/features.parquet"))
    if not train(parser.parse_args().data):
        sys.exit(1)


if __name__ == "__main__":
    main()
