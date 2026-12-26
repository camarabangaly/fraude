from datetime import datetime
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT = Path(__file__).resolve().parents[1]
PY = (f"cd {PROJECT} && export MLFLOW_TRACKING_URI=sqlite:///mlflow.db "
      f"PYSPARK_PYTHON={PROJECT}/.venv/bin/python && .venv/bin/python -m")
ARGS = {"start_date": datetime(2026, 1, 1), "catchup": False, "max_active_runs": 1}


def task(task_id, module):
    # Un code de sortie 99 met la tâche et les suivantes en "skipped"
    return BashOperator(task_id=task_id, bash_command=f"{PY} {module}")


def retrain_chain():
    build = task("build_dataset", "src.retrain_data")
    version = task("dvc_version", "dvc add data/retrain/raw.csv")
    prepare = task("validate_and_prepare",
                   "src.prepare --input data/retrain/raw.csv --output data/retrain/features.parquet")
    train = task("train_gate_promote", "src.train --data data/retrain/features.parquet")
    build >> version >> prepare >> train
    return build


with DAG("fraud_drift_check", schedule="*/10 * * * *", **ARGS):
    task("drift_check", "src.drift_check") >> task("drift_gate", "src.drift_gate") >> retrain_chain()

with DAG("fraud_weekly_retrain", schedule="@weekly", **ARGS):
    retrain_chain()
