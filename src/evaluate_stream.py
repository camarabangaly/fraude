
import pandas as pd
from sqlalchemy import create_engine, text
from sklearn.metrics import (
    confusion_matrix,
    classification_report,
    accuracy_score
)

from src.config import DB_URL


def evaluate():

    engine = create_engine(DB_URL)

    query = text("""
        SELECT is_fraud, is_alert
        FROM predictions
    """)

    with engine.connect() as connection:
        df = pd.read_sql(query, connection)

    if df.empty:
        print("Aucune prédiction disponible.")
        return

    y_true = df["is_fraud"].astype(int)
    y_pred = df["is_alert"].astype(int)

    tn, fp, fn, tp = confusion_matrix(
        y_true,
        y_pred,
        labels=[0, 1]
    ).ravel()

    print("\n========== MATRICE DE CONFUSION ==========")

    print(f"TP : {tp}")
    print(f"FP : {fp}")
    print(f"FN : {fn}")
    print(f"TN : {tn}")

    print("\n========== MÉTRIQUES ==========")

    print(f"Accuracy : {accuracy_score(y_true, y_pred):.4f}")

    print("\n========== RAPPORT DE CLASSIFICATION ==========")

    print(
        classification_report(
            y_true,
            y_pred,
            target_names=["Normal", "Fraude"],
            zero_division=0
        )
    )

    engine.dispose()


if __name__ == "__main__":
    evaluate()
