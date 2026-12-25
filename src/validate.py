"""Contrat de données Pandera."""
import pandera.pandas as pa

from src.generator import MERCHANTS

SCHEMA = pa.DataFrameSchema(
    {
        "transaction_id": pa.Column(str, unique=True),
        "ts": pa.Column(str),
        "amount": pa.Column(float, pa.Check.in_range(0.01, 1_000_000), coerce=True),
        "merchant": pa.Column(str, pa.Check.isin(MERCHANTS)),
        # Pas de liste fermée de pays : un nouveau pays est une dérive, pas une erreur.
        "country": pa.Column(str, pa.Check.str_matches(r"^[A-Z]{2}$")),
        "hour": pa.Column(int, pa.Check.in_range(0, 23), coerce=True),
        "is_fraud": pa.Column(int, pa.Check.isin([0, 1]), coerce=True),
    }
)


def validate(df):
    return SCHEMA.validate(df, lazy=True)
