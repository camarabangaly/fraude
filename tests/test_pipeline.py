import numpy as np
import pandas as pd
import pytest
from pandera.errors import SchemaErrors

from src.generator import NEW_COUNTRIES, make_transactions
from src.train import passes_gate
from src.validate import validate


def data(drift=False):
    return make_transactions(3000, np.random.default_rng(1), drift)


def test_generator_is_reproducible():
    pd.testing.assert_frame_equal(data(), data())


def test_drift_mode():
    assert data(drift=True).amount.median() > 2 * data().amount.median()
    assert data(drift=True).country.isin(NEW_COUNTRIES).any()


def test_validation_rejects_negative_amount():
    bad = data()
    bad.loc[0, "amount"] = -5
    with pytest.raises(SchemaErrors):
        validate(bad)


def test_quality_gate():
    assert passes_gate(0.70, None, 0.60, 0.01)
    assert not passes_gate(0.55, None, 0.60, 0.01)
    assert not passes_gate(0.688, 0.76, 0.60, 0.01)
