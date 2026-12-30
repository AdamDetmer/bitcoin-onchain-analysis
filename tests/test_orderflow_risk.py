"""Testy jednostkowe dla src.risk.orderflow_risk."""
from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from src.risk.orderflow_risk import (
    MICRO_COLS,
    RidgeScaled,
    _select_qr_alpha,
    _tail_quantiles_l1,
    midnight_excluded_targets,
    orderflow_features,
)


def _synthetic_5m(n_days: int = 10, seed: int = 0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    idx = pd.date_range("2024-01-01", periods=n_days * 288, freq="5min")
    ret = rng.normal(0.0, 0.002, size=len(idx))
    close = 50000.0 * np.exp(np.cumsum(ret))
    trades = rng.integers(500, 3000, size=len(idx)).astype(float)
    vol_usdt = trades * rng.uniform(500.0, 1500.0, size=len(idx))
    # w dniu 3 sztucznie większe zlecenia na świecach spadkowych
    d3 = (idx >= "2024-01-04") & (idx < "2024-01-05")
    dn = ret < 0
    vol_usdt[d3 & dn] *= 3.0
    return pd.DataFrame({"ts": idx, "close": close, "volume_usdt": vol_usdt, "trades": trades})


class TestOrderflowRisk(unittest.TestCase):
    def test_orderflow_features_shape_and_asymmetry(self) -> None:
        df = _synthetic_5m(n_days=10)
        F = orderflow_features(df, min_bars=200)
        for col in MICRO_COLS:
            self.assertIn(col, F.columns)
        # dzień 2024-01-04 ma 3x większe zlecenia na świecach spadkowych
        self.assertGreater(F.loc["2024-01-04", "sz_asym_d"], 0.5)
        self.assertTrue((F["down_vol_d"].dropna().between(0.0, 1.0)).all())
        self.assertTrue((F["us_rv_share"].dropna().between(0.0, 1.0)).all())
        self.assertTrue((F["rv_conc_d"].dropna() > 0).all())

    def test_tail_quantiles_monotonic_and_bounded(self) -> None:
        rng = np.random.default_rng(1)
        Ftr = rng.standard_normal((400, 4))
        ztr = rng.standard_t(5, size=400)
        Fse = rng.standard_normal((30, 4))
        ratio = {0.01: 1.2, 0.025: 1.25, 0.05: 1.3}
        alpha = _select_qr_alpha(Ftr, ztr, 0.05, float(np.quantile(ztr, 0.05)))
        self.assertGreaterEqual(alpha, 0.0)
        Q, E, _ = _tail_quantiles_l1(Ftr, ztr, Fse, ratio, use_cv=True)
        for i in range(30):
            self.assertLessEqual(Q[0.01][i], Q[0.025][i] + 1e-12)
            self.assertLessEqual(Q[0.025][i], Q[0.05][i] + 1e-12)
            self.assertLessEqual(E[0.01][i], E[0.025][i] + 1e-12)
            self.assertLessEqual(E[0.025][i], E[0.05][i] + 1e-12)

    def test_midnight_excluded_targets_reduce_variance_or_stay_finite(self) -> None:
        df = _synthetic_5m(n_days=8)
        w0 = midnight_excluded_targets(0, df[["ts", "close"]])
        w60 = midnight_excluded_targets(60, df[["ts", "close"]])
        common = w0.index.intersection(w60.index)
        self.assertGreater(len(common), 4)
        self.assertTrue(np.isfinite(w0.loc["2024-01-03", "r"]))
        self.assertTrue(np.isfinite(w60.loc["2024-01-03", "r"]))
        self.assertNotAlmostEqual(w0.loc["2024-01-03", "r"], w60.loc["2024-01-03", "r"])

    def test_ridge_scaled_predicts_positive_variance(self) -> None:
        rng = np.random.default_rng(2)
        X = pd.DataFrame(rng.standard_normal((120, 4)), columns=["a", "b", "c", "d"])
        y = 1.5 + 0.4 * X["a"] - 0.3 * X["b"] + rng.normal(0, 0.2, 120)
        m = RidgeScaled(["a", "b", "c", "d"]).fit(X.iloc[:90], y.iloc[:90].to_numpy())
        v = m.predict_var(X.iloc[90:])
        self.assertEqual(len(v), 30)
        self.assertTrue(np.all(np.isfinite(v) & (v > 0)))


if __name__ == "__main__":
    unittest.main()
