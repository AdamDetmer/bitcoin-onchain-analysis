"""Test na wielu monetach: regresja kwantylowa, brak zaglądania w przyszłość, przerwy w notowaniach, blokada testu głównego."""
import os
import unittest
from unittest import mock

import numpy as np
import pandas as pd

import src.risk.coin_panel as C


def fake(T=900, N=35, seed=0):
    g = np.random.default_rng(seed)
    d = pd.date_range("2023-01-01", periods=T)
    c = [f"M{i}" for i in range(N)]
    r = pd.DataFrame(3 * g.standard_t(5, (T, N)), d, c)
    return {"r": r, "rv": r ** 2 * 0.5 + 3 + g.random((T, N))}


class CoinPanelTest(unittest.TestCase):
    def test_qfit_matches_sklearn(self):
        from sklearn.linear_model import QuantileRegressor
        g = np.random.default_rng(1)
        u = g.random(3000) - 0.5
        z = g.standard_normal(3000) * (1 + 0.6 * u)
        for lv in (0.05, 0.025):
            m = QuantileRegressor(quantile=lv, alpha=0, solver="highs").fit(u[:, None], z)
            pin = lambda a, b: np.mean((z - a - b * u) * (lv - (z - a - b * u < 0)))
            self.assertAlmostEqual(pin(*C.qfit(z, u, lv)), pin(m.intercept_, m.coef_[0]), places=5)

    def test_rank(self):
        S = pd.DataFrame(np.vstack([np.arange(40.0), np.r_[np.arange(10.0), np.full(30, np.nan)]]))
        u = C.rank(S)
        self.assertAlmostEqual(u.iloc[0].mean(), 0)
        self.assertGreater(u.iloc[0, -1], 0.45)
        self.assertTrue((u.iloc[1] == 0).all())                         # za mało monet: bez sygnału

    def test_forecast_ignores_future(self):
        P = fake()
        U = C.rank(pd.DataFrame(np.random.default_rng(2).random(P["r"].shape), P["r"].index, P["r"].columns))
        V = lambda P, U: C.evaluate(P["r"].to_numpy(), P["rv"].to_numpy(), C.features(P), P["r"].index, U.to_numpy())["V"]
        a, cut = V(P, U), 600
        Q = {k: v.copy() for k, v in P.items()}
        W = U.copy()
        Q["r"].iloc[cut + 1:] *= 5                                      # zmieniamy tylko dni po dniu prognozy
        Q["rv"].iloc[cut + 1:] *= 9
        W.iloc[cut + 1:] = 0.4
        np.testing.assert_allclose(a[:cut + 1], V(Q, W)[:cut + 1])
        self.assertTrue(np.isfinite(a[cut]).any())

    def test_gap_starts_new_coin(self):
        t = pd.date_range("2024-01-01", periods=72, freq="h").append(pd.date_range("2024-02-01", periods=72, freq="h"))
        k = pd.DataFrame({"open_time": t, "close": np.r_[np.linspace(1, 1.1, 72), np.linspace(11, 12, 72)], "quote_volume": 1.0})
        d = C.coin_days(k)
        self.assertEqual(d["life"].nunique(), 2)
        self.assertLess(d["r"].abs().max(), 20)                         # skok z 1,1 na 11 nie jest zwrotem

    def test_main_run_is_locked(self):
        with mock.patch.object(C, "CONSENT", os.path.join("nie", "ma")), mock.patch.object(C, "prices", side_effect=AssertionError):
            with self.assertRaises(SystemExit):
                C.run(1, 1)

    def test_verdict_rules(self):
        t = lambda d, p, se=0.02: {"zmiana_pct": d, "p": p, "blad_pct": se}
        self.assertEqual(C.verdict(t(-0.2, 0.001), 0.99, 12, -0.05), "potwierdzona")
        self.assertIn("bez znaczenia", C.verdict(t(-0.02, 0.01), 0.99, 2, -0.05))
        self.assertIn("odwrotny", C.verdict(t(-0.2, 0.001), 0.99, -12, -0.05))
        self.assertIn("odrzucona", C.verdict(t(0.01, 0.7), 0.3, 1, -0.05))
        self.assertEqual(C.verdict(t(-0.04, 0.06, 0.03), 0.9, 4, -0.05), "nierozstrzygnięte")
        self.assertNotEqual(C.verdict(t(-0.2, 0.001), 0.90, 12, -0.05), "potwierdzona")      # placebo równie dobre

    def test_planted_effect_is_found_and_has_right_sign(self):
        P = fake(1100, 60)
        U = C.fake_rank(P["r"].shape, np.ones(P["r"].shape, bool), np.random.default_rng(3))
        r = P["r"].to_numpy().copy()
        r[1:] = np.where(r[1:] < 0, r[1:] * (1 + 0.9 * U[:-1]), r[1:])
        F, d = C.features(P), P["r"].index
        a = C.evaluate(r, P["rv"].to_numpy(), F, d, U)
        t = C.compare(a, C.evaluate(r, P["rv"].to_numpy(), F, d, None), d)
        self.assertLess(t["p"], 0.01)
        self.assertTrue((a["slopes"].mean(0)[1:] > 0).all())


if __name__ == "__main__":
    unittest.main()
