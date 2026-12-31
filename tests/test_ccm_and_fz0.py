"""Testy jednostkowe dla src.divergence.ccm_test oraz src.risk.harplus_l1_fz0_check."""
from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from src.divergence.ccm_test import ccm_curve, phase_surrogate
from src.risk.harplus_l1_fz0_check import crisis_episode_bootstrap


class TestCcmAndFz0(unittest.TestCase):
    def test_ccm_detects_unidirectional_coupled_logistic_map(self) -> None:
        # X drives Y (beta_yx = 0.25), while Y does NOT drive X (beta_xy = 0.0)
        n = 500
        x = np.empty(n)
        y = np.empty(n)
        x[0], y[0] = 0.4, 0.2
        for t in range(n - 1):
            x[t + 1] = x[t] * (3.78 - 3.78 * x[t])
            y[t + 1] = y[t] * (3.77 - 3.77 * y[t] - 0.35 * x[t])
        x = x[100:]
        y = y[100:]
        libs = [50, 150, 350]
        _, rho_x_to_y = ccm_curve(y, x, libs, dim=2, tau=1, n_samples=10, seed=0)  # y xmap x (tests x -> y)
        _, rho_y_to_x = ccm_curve(x, y, libs, dim=2, tau=1, n_samples=10, seed=1)  # x xmap y (tests y -> x)
        self.assertGreater(rho_x_to_y[-1], 0.7)
        self.assertGreater(rho_x_to_y[-1] - rho_x_to_y[0], 0.15)
        self.assertGreater(rho_x_to_y[-1], rho_y_to_x[-1] + 0.15)

    def test_phase_surrogate_preserves_shape_mean_std(self) -> None:
        rng = np.random.default_rng(3)
        x = rng.normal(2.0, 1.5, size=256)
        s = phase_surrogate(x, rng)
        self.assertEqual(s.shape, x.shape)
        self.assertAlmostEqual(float(s.mean()), float(x.mean()), places=5)
        self.assertAlmostEqual(float(s.std()), float(x.std()), places=5)

    def test_crisis_episode_bootstrap_returns_valid_ci(self) -> None:
        dates = pd.date_range("2022-05-05", "2022-05-15", freq="D")
        rows = []
        for m, mult in (("REF", 1.0), ("H8", 1.1), ("H8_v2_bezp", 1.02), ("HAR+_H8_L1_FZ0", 0.95)):
            for d in dates:
                rows.append({
                    "date": d, "model": m, "r": -3.0,
                    "VaR0.01": -5.0 * mult, "ES0.01": -6.5 * mult,
                    "VaR0.025": -4.0 * mult, "ES0.025": -5.2 * mult,
                    "VaR0.05": -2.5 * mult, "ES0.05": -3.8 * mult,
                })
        df = pd.DataFrame(rows)
        ep, bs = crisis_episode_bootstrap(df, ["REF", "H8", "H8_v2_bezp", "HAR+_H8_L1_FZ0"], n_paths=200, seed=0)
        self.assertEqual(len(ep), 1)
        self.assertLessEqual(bs["HAR+_H8_L1_FZ0"]["ci95_low_pct"], bs["HAR+_H8_L1_FZ0"]["ci95_high_pct"])


if __name__ == "__main__":
    unittest.main()
