"""Testy jednostkowe dla harplus_l1_validation, fomc_diff_and_reversion oraz pareto_frontier."""
from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from src.meta_risk.fomc_diff_and_reversion import compute_fomc_diffs, is_regular_decision
from src.risk.harplus_l1_validation import select_joint_fz0_alpha
from src.risk.pareto_frontier import pareto_mask


class TestThreeImprovements(unittest.TestCase):
    def test_fomc_filter_and_diffs(self) -> None:
        df = pd.DataFrame([
            {
                "date": "2020-01-29",
                "unscheduled": False,
                "text": "Information received suggests the Committee decided to maintain accommodative support and keep rates lower.",
            },
            {
                "date": "2020-08-27",
                "unscheduled": False,
                "text": "The FOMC announced updates to its Statement on Longer-Run Goals and Monetary Policy Strategy.",
            },
            {
                "date": "2022-03-16",
                "unscheduled": False,
                "text": "Information received suggests elevated inflation remains elevated and the Committee decided to raise rates and tighten.",
            },
        ])
        self.assertFalse(is_regular_decision(df.iloc[1]))
        diffs, excl = compute_fomc_diffs(df)
        self.assertEqual(excl, ["2020-08-27"])
        self.assertEqual(len(diffs), 2)
        self.assertGreater(diffs["hd_diff"].iloc[1], 0.0)
        self.assertTrue(0.0 <= diffs["novelty_tfidf"].iloc[1] <= 1.0)
        self.assertTrue(0.0 <= diffs["jaccard_dist"].iloc[1] <= 1.0)

    def test_joint_fz0_alpha_returns_grid_value(self) -> None:
        rng = np.random.default_rng(0)
        Ftr = rng.standard_normal((360, 4))
        ztr = rng.standard_t(5, size=360)
        ratio = {0.01: 1.25, 0.025: 1.28, 0.05: 1.32}
        a = select_joint_fz0_alpha(Ftr, ztr, ratio)
        self.assertIn(a, (0.0, 0.003, 0.01, 0.03))

    def test_pareto_mask_basic(self) -> None:
        costs = np.array([1.0, 2.0, 5.0, 10.0])
        losses = np.array([0.0, -1.0, -0.5, -2.0])
        m = pareto_mask(costs, losses)
        self.assertEqual(m.tolist(), [True, True, False, True])


if __name__ == "__main__":
    unittest.main()
