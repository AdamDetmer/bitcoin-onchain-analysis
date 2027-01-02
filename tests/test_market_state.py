"""Karta stanu rynku: percentyle bez dnia dzisiejszego, epizody, zmiana straty w podzbiorze dni."""
import unittest

import numpy as np
import pandas as pd

from src.summary.market_state import change, episodes, pct_rank, word


class MarketStateTest(unittest.TestCase):
    def test_pct_rank(self):
        s = pd.Series([5.0, 1, 2, 3, 4], pd.to_datetime(["2020-01-01", "2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04"]))
        self.assertEqual(pct_rank(s, 365), 100)
        self.assertEqual(pct_rank(s, None), 75)
        self.assertEqual([word(x) for x in (5, 50, 95)], ["nisko", "w normie", "wysoko"])

    def test_episodes(self):
        d = pd.date_range("2026-01-01", periods=40)
        f = pd.Series(False, d)
        f.iloc[[2, 3, 9, 30]] = True
        e = episodes(f)
        self.assertEqual(list(e[e >= 0]), [0, 0, 0, 1])
        self.assertTrue((e[~f] == -1).all())

    def test_change(self):
        b = pd.DataFrame({0.05: [1.0, 1, 4, 4], 0.01: [2.0, 2, 2, 2]})
        a = pd.DataFrame({0.05: [0.9, 0.9, 4, 4], 0.01: [2.0, 2, 2, 2]})
        self.assertAlmostEqual(change(a, b, np.array([1, 1, 0, 0], bool)), -5)
        self.assertAlmostEqual(change(a, b, np.array([0, 0, 1, 1], bool)), 0)


if __name__ == "__main__":
    unittest.main()
