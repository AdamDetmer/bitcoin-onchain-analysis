"""Kruchy spokój: percentyl bez przyszłości, okno w przód, porównanie przy tym samym ryzyku."""
import unittest

import numpy as np
import pandas as pd

from src.summary.fragile_calm import adjusted, ahead, trailing_pct


class FragileCalmTest(unittest.TestCase):
    def test_trailing_pct_ignores_future(self):
        s = pd.Series(np.random.default_rng(0).random(500), pd.date_range("2024-01-01", periods=500))
        z = s.copy()
        z.iloc[301:] = 99
        pd.testing.assert_series_equal(trailing_pct(s).iloc[:301], trailing_pct(z).iloc[:301])

    def test_ahead(self):
        s = pd.Series([0, 0, 1, 0, 0, 0.0], pd.date_range("2024-01-01", periods=6))
        self.assertEqual(list(ahead(s, 2).iloc[:4]), [1, 1, 0, 0])
        self.assertTrue(ahead(s, 2).iloc[4:].isna().all())

    def test_adjusted_removes_risk_level(self):
        g = np.random.default_rng(1)
        risk = pd.Series(g.random(40000))
        frag = pd.Series(g.random(40000) < risk)                    # kruche dni mają wyższe ryzyko...
        y = pd.Series((g.random(40000) < risk).astype(float))       # ...a burza zależy tylko od ryzyka
        raw = 100 * (y[frag].mean() - y[~frag].mean())
        self.assertGreater(raw, 25)
        self.assertLess(abs(adjusted(y, frag, risk)), 4)


if __name__ == "__main__":
    unittest.main()
