"""Szerokość stresu: bez przyszłości, początek burzy w oknie, prognoza bez podglądania."""
import unittest

import numpy as np
import pandas as pd

from src.summary.stress_breadth import breadth, oos, onset, reading


class StressBreadthTest(unittest.TestCase):
    def test_breadth_ignores_future(self):
        g, i = np.random.default_rng(0), pd.date_range("2022-01-01", periods=420)
        r, rv = pd.DataFrame(g.normal(size=(420, 35)), i), pd.DataFrame(g.chisquare(4, (420, 35)), i)
        r2, rv2 = r.copy(), rv.copy()
        r2.iloc[400:], rv2.iloc[400:] = -9, 99
        pd.testing.assert_frame_equal(breadth(r, rv, 1).iloc[:400], breadth(r2, rv2, 1).iloc[:400])

    def test_onset_window(self):
        s = pd.Series([0, 0, 0, 0, 1, 0, 0, 0, 0.0], pd.date_range("2024-01-01", periods=9))
        ok, y = onset(s, 3, 4)
        self.assertEqual(list(ok[:5]), [True, True, False, False, False])
        self.assertEqual(list(y[:2]), [1, 1])

    def test_oos_finds_real_signal_only(self):
        g, i = np.random.default_rng(1), pd.date_range("2022-01-01", periods=1500)
        x = pd.Series(np.repeat(g.normal(size=215), 7)[:1500], i)
        v = np.exp(x.shift(7).fillna(0) + 0.2 * pd.Series(g.normal(size=1500), i))
        base = pd.DataFrame({"n": g.normal(size=1500)}, i)
        o = oos(v, {"baza": base, "sygnał": base.assign(x=x), "szum": base.assign(x=g.normal(size=1500))})
        self.assertLess(o["sygnał"]["zmiana_bledu_pct"], -20)
        self.assertLess(abs(o["szum"]["zmiana_bledu_pct"]), 3)

    def test_reading(self):
        a, b = {"roznica_po_kontroli": 5, "zakres": [1, 9]}, {"roznica_po_kontroli": 5, "zakres": [-1, 9]}
        self.assertIn("wyprzedza", reading([a, a], -2))
        self.assertIn("nie wyprzedza", reading([a, b], 0.1))
        self.assertEqual(reading([a, a], 0.1), "niejasne")


if __name__ == "__main__":
    unittest.main()
