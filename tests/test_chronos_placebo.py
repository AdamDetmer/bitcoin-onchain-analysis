"""Kontrola placebo dla Chronos-2: przygotowanie danych i reguła odczytu (bez karty graficznej)."""
import unittest

import numpy as np
import pandas as pd

from src.forecast.chronos_placebo import MIN_SHIFT, make_inputs, random_walks, read, shifted
from src.forecast.deep import CONTEXT

D = pd.date_range("2018-01-01", periods=2000)
COV = pd.DataFrame(np.random.default_rng(0).normal(size=(2000, 3)), D, list("abc"))


class Sets(unittest.TestCase):
    def test_shift_keeps_rows_together_and_moves_far(self):
        for i in range(20):
            s = shifted(COV, i)
            k = int(np.flatnonzero((s.to_numpy() == COV.to_numpy()[0]).all(axis=1))[0])
            self.assertTrue(MIN_SHIFT <= k <= len(COV) - MIN_SHIFT)
            np.testing.assert_array_equal(np.roll(s.to_numpy(), -k, axis=0), COV.to_numpy())

    def test_random_sets_are_reproducible_and_different(self):
        self.assertTrue(random_walks(COV, 1).equals(random_walks(COV, 1)))
        self.assertFalse(random_walks(COV, 1).equals(random_walks(COV, 2)))

    def test_inputs_end_on_forecast_day(self):
        lv, d = pd.Series(np.arange(2000.0), D), D[1500]
        x = make_inputs(lv, COV, None, [d])[0]
        self.assertEqual((len(x["target"]), x["target"][-1]), (CONTEXT, 1500.0))
        self.assertAlmostEqual(float(x["past_covariates"]["b"][-1]), COV.loc[d, "b"], places=5)
        self.assertNotIn("past_covariates", make_inputs(lv, None, None, [d])[0])


class Reading(unittest.TestCase):
    def test_rule(self):
        none, some = [0.0] * 20, [-6.0] * 20
        self.assertEqual(read(-10, {"losowe": none, "przesunięte": none}), "treść")
        self.assertEqual(read(-10, {"losowe": some, "przesunięte": none}), "artefakt")
        self.assertEqual(read(-10, {"losowe": none, "przesunięte": [0.0] * 18 + [-11.0] * 2}), "niejasne")
        self.assertEqual(read(-10, {"losowe": none, "przesunięte": [0.0] * 19 + [-11.0]}), "treść")
        self.assertEqual(read(1, {"losowe": none, "przesunięte": none}), "brak poprawy")


if __name__ == "__main__":
    unittest.main()
