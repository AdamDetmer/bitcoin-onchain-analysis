"""Zamknięty rejestr testów i siła wyników negatywnych."""
import unittest

import numpy as np
from scipy.stats import norm

from src.summary.null_strength import days_needed, exaggeration, std_err, verdict
from src.summary.test_registry import CLOSED_N, PRIMARY, check_closed


class ClosedRegistry(unittest.TestCase):
    def test_current_list_passes(self):
        check_closed()
        self.assertEqual(len(PRIMARY), CLOSED_N)

    def test_added_removed_or_reworded_question_stops(self):
        h, q, s, get = PRIMARY[0]
        for changed in (PRIMARY + [("H8", "nowy pomysł", 1, None)], PRIMARY[:-1], [(h, q + "!", s, get)] + PRIMARY[1:]):
            with self.assertRaises(ValueError):
                check_closed(changed)


class NullStrength(unittest.TestCase):
    def test_standard_error_is_recovered(self):
        for eff, se in ((-2.0, 0.8), (0.4, 0.2), (-0.001, 0.4)):
            self.assertAlmostEqual(std_err(eff, norm.cdf(eff / se), 1), se, places=8)
            self.assertAlmostEqual(std_err(eff, 2 * norm.sf(abs(eff / se)), 2), se, places=8)

    def test_sign_mismatch_is_reported(self):
        with self.assertRaises(ValueError):
            std_err(-1.0, 0.9, 1)

    def test_verdict_limits(self):
        self.assertEqual([verdict(x) for x in (-0.5, 0.99, 1.0, 1.99, 2.0)],
                         ["wyklucza 1%", "wyklucza 1%", "wyklucza 2%", "wyklucza 2%", "nie rozstrzyga"])

    def test_exaggeration_and_days_match_simulation(self):
        true, se = 1.2, 0.8
        x = np.random.default_rng(1).normal(true, se, 400_000)
        sig = x[x / se > norm.ppf(0.95)]
        power, ratio = exaggeration(true, se)
        self.assertAlmostEqual(power, len(sig) / len(x), delta=0.005)
        self.assertAlmostEqual(ratio, sig.mean() / true, delta=0.01)
        n = days_needed(true, se, 1000)
        self.assertAlmostEqual(exaggeration(true, se * (1000 / n) ** 0.5)[0], 0.80, delta=0.001)


if __name__ == "__main__":
    unittest.main()
