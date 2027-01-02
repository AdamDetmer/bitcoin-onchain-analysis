"""Porównanie z opublikowanymi danymi: własności strat i symulacja historyczna."""
import unittest

import numpy as np
import pandas as pd

from src.summary.published_check import ALPHA, calendar, hist_sim, linear_loss, loss_property


class Losses(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.p = loss_property(n=1_000_000)

    def test_fz0_is_lowest_for_true_values(self):
        fz = {k: v["fz0"] for k, v in self.p.items()}
        self.assertEqual(min(fz, key=fz.get), "prawdziwe VaR i ES")

    def test_article_loss_prefers_es_near_zero(self):
        a = {k: v["strata_artykulu"] for k, v in self.p.items()}
        self.assertEqual(min(a, key=a.get), "ES bliski zera")

    def test_linear_loss_by_hand(self):
        r, v, e = pd.Series([-0.05, 0.01]), pd.Series([-0.03, -0.03]), pd.Series([-0.04, -0.04])
        got = linear_loss(r, v, e, ALPHA)
        self.assertAlmostEqual(got[0], 0.02 * 0.99 / 0.01 + 0.04 - 0.05)
        self.assertAlmostEqual(got[1], 0.04)


class HistoricalSimulation(unittest.TestCase):
    def test_uses_only_past_days(self):
        d = pd.date_range("2024-01-01", periods=300)
        x = pd.Series(np.random.default_rng(0).normal(size=300), d)
        v, e = hist_sim(x, d[260:261])
        y = x.copy()
        y.iloc[260:] = -99.0
        v2, e2 = hist_sim(y, d[260:261])
        self.assertEqual((v.iloc[0], e.iloc[0]), (v2.iloc[0], e2.iloc[0]))
        self.assertLessEqual(e.iloc[0], v.iloc[0])



class Calendar(unittest.TestCase):
    def test_known_pattern(self):
        t = pd.date_range("2024-01-01", "2024-03-31 23:55", freq="5min")
        s = np.where(t.dayofweek == 5, 0.5, 1.0) * np.where(t.hour == 14, 2.0, np.where(t.hour == 5, 0.5, 1.0)) * 0.001
        c = calendar(pd.Series(np.exp(np.cumsum(s * np.where(np.arange(len(t)) % 2, 1, -1))), t))
        self.assertAlmostEqual(c["sobota_ile_razy_mniejsza_wariancja_typowa"], 4.0, places=1)
        self.assertAlmostEqual(c["sobota_ile_razy_mniejsza_zmiennosc_typowa"], 2.0, places=1)
        self.assertEqual((c["godzina_najspokojniejsza"], c["godzina_najbardziej_zmienna"]), (5, 14))


if __name__ == "__main__":
    unittest.main()
