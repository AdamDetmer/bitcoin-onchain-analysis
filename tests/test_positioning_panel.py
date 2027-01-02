"""Pobieranie pozycji wielu monet: kolejność wierszy, puste pola i lista monet."""
import unittest

import numpy as np

import pandas as pd

from src.market.positioning_panel import SYMBOLS, metrics_row, short_days

H = "create_time,symbol,sum_open_interest,sum_open_interest_value,count_toptrader_long_short_ratio,sum_toptrader_long_short_ratio,count_long_short_ratio,sum_taker_long_short_vol_ratio\n"


class PanelTest(unittest.TestCase):
    def test_rows_are_sorted_before_taking_last(self):
        r = metrics_row(H + "2026-12-15 23:55:00,X,30,300,1,4,2,1\n2026-12-15 00:05:00,X,10,100,1,1,2,1\n", "2026-12-15")
        self.assertEqual((r["oi"], r["oi_usd"]), (30, 300))
        self.assertAlmostEqual(r["top_pos_ls"], 2.0)                  # średnia geometryczna z 1 i 4

    def test_empty_and_zero_are_missing(self):
        r = metrics_row(H + "2022-05-10 00:05:00,X,10,100,,,2,1\n2022-05-10 00:10:00,X,11,110,0,0,2,1\n", "2022-05-10")
        self.assertTrue(np.isnan(r["top_pos_ls"]))
        self.assertEqual((r["n_top"], r["n_all"]), (0, 2))

    def test_file_without_header(self):
        self.assertEqual(metrics_row("2022-05-10 00:05:00,X,10,100,1,1,2,1\n", "2022-05-10")["oi"], 10)

    def test_short_days(self):
        t = pd.date_range("2022-02-24 05:00", "2022-03-02 05:00", freq="h")
        self.assertEqual(short_days(pd.DataFrame({"open_time": t[(t < "2022-02-26") | (t >= "2022-03-01")]})), ["2022-02-26", "2022-02-27", "2022-02-28"])

    def test_universe(self):
        self.assertEqual((len(SYMBOLS), len(set(SYMBOLS))), (132, 132))
        self.assertFalse({"BTCUSDT", "ETHUSDT", "SOLUSDT", "BTCDOMUSDT", "DEFIUSDT"} & set(SYMBOLS))
        self.assertIn("LUNAUSDT", SYMBOLS)                            # wycofane monety zostają


if __name__ == "__main__":
    unittest.main()
