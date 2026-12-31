from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from src.summary.raw_to_h8 import (
    _poison_frame,
    clean_cdd,
    compare_series,
    one_day_leak_probe,
    rv_from_candles,
    transform_layer,
)


class RawToH8Tests(unittest.TestCase):
    def test_rv_is_rebuilt_from_contiguous_five_minute_closes(self) -> None:
        ts = pd.date_range("2025-01-01", periods=576, freq="5min")
        close = np.exp(np.arange(len(ts), dtype=float) * 0.001)
        result = rv_from_candles(pd.DataFrame({"ts": ts, "close": close}))

        self.assertEqual(len(result), 2)
        self.assertAlmostEqual(result.loc[0, "rv"], np.sqrt(287) * 0.001, places=10)
        self.assertAlmostEqual(result.loc[1, "rv"], np.sqrt(288) * 0.001, places=10)
        self.assertTrue(result["rv_bv"].notna().all())
        self.assertEqual(result["n_obs"].tolist(), [287, 288])

    def test_rv_rejects_day_below_minimum_return_count(self) -> None:
        ts = pd.date_range("2025-01-01", periods=269, freq="5min")
        close = np.exp(np.arange(len(ts), dtype=float) * 0.001)
        result = rv_from_candles(pd.DataFrame({"ts": ts, "close": close}))

        self.assertTrue(result.loc[0, "rv"] != result.loc[0, "rv"])
        self.assertTrue(result.loc[0, "rv_bv"] != result.loc[0, "rv_bv"])

    def test_sum7_has_zero_fill_but_requires_an_observation(self) -> None:
        dates = pd.date_range("2025-01-01", periods=9, freq="D")
        values = pd.Series([np.nan, 2.0, np.nan, 3.0, np.nan, np.nan, np.nan, np.nan, 4.0])

        transformed = transform_layer(values, "sum7", pd.Series(dates))

        self.assertTrue(transformed.iloc[5] != transformed.iloc[5])
        self.assertEqual(transformed.iloc[6], 5.0)
        self.assertEqual(transformed.iloc[7], 5.0)
        self.assertEqual(transformed.iloc[8], 7.0)

    def test_comparison_checks_values_and_missing_day_positions(self) -> None:
        dates = pd.date_range("2025-01-01", periods=4, freq="D")
        original = pd.Series([1.0, np.nan, 3.0, 0.0], index=dates)
        same = pd.Series([1.0 + 1e-10, np.nan, 3.0, 0.0], index=dates)
        moved_missing = pd.Series([1.0, 2.0, np.nan, 0.0], index=dates)

        self.assertTrue(compare_series(same, original)["agrees"])
        result = compare_series(moved_missing, original)
        self.assertFalse(result["agrees"])
        self.assertEqual(result["missing_mask_mismatches"], 2)

    def test_future_poison_only_changes_rows_after_cutoff(self) -> None:
        dates = pd.date_range("2025-01-01", periods=5, freq="D")
        frame = pd.DataFrame({"date": dates, "x": np.arange(5.0), "y": -np.arange(5.0)})
        poisoned = _poison_frame(frame, "date", pd.Timestamp("2025-01-03"), salt=2)

        pd.testing.assert_frame_equal(poisoned.loc[:2], frame.loc[:2])
        self.assertTrue((poisoned.loc[3:, ["x", "y"]] != frame.loc[3:, ["x", "y"]]).all().all())

    def test_one_day_leak_control_detects_shifted_future_value(self) -> None:
        dates = pd.date_range("2025-01-01", periods=5, freq="D")
        values = pd.Series(np.arange(5.0), index=dates)

        result = one_day_leak_probe(values, pd.Timestamp("2025-01-02"))

        self.assertTrue(result["detected"])
        self.assertNotEqual(result["clean_leaked_value"], result["poisoned_leaked_value"])


if __name__ == "__main__":
    unittest.main()
