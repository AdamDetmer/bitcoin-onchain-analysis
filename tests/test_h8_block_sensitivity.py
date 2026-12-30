from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from src.risk.h8_block_sensitivity import (
    analyze_arrays,
    circular_block_indices,
    normalized_daily_difference,
    render_report,
)


class H8BlockSensitivityTests(unittest.TestCase):
    def test_normalized_effect_matches_relative_loss_change(self) -> None:
        reference = np.arange(1, 13, dtype=float).reshape(4, 3) + 10
        h8 = reference * 0.98

        daily = normalized_daily_difference(h8, reference)

        self.assertAlmostEqual(float(daily.mean() * 100), -2.0, places=10)

    def test_circular_blocks_are_contiguous_and_reproducible(self) -> None:
        first = circular_block_indices(17, 8, 4, seed=5)
        second = circular_block_indices(17, 8, 4, seed=5)

        self.assertEqual(first.shape, (8, 17))
        self.assertTrue(np.array_equal(first, second))
        self.assertTrue(np.all((np.diff(first[:, :4], axis=1) % 17) == 1))

    def test_quarter_deletion_and_bootstrap_report(self) -> None:
        dates = pd.date_range("2025-01-01", periods=600, freq="D")
        reference = np.column_stack([
            np.linspace(1.0, 2.0, len(dates)),
            np.linspace(1.5, 2.5, len(dates)),
            np.linspace(2.0, 3.0, len(dates)),
        ])
        h8 = reference * 0.98

        result = analyze_arrays(dates, h8, reference, block_lengths=(1, 5, 20), n_boot=100, seed=7)
        report = render_report(result)

        self.assertEqual(result["n_days"], 600)
        self.assertTrue(result["quarter_summary"]["sign_survives_every_deletion"])
        self.assertEqual(result["quarter_summary"]["n_non_improving"], 0)
        self.assertAlmostEqual(result["effect_pct"], -2.0, places=10)
        self.assertIn("Po usunięciu dowolnego pojedynczego kwartału znak poprawy pozostaje", report)
        self.assertIn("nie są poprawione za wybór długości bloku", report)
        self.assertIn("nie jest niezależna replikacja", report)

    def test_analysis_rejects_calendar_gaps(self) -> None:
        dates = pd.DatetimeIndex(["2025-01-01", "2025-01-02", "2025-01-04"])
        losses = np.ones((3, 3), dtype=float)

        with self.assertRaisesRegex(ValueError, "bez luk w datach"):
            analyze_arrays(dates, losses * 0.98, losses)


if __name__ == "__main__":
    unittest.main()
