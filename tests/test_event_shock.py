"""Testy jednostkowe dla src/meta_risk/event_shock.py (H3)."""
from __future__ import annotations

import os
import tempfile
import unittest

import numpy as np
import pandas as pd

from src.meta_risk.event_shock import (
    Btc5mIndex,
    EventShockPredictor,
    _shift_same_et,
    bootstrap_ci,
    run_macro_and_placebo,
)


class TestEventShockH3(unittest.TestCase):
    def test_et_dst_shift_and_bootstrap_ci(self) -> None:
        # 2026-03-08 jest zmiana czasu w USA (DST): 08:30 ET = 12:30 UTC (EDT),
        # a 7 dni wcześniej (2026-03-01) 08:30 ET = 13:30 UTC (EST).
        t_edt_utc = pd.Timestamp("2026-03-10 12:30:00")
        shifted = _shift_same_et(t_edt_utc, -7)
        self.assertEqual(shifted, pd.Timestamp("2026-03-03 13:30:00"))

        med, lo, hi = bootstrap_ci(np.array([1.0, 2.0, 3.0, 4.0, 5.0]), n_boot=300)
        self.assertAlmostEqual(med, 3.0)
        self.assertLessEqual(lo, med)
        self.assertGreaterEqual(hi, med)

    def test_btc_5m_index_and_macro_placebo(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            times = pd.date_range("2026-06-01 00:00:00", "2026-06-20 00:00:00", freq="5min")
            rng = np.random.default_rng(123)
            rets = rng.normal(0.0, 0.0008, len(times))
            t_ev = pd.Timestamp("2026-06-15 12:30:00")
            mask = (times >= t_ev) & (times < t_ev + pd.Timedelta(minutes=20))
            rets[mask] = np.array([0.009, -0.007, 0.006, -0.005])
            closes = 80000.0 * np.exp(np.cumsum(rets))
            opens = np.concatenate([[80000.0], closes[:-1]])
            df = pd.DataFrame({
                "ts": times,
                "open": opens,
                "high": np.maximum(opens, closes) * 1.0005,
                "low": np.minimum(opens, closes) * 0.9995,
                "close": closes,
                "volume_btc": np.where(mask, 500.0, 40.0),
                "volume_usdt": np.where(mask, 500.0, 40.0) * closes,
                "trades": 100,
            })
            p = os.path.join(tmp, "btc_5m.parquet")
            df.to_parquet(p, index=False)

            idx = Btc5mIndex(p)
            events = pd.DataFrame([{
                "event_time": t_ev,
                "event_type": "cpi",
                "group": "macro_release",
                "hour_et": 8,
                "minute_et": 30,
                "surprise": 0.3,
            }])
            es, pl = run_macro_and_placebo(events, idx, panel_path=os.path.join(tmp, "missing.parquet"), n_placebo=5)
            self.assertEqual(len(es), 1)
            self.assertGreater(es.loc[0, "w0_15m_rv_ratio"], 2.0)
            self.assertGreater(es.loc[0, "abn_w0_15m_rv_ratio"], 1.0)
            self.assertGreater(len(pl), 0)

    def test_event_shock_predictor_fit_predict(self) -> None:
        rng = np.random.default_rng(7)
        n = 60
        df = pd.DataFrame({
            "event_time": pd.date_range("2024-01-01 13:30:00", periods=n, freq="7D"),
            "event_type": rng.choice(["cpi", "nfp", "fomc"], size=n),
            "pre_rv_bar": rng.uniform(0.0005, 0.002, n),
            "pre_15m_abs": rng.uniform(0.0, 0.003, n),
            "surprise": rng.normal(0, 0.5, n),
            "dvol_prev": rng.uniform(40, 75, n),
            "vix_prev": rng.uniform(14, 28, n),
            "post_1h_rv_bar": rng.uniform(0.001, 0.005, n),
            "post_1h_abs": rng.uniform(0.001, 0.02, n),
        })
        m = EventShockPredictor().fit(df.iloc[:40])
        out = m.predict(df.iloc[40:])
        self.assertEqual(len(out["pred_post_rv_1h"]), 20)
        self.assertTrue(np.all(out["pred_post_rv_1h"] > 0))
        self.assertTrue(np.all((out["p_big_shock_1h"] >= 0) & (out["p_big_shock_1h"] <= 1)))


if __name__ == "__main__":
    unittest.main()
