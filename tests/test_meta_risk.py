"""Testy jednostkowe i integracyjne dla pakietu src/meta_risk."""
from __future__ import annotations

import os
import tempfile
import unittest

import numpy as np
import pandas as pd

from src.meta_risk.features import cluster_x_events, compute_x_features_at
from src.meta_risk.models import (
    AllocatorConfig,
    ConformalRiskPredictor,
    CrossLayerTensionHMM,
    compute_weights,
    simulate_non_overlapping_portfolio,
)
from src.meta_risk.shadow_judge import LiveShadowJudge, compute_psi


class TestXEventClustering(unittest.TestCase):
    def test_anti_echo_clustering_and_feature_alignment(self) -> None:
        events = [
            {
                "time": "2026-12-16T12:00:00Z",
                "account": "WatcherGuru",
                "text": "JUST IN: SEC approves BlackRock spot Bitcoin ETF options",
                "btc": True,
                "priority": "high",
                "sentiment": 0.65,
            },
            {
                "time": "2026-12-16T12:02:00Z",
                "account": "tier10k",
                "text": "SEC approves BlackRock spot Bitcoin ETF options today",
                "btc": True,
                "priority": "critical",
                "sentiment": 0.45,
            },
            {
                "time": "2026-12-16T13:30:00Z",
                "account": "whale_alert",
                "text": "3,000 BTC transferred from unknown wallet to Coinbase",
                "btc": True,
                "priority": "high",
                "sentiment": -0.20,
            },
        ]
        clusters = cluster_x_events(events, window_minutes=10, sim_threshold=0.45)
        self.assertEqual(len(clusters), 2)
        self.assertEqual(clusters[0]["source_count"], 2)
        self.assertEqual(clusters[0]["priority"], "critical")
        self.assertAlmostEqual(clusters[0]["sentiment"], 0.55, places=4)

        with tempfile.TemporaryDirectory() as tmp:
            stream_path = os.path.join(tmp, "x_stream.jsonl")
            import json
            with open(stream_path, "w", encoding="utf-8") as fh:
                for ev in events:
                    fh.write(json.dumps(ev) + "\n")
            ts = pd.Series([
                pd.Timestamp("2026-12-16 11:55:00"),
                pd.Timestamp("2026-12-16 12:15:00"),
                pd.Timestamp("2026-12-16 14:00:00"),
            ])
            feats = compute_x_features_at(ts, stream_path=stream_path, lookback_hours=6)
            self.assertEqual(list(feats["x_cluster_count_6h"]), [0.0, 1.0, 2.0])
            self.assertEqual(list(feats["x_critical_count_6h"]), [0.0, 1.0, 1.0])


class TestModelsAndShadowJudge(unittest.TestCase):
    def test_cqr_hmm_and_non_overlapping_portfolio(self) -> None:
        rng = np.random.default_rng(42)
        n = 400
        X = pd.DataFrame({
            "tlum": rng.normal(0, 1, n),
            "wieloryby": rng.normal(0, 1, n),
            "instytucje": rng.normal(0, 1, n),
            "div_rozrzut": np.abs(rng.normal(0.5, 0.2, n)),
            "dvol_zscore_168h": rng.normal(0, 1, n),
            "delta_call_bias_30d": rng.normal(0, 0.1, n),
            "skew_25d": rng.normal(0, 1, n),
            "coinbase_premium_pct": rng.normal(0, 0.05, n),
            "rv_past_24h": np.clip(rng.normal(0.025, 0.005, n), 0.005, 0.1),
            "rv_ratio_24_168": np.clip(rng.normal(1.0, 0.2, n), 0.3, 3.0),
        })
        y_ret = rng.normal(0.0, 0.02, n)
        y_log_rv = np.log(X["rv_past_24h"].values)

        cqr = ConformalRiskPredictor(alpha=0.10, eta=0.06, random_state=42)
        cqr.fit(X.iloc[:250], y_log_rv[:250], y_ret[:250])
        out = cqr.predict_interval_stream(X.iloc[250:], y_ret_true=y_ret[250:], horizon=24)
        self.assertEqual(len(out["q_low"]), 150)
        self.assertTrue(np.all(out["q_high"] > out["q_low"]))

        hmm = CrossLayerTensionHMM(n_states=3, random_state=42).fit(X.iloc[:250])
        st = hmm.filter_states(X.iloc[250:])
        self.assertEqual(st["p_stress"].shape, (150,))
        self.assertTrue(np.allclose(st["state_probs"].sum(axis=1), 1.0, atol=1e-5))

        w = compute_weights(
            close=np.full(150, 100.0),
            sma_168=np.full(150, 95.0),
            sma_720=np.full(150, 90.0),
            pred_rv=out["pred_rv"],
            p_stress=st["p_stress"],
            target_rv=0.025,
            cfg=AllocatorConfig(),
        )
        sim = simulate_non_overlapping_portfolio(y_ret[250:], w)
        self.assertEqual(sim["n_periods"], 7)

    def test_shadow_judge_record_settle_and_psi(self) -> None:
        rng = np.random.default_rng(7)
        psi_same = compute_psi(rng.normal(0, 1, 500), rng.normal(0, 1, 200))
        psi_shift = compute_psi(rng.normal(0, 1, 500), rng.normal(2.5, 1, 200))
        self.assertLess(psi_same, 0.15)
        self.assertGreater(psi_shift, 0.50)

        with tempfile.TemporaryDirectory() as tmp:
            db_path = os.path.join(tmp, "shadow.sqlite")
            judge = LiveShadowJudge(db_path=db_path, model_dir=tmp)
            t0 = pd.Timestamp("2026-12-10 00:00:00")
            judge.record_prediction(
                created_at=t0,
                price_now=100000.0,
                pred_rv_24h=0.025,
                q_low=-0.04,
                q_med=0.002,
                q_high=0.045,
                p_breakout=0.62,
                p_stress=0.18,
                recommended_weight=0.80,
                feature_vector={"dvol": 55.0},
            )
            times = pd.date_range("2026-12-10 01:00:00", periods=24, freq="1h")
            closes = np.linspace(100000.0, 102000.0, 24)
            px = pd.DataFrame({
                "timestamp": times,
                "Open": closes,
                "High": closes * 1.005,
                "Low": closes * 0.995,
                "Close": closes,
            })
            settled = judge.settle_with_prices(px)
            self.assertEqual(settled, 1)
            summ = judge.summary()
            self.assertEqual(summ["settled"], 1)
            self.assertEqual(summ["cqr_empirical_coverage"], 1.0)
            self.assertAlmostEqual(summ["shadow_portfolio_return"], 0.80 * 0.02, places=4)


if __name__ == "__main__":
    unittest.main()
