"""Testy jednostkowe dla src/sentiment/custom_crypto.py i src/meta_risk/live_dashboard.py."""
from __future__ import annotations

import os
import tempfile
import unittest

import numpy as np
import pandas as pd

from src.meta_risk.live_dashboard import build_dashboard
from src.sentiment.custom_crypto import CryptoTfidfScorer, evaluate_probs, load_temporal_splits


class TestCustomCryptoAndDashboard(unittest.TestCase):
    def test_temporal_split_preserves_order_and_dedup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            rows = []
            for i in range(100):
                lbl = i % 3
                name = {0: "bearish", 1: "neutral", 2: "bullish"}[lbl]
                rows.append({"text": f"unique crypto message number {i}", "label": lbl, "label_name": name})
            # Duplikat z początku wrzucony na koniec nie może trafić do Test
            rows.append({"text": "unique crypto message number 0", "label": 0, "label_name": "bearish"})
            p = os.path.join(tmp, "st.parquet")
            pd.DataFrame(rows).to_parquet(p, index=False)

            tr, va, te = load_temporal_splits(path=p, train_frac=0.70, val_frac=0.15, test_per_class=4, val_per_class=4, train_cap=60)
            self.assertEqual(len(te), 12)
            self.assertTrue(set(tr["text_clean"]).isdisjoint(set(te["text_clean"])))
            self.assertNotIn("unique crypto message number 0", set(te["text_clean"]))

    def test_tfidf_scorer_fit_save_load_eval(self) -> None:
        texts = [
            "bitcoin crashing hard panic dump bearish",
            "btc going down huge selloff rug pull",
            "market flat sideways waiting for fomc",
            "bitcoin volume steady around range",
            "btc breakout bullish moon etf inflows",
            "saylor buying more bitcoin bullish hodl",
        ] * 8
        y = np.array([0, 0, 1, 1, 2, 2] * 8)

        scorer = CryptoTfidfScorer().fit(texts, y)
        probs = scorer(texts[:6])
        self.assertEqual(probs.shape, (6, 3))
        self.assertTrue(np.allclose(probs.sum(axis=1), 1.0, atol=1e-4))

        with tempfile.TemporaryDirectory() as tmp:
            p = os.path.join(tmp, "tfidf.joblib")
            scorer.save(p)
            loaded = CryptoTfidfScorer.load(p)
            probs2 = loaded(texts[:6])
            self.assertTrue(np.allclose(probs, probs2, atol=1e-5))

        metrics = evaluate_probs(y[:6], probs, "test_tfidf")
        self.assertGreater(metrics["auc_bull_vs_bear"], 0.90)

    def test_dashboard_builds_html(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_html = os.path.join(tmp, "dash.html")
            res = build_dashboard(out_html=out_html)
            self.assertTrue(os.path.exists(res))
            with open(res, encoding="utf-8") as fh:
                content = fh.read()
            self.assertIn("BTC Live Intelligence", content)


if __name__ == "__main__":
    unittest.main()
