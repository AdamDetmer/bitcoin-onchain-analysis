"""Live Shadow Judge: niezależny audytor predykcji na żywo, kalibracji i dryfu cech (PSI).

Zapisuje prognozy przed faktem do data/raw/events/shadow_predictions.sqlite,
rozlicza je automatycznie po upływie horyzontu 24h na podstawie rzeczywistych cen Binance,
oraz wylicza bieżące pokrycie konformalne (CQR), Brier Score i dryf rozkładu cech (PSI).

Uruchomienie z katalogu głównego repo:
    python -m src.meta_risk.shadow_judge status
    python -m src.meta_risk.shadow_judge predict
    python -m src.meta_risk.shadow_judge settle
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator

import joblib
import numpy as np
import pandas as pd
import requests

from src.meta_risk.features import X_STREAM_PATH, compute_x_features_at, load_leak_free_dataset
from src.meta_risk.models import AllocatorConfig, compute_weights

SHADOW_DB_PATH = os.path.join("data", "raw", "events", "shadow_predictions.sqlite")
MODEL_DIR = os.path.join("models", "meta_risk")


def compute_psi(expected: np.ndarray, actual: np.ndarray, bins: int = 10) -> float:
    """Population Stability Index (PSI): <0.1 stabilne, 0.1-0.25 umiarkowany dryf, >0.25 alarm."""
    exp = expected[np.isfinite(expected)]
    act = actual[np.isfinite(actual)]
    if len(exp) < 20 or len(act) < 10:
        return 0.0
    edges = np.unique(np.quantile(exp, np.linspace(0.0, 1.0, bins + 1)))
    if len(edges) < 3:
        return 0.0
    edges[0] = -np.inf
    edges[-1] = np.inf
    e_cnt, _ = np.histogram(exp, bins=edges)
    a_cnt, _ = np.histogram(act, bins=edges)
    e_pct = np.clip(e_cnt / max(len(exp), 1), 1e-4, 1.0)
    a_pct = np.clip(a_cnt / max(len(act), 1), 1e-4, 1.0)
    return float(np.sum((a_pct - e_pct) * np.log(a_pct / e_pct)))


class LiveShadowJudge:
    """Rejestr niezmiennych prognoz przed faktem i automatyczny audytor po zamknięciu okna 24h."""

    def __init__(self, db_path: str = SHADOW_DB_PATH, model_dir: str = MODEL_DIR) -> None:
        self.db_path = db_path
        self.model_dir = model_dir
        os.makedirs(os.path.dirname(db_path) or ".", exist_ok=True)
        self._init_db()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        con = sqlite3.connect(self.db_path)
        try:
            yield con
            con.commit()
        finally:
            con.close()

    def _init_db(self) -> None:
        with self._connect() as con:
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS predictions (
                    pred_id TEXT PRIMARY KEY,
                    created_at TEXT NOT NULL,
                    horizon_end TEXT NOT NULL,
                    price_now REAL NOT NULL,
                    pred_rv_24h REAL NOT NULL,
                    q_low REAL NOT NULL,
                    q_med REAL NOT NULL,
                    q_high REAL NOT NULL,
                    p_breakout REAL NOT NULL,
                    p_stress REAL NOT NULL,
                    recommended_weight REAL NOT NULL,
                    x_clusters_6h INTEGER DEFAULT 0,
                    x_critical_6h INTEGER DEFAULT 0,
                    x_sentiment_6h REAL DEFAULT 0.0,
                    features_hash TEXT NOT NULL,
                    settled INTEGER DEFAULT 0,
                    actual_price_end REAL,
                    actual_ret_24h REAL,
                    actual_rv_24h REAL,
                    actual_big_move INTEGER,
                    cqr_covered INTEGER,
                    settled_at TEXT
                )
                """
            )

    def record_prediction(
        self,
        created_at: pd.Timestamp,
        price_now: float,
        pred_rv_24h: float,
        q_low: float,
        q_med: float,
        q_high: float,
        p_breakout: float,
        p_stress: float,
        recommended_weight: float,
        feature_vector: dict[str, Any] | None = None,
        x_clusters_6h: int = 0,
        x_critical_6h: int = 0,
        x_sentiment_6h: float = 0.0,
        horizon_hours: int = 24,
    ) -> str:
        t0 = pd.Timestamp(created_at).tz_localize(None)
        t_end = t0 + pd.Timedelta(hours=horizon_hours)
        payload_bytes = json.dumps(feature_vector or {}, sort_keys=True, default=str).encode("utf-8")
        fhash = hashlib.sha256(payload_bytes).hexdigest()[:16]
        pred_id = f"pred_{t0:%Y%m%dT%H%M%S}_{fhash[:8]}"

        with self._connect() as con:
            con.execute(
                """
                INSERT OR IGNORE INTO predictions (
                    pred_id, created_at, horizon_end, price_now,
                    pred_rv_24h, q_low, q_med, q_high,
                    p_breakout, p_stress, recommended_weight,
                    x_clusters_6h, x_critical_6h, x_sentiment_6h, features_hash
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    pred_id, t0.isoformat(), t_end.isoformat(), float(price_now),
                    float(pred_rv_24h), float(q_low), float(q_med), float(q_high),
                    float(p_breakout), float(p_stress), float(recommended_weight),
                    int(x_clusters_6h), int(x_critical_6h), float(x_sentiment_6h), fhash,
                ),
            )
        return pred_id

    def settle_with_prices(self, prices_df: pd.DataFrame, range_thr: float = 0.03) -> int:
        """Rozlicza dojrzałe prognozy na podstawie podanej ramki świec (timestamp, Close, High, Low)."""
        px = prices_df.copy()
        px["timestamp"] = pd.to_datetime(px["timestamp"]).dt.tz_localize(None)
        px = px.sort_values("timestamp").reset_index(drop=True)
        if px.empty:
            return 0
        latest_ts = px["timestamp"].iloc[-1]

        with self._connect() as con:
            pending = con.execute(
                "SELECT pred_id, created_at, horizon_end, price_now, q_low, q_high "
                "FROM predictions WHERE settled = 0"
            ).fetchall()

        settled_count = 0
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for pred_id, c_at, h_end, p0, q_lo, q_hi in pending:
            t0 = pd.Timestamp(c_at)
            t_end = pd.Timestamp(h_end)
            if t_end > latest_ts:
                continue
            win = px[(px["timestamp"] > t0) & (px["timestamp"] <= t_end)]
            if win.empty:
                continue
            p_end = float(win["Close"].iloc[-1])
            ret_24h = p_end / float(p0) - 1.0
            r1 = np.log(win["Close"] / win["Close"].shift(1)).dropna()
            rv_24h = float(np.sqrt(np.sum(r1.values ** 2))) if len(r1) else 0.0
            rng_24h = float(np.log(win["High"].max() / max(float(win["Low"].min()), 1e-6)))
            big_move = int(rng_24h >= range_thr)
            covered = int(float(q_lo) <= ret_24h <= float(q_hi))

            with self._connect() as con:
                con.execute(
                    """
                    UPDATE predictions
                    SET settled = 1, actual_price_end = ?, actual_ret_24h = ?,
                        actual_rv_24h = ?, actual_big_move = ?, cqr_covered = ?, settled_at = ?
                    WHERE pred_id = ?
                    """,
                    (p_end, ret_24h, rv_24h, big_move, covered, now_iso, pred_id),
                )
            settled_count += 1
        return settled_count

    def fetch_binance_klines(self, start_ts: pd.Timestamp, end_ts: pd.Timestamp) -> pd.DataFrame:
        """Pobiera brakujące świece 1H z Binance Spot API dla rozliczenia prognoz na żywo."""
        start_ms = int(pd.Timestamp(start_ts, tz="UTC").timestamp() * 1000)
        end_ms = int(pd.Timestamp(end_ts, tz="UTC").timestamp() * 1000)
        resp = requests.get(
            "https://api.binance.com/api/v3/klines",
            params={"symbol": "BTCUSDT", "interval": "1h", "startTime": start_ms, "endTime": end_ms, "limit": 1000},
            timeout=20,
        )
        resp.raise_for_status()
        rows = resp.json()
        return pd.DataFrame([
            {
                "timestamp": pd.to_datetime(r[0], unit="ms", utc=True).tz_localize(None),
                "Open": float(r[1]),
                "High": float(r[2]),
                "Low": float(r[3]),
                "Close": float(r[4]),
            }
            for r in rows
        ])

    def summary(self) -> dict[str, Any]:
        with self._connect() as con:
            total = con.execute("SELECT COUNT(*) FROM predictions").fetchone()[0]
            rows = con.execute(
                "SELECT actual_ret_24h, actual_rv_24h, pred_rv_24h, actual_big_move, p_breakout, "
                "cqr_covered, recommended_weight FROM predictions WHERE settled = 1"
            ).fetchall()
        if not rows:
            return {"total_predictions": total, "settled": 0}
        arr = np.array(rows, dtype=float)
        r_true, rv_true, rv_pred, bm_true, bm_prob, cov, w = arr.T
        brier = float(np.mean((bm_prob - bm_true) ** 2))
        rv_rmse = float(np.sqrt(np.mean((np.log(np.clip(rv_pred, 1e-6, None)) - np.log(np.clip(rv_true, 1e-6, None))) ** 2)))
        port_ret = float(np.prod(1.0 + w * r_true) - 1.0)
        bh_ret = float(np.prod(1.0 + r_true) - 1.0)
        return {
            "total_predictions": total,
            "settled": len(rows),
            "cqr_empirical_coverage": float(np.mean(cov)),
            "breakout_brier": brier,
            "log_rv_rmse": rv_rmse,
            "shadow_portfolio_return": port_ret,
            "bh_return": bh_ret,
        }


def predict_latest(model_dir: str = MODEL_DIR, db_path: str = SHADOW_DB_PATH) -> str:
    """Ładuje zapisany pakiet modeli meta_risk i rejestruje prognozę dla ostatniej dostępnej godziny."""
    bundle_path = os.path.join(model_dir, "bundle.joblib")
    if not os.path.exists(bundle_path):
        raise FileNotFoundError(f"Brak wytrenowanego modelu {bundle_path}. Uruchom najpierw: python -m src.meta_risk.run")
    bundle = joblib.load(bundle_path)
    df, _ = load_leak_free_dataset()
    fcols = bundle["feature_cols"]
    last_row = df.iloc[[-1]].copy()
    x_feats = compute_x_features_at(last_row["timestamp"], stream_path=X_STREAM_PATH).iloc[0]

    cqr = bundle["cqr"]
    brk = bundle["breakout"]
    hmm = bundle["hmm"]
    cfg: AllocatorConfig = bundle["allocator_config"]

    pred_rv, pred_med = cqr.predict_raw(last_row[fcols])
    rad = float(bundle["last_cqr_scale"]) * max(float(pred_rv[0]), 1e-4)
    q_low = float(pred_med[0] - rad)
    q_high = float(pred_med[0] + rad)
    p_brk = float(brk.predict_proba(last_row[fcols])[0])
    # Filtrowanie ostatnich 168h dla stabilnego stanu HMM
    tail = df.iloc[-min(168, len(df)):]
    p_stress = float(hmm.filter_states(tail)["p_stress"][-1])

    w = float(compute_weights(
        close=last_row["Close"].values,
        sma_168=last_row["sma_168h"].values,
        sma_720=last_row["sma_720h"].values,
        pred_rv=pred_rv,
        p_stress=np.array([p_stress]),
        target_rv=float(bundle["target_rv"]),
        cfg=cfg,
    )[0])

    # Kontrola dryfu PSI względem próby treningowej na kluczowych cechach
    drift_alerts: dict[str, float] = {}
    recent = df.iloc[-min(168, len(df)):]
    for col, ref_vals in bundle.get("psi_reference", {}).items():
        if col in recent.columns:
            psi = compute_psi(ref_vals, recent[col].values)
            if psi >= 0.20:
                drift_alerts[col] = round(psi, 3)

    judge = LiveShadowJudge(db_path=db_path, model_dir=model_dir)
    pid = judge.record_prediction(
        created_at=last_row["timestamp"].iloc[0],
        price_now=float(last_row["Close"].iloc[0]),
        pred_rv_24h=float(pred_rv[0]),
        q_low=q_low,
        q_med=float(pred_med[0]),
        q_high=q_high,
        p_breakout=p_brk,
        p_stress=p_stress,
        recommended_weight=w,
        feature_vector={c: float(last_row[c].iloc[0]) for c in fcols[:12]},
        x_clusters_6h=int(x_feats["x_cluster_count_6h"]),
        x_critical_6h=int(x_feats["x_critical_count_6h"]),
        x_sentiment_6h=float(x_feats["x_sentiment_6h"]),
    )
    print(f"Zapisano prognozę {pid} ({last_row['timestamp'].iloc[0]}): cena={last_row['Close'].iloc[0]:,.2f}, "
          f"pasmo90%=[{q_low*100:+.2f}%, {q_high*100:+.2f}%], p_breakout={p_brk:.3f}, "
          f"p_stress={p_stress:.3f}, alokacja={w*100:.1f}%, x_klastry_6h={int(x_feats['x_cluster_count_6h'])}")
    if drift_alerts:
        print(f"UWAGA dryf cech (PSI >= 0.20): {drift_alerts}")
    return pid


def main() -> None:
    ap = argparse.ArgumentParser(description="Live Shadow Judge dla pakietu src/meta_risk")
    ap.add_argument("cmd", choices=["status", "predict", "settle"])
    args = ap.parse_args()

    judge = LiveShadowJudge()
    if args.cmd == "status":
        print(json.dumps(judge.summary(), indent=2, ensure_ascii=False))
    elif args.cmd == "predict":
        predict_latest()
    elif args.cmd == "settle":
        with judge._connect() as con:
            row = con.execute("SELECT MIN(created_at), MAX(horizon_end) FROM predictions WHERE settled = 0").fetchone()
        if not row or not row[0]:
            print("Brak oczekujących prognoz do rozliczenia.")
            return
        px = judge.fetch_binance_klines(pd.Timestamp(row[0]), pd.Timestamp(row[1]) + pd.Timedelta(hours=2))
        n = judge.settle_with_prices(px)
        print(f"Rozliczono prognoz: {n}")
        print(json.dumps(judge.summary(), indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
