"""Niezależne modele ryzyka, zmienności konformalnej, napięć międzywarstwowych i alokacji.

Wszystkie komponenty działają ściśle przyczynowo (zero podglądania przyszłości):
- ConformalRiskPredictor: XGBoost log(RV_24h) + mediana zwrotu + Multiplicative ACI,
- VolatilityBreakoutClassifier: klasyfikator ekspansji zmienności (XGBoost),
- CrossLayerTensionHMM: bezetykietowy HMM z czystym filtrowaniem w przód (forward-only),
- RegimeTailAllocator: meta-alokacja kapitału sterowana zmiennością, trendem i stanem HMM.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import numpy as np
import pandas as pd
import xgboost as xgb
from hmmlearn.hmm import GaussianHMM
from sklearn.preprocessing import StandardScaler

TENSION_FEATURES = (
    "tlum",
    "wieloryby",
    "instytucje",
    "div_rozrzut",
    "dvol_zscore_168h",
    "delta_call_bias_30d",
    "skew_25d",
    "coinbase_premium_pct",
    "rv_ratio_24_168",
)


class ConformalRiskPredictor:
    """Prognozuje 24h zmienność zrealizowaną oraz skalibrowane pasmo zwrotu (90% ACI)."""

    def __init__(self, alpha: float = 0.10, eta: float = 0.06, random_state: int = 42) -> None:
        self.alpha = alpha
        self.eta = eta
        self.random_state = random_state
        self.rv_model = xgb.XGBRegressor(
            n_estimators=240,
            max_depth=4,
            learning_rate=0.04,
            subsample=0.8,
            colsample_bytree=0.8,
            reg_lambda=5.0,
            random_state=random_state,
            n_jobs=-1,
        )
        self.med_model = xgb.XGBRegressor(
            objective="reg:quantileerror",
            quantile_alpha=0.50,
            n_estimators=180,
            max_depth=4,
            learning_rate=0.04,
            subsample=0.8,
            colsample_bytree=0.8,
            reg_lambda=5.0,
            random_state=random_state,
            n_jobs=-1,
        )
        self.init_scale: float = 2.0
        self.train_median_rv: float = 0.02

    def fit(self, X: pd.DataFrame, y_log_rv: np.ndarray, y_ret: np.ndarray) -> "ConformalRiskPredictor":
        self.rv_model.fit(X, y_log_rv)
        self.med_model.fit(X, y_ret)

        # Inicjalizacja mnożnika ogonowego na ogonie zbioru treningowego (ostatnie 1500h)
        tail = min(1500, len(X))
        pred_rv_tail = np.exp(self.rv_model.predict(X.iloc[-tail:]))
        pred_med_tail = self.med_model.predict(X.iloc[-tail:])
        ratios = np.abs(y_ret[-tail:] - pred_med_tail) / np.maximum(pred_rv_tail, 1e-4)
        self.init_scale = float(np.clip(np.quantile(ratios, 1.0 - self.alpha), 1.3, 4.0))
        self.train_median_rv = float(np.median(np.exp(y_log_rv)))
        return self

    def predict_raw(self, X: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
        pred_rv = np.exp(self.rv_model.predict(X))
        pred_med = self.med_model.predict(X)
        return pred_rv, pred_med

    def predict_interval_stream(
        self,
        X: pd.DataFrame,
        y_ret_true: np.ndarray | None = None,
        horizon: int = 24,
        init_scale: float | None = None,
    ) -> dict[str, np.ndarray]:
        """Sekwencyjna prognoza pasma [q_low, q_med, q_high] z opóźnionym ACI (bez wycieku)."""
        pred_rv, pred_med = self.predict_raw(X)
        n = len(X)
        q_low = np.zeros(n, dtype=float)
        q_high = np.zeros(n, dtype=float)
        scales = np.zeros(n, dtype=float)
        scale = self.init_scale if init_scale is None else float(init_scale)

        for t in range(n):
            rad = scale * max(float(pred_rv[t]), 1e-4)
            q_low[t] = pred_med[t] - rad
            q_high[t] = pred_med[t] + rad
            scales[t] = scale
            if y_ret_true is not None and t >= horizon:
                rad_lag = scales[t - horizon] * max(float(pred_rv[t - horizon]), 1e-4)
                err_lag = float(abs(y_ret_true[t - horizon] - pred_med[t - horizon]) > rad_lag)
                scale = float(np.clip(scale * np.exp(self.eta * (err_lag - self.alpha)), 0.8, 5.0))

        return {
            "pred_rv": pred_rv,
            "q_med": pred_med,
            "q_low": q_low,
            "q_high": q_high,
            "cqr_width": q_high - q_low,
            "scales": scales,
        }


class VolatilityBreakoutClassifier:
    """Klasyfikator ekspansji zmienności (okresy dużego zakresu cenowego w 24h)."""

    def __init__(self, random_state: int = 42) -> None:
        self.model = xgb.XGBClassifier(
            n_estimators=240,
            max_depth=4,
            learning_rate=0.04,
            subsample=0.8,
            colsample_bytree=0.8,
            reg_lambda=5.0,
            min_child_weight=15,
            random_state=random_state,
            n_jobs=-1,
        )

    def fit(self, X: pd.DataFrame, y_breakout: np.ndarray) -> "VolatilityBreakoutClassifier":
        self.model.fit(X, y_breakout)
        return self

    def predict_proba(self, X: pd.DataFrame) -> np.ndarray:
        return self.model.predict_proba(X)[:, 1]


class CrossLayerTensionHMM:
    """Bezetykietowy HMM wykrywający ukryte stany napięcia między warstwami rynku.

    Do predykcji poza próbą używa wyłącznie filtrowania w przód P(S_t | x_{1:t})
    (zero wygładzania wstecznego z przyszłych obserwacji).
    """

    def __init__(self, n_states: int = 4, random_state: int = 42) -> None:
        self.n_states = n_states
        self.random_state = random_state
        self.scaler = StandardScaler()
        self.hmm = GaussianHMM(
            n_components=n_states,
            covariance_type="diag",
            n_iter=150,
            random_state=random_state,
        )
        self.cols: list[str] = []
        self.medians: pd.Series | None = None
        self.stress_state: int = 0

    def _prepare(self, df: pd.DataFrame, fit: bool = False) -> np.ndarray:
        if fit:
            self.cols = [c for c in TENSION_FEATURES if c in df.columns]
            self.medians = df[self.cols].median()
        assert self.medians is not None
        clean = df[self.cols].fillna(self.medians).values
        return self.scaler.fit_transform(clean) if fit else self.scaler.transform(clean)

    def fit(self, df: pd.DataFrame, rv_col: str = "rv_past_24h") -> "CrossLayerTensionHMM":
        X = self._prepare(df, fit=True)
        self.hmm.fit(X)
        # Identyfikacja stanu najwyższego stresu na podstawie przeszłej zmienności w Train
        states = self.hmm.predict(X)
        rv_vals = df[rv_col].fillna(df[rv_col].median()).values
        state_rv = [
            float(np.mean(rv_vals[states == k])) if np.any(states == k) else 0.0
            for k in range(self.n_states)
        ]
        self.stress_state = int(np.argmax(state_rv))
        return self

    def filter_states(self, df: pd.DataFrame) -> dict[str, np.ndarray]:
        """Ściśle przyczynowe filtrowanie w przód w przestrzeni logarytmicznej."""
        X = self._prepare(df, fit=False)
        framelogprob = self.hmm._compute_log_likelihood(X)
        log_start = np.log(np.clip(self.hmm.startprob_, 1e-12, 1.0))
        log_trans = np.log(np.clip(self.hmm.transmat_, 1e-12, 1.0))

        n = len(X)
        probs = np.zeros((n, self.n_states), dtype=float)
        anomaly = np.zeros(n, dtype=float)

        log_alpha = log_start + framelogprob[0]
        m0 = float(np.max(log_alpha))
        log_norm0 = m0 + np.log(np.sum(np.exp(log_alpha - m0)))
        probs[0] = np.exp(log_alpha - log_norm0)
        anomaly[0] = -log_norm0

        for t in range(1, n):
            # logsumexp(log_alpha + log_trans[:, j])
            step = log_alpha[:, None] + log_trans
            mx = np.max(step, axis=0)
            log_pred = mx + np.log(np.sum(np.exp(step - mx), axis=0))
            log_alpha = log_pred + framelogprob[t]
            mt = float(np.max(log_alpha))
            log_norm = mt + np.log(np.sum(np.exp(log_alpha - mt)))
            probs[t] = np.exp(log_alpha - log_norm)
            anomaly[t] = -log_norm

        return {
            "p_stress": probs[:, self.stress_state],
            "tension_anomaly": anomaly,
            "state_probs": probs,
        }


@dataclass(frozen=True)
class AllocatorConfig:
    target_rv_quantile: float = 0.50
    bear_cap: float = 0.0
    pullback_cap: float = 0.55
    stress_cutoff: float = 0.70
    stress_scale: float = 0.50


def compute_weights(
    close: np.ndarray,
    sma_168: np.ndarray,
    sma_720: np.ndarray,
    pred_rv: np.ndarray,
    p_stress: np.ndarray,
    target_rv: float,
    cfg: AllocatorConfig,
) -> np.ndarray:
    """Wyznacza docelową alokację BTC w [0, 1] bez podglądania przyszłości."""
    w_vol = np.clip(target_rv / np.maximum(pred_rv, 1e-4), 0.0, 1.0)
    up_fast = close > sma_168
    up_slow = close > sma_720

    regime_mult = np.where(
        up_fast & up_slow,
        1.0,
        np.where(up_fast | up_slow, cfg.pullback_cap, cfg.bear_cap),
    )
    stress_mult = np.where(p_stress >= cfg.stress_cutoff, cfg.stress_scale, 1.0)
    return np.clip(w_vol * regime_mult * stress_mult, 0.0, 1.0)


def simulate_non_overlapping_portfolio(
    fwd_returns_24h: np.ndarray,
    weights: np.ndarray,
    step_hours: int = 24,
    fee_per_side: float = 0.0005,
) -> dict[str, Any]:
    """Symulacja nienakładających się rebalansowań co 24h z kosztem obrotu."""
    r = fwd_returns_24h[::step_hours]
    w = weights[::step_hours]
    dw = np.abs(np.diff(np.insert(w, 0, 0.0)))
    net = w * r - fee_per_side * dw

    eq = np.cumprod(1.0 + net)
    bh_eq = np.cumprod(1.0 + r)
    peak = np.maximum.accumulate(eq)
    bh_peak = np.maximum.accumulate(bh_eq)

    total_ret = float(eq[-1] - 1.0)
    bh_ret = float(bh_eq[-1] - 1.0)
    max_dd = float(np.min(eq / peak - 1.0))
    bh_dd = float(np.min(bh_eq / bh_peak - 1.0))
    sharpe = float(np.mean(net) / (np.std(net) + 1e-9) * np.sqrt(365.0))
    bh_sharpe = float(np.mean(r) / (np.std(r) + 1e-9) * np.sqrt(365.0))

    downside = net[net < 0]
    sortino = float(np.mean(net) / (np.std(downside) + 1e-9) * np.sqrt(365.0)) if len(downside) else 0.0
    calmar = float((total_ret / max(abs(max_dd), 1e-6)))

    return {
        "n_periods": int(len(r)),
        "avg_exposure": float(np.mean(w)),
        "total_turnover": float(np.sum(dw)),
        "net_return": total_ret,
        "bh_return": bh_ret,
        "excess_return": total_ret - bh_ret,
        "max_drawdown": max_dd,
        "bh_max_drawdown": bh_dd,
        "sharpe": sharpe,
        "bh_sharpe": bh_sharpe,
        "sortino": sortino,
        "calmar": calmar,
        "equity_curve": eq,
        "bh_equity_curve": bh_eq,
        "weights_sampled": w,
        "net_returns_sampled": net,
    }
