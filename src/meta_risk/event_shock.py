"""Hipoteza H3: reakcja rynku BTC na zdarzenia makro, FOMC, wpisy wpływowych osób i zdarzenia krypto.

Wykorzystuje 5-minutowe świece Binance z data/raw/market/btc_5m.parquet oraz trzy grupy zdarzeń:
  1. Publikacje makro (NFP, CPI, GDP o 08:30 ET) i komunikaty FOMC (14:00 ET) — okno kontrolne
     liczone w tym samym czasie lokalnym ET (America/New_York) 7 dni wcześniej + test placebo
     na losowych dniach roboczych o tej samej godzinie ET + przedziały ufności z bootstrapu.
  2. Zdarzenia wpływowych uczestników rynku (data/raw/events/influencers.parquet):
     Strategy 8-K (btc=True), wpisy Elona Muska (btc=True) i Donalda Trumpa (btc=True) w oknach
     [-15m, 0], [0, +15m], [+15m, +1h], [+1h, +4h], [+4h, +24h].
  3. Kalendarz zdarzeń krypto (data/raw/events/crypto_events.parquet, btc_relevant=1) w oknach
     [0, +24h] i [0, +48h] (z powodu dat dziennych bez minuty i różnic stref czasowych USA/UTC).

Uruchomienie z katalogu głównego repo:
    python -m src.meta_risk.event_shock
"""
from __future__ import annotations

import json
import os
from datetime import timedelta
from typing import Any
from zoneinfo import ZoneInfo

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from scipy.stats import mannwhitneyu
from sklearn.linear_model import LogisticRegression, Ridge
from sklearn.metrics import r2_score, roc_auc_score
from sklearn.preprocessing import StandardScaler

BTC_5M_PATH = os.path.join("data", "raw", "market", "btc_5m.parquet")
MACRO_PATH = os.path.join("data", "raw", "events", "macro_releases.parquet")
FOMC_PATH = os.path.join("data", "raw", "text", "fomc_statements.parquet")
CRYPTO_EVENTS_PATH = os.path.join("data", "raw", "events", "crypto_events.parquet")
INFLUENCERS_PATH = os.path.join("data", "raw", "events", "influencers.parquet")
PANEL_PATH = os.path.join("data", "processed", "sentiment_panel.parquet")

OUT_DIR = os.path.join("data", "processed", "events")
MACRO_OUT = os.path.join(OUT_DIR, "macro_5m.parquet")
PLACEBO_OUT = os.path.join(OUT_DIR, "placebo_5m.parquet")
INFLUENCERS_OUT = os.path.join(OUT_DIR, "influencers_5m.parquet")
CRYPTO_OUT = os.path.join(OUT_DIR, "crypto_events_5m.parquet")
METRICS_OUT = os.path.join(OUT_DIR, "h3_metrics.json")

REPORT_MD = os.path.join("reports", "event_shock_report.md")
REPORT_JSON = os.path.join("reports", "event_shock_metrics.json")
FIG_PATH = os.path.join("reports", "figures", "event_shock_decay.png")

NY_TZ = ZoneInfo("America/New_York")
UTC_TZ = ZoneInfo("UTC")


class Btc5mIndex:
    """Szybki indeks 5-minutowych świec z data/raw/market/btc_5m.parquet."""

    def __init__(self, path: str = BTC_5M_PATH) -> None:
        df = pd.read_parquet(path)
        df["ts"] = pd.to_datetime(df["ts"], utc=False)
        if df["ts"].dt.tz is not None:
            df["ts"] = df["ts"].dt.tz_convert("UTC").dt.tz_localize(None)
        df = df.sort_values("ts").drop_duplicates(subset=["ts"]).reset_index(drop=True)
        self.df = df
        self.ts_ns = df["ts"].dt.as_unit("ns").astype("int64").to_numpy()
        self.open = df["open"].to_numpy(dtype=float)
        self.high = df["high"].to_numpy(dtype=float)
        self.low = df["low"].to_numpy(dtype=float)
        self.close = df["close"].to_numpy(dtype=float)
        self.qvol = df["volume_usdt"].to_numpy(dtype=float)
        self.r5 = np.empty(len(df), dtype=float)
        self.r5[0] = np.nan
        self.r5[1:] = np.log(self.close[1:] / np.maximum(self.close[:-1], 1e-9))

    @property
    def min_ts(self) -> pd.Timestamp:
        return pd.Timestamp(self.df["ts"].iloc[0])

    @property
    def max_ts(self) -> pd.Timestamp:
        return pd.Timestamp(self.df["ts"].iloc[-1])

    def slice_window(self, start_utc: pd.Timestamp, end_utc: pd.Timestamp) -> tuple[int, int]:
        t0 = int(pd.Timestamp(start_utc).tz_localize(None).as_unit("ns").value)
        t1 = int(pd.Timestamp(end_utc).tz_localize(None).as_unit("ns").value)
        i0 = int(np.searchsorted(self.ts_ns, t0, side="left"))
        i1 = int(np.searchsorted(self.ts_ns, t1, side="left"))
        return i0, i1


def bootstrap_ci(
    values: np.ndarray | pd.Series,
    stat_fn=np.median,
    n_boot: int = 2000,
    alpha: float = 0.05,
    seed: int = 42,
) -> tuple[float, float, float]:
    """Zwraca (statystyka, dolny CI, górny CI) z nieparametrycznego bootstrapu."""
    arr = np.asarray(values, dtype=float)
    arr = arr[np.isfinite(arr)]
    if len(arr) == 0:
        return float("nan"), float("nan"), float("nan")
    est = float(stat_fn(arr))
    if len(arr) < 5:
        return est, est, est
    rng = np.random.default_rng(seed)
    idx = rng.integers(0, len(arr), size=(n_boot, len(arr)))
    boots = np.apply_along_axis(stat_fn, 1, arr[idx])
    lo = float(np.quantile(boots, alpha / 2.0))
    hi = float(np.quantile(boots, 1.0 - alpha / 2.0))
    return est, lo, hi


def _et_to_utc_naive(dt_date: pd.Timestamp, hour_et: int, minute_et: int) -> pd.Timestamp:
    dt_ny = dt_date.to_pydatetime().replace(hour=hour_et, minute=minute_et, second=0, microsecond=0, tzinfo=NY_TZ)
    return pd.Timestamp(dt_ny.astimezone(UTC_TZ).replace(tzinfo=None))


def _shift_same_et(t_utc_naive: pd.Timestamp, days_delta: int) -> pd.Timestamp:
    """Przesuwa czas o days_delta dni z zachowaniem lokalnej godziny ET (odporne na zmianę czasu DST)."""
    dt_utc = t_utc_naive.to_pydatetime().replace(tzinfo=UTC_TZ)
    dt_ny = dt_utc.astimezone(NY_TZ)
    shifted_ny = (dt_ny + timedelta(days=days_delta)).replace(
        hour=dt_ny.hour, minute=dt_ny.minute, second=dt_ny.second, microsecond=0
    )
    return pd.Timestamp(shifted_ny.astimezone(UTC_TZ).replace(tzinfo=None))


def build_macro_events(
    macro_path: str = MACRO_PATH,
    fomc_path: str = FOMC_PATH,
    min_date: str = "2018-01-01",
) -> pd.DataFrame:
    """Zdarzenia makro (08:30 ET) i FOMC (14:00 ET) z dokładnym czasem UTC i lokalnym ET."""
    rows: list[dict[str, Any]] = []
    if os.path.exists(macro_path):
        mr = pd.read_parquet(macro_path)
        for r in mr.itertuples(index=False):
            d = pd.Timestamp(r.date)
            if d < pd.Timestamp(min_date):
                continue
            rows.append({
                "event_time": _et_to_utc_naive(d, 8, 30),
                "event_type": str(r.series),
                "group": "macro_release",
                "hour_et": 8,
                "minute_et": 30,
                "surprise": None if pd.isna(r.surprise_proxy) else float(r.surprise_proxy),
            })

    if os.path.exists(fomc_path):
        fomc = pd.read_parquet(fomc_path)
        for r in fomc.itertuples(index=False):
            d = pd.Timestamp(r.date)
            if d < pd.Timestamp(min_date) or bool(getattr(r, "unscheduled", False)):
                continue
            rows.append({
                "event_time": _et_to_utc_naive(d, 14, 0),
                "event_type": "fomc",
                "group": "fomc",
                "hour_et": 14,
                "minute_et": 0,
                "surprise": None,
            })

    if not rows:
        return pd.DataFrame(columns=["event_time", "event_type", "group", "hour_et", "minute_et", "surprise"])
    return pd.DataFrame(rows).sort_values("event_time").reset_index(drop=True)


def _subwindow_metrics(
    idx: Btc5mIndex,
    t0: pd.Timestamp,
    start_min: int,
    end_min: int,
    base_rv: float,
    base_qvol: float,
) -> dict[str, float] | None:
    i0, i1 = idx.slice_window(t0 + pd.Timedelta(minutes=start_min), t0 + pd.Timedelta(minutes=end_min))
    expected_bars = max(1, (end_min - start_min) // 5)
    if i1 - i0 < max(2, int(expected_bars * 0.75)):
        return None
    p0 = float(idx.open[i0])
    p1 = float(idx.close[i1 - 1])
    ret = p1 / max(p0, 1e-9) - 1.0
    r_slice = idx.r5[i0:i1]
    r_slice = r_slice[np.isfinite(r_slice)]
    if len(r_slice) < 2:
        return None
    rv_bar = float(np.sqrt(np.mean(r_slice ** 2)))
    qvol_bar = float(np.mean(idx.qvol[i0:i1]))
    return {
        "ret": ret,
        "abs_ret": abs(ret),
        "rv_bar": rv_bar,
        "rv_ratio": rv_bar / max(base_rv, 1e-6),
        "qvol_ratio": qvol_bar / max(base_qvol, 1.0),
    }


def compute_5m_windows(idx: Btc5mIndex, t0: pd.Timestamp, include_24h: bool = False) -> dict[str, float] | None:
    """Wylicza metryki dla [-60m,-15m] (tło), [-15m,0], [0,+15m], [+15m,+1h], [+1h,+4h] i opcj. [+4h,+24h]."""
    b0, b1 = idx.slice_window(t0 - pd.Timedelta(minutes=60), t0 - pd.Timedelta(minutes=15))
    if b1 - b0 < 6:
        return None
    r_base = idx.r5[b0:b1]
    r_base = r_base[np.isfinite(r_base)]
    if len(r_base) < 5:
        return None
    base_rv = float(np.sqrt(np.mean(r_base ** 2)))
    base_qvol = float(np.mean(idx.qvol[b0:b1]))

    pre15 = _subwindow_metrics(idx, t0, -15, 0, base_rv, base_qvol)
    p0_15 = _subwindow_metrics(idx, t0, 0, 15, base_rv, base_qvol)
    p15_60 = _subwindow_metrics(idx, t0, 15, 60, base_rv, base_qvol)
    p60_240 = _subwindow_metrics(idx, t0, 60, 240, base_rv, base_qvol)
    p0_60 = _subwindow_metrics(idx, t0, 0, 60, base_rv, base_qvol)
    if any(x is None for x in (pre15, p0_15, p15_60, p60_240, p0_60)):
        return None

    # Czas zaniku szoku w oknie [0, +4h]
    h0, h1 = idx.slice_window(t0, t0 + pd.Timedelta(minutes=240))
    r_post = np.abs(idx.r5[h0:h1])
    roll = pd.Series(r_post).rolling(3, min_periods=1).mean().to_numpy()
    calm = np.where(roll <= 1.5 * max(base_rv, 1e-6))[0]
    half_life_min = float((calm[0] + 1) * 5) if len(calm) else 240.0

    out: dict[str, float] = {
        "pre_rv_bar": base_rv,
        "pre_15m_ret": pre15["ret"],
        "pre_15m_abs": pre15["abs_ret"],
        "pre_15m_rv_ratio": pre15["rv_ratio"],
        "w0_15m_ret": p0_15["ret"],
        "w0_15m_abs": p0_15["abs_ret"],
        "w0_15m_rv_ratio": p0_15["rv_ratio"],
        "w0_15m_qvol_ratio": p0_15["qvol_ratio"],
        "w15m_1h_ret": p15_60["ret"],
        "w15m_1h_abs": p15_60["abs_ret"],
        "w15m_1h_rv_ratio": p15_60["rv_ratio"],
        "w15m_1h_qvol_ratio": p15_60["qvol_ratio"],
        "w1h_4h_ret": p60_240["ret"],
        "w1h_4h_abs": p60_240["abs_ret"],
        "w1h_4h_rv_ratio": p60_240["rv_ratio"],
        "w1h_4h_qvol_ratio": p60_240["qvol_ratio"],
        "post_1h_abs": p0_60["abs_ret"],
        "post_1h_rv_bar": p0_60["rv_bar"],
        "half_life_min": half_life_min,
    }

    if include_24h:
        p4_24 = _subwindow_metrics(idx, t0, 240, 1440, base_rv, base_qvol)
        if p4_24 is None:
            return None
        out.update({
            "w4h_24h_ret": p4_24["ret"],
            "w4h_24h_abs": p4_24["abs_ret"],
            "w4h_24h_rv_ratio": p4_24["rv_ratio"],
            "w4h_24h_qvol_ratio": p4_24["qvol_ratio"],
        })

    # Profil 5-minutowy [-60m, +120m]
    for k in range(-12, 24):
        k0, k1 = idx.slice_window(t0 + pd.Timedelta(minutes=k * 5), t0 + pd.Timedelta(minutes=(k + 1) * 5))
        if k1 > k0 and np.isfinite(idx.r5[k0]):
            out[f"prof_{k}"] = float(abs(idx.r5[k0]))
        else:
            out[f"prof_{k}"] = np.nan
    return out


def run_macro_and_placebo(
    events_df: pd.DataFrame,
    idx: Btc5mIndex,
    panel_path: str = PANEL_PATH,
    n_placebo: int = 300,
    seed: int = 42,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Analiza zdarzeń makro/FOMC z kontrolą -7d w lokalnym czasie ET oraz próbą placebo."""
    panel = pd.read_parquet(panel_path) if os.path.exists(panel_path) else pd.DataFrame()
    if not panel.empty:
        panel["date"] = pd.to_datetime(panel["date"])
        panel["join_date"] = panel["date"] + pd.Timedelta(days=1)
        panel = panel.set_index("join_date")

    records: list[dict[str, Any]] = []
    event_dates = {pd.Timestamp(t).normalize() for t in events_df["event_time"]}

    for ev in events_df.itertuples(index=False):
        t0 = pd.Timestamp(ev.event_time)
        st = compute_5m_windows(idx, t0, include_24h=False)
        if st is None:
            continue
        t_ctrl = _shift_same_et(t0, -7)
        st_ctrl = compute_5m_windows(idx, t_ctrl, include_24h=False)
        if st_ctrl is None:
            continue

        dvol_prev, vix_prev = np.nan, np.nan
        d_key = t0.normalize()
        if not panel.empty and d_key in panel.index:
            prow = panel.loc[d_key]
            dvol_prev = float(prow.get("dvol_close", np.nan)) if pd.notna(prow.get("dvol_close", np.nan)) else np.nan
            vix_prev = float(prow.get("vix", np.nan)) if pd.notna(prow.get("vix", np.nan)) else np.nan

        records.append({
            "event_time": t0,
            "ctrl_time_et_7d": t_ctrl,
            "event_type": ev.event_type,
            "group": ev.group,
            "hour_et": int(ev.hour_et),
            "surprise": ev.surprise,
            "dvol_prev": dvol_prev,
            "vix_prev": vix_prev,
            "abn_w0_15m_abs": st["w0_15m_abs"] - st_ctrl["w0_15m_abs"],
            "abn_w0_15m_rv_ratio": st["w0_15m_rv_ratio"] - st_ctrl["w0_15m_rv_ratio"],
            "abn_w0_15m_qvol_ratio": st["w0_15m_qvol_ratio"] - st_ctrl["w0_15m_qvol_ratio"],
            **st,
            **{f"ctrl_{k}": v for k, v in st_ctrl.items() if not k.startswith("prof_")},
        })

    es_df = pd.DataFrame(records).sort_values("event_time").reset_index(drop=True)

    # Próba placebo: losowe dni robocze bez żadnej publikacji w oknie +/-1 dnia, o 08:30 ET i 14:00 ET
    rng = np.random.default_rng(seed)
    all_bdays = pd.date_range(max(pd.Timestamp("2018-01-01"), idx.min_ts.normalize()),
                              idx.max_ts.normalize() - pd.Timedelta(days=2), freq="B")
    forbidden = set()
    for d in event_dates:
        for delta in (-1, 0, 1):
            forbidden.add(d + pd.Timedelta(days=delta))
    clean_days = [d for d in all_bdays if d not in forbidden]
    placebo_rows: list[dict[str, Any]] = []
    for hour_et, minute_et in ((8, 30), (14, 0)):
        chosen = rng.choice(len(clean_days), size=min(n_placebo, len(clean_days)), replace=False)
        for ix in chosen:
            t_pl = _et_to_utc_naive(clean_days[int(ix)], hour_et, minute_et)
            st_pl = compute_5m_windows(idx, t_pl, include_24h=False)
            if st_pl is None:
                continue
            placebo_rows.append({
                "placebo_time": t_pl,
                "hour_et": hour_et,
                "w0_15m_abs": st_pl["w0_15m_abs"],
                "w0_15m_rv_ratio": st_pl["w0_15m_rv_ratio"],
                "w0_15m_qvol_ratio": st_pl["w0_15m_qvol_ratio"],
                "half_life_min": st_pl["half_life_min"],
            })
    return es_df, pd.DataFrame(placebo_rows)


def run_influencers_5m(
    idx: Btc5mIndex,
    influencers_path: str = INFLUENCERS_PATH,
) -> pd.DataFrame:
    """Analiza 5-minutowa dla Strategy 8-K (btc=True) oraz wpisów Muska i Trumpa (btc=True)."""
    if not os.path.exists(influencers_path):
        return pd.DataFrame()
    inf = pd.read_parquet(influencers_path)
    inf["time"] = pd.to_datetime(inf["time"], utc=True, errors="coerce").dt.tz_localize(None)
    inf = inf[inf["btc"] == True].copy()  # noqa: E712
    inf["group"] = inf["source"].replace({"trump_twitter": "trump", "trump_truth": "trump"})
    inf = inf[(inf["time"] >= idx.min_ts + pd.Timedelta(days=8)) & (inf["time"] <= idx.max_ts - pd.Timedelta(days=2))]

    rows: list[dict[str, Any]] = []
    for r in inf.itertuples(index=False):
        t0 = pd.Timestamp(r.time)
        st = compute_5m_windows(idx, t0, include_24h=True)
        if st is None:
            continue
        t_ctrl = _shift_same_et(t0, -7)
        st_ctrl = compute_5m_windows(idx, t_ctrl, include_24h=True)
        if st_ctrl is None:
            continue
        rows.append({
            "time": t0,
            "source": r.source,
            "group": r.group,
            "account": r.account,
            "platform": r.platform,
            "text": str(r.text)[:240],
            "abn_w0_15m_abs": st["w0_15m_abs"] - st_ctrl["w0_15m_abs"],
            "abn_w0_15m_rv_ratio": st["w0_15m_rv_ratio"] - st_ctrl["w0_15m_rv_ratio"],
            "abn_w15m_1h_abs": st["w15m_1h_abs"] - st_ctrl["w15m_1h_abs"],
            "abn_w1h_4h_abs": st["w1h_4h_abs"] - st_ctrl["w1h_4h_abs"],
            "abn_w4h_24h_abs": st["w4h_24h_abs"] - st_ctrl["w4h_24h_abs"],
            **{k: v for k, v in st.items() if not k.startswith("prof_")},
            **{f"ctrl_{k}": v for k, v in st_ctrl.items() if not k.startswith("prof_")},
        })
    return pd.DataFrame(rows).sort_values("time").reset_index(drop=True)


def run_crypto_events_window(
    idx: Btc5mIndex,
    crypto_events_path: str = CRYPTO_EVENTS_PATH,
) -> pd.DataFrame:
    """Analiza zdarzeń z crypto_events.parquet (btc_relevant=1) w oknach [0, +24h] i [0, +48h]."""
    if not os.path.exists(crypto_events_path):
        return pd.DataFrame()
    ce = pd.read_parquet(crypto_events_path)
    ce["date"] = pd.to_datetime(ce["date"])
    ce = ce[ce["btc_relevant"] == 1].copy()

    rows: list[dict[str, Any]] = []
    for r in ce.itertuples(index=False):
        t0 = pd.Timestamp(r.date)
        if t0 < idx.min_ts + pd.Timedelta(days=8) or t0 > idx.max_ts - pd.Timedelta(days=3):
            continue
        # Okno bazowe [-24h, 0] oraz okna zdarzeniowe [0, +24h] i [0, +48h]
        b0, b1 = idx.slice_window(t0 - pd.Timedelta(hours=24), t0)
        e24_0, e24_1 = idx.slice_window(t0, t0 + pd.Timedelta(hours=24))
        e48_0, e48_1 = idx.slice_window(t0, t0 + pd.Timedelta(hours=48))
        c0, c1 = idx.slice_window(t0 - pd.Timedelta(days=7), t0 - pd.Timedelta(days=6))
        if b1 - b0 < 200 or e24_1 - e24_0 < 200 or e48_1 - e48_0 < 400 or c1 - c0 < 200:
            continue

        ret_24h = float(idx.close[e24_1 - 1] / idx.open[e24_0] - 1.0)
        ret_48h = float(idx.close[e48_1 - 1] / idx.open[e48_0] - 1.0)
        rv_base = float(np.sqrt(np.nansum(idx.r5[b0:b1] ** 2)))
        rv_24h = float(np.sqrt(np.nansum(idx.r5[e24_0:e24_1] ** 2)))
        rv_48h = float(np.sqrt(np.nansum(idx.r5[e48_0:e48_1] ** 2)) / np.sqrt(2.0))
        rv_ctrl = float(np.sqrt(np.nansum(idx.r5[c0:c1] ** 2)))
        ret_ctrl = float(idx.close[c1 - 1] / idx.open[c0] - 1.0)

        rows.append({
            "date": t0,
            "category": r.category,
            "event": r.event,
            "source": r.source,
            "ret_24h": ret_24h,
            "abs_ret_24h": abs(ret_24h),
            "ret_48h": ret_48h,
            "abs_ret_48h": abs(ret_48h),
            "rv_24h": rv_24h,
            "rv_48h": rv_48h,
            "rv_ratio_vs_prev24h": rv_24h / max(rv_base, 1e-6),
            "rv_ratio_vs_ctrl7d": rv_24h / max(rv_ctrl, 1e-6),
            "abs_ret_ctrl7d": abs(ret_ctrl),
        })
    return pd.DataFrame(rows).sort_values("date").reset_index(drop=True)


class EventShockPredictor:
    """Model prognozujący 1h szok zmienności po wystąpieniu publikacji makro/FOMC."""

    def __init__(self, ridge_alpha: float = 20.0, clf_c: float = 0.2, random_state: int = 42) -> None:
        self.scaler = StandardScaler()
        self.reg = Ridge(alpha=ridge_alpha)
        self.clf = LogisticRegression(C=clf_c, max_iter=500, random_state=random_state)
        self.feature_cols: list[str] = []
        self.shock_thr: float = 0.004

    def _build_X(self, df: pd.DataFrame, fit: bool = False) -> pd.DataFrame:
        base = pd.DataFrame({
            "log_pre_rv": np.log(df["pre_rv_bar"].clip(lower=1e-6).values),
            "pre_drift_15m": df["pre_15m_abs"].values,
            "abs_surprise": np.abs(pd.to_numeric(df["surprise"], errors="coerce").fillna(0.0).values),
            "dvol_prev": pd.to_numeric(df["dvol_prev"], errors="coerce").fillna(55.0).values,
            "vix_prev": pd.to_numeric(df["vix_prev"], errors="coerce").fillna(20.0).values,
            "hour_utc": pd.to_datetime(df["event_time"]).dt.hour.values,
        })
        dummies = pd.get_dummies(df["event_type"], prefix="type").astype(float).reset_index(drop=True)
        X = pd.concat([base, dummies], axis=1)
        if fit:
            self.feature_cols = list(X.columns)
        else:
            for c in self.feature_cols:
                if c not in X.columns:
                    X[c] = 0.0
            X = X[self.feature_cols]
        return X

    def fit(self, df_train: pd.DataFrame) -> "EventShockPredictor":
        X = self._build_X(df_train, fit=True)
        X_s = self.scaler.fit_transform(X)
        y_log_rv = np.log(df_train["post_1h_rv_bar"].clip(lower=1e-6).values)
        self.shock_thr = float(np.quantile(df_train["post_1h_abs"].values, 0.70))
        y_big = (df_train["post_1h_abs"].values >= self.shock_thr).astype(int)
        self.reg.fit(X_s, y_log_rv)
        self.clf.fit(X_s, y_big)
        return self

    def predict(self, df: pd.DataFrame) -> dict[str, np.ndarray]:
        X_s = self.scaler.transform(self._build_X(df, fit=False))
        return {
            "pred_post_rv_1h": np.exp(self.reg.predict(X_s)),
            "p_big_shock_1h": self.clf.predict_proba(X_s)[:, 1],
        }


def _summarize_macro(es: pd.DataFrame, placebo: pd.DataFrame) -> list[dict[str, Any]]:
    rows = []
    for t in ("cpi", "fomc", "nfp", "gdp"):
        sub = es[es["event_type"] == t]
        if sub.empty:
            continue
        h_et = int(sub["hour_et"].iloc[0])
        pl_sub = placebo[placebo["hour_et"] == h_et]
        imp_m, imp_lo, imp_hi = bootstrap_ci(sub["w0_15m_abs"] * 100)
        rv_m, rv_lo, rv_hi = bootstrap_ci(sub["w0_15m_rv_ratio"])
        qv_m, qv_lo, qv_hi = bootstrap_ci(sub["w0_15m_qvol_ratio"])
        p_pl = float(mannwhitneyu(sub["w0_15m_rv_ratio"], pl_sub["w0_15m_rv_ratio"], alternative="greater").pvalue) if len(pl_sub) else np.nan
        rows.append({
            "type": t.upper(),
            "n": int(len(sub)),
            "pre_15m_abs_pct": float(sub["pre_15m_abs"].median() * 100),
            "imp_15m_med": imp_m, "imp_15m_ci_lo": imp_lo, "imp_15m_ci_hi": imp_hi,
            "ctrl_15m_med": float(sub["ctrl_w0_15m_abs"].median() * 100),
            "placebo_15m_med": float(pl_sub["w0_15m_abs"].median() * 100) if len(pl_sub) else np.nan,
            "rv_ratio_med": rv_m, "rv_ratio_ci_lo": rv_lo, "rv_ratio_ci_hi": rv_hi,
            "ctrl_rv_ratio": float(sub["ctrl_w0_15m_rv_ratio"].median()),
            "placebo_rv_ratio": float(pl_sub["w0_15m_rv_ratio"].median()) if len(pl_sub) else np.nan,
            "p_vs_placebo": p_pl,
            "qvol_ratio_med": qv_m, "qvol_ci_lo": qv_lo, "qvol_ci_hi": qv_hi,
            "half_life_min": float(sub["half_life_min"].median()),
        })
    return rows


def _summarize_influencers(inf_df: pd.DataFrame) -> list[dict[str, Any]]:
    windows = [
        ("pre_15m", "[-15m, 0]"),
        ("w0_15m", "[0, +15m]"),
        ("w15m_1h", "[+15m, +1h]"),
        ("w1h_4h", "[+1h, +4h]"),
        ("w4h_24h", "[+4h, +24h]"),
    ]
    out = []
    for grp in ("strategy_8k", "musk", "trump"):
        sub = inf_df[inf_df["group"] == grp]
        if sub.empty:
            continue
        for wkey, wlbl in windows:
            abs_m, abs_lo, abs_hi = bootstrap_ci(sub[f"{wkey}_abs"] * 100)
            rv_m, rv_lo, rv_hi = bootstrap_ci(sub[f"{wkey}_rv_ratio"])
            ret_m, _, _ = bootstrap_ci(sub[f"{wkey}_ret"] * 100)
            p_ctrl = float(mannwhitneyu(sub[f"{wkey}_rv_ratio"], sub[f"ctrl_{wkey}_rv_ratio"], alternative="greater").pvalue)
            out.append({
                "group": grp,
                "n": int(len(sub)),
                "window": wlbl,
                "ret_med_pct": ret_m,
                "abs_med_pct": abs_m, "abs_ci_lo": abs_lo, "abs_ci_hi": abs_hi,
                "ctrl_abs_med_pct": float(sub[f"ctrl_{wkey}_abs"].median() * 100),
                "rv_ratio_med": rv_m, "rv_ci_lo": rv_lo, "rv_ci_hi": rv_hi,
                "ctrl_rv_ratio_med": float(sub[f"ctrl_{wkey}_rv_ratio"].median()),
                "p_vs_ctrl7d": p_ctrl,
            })
    return out


def _plot_decay(es: pd.DataFrame, inf_df: pd.DataFrame, out_path: str) -> None:
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    fig, axes = plt.subplots(2, 1, figsize=(11, 8.5), constrained_layout=True)

    ks = list(range(-12, 24))
    mins = [k * 5 for k in ks]
    ax = axes[0]
    for label, t in [("CPI (08:30 ET)", "cpi"), ("FOMC (14:00 ET)", "fomc"), ("NFP (08:30 ET)", "nfp")]:
        sub = es[es["event_type"] == t]
        if not sub.empty:
            ax.plot(mins, [float(sub[f"prof_{k}"].median() * 100) for k in ks], marker="o", ms=3, lw=2, label=f"{label} (n={len(sub)})")
    ax.axvline(0, color="#c8384a", ls="--", lw=1.2)
    ax.set_title("Mikrostruktura 5-min BTC wokół publikacji makro i FOMC")
    ax.set_xlabel("Minuty względem publikacji (t = 0)")
    ax.set_ylabel("Mediana |zwrot 5m| (%)")
    ax.legend(loc="best"); ax.grid(alpha=0.25)

    ax2 = axes[1]
    if not inf_df.empty:
        wins = ["pre_15m_rv_ratio", "w0_15m_rv_ratio", "w15m_1h_rv_ratio", "w1h_4h_rv_ratio", "w4h_24h_rv_ratio"]
        labels = ["[-15m,0]", "[0,+15m]", "[+15m,+1h]", "[+1h,+4h]", "[+4h,+24h]"]
        for grp, lbl in [("strategy_8k", "Strategy 8-K (SEC)"), ("musk", "Elon Musk (BTC)"), ("trump", "Donald Trump (BTC)")]:
            sub = inf_df[inf_df["group"] == grp]
            if not sub.empty:
                ax2.plot(labels, [float(sub[w].median()) for w in wins], marker="o", lw=2, label=f"{lbl} (n={len(sub)})")
        ax2.axhline(1.0, color="#52514e", ls=":", lw=1.0)
    ax2.set_title("Wpływowi uczestnicy (BTC): mediana stosunku zmienności do tła [-60m, -15m]")
    ax2.set_ylabel("Stosunek RV / tło")
    ax2.legend(loc="best"); ax2.grid(alpha=0.25)

    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def main() -> None:
    os.makedirs(OUT_DIR, exist_ok=True)
    idx = Btc5mIndex()

    macro_events = build_macro_events()
    es, placebo = run_macro_and_placebo(macro_events, idx)
    inf_df = run_influencers_5m(idx)
    ce_df = run_crypto_events_window(idx)

    es.to_parquet(MACRO_OUT, index=False)
    placebo.to_parquet(PLACEBO_OUT, index=False)
    inf_df.to_parquet(INFLUENCERS_OUT, index=False)
    ce_df.to_parquet(CRYPTO_OUT, index=False)

    # EventShockPredictor OOS (2020+)
    es_mod = es[es["event_time"] >= "2020-01-01"].reset_index(drop=True)
    split = int(len(es_mod) * 0.70)
    tr_es, te_es = es_mod.iloc[:split], es_mod.iloc[split:]
    pred_model = EventShockPredictor().fit(tr_es)
    preds = pred_model.predict(te_es)
    y_rv_te = np.log(te_es["post_1h_rv_bar"].clip(lower=1e-6).values)
    y_big_te = (te_es["post_1h_abs"].values >= pred_model.shock_thr).astype(int)
    oos_metrics = {
        "n_train": int(len(tr_es)),
        "n_test": int(len(te_es)),
        "test_start": str(te_es["event_time"].iloc[0]),
        "test_end": str(te_es["event_time"].iloc[-1]),
        "log_post_rv_1h_r2": float(r2_score(y_rv_te, np.log(np.clip(preds["pred_post_rv_1h"], 1e-6, None)))),
        "big_shock_1h_auc": float(roc_auc_score(y_big_te, preds["p_big_shock_1h"])),
    }

    macro_summary = _summarize_macro(es, placebo)
    inf_summary = _summarize_influencers(inf_df)
    _plot_decay(es, inf_df, FIG_PATH)

    payload = {
        "macro_summary": macro_summary,
        "influencers_summary": inf_summary,
        "oos_metrics": oos_metrics,
        "n_crypto_events": int(len(ce_df)),
    }
    for path in (METRICS_OUT, REPORT_JSON):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2, ensure_ascii=False)

    print(f"H3 gotowe: makro={len(es)}, placebo={len(placebo)}, influencers={len(inf_df)}, crypto_events={len(ce_df)}")
    for r in macro_summary:
        print(f"  {r['type']:<4} n={r['n']:<3} | imp15m={r['imp_15m_med']:.3f}% CI[{r['imp_15m_ci_lo']:.3f},{r['imp_15m_ci_hi']:.3f}] "
              f"(ctrl {r['ctrl_15m_med']:.3f}%, placebo {r['placebo_15m_med']:.3f}%) | RV={r['rv_ratio_med']:.2f}x (p={r['p_vs_placebo']:.4g})")
    print(f"OOS EventShockPredictor -> log_rv_1h R2={oos_metrics['log_post_rv_1h_r2']:.4f}, big_shock AUC={oos_metrics['big_shock_1h_auc']:.4f}")


if __name__ == "__main__":
    main()
