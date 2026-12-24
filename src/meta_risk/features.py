"""Bezprzeciekowy (zero-lookahead) potok cech dla pakietu src/meta_risk.

Łączy trzy źródła:
1. Dane godzinowe Binance + Deribit + Dune (bitcoin_hourly_final.csv), przy czym kolumny
   pochodzące z szeregów dziennych (active_addresses, ln_total_capacity_btc, btc_total_supply)
   są przesuwane o +24h, aby godzina w dniu D nigdy nie widziała zamknięcia dnia D.
2. Dzienne indeksy rozbieżności warstw (tlum, wieloryby, instytucje, div_rozrzut) i rynek opcji/ETF
   z data/processed/sentiment_panel.parquet przesunięte ściśle o +1 dzień (D-1 -> D).
3. Opcjonalnie strumień zdarzeń X z data/raw/events/x_stream.jsonl (z klastrowaniem anty-echo).
"""
from __future__ import annotations

import json
import os
import re
from typing import Any

import numpy as np
import pandas as pd

from src.divergence.index import build_index
from src.hourly.advanced_features import add_advanced_features_and_targets

HOURLY_PATH = os.path.join("data", "hourly", "processed", "bitcoin_hourly_final.csv")
PANEL_PATH = os.path.join("data", "processed", "sentiment_panel.parquet")
X_STREAM_PATH = os.path.join("data", "raw", "events", "x_stream.jsonl")

# Kolumny z pliku godzinowego, które pochodzą z raportów dziennych -> wymagają przesunięcia +24h
DAILY_SOURCED_HOURLY_COLS = (
    "active_addresses",
    "ln_total_capacity_btc",
    "ln_total_capacity_usd",
    "btc_total_supply",
    "ln_supply_ratio_pct",
)

# Wybrane wskaźniki dzienne z panelu (dołączane wyłącznie jako zamknięty dzień D-1)
DAILY_PANEL_COLS = (
    "skew_25d",
    "pc_ratio_log",
    "etf_flow_total_musd",
    "coinbase_premium_pct",
    "ex_netflow_btc",
    "fng_value",
    "vix",
)

TARGET_AND_META_COLS = {
    "timestamp", "datetime", "start", "date", "join_date",
    "target_touch_up", "target_touch_down", "target_first_touch",
    "target_max_return_fwd", "target_min_return_fwd", "target_fwd_return_24h",
    "target_log_rv_24h", "target_range_24h", "target_big_move_24h",
    "long_ret", "long_hold", "short_ret", "short_hold",
}

_TOKEN_RE = re.compile(r"[a-z0-9]{3,}")


def cluster_x_events(
    events: list[dict[str, Any]],
    window_minutes: int = 10,
    sim_threshold: float = 0.45,
) -> list[dict[str, Any]]:
    """Grupuje zduplikowane nagłówki X (np. WatcherGuru / tier10k / DeItaone) w oknie czasowym.

    Zwraca listę unikalnych klastrów zdarzeń z liczbą niezależnych źródeł (`source_count`)
    oraz czasem pierwszego pojawienia się informacji (`first_seen`).
    """
    if not events:
        return []
    parsed: list[dict[str, Any]] = []
    for ev in events:
        ts = pd.to_datetime(ev.get("time"), utc=True, errors="coerce")
        if pd.isna(ts):
            continue
        tokens = set(_TOKEN_RE.findall(str(ev.get("text") or "").lower()))
        parsed.append({**ev, "_ts": ts.tz_localize(None), "_tokens": tokens})
    parsed.sort(key=lambda x: x["_ts"])

    clusters: list[dict[str, Any]] = []
    win = pd.Timedelta(minutes=window_minutes)
    for ev in parsed:
        matched = None
        for cl in reversed(clusters):
            if ev["_ts"] - cl["last_seen"] > win:
                break
            union = cl["_tokens"] | ev["_tokens"]
            inter = cl["_tokens"] & ev["_tokens"]
            jacc = len(inter) / len(union) if union else 0.0
            if jacc >= sim_threshold:
                matched = cl
                break
        if matched is None:
            clusters.append({
                "first_seen": ev["_ts"],
                "last_seen": ev["_ts"],
                "accounts": {str(ev.get("account") or "")},
                "source_count": 1,
                "btc": bool(ev.get("btc", False)),
                "priority": str(ev.get("priority") or "normal"),
                "sentiment_sum": float(ev["sentiment"]) if ev.get("sentiment") is not None else 0.0,
                "sentiment_n": 1 if ev.get("sentiment") is not None else 0,
                "lead_text": str(ev.get("text") or ""),
                "_tokens": set(ev["_tokens"]),
            })
        else:
            matched["last_seen"] = ev["_ts"]
            matched["accounts"].add(str(ev.get("account") or ""))
            matched["source_count"] = len(matched["accounts"])
            matched["btc"] = matched["btc"] or bool(ev.get("btc", False))
            if ev.get("priority") == "critical":
                matched["priority"] = "critical"
            if ev.get("sentiment") is not None:
                matched["sentiment_sum"] += float(ev["sentiment"])
                matched["sentiment_n"] += 1
            matched["_tokens"] |= ev["_tokens"]

    out: list[dict[str, Any]] = []
    for cl in clusters:
        n_s = cl["sentiment_n"]
        out.append({
            "first_seen": cl["first_seen"],
            "source_count": cl["source_count"],
            "accounts": sorted(cl["accounts"]),
            "btc": cl["btc"],
            "priority": cl["priority"],
            "sentiment": (cl["sentiment_sum"] / n_s) if n_s > 0 else None,
            "lead_text": cl["lead_text"],
        })
    return out


def compute_x_features_at(
    timestamps: pd.Series,
    stream_path: str = X_STREAM_PATH,
    lookback_hours: int = 6,
) -> pd.DataFrame:
    """Buduje bezprzeciekowe cechy strumienia X dla zadanych znaczników czasu."""
    zeros = pd.DataFrame({
        "x_cluster_count_6h": np.zeros(len(timestamps), dtype=float),
        "x_critical_count_6h": np.zeros(len(timestamps), dtype=float),
        "x_sentiment_6h": np.zeros(len(timestamps), dtype=float),
    })
    if not os.path.exists(stream_path):
        return zeros
    raw: list[dict[str, Any]] = []
    with open(stream_path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                try:
                    raw.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
    clusters = cluster_x_events([r for r in raw if r.get("btc", True)])
    if not clusters:
        return zeros
    cl_times = np.array([int(pd.Timestamp(c["first_seen"]).as_unit("ns").value) for c in clusters], dtype=np.int64)
    cl_crit = np.array([1.0 if c["priority"] == "critical" else 0.0 for c in clusters], dtype=float)
    cl_sent = np.array([c["sentiment"] if c["sentiment"] is not None else np.nan for c in clusters], dtype=float)

    ts_ns = pd.to_datetime(timestamps).dt.as_unit("ns").astype("int64").values
    lb_ns = int(lookback_hours * 3600 * 1e9)
    counts = np.zeros(len(ts_ns), dtype=float)
    crits = np.zeros(len(ts_ns), dtype=float)
    sents = np.zeros(len(ts_ns), dtype=float)
    for i, t in enumerate(ts_ns):
        lo = np.searchsorted(cl_times, t - lb_ns, side="left")
        hi = np.searchsorted(cl_times, t, side="right")
        if hi > lo:
            counts[i] = float(hi - lo)
            crits[i] = float(np.sum(cl_crit[lo:hi]))
            sub_s = cl_sent[lo:hi]
            valid = sub_s[~np.isnan(sub_s)]
            sents[i] = float(np.mean(valid)) if len(valid) else 0.0
    return pd.DataFrame({
        "x_cluster_count_6h": counts,
        "x_critical_count_6h": crits,
        "x_sentiment_6h": sents,
    })


def load_leak_free_dataset(
    hourly_path: str = HOURLY_PATH,
    panel_path: str = PANEL_PATH,
    horizon: int = 24,
    breakout_quantile: float = 0.75,
) -> tuple[pd.DataFrame, list[str]]:
    """Buduje bezprzeciekowy zbiór godzinowy + zamknięte wskaźniki D-1 z panelu dziennego."""
    h = pd.read_csv(hourly_path)
    h["timestamp"] = pd.to_datetime(h["timestamp"])
    h = h.sort_values("timestamp").reset_index(drop=True)
    h = add_advanced_features_and_targets(h, horizon=horizon, target_pct=0.015)

    # Przesunięcie kolumn dziennych obecnych w pliku godzinowym o +24h (zero podglądania dnia D)
    for col in DAILY_SOURCED_HOURLY_COLS:
        if col in h.columns:
            h[col] = h[col].shift(horizon)

    # Dodatkowe cechy zmienności zrealizowanej i trendu (ściśle wsteczne)
    log_r1 = np.log(h["Close"] / h["Close"].shift(1))
    h["rv_past_6h"] = np.sqrt((log_r1 ** 2).rolling(6).sum())
    h["rv_past_24h"] = np.sqrt((log_r1 ** 2).rolling(24).sum())
    h["rv_past_168h"] = np.sqrt((log_r1 ** 2).rolling(168).sum() / 7.0)
    h["rv_ratio_24_168"] = h["rv_past_24h"] / h["rv_past_168h"].clip(lower=1e-5)
    h["close_vs_sma168"] = h["Close"] / h["sma_168h"].clip(lower=1e-5) - 1.0
    h["close_vs_sma720"] = h["Close"] / h["sma_720h"].clip(lower=1e-5) - 1.0

    # Czyste targety do przodu [t+1, t+horizon]
    rv_fwd = np.sqrt((log_r1 ** 2).shift(-horizon).rolling(horizon).sum())
    h["target_log_rv_24h"] = np.log(rv_fwd.clip(lower=1e-6))
    h["target_range_24h"] = np.log(
        (1.0 + h["target_max_return_fwd"]) / (1.0 + h["target_min_return_fwd"]).clip(lower=1e-4)
    )

    # Dołączenie zamkniętych danych dziennych (D-1 -> D) z panelu rozbieżności
    if os.path.exists(panel_path):
        panel = pd.read_parquet(panel_path)
        panel["date"] = pd.to_datetime(panel["date"])
        idx = build_index(panel)
        extra = [c for c in DAILY_PANEL_COLS if c in panel.columns]
        daily = pd.concat([idx, panel[extra]], axis=1)
        daily["join_date"] = daily["date"] + pd.Timedelta(days=1)
        daily = daily.drop(columns=["date"])
        h["join_date"] = h["timestamp"].dt.normalize()
        df = h.merge(daily, on="join_date", how="left")
    else:
        df = h.copy()

    df = df.dropna(subset=["target_log_rv_24h", "rv_past_168h", "return_168h", "close_vs_sma720"]).reset_index(drop=True)

    # Próg wybicia zmienności (target_big_move_24h) wyliczony wyłącznie na pierwszych 75% (Train)
    n_train = int(len(df) * 0.75)
    range_thr = float(np.quantile(df["target_range_24h"].iloc[:n_train], breakout_quantile))
    df["target_big_move_24h"] = (df["target_range_24h"] >= range_thr).astype(int)

    feature_cols = [
        c for c in df.columns
        if c not in TARGET_AND_META_COLS and np.issubdtype(df[c].dtype, np.number)
    ]
    return df, feature_cols
