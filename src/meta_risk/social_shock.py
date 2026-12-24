"""H3 (część 2): reakcja BTC na wpisy kanałów informacyjnych z Telegrama i Bluesky (świece 5-min).

Źródła (bez kosztów, oficjalne API):
  data/raw/events/telegram_posts.parquet  - src.events.telegram_channels (7 kanałów, od 2017)
  data/raw/events/bluesky_posts.parquet   - src.events.bluesky_live (10 kont, od 2023)

Rodziny zdarzeń:
  btc_price    - relacja ruchu ceny ("Bitcoin falls under $35,000") - test odwrotnej przyczynowości
  btc_news     - wiadomość o BTC / ETF / regulacjach, która nie jest relacją ceny
  macro_news   - wiadomość makro / Fed / cła bez słów o krypto
  hack         - włamania, upadłości, zamrożenia środków
  whale_to_ex  - Whale Alert: >= 50 mln USD BTC z nieznanego portfela NA giełdę (potencjalna podaż)
  whale_from_ex- Whale Alert: >= 50 mln USD BTC Z giełdy na nieznany portfel (odpływ z giełdy)

Kontrola:
  - okno -7 dni w tym samym czasie lokalnym ET (jak w części makro, src.meta_risk.event_shock);
  - test asymetrii: zmienność [0, +15m] vs [-15m, 0] (relacja ceny powinna mieć ruch PRZED wpisem);
  - wykluczenie wpisów w oknie [-30m, +60m] wokół publikacji makro / FOMC (inaczej Walter Bloomberg
    podający CPI o 08:30:00 "wywołuje" szok, który jest skutkiem publikacji, a nie wpisu);
  - deklasteryzacja: w każdej rodzinie zostaje pierwszy wpis z serii (odstęp >= 60 min), także między
    platformami (Watcher Guru jest i na Telegramie, i na Bluesky).
Część godzinowa: log RV_{h+1} ~ HAR(log RV) + pora dnia/tygodnia + liczba wpisów w godzinie h
(i regresja odwrotna: liczba wpisów_{h+1} ~ log RV_h), błędy HAC; ocena poza próbą 2025-2026.

Uruchomienie z katalogu głównego repo:
    python -m src.meta_risk.social_shock
"""
from __future__ import annotations

import json
import os
import re
import warnings
from typing import Any

import numpy as np
import pandas as pd
from scipy.stats import mannwhitneyu, wilcoxon
from statsmodels.regression.linear_model import OLS

from src.meta_risk.event_shock import (
    Btc5mIndex,
    _shift_same_et,
    bootstrap_ci,
    build_macro_events,
    compute_5m_windows,
)

TELEGRAM_PATH = os.path.join("data", "raw", "events", "telegram_posts.parquet")
BLUESKY_PATH = os.path.join("data", "raw", "events", "bluesky_posts.parquet")
OUT_DIR = os.path.join("data", "processed", "events")
EVENTS_OUT = os.path.join(OUT_DIR, "social_5m.parquet")
PROFILE_OUT = os.path.join(OUT_DIR, "social_profiles.parquet")
HOURLY_OUT = os.path.join(OUT_DIR, "social_hourly.parquet")
METRICS_OUT = os.path.join(OUT_DIR, "social_metrics.json")

# Tylko kanały "breaking news" z wpisem w chwili zdarzenia. Portale z artykułami (Cointelegraph, Decrypt,
# CoinDesk) publikują też analizy i teksty ponadczasowe, więc czas wpisu nie wyznacza chwili informacji.
NEWS_TG = {"WatcherGuru", "WalterBloomberg", "wublockchainenglish"}
NEWS_BS = {"watcher.guru", "federalreserve.gov", "nicktimiraos.bsky.social",
           "reuters.com", "wsj.com", "financialtimes.com", "cnbc.com"}
WHALE_MIN_USD = 50e6
CLUSTER_GAP = pd.Timedelta(minutes=60)
HOURLY_START = pd.Timestamp("2021-09-01")   # od tej daty działają Watcher Guru i Wu Blockchain
TEST_START = pd.Timestamp("2025-01-01")

BTC_RE = re.compile(r"\b(bitcoin|btc|\$btc|#btc|spot etf|bitcoin etf|ibit|fbtc|gbtc|strategic bitcoin reserve|"
                    r"microstrategy|saylor|mstr)\b", re.I)
CRYPTO_RE = re.compile(r"\b(crypto\w*|stablecoin\w*|blockchain|binance|coinbase|ethereum|eth|solana|xrp|"
                       r"defi|nft\w*|token\w*|altcoin\w*|memecoin\w*)\b", re.I)
MACRO_RE = re.compile(r"\b(fomc|fed|federal reserve|powell|warsh|cpi|pce|inflation|rate cut|rate hike|"
                      r"interest rates?|treasury|yields?|tariffs?|payrolls?|jobless|unemployment|gdp|recession|"
                      r"bessent|ecb|boj|shutdown|debt ceiling)\b", re.I)
HACK_RE = re.compile(r"\b(hacked|hackers?|hack|exploited|exploit|drained|stolen|insolvent|"
                     r"files? for bankruptcy|filed for bankruptcy|withdrawals? (halted|paused|suspended|frozen)|"
                     r"(halts|pauses|suspends|freezes) withdrawals)\b", re.I)
PRICE_SUBJ = r"(bitcoin|btc|\$btc|#btc)"
PRICE_UP = r"(surges?|surged|soars?|soared|jumps?|jumped|rises?|rose|rall(?:y|ies|ied)|climbs?|climbed|spikes?|" \
           r"spiked|pumps?|pumped|reclaims?|reclaimed|breaks? above|broke above|crosses|crossed|tops|topped|" \
           r"surpass(?:es|ed)?|(?:is |trades |back )?above|(?:is |back )?over|new (?:all[- ]time )?high|ath)"
PRICE_DOWN = r"(falls?|fell|drops?|dropped|dumps?|dumped|plunges?|plunged|plummets?|plummeted|crash(?:es|ed)?|" \
             r"tumbles?|tumbled|slides?|slid|sinks?|sank|breaks? below|broke below|(?:is |trades |back )?below|" \
             r"(?:is |back )?under|loses?|lost)"
PRICE_LEVEL = r"\$\s?(\d{1,3}(,\d{3})+|\d{4,6}|\d{1,3}(\.\d+)?\s?k)\b"
PRICE_UP_RE = re.compile(rf"\b{PRICE_SUBJ}\b[^.\n$]{{0,25}}\b{PRICE_UP}\b[^.\n]{{0,12}}{PRICE_LEVEL}", re.I)
PRICE_DOWN_RE = re.compile(rf"\b{PRICE_SUBJ}\b[^.\n$]{{0,25}}\b{PRICE_DOWN}\b[^.\n]{{0,12}}{PRICE_LEVEL}", re.I)
MODAL_RE = re.compile(r"\b(could|may|might|would|will|predicts?|forecasts?|warns?|expects?|targets?|says|said|"
                      r"sees|calls? for)\b", re.I)

WHALE_RE = re.compile(r"([\d,\.]+)\s+[#\$]BTC\s+\(([\d,]+)\s+USD\)\s+transferred from (.+?) to (.+?)(?:\s*\||\n|$)")

FAMILY_LABELS = {
    "btc_price": "relacja ceny BTC",
    "btc_news": "wiadomość o BTC",
    "macro_news": "wiadomość makro",
    "btc_news_top": "wiadomość o BTC (top 10% zasięgu)",
    "macro_news_top": "wiadomość makro (top 10% zasięgu)",
    "hack": "włamanie / upadłość",
    "whale_to_ex": "wieloryb → giełda",
    "whale_from_ex": "giełda → wieloryb",
}


# ---------------------------------------------------------------------------
# Wczytanie i klasyfikacja wpisów
# ---------------------------------------------------------------------------
def load_posts() -> pd.DataFrame:
    tg = pd.read_parquet(TELEGRAM_PATH)
    tg = pd.DataFrame({"time": pd.to_datetime(tg["time"]), "platform": "telegram", "source": tg["channel"],
                       "text": tg["text"].fillna("").astype(str), "reach": tg["views"].astype(float)})
    bs = pd.read_parquet(BLUESKY_PATH)
    bs = bs[~bs["is_reply"]]
    bs = pd.DataFrame({"time": pd.to_datetime(bs["time"]), "platform": "bluesky", "source": bs["account"],
                       "text": bs["text"].fillna("").astype(str),
                       "reach": (bs["likes"] + bs["reposts"]).astype(float)})
    df = pd.concat([tg, bs], ignore_index=True)
    df["time"] = df["time"].dt.as_unit("ns")
    if df["time"].dt.tz is not None:
        df["time"] = df["time"].dt.tz_convert("UTC").dt.tz_localize(None)
    return df[df["text"].str.strip().str.len() > 0].sort_values("time").reset_index(drop=True)


def _is_exchange(name: str) -> bool:
    n = name.strip().lstrip("#").lower()
    return not n.startswith("unknown") and n not in {"", "multiple addresses"}


def parse_whales(posts: pd.DataFrame) -> pd.DataFrame:
    w = posts[posts["source"].isin(["whale_alert_io", "whale-alert.io"])]
    m = w["text"].str.extract(WHALE_RE)
    m.columns = ["btc", "usd", "fr", "to"]
    ok = m["usd"].notna()
    out = pd.DataFrame({
        "time": w.loc[ok, "time"].values,
        "platform": w.loc[ok, "platform"].values,
        "source": w.loc[ok, "source"].values,
        "text": w.loc[ok, "text"].str.slice(0, 200).values,
        "usd": m.loc[ok, "usd"].str.replace(",", "").astype(float).values,
        "fr": m.loc[ok, "fr"].str.strip().values,
        "to": m.loc[ok, "to"].str.strip().values,
    })
    fe = out["fr"].map(_is_exchange)
    te = out["to"].map(_is_exchange)
    out["family"] = np.select([~fe & te, fe & ~te], ["whale_to_ex", "whale_from_ex"], default="whale_other")
    out = out[(out["usd"] >= WHALE_MIN_USD) & (out["family"] != "whale_other")]
    # ten sam przelew na Telegramie i Bluesky: ta sama kwota i kierunek w ciągu 15 minut
    out = out.sort_values("time")
    out["usd_r"] = out["usd"].round(-5)
    keep = ~out.duplicated(subset=["usd_r", "fr", "to"], keep="first") | \
        (out.groupby(["usd_r", "fr", "to"])["time"].diff() > pd.Timedelta(minutes=15))
    return out[keep].drop(columns="usd_r").reset_index(drop=True)


def classify_news(posts: pd.DataFrame) -> pd.DataFrame:
    news = posts[((posts["platform"] == "telegram") & posts["source"].isin(NEWS_TG)) |
                 ((posts["platform"] == "bluesky") & posts["source"].isin(NEWS_BS))].copy()
    txt = news["text"]
    warnings.filterwarnings("ignore", message="This pattern is interpreted as a regular expression")
    btc = txt.str.contains(BTC_RE)
    crypto = txt.str.contains(CRYPTO_RE)
    macro = txt.str.contains(MACRO_RE)
    hack = txt.str.contains(HACK_RE) & (btc | crypto)
    head = txt.str.split("\n").str[0]          # relacja ceny to nagłówek wpisu, nie zdanie w środku tekstu
    up = head.str.contains(PRICE_UP_RE)
    down = head.str.contains(PRICE_DOWN_RE)
    price = (up | down) & ~head.str.contains(MODAL_RE)
    news["family"] = np.select(
        [hack, price, btc, macro & ~crypto],
        ["hack", "btc_price", "btc_news", "macro_news"], default="other")
    news["direction"] = np.select([price & up & ~down, price & down & ~up], [1, -1], default=0)
    return news[news["family"] != "other"].reset_index(drop=True)


def _macro_blackout(events: pd.DataFrame, macro_times: pd.Series) -> pd.Series:
    """True, jeśli wpis leży w oknie [-30m, +60m] wokół publikacji makro / FOMC."""
    mt = np.sort(pd.to_datetime(macro_times).dt.as_unit("ns").astype("int64").to_numpy())
    et = events["time"].dt.as_unit("ns").astype("int64").to_numpy()
    lo = np.searchsorted(mt, et - pd.Timedelta(minutes=60).value, side="left")
    hi = np.searchsorted(mt, et + pd.Timedelta(minutes=30).value, side="right")
    return pd.Series(hi > lo, index=events.index)


def decluster(events: pd.DataFrame, gap: pd.Timedelta = CLUSTER_GAP) -> pd.DataFrame:
    """W każdej rodzinie zostawia pierwszy wpis z serii (kolejny wpis tej rodziny >= gap później)."""
    out = []
    for fam, g in events.sort_values("time").groupby("family"):
        t = g["time"].to_numpy()
        keep = np.ones(len(g), dtype=bool)
        last = None
        for i, ti in enumerate(t):
            if last is not None and ti - last < gap:
                keep[i] = False
            else:
                last = ti
        out.append(g[keep])
    return pd.concat(out).sort_values("time").reset_index(drop=True)


# ---------------------------------------------------------------------------
# Okna 5-minutowe
# ---------------------------------------------------------------------------
def _ret(idx: Btc5mIndex, t0: pd.Timestamp, a: int, b: int) -> float:
    i0, i1 = idx.slice_window(t0 + pd.Timedelta(minutes=a), t0 + pd.Timedelta(minutes=b))
    if i1 - i0 < max(2, int((b - a) / 5 * 0.75)):
        return np.nan
    return float(idx.close[i1 - 1] / max(idx.open[i0], 1e-9) - 1.0)


def event_windows(idx: Btc5mIndex, events: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    lo_t = idx.min_ts + pd.Timedelta(days=8)
    hi_t = idx.max_ts - pd.Timedelta(days=2)
    rows, profs = [], []
    for ev in events.itertuples(index=False):
        t0 = pd.Timestamp(ev.time).floor("min")
        if t0 < lo_t or t0 > hi_t:
            continue
        st = compute_5m_windows(idx, t0, include_24h=True)
        if st is None:
            continue
        tc = _shift_same_et(t0, -7)
        sc = compute_5m_windows(idx, tc, include_24h=True)
        if sc is None:
            continue
        extra = {"pre_60m_ret": _ret(idx, t0, -60, 0), "post_60m_ret": _ret(idx, t0, 0, 60),
                 "ctrl_pre_60m_ret": _ret(idx, tc, -60, 0), "ctrl_post_60m_ret": _ret(idx, tc, 0, 60)}
        base = {k: getattr(ev, k) for k in ("time", "platform", "source", "family", "text")}
        base.update({"direction": getattr(ev, "direction", 0), "usd": getattr(ev, "usd", np.nan),
                     "reach": getattr(ev, "reach", np.nan), "reach_pct": getattr(ev, "reach_pct", np.nan)})
        rows.append({**base, **extra, **{k: v for k, v in st.items() if not k.startswith("prof_")},
                     **{f"ctrl_{k}": v for k, v in sc.items() if not k.startswith("prof_")}})
        profs.append({"family": ev.family, **{k: v for k, v in st.items() if k.startswith("prof_")},
                      **{f"ctrl_{k}": v for k, v in sc.items() if k.startswith("prof_")}})
    return pd.DataFrame(rows), pd.DataFrame(profs)


def _wilcoxon_p(diff: pd.Series, alternative: str = "two-sided") -> float:
    d = diff.dropna()
    d = d[d != 0]
    if len(d) < 10:
        return float("nan")
    return float(wilcoxon(d, alternative=alternative).pvalue)


def summarize_events(ev: pd.DataFrame) -> list[dict[str, Any]]:
    out = []
    for fam in FAMILY_LABELS:
        s = ev[ev["family"] == fam]
        if len(s) < 10:
            continue
        rv_pre, lo_pre, hi_pre = bootstrap_ci(s["pre_15m_rv_ratio"])
        rv_post, lo_post, hi_post = bootstrap_ci(s["w0_15m_rv_ratio"])
        asym = np.log(s["w0_15m_rv_ratio"].clip(lower=1e-3) / s["pre_15m_rv_ratio"].clip(lower=1e-3))
        asym_c = np.log(s["ctrl_w0_15m_rv_ratio"].clip(lower=1e-3) / s["ctrl_pre_15m_rv_ratio"].clip(lower=1e-3))
        row = {
            "family": fam, "label": FAMILY_LABELS[fam], "n": int(len(s)),
            "first": str(s["time"].min())[:10], "last": str(s["time"].max())[:10],
            "rv_pre15": rv_pre, "rv_pre15_lo": lo_pre, "rv_pre15_hi": hi_pre,
            "ctrl_rv_pre15": float(s["ctrl_pre_15m_rv_ratio"].median()),
            "p_pre15_vs_ctrl": _wilcoxon_p(s["pre_15m_rv_ratio"] - s["ctrl_pre_15m_rv_ratio"], "greater"),
            "rv_post15": rv_post, "rv_post15_lo": lo_post, "rv_post15_hi": hi_post,
            "ctrl_rv_post15": float(s["ctrl_w0_15m_rv_ratio"].median()),
            "p_post15_vs_ctrl": _wilcoxon_p(s["w0_15m_rv_ratio"] - s["ctrl_w0_15m_rv_ratio"], "greater"),
            "rv_15m_1h": float(s["w15m_1h_rv_ratio"].median()),
            "ctrl_rv_15m_1h": float(s["ctrl_w15m_1h_rv_ratio"].median()),
            "p_15m_1h_vs_ctrl": _wilcoxon_p(s["w15m_1h_rv_ratio"] - s["ctrl_w15m_1h_rv_ratio"], "greater"),
            "asym_med": float(asym.median()),
            "asym_minus_ctrl": float(asym.median() - asym_c.median()),
            "p_asym_vs_ctrl": float(mannwhitneyu(asym.dropna(), asym_c.dropna()).pvalue),
            "abs_pre60_pct": float(s["pre_60m_ret"].abs().median() * 100),
            "ctrl_abs_pre60_pct": float(s["ctrl_pre_60m_ret"].abs().median() * 100),
            "abs_post60_pct": float(s["post_60m_ret"].abs().median() * 100),
            "ctrl_abs_post60_pct": float(s["ctrl_post_60m_ret"].abs().median() * 100),
            "half_life_min": float(s["half_life_min"].median()),
        }
        out.append(row)
    return out


def summarize_directional(ev: pd.DataFrame) -> dict[str, Any]:
    res: dict[str, Any] = {}
    # 1) relacje ceny: czy kierunek wpisu zgadza się z ruchem PRZED wpisem czy PO nim?
    p = ev[(ev["family"] == "btc_price") & (ev["direction"] != 0)].dropna(subset=["pre_60m_ret", "post_60m_ret"])
    if len(p):
        agree_pre = (np.sign(p["pre_60m_ret"]) == p["direction"]).mean()
        agree_post = (np.sign(p["post_60m_ret"]) == p["direction"]).mean()
        res["price_reports"] = {
            "n": int(len(p)), "n_up": int((p["direction"] > 0).sum()), "n_down": int((p["direction"] < 0).sum()),
            "agree_pre60": float(agree_pre), "agree_post60": float(agree_post),
            "signed_pre60_pct": float((p["direction"] * p["pre_60m_ret"]).median() * 100),
            "signed_post60_pct": float((p["direction"] * p["post_60m_ret"]).median() * 100),
            "p_signed_post60": _wilcoxon_p(p["direction"] * p["post_60m_ret"]),
            "signed_4h_pct": float((p["direction"] * p["w1h_4h_ret"]).median() * 100),
            "p_signed_4h": _wilcoxon_p(p["direction"] * p["w1h_4h_ret"]),
        }
    # 2) wieloryby: zwrot po przelewie na giełdę / z giełdy względem kontroli -7d
    for fam in ("whale_to_ex", "whale_from_ex"):
        w = ev[ev["family"] == fam]
        if len(w) < 10:
            continue
        r = {"n": int(len(w)), "median_usd_m": float(w["usd"].median() / 1e6)}
        for key, col in [("0_60m", "post_60m_ret"), ("1h_4h", "w1h_4h_ret"), ("4h_24h", "w4h_24h_ret")]:
            d = w[col] - w[f"ctrl_{col}"]
            r[f"ret_{key}_mean_pct"] = float(w[col].mean() * 100)
            r[f"ctrl_{key}_mean_pct"] = float(w[f"ctrl_{col}"].mean() * 100)
            r[f"diff_{key}_mean_pct"] = float(d.mean() * 100)
            r[f"p_{key}"] = _wilcoxon_p(d)
        big = w[w["usd"] >= 200e6]
        if len(big) >= 10:
            d = big["w4h_24h_ret"] - big["ctrl_w4h_24h_ret"]
            r["big200_n"] = int(len(big))
            r["big200_diff_4h_24h_mean_pct"] = float(d.mean() * 100)
            r["big200_p_4h_24h"] = _wilcoxon_p(d)
        res[fam] = r
    a, b = ev[ev["family"] == "whale_to_ex"], ev[ev["family"] == "whale_from_ex"]
    if len(a) >= 10 and len(b) >= 10:
        for col in ("post_60m_ret", "w1h_4h_ret", "w4h_24h_ret"):
            res[f"to_vs_from_{col}_p"] = float(mannwhitneyu(a[col].dropna(), b[col].dropna()).pvalue)
    return res


# ---------------------------------------------------------------------------
# Część godzinowa: czy liczba wpisów poprzedza zmienność (i odwrotnie)?
# ---------------------------------------------------------------------------
def hourly_panel(idx: Btc5mIndex, news: pd.DataFrame, whales: pd.DataFrame) -> pd.DataFrame:
    r = pd.Series(idx.r5, index=pd.DatetimeIndex(idx.df["ts"]))
    r = r[r.index >= HOURLY_START - pd.Timedelta(days=8)]
    h = pd.DataFrame({"rv": np.sqrt((r ** 2).resample("1h").sum(min_count=8))})
    h["log_rv"] = np.log(h["rv"].clip(lower=1e-5))
    for fam in ("btc_price", "btc_news", "macro_news", "hack"):
        c = news[news["family"] == fam].set_index("time").resample("1h").size()
        h[f"n_{fam}"] = c.reindex(h.index).fillna(0)
    for fam in ("whale_to_ex", "whale_from_ex"):
        c = whales[whales["family"] == fam].set_index("time").resample("1h")["usd"].sum()
        h[f"usd_{fam}"] = c.reindex(h.index).fillna(0) / 1e6
    return h


def _hourly_design(h: pd.DataFrame, signals: list[str]) -> pd.DataFrame:
    X = pd.DataFrame(index=h.index)
    X["const"] = 1.0
    X["log_rv_h"] = h["log_rv"]
    X["log_rv_24h"] = h["log_rv"].rolling(24, min_periods=20).mean()
    X["log_rv_168h"] = h["log_rv"].rolling(168, min_periods=140).mean()
    hod = pd.get_dummies(h.index.hour, prefix="h", drop_first=True).astype(float)
    dow = pd.get_dummies(h.index.dayofweek, prefix="d", drop_first=True).astype(float)
    hod.index = dow.index = h.index
    X = pd.concat([X, hod, dow], axis=1)
    for s in signals:
        X[s] = _abnormal(h[s])
    return X


def _abnormal(x: pd.Series) -> pd.Series:
    """Nietypowa intensywność: log(1 + x_h) minus średnia z ostatnich 30 dni (720 h).

    Liczba kanałów rośnie w czasie (Bluesky od 2023, Walter Bloomberg od 2024), więc surowe liczby
    wpisów nie są stacjonarne; odchylenie od średniej kroczącej usuwa zmianę pokrycia źródeł.
    """
    lx = np.log1p(x)
    return lx - lx.rolling(720, min_periods=240).mean()


SIGNALS = ["n_btc_price", "n_btc_news", "n_macro_news", "n_hack", "usd_whale_to_ex", "usd_whale_from_ex"]


def hourly_models(h: pd.DataFrame) -> dict[str, Any]:
    res: dict[str, Any] = {}
    y_next = h["log_rv"].shift(-1)
    base = _hourly_design(h, [])
    full = _hourly_design(h, SIGNALS)
    d = pd.concat([y_next.rename("y"), full], axis=1)
    d = d[d.index >= HOURLY_START].dropna()
    fit = OLS(d["y"], d[full.columns]).fit(cov_type="HAC", cov_kwds={"maxlags": 24})
    res["forward"] = {s: {"coef": float(fit.params[s]), "t": float(fit.tvalues[s]), "p": float(fit.pvalues[s])}
                      for s in SIGNALS}
    res["forward_n"] = int(fit.nobs)

    # regresja odwrotna: czy zmienność godziny h zapowiada liczbę wpisów w godzinie h+1?
    rev = {}
    for s in ("n_btc_price", "n_btc_news", "n_macro_news"):
        ys = _abnormal(h[s]).shift(-1).rename("y")
        Xr = base.copy()
        Xr["own_lag"] = _abnormal(h[s])
        Xr["own_lag24"] = _abnormal(h[s]).rolling(24, min_periods=20).mean()
        dd = pd.concat([ys, Xr], axis=1)
        dd = dd[dd.index >= HOURLY_START].dropna()
        f2 = OLS(dd["y"], dd.drop(columns="y")).fit(cov_type="HAC", cov_kwds={"maxlags": 24})
        rev[s] = {"coef_log_rv_h": float(f2.params["log_rv_h"]), "t": float(f2.tvalues["log_rv_h"]),
                  "p": float(f2.pvalues["log_rv_h"])}
    res["reverse"] = rev

    # ocena poza próbą: trening do 2024-12, test 2025-2026 (bez ponownego szacowania)
    oos = {}
    for name, X in [("HAR + pora dnia", base), ("+ wpisy i wieloryby", full)]:
        dd = pd.concat([y_next.rename("y"), X], axis=1)
        dd = dd[dd.index >= HOURLY_START].dropna()
        tr, te = dd[dd.index < TEST_START], dd[dd.index >= TEST_START]
        m = OLS(tr["y"], tr[X.columns]).fit()
        pred = m.predict(te[X.columns])
        err = te["y"] - pred
        # QLIKE na wariancji: sigma2 = exp(2*log_rv)
        s2, s2h = np.exp(2 * te["y"]), np.exp(2 * pred)
        ql = s2 / s2h - np.log(s2 / s2h) - 1
        oos[name] = {"mse_log": float((err ** 2).mean()), "qlike": float(ql.mean()),
                     "n_test": int(len(te)), "_mse": err ** 2, "_qlike": ql}
    b, f = oos["HAR + pora dnia"], oos["+ wpisy i wieloryby"]
    for loss in ("mse", "qlike"):
        dl = (b[f"_{loss}"] - f[f"_{loss}"]).dropna()
        # Diebold-Mariano z HAC (maxlags 24); dodatnie t = model z wpisami lepszy
        dm = OLS(dl.values, np.ones(len(dl))).fit(cov_type="HAC", cov_kwds={"maxlags": 24})
        key = "mse_log" if loss == "mse" else "qlike"
        res[f"oos_{loss}_gain_pct"] = float((1 - f[key] / b[key]) * 100)
        res[f"oos_{loss}_dm_t"] = float(dm.tvalues[0])
        res[f"oos_{loss}_dm_p_one_sided"] = float(dm.pvalues[0] / 2 if dm.tvalues[0] > 0 else 1 - dm.pvalues[0] / 2)
    for v in oos.values():
        v.pop("_mse"); v.pop("_qlike")
    res["oos"] = oos
    return res


def main() -> None:
    os.makedirs(OUT_DIR, exist_ok=True)
    idx = Btc5mIndex()
    posts = load_posts()
    news = classify_news(posts)
    whales = parse_whales(posts)
    macro_times = build_macro_events()["event_time"]

    raw = pd.concat([news.assign(usd=np.nan), whales.assign(direction=0, reach=np.nan)], ignore_index=True)
    raw["reach_pct"] = raw.groupby(["source", raw["time"].dt.to_period("M")])["reach"].rank(pct=True)
    raw["blackout"] = _macro_blackout(raw, macro_times)
    counts_raw = raw.groupby("family").size().to_dict()
    counts_blackout = raw[raw["blackout"]].groupby("family").size().to_dict()
    events = decluster(raw[~raw["blackout"]])
    counts_decl = events.groupby("family").size().to_dict()
    print(f"Wpisy: wiadomości={len(news)}, wieloryby={len(whales)} -> po wykluczeniu makro i deklasteryzacji {len(events)}")

    ev, prof = event_windows(idx, events)
    ev.to_parquet(EVENTS_OUT, index=False)
    prof.groupby("family").median().to_parquet(PROFILE_OUT)
    print(f"Okna 5m policzone dla {len(ev)} zdarzeń")

    top = ev[ev["family"].isin(["btc_news", "macro_news"]) & (ev["reach_pct"] >= 0.9)].copy()
    top["family"] = top["family"] + "_top"
    summary = summarize_events(pd.concat([ev, top], ignore_index=True))
    directional = summarize_directional(ev)
    h = hourly_panel(idx, news, whales)
    h.to_parquet(HOURLY_OUT)
    hourly = hourly_models(h)

    payload = {
        "counts_raw": {k: int(v) for k, v in counts_raw.items()},
        "counts_macro_blackout": {k: int(v) for k, v in counts_blackout.items()},
        "counts_declustered": {k: int(v) for k, v in counts_decl.items()},
        "counts_with_windows": {k: int(v) for k, v in ev.groupby("family").size().items()},
        "summary": summary,
        "directional": directional,
        "hourly": hourly,
    }
    with open(METRICS_OUT, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2, ensure_ascii=False)

    for r in summary:
        print(f"  {r['label']:<22} n={r['n']:<5} RV przed {r['rv_pre15']:.2f}x (k {r['ctrl_rv_pre15']:.2f}, p={r['p_pre15_vs_ctrl']:.3g}) | "
              f"po {r['rv_post15']:.2f}x (k {r['ctrl_rv_post15']:.2f}, p={r['p_post15_vs_ctrl']:.3g}) | asym {r['asym_minus_ctrl']:+.3f}")
    print(json.dumps(directional, indent=1, ensure_ascii=False))
    print(json.dumps({k: v for k, v in hourly.items()}, indent=1, ensure_ascii=False))


if __name__ == "__main__":
    main()
