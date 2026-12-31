"""Rozszerzenie H3: NLP / diff komunikatów FOMC (bez LLM — 100% odtwarzalne, bez cutoffu!)
oraz test kontynuacji vs odwrócenia po szoku makro w podziale na duże i małe szoki (w tym GDP).

Dane wejściowe (już na dysku, 0 pobierania):
  - data/raw/text/fomc_statements.parquet (126 komunikatów Fed 2012–2026)
  - data/raw/market/btc_5m.parquet (świece 5-min 2017-08 → 2026-12)
  - data/raw/market/dgs2_daily.parquet (dzienna zmiana rentowności 2Y USA)
  - data/processed/events/macro_5m.parquet (427 zdarzeń makro/FOMC)

Analiza A — Zmiana tekstu komunikatu FOMC (t vs t-1):
  - novelty_tfidf : odległość cosinusowa TF-IDF (unigramy + bigramy) między komunikatem t a t-1
  - jaccard_dist  : odległość Jaccarda zbioru słów (po filtrze stopwordów)
  - word_chg_pct  : względna zmiana długości komunikatu
  - hd_diff       : zmiana indeksu tonu hawkish–dovish (przejrzysty słownik bankowości centralnej)
  Testy (regresja OLS z błędami HC3, z kontrolą zmiany rentowności 2Y `d2y_bp` oraz poprawką Holma):
    - czy `novelty_tfidf` podnosi |zwrot| i zmienność (log RV ratio) w 14:00–14:30 / 14:30–15:30 ET?
    - czy `hd_diff` wyjaśnia znak zwrotu BTC w 14:00–14:30 / [0, +1h] / [0, +4h] PONAD `d2y_bp`?
    - placebo na oknie PRZED publikacją ([-15m, 0]) i kontroli -7d ET.

Analiza B — Kontynuacja vs odwrócenie po szoku makro (uzupełnienie fomc_presser.json):
  - podział na duże (|r_15m| >= mediana danego typu) vs małe szoki, dla CPI, FOMC, NFP i GDP,
    oraz łączna próba wszystkich zdarzeń makro (przed i po ETF), z testem permutacyjnym i Holmem.

Uruchomienie z katalogu głównego repo:
    python -m src.meta_risk.fomc_diff_and_reversion
Wynik:
    data/processed/events/fomc_diff_and_reversion.json
    reports/figures/fomc_diff_reversion.png
"""
from __future__ import annotations

import json
import os
import re
import time
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from scipy.stats import spearmanr
from sklearn.feature_extraction.text import ENGLISH_STOP_WORDS, TfidfVectorizer
from statsmodels.regression.linear_model import OLS

from src.meta_risk.event_shock import Btc5mIndex, _et_to_utc_naive, _shift_same_et

FOMC_PATH = os.path.join("data", "raw", "text", "fomc_statements.parquet")
MACRO_5M = os.path.join("data", "processed", "events", "macro_5m.parquet")
DGS2_PATH = os.path.join("data", "raw", "market", "dgs2_daily.parquet")
OUT_JSON = os.path.join("data", "processed", "events", "fomc_diff_and_reversion.json")
FIG_PATH = os.path.join("reports", "figures", "fomc_diff_reversion.png")
ETF_START = pd.Timestamp("2024-01-11")

# Przejrzysty, deterministyczny słownik polityki pieniężnej Fed (poza jakimiś danymi BTC — bez strojenia!)
HAWKISH_TERMS = (
    "raise", "raised", "raises", "raising", "increase", "increases", "increased",
    "tighten", "tightening", "restrictive", "firming", "elevated inflation",
    "inflation remains elevated", "price pressures", "overheating", "stronger",
    "higher", "upward", "normalize", "normalization", "tapering", "reduce holdings",
    "balance sheet reduction", "runoff", "above 2 percent", "upside risks",
)
DOVISH_TERMS = (
    "cut", "cuts", "cutting", "lower", "lowered", "lowering", "ease", "easing",
    "accommodative", "support", "supporting", "purchase", "purchases", "asset purchases",
    "expansion", "subdued", "below 2 percent", "downside risks", "slowed", "slowing",
    "modest", "patient", "transitory", "temporary", "weakness", "weakening", "recession",
    "pandemic", "extraordinary", "quantitative",
)


def _clean_text(text: str) -> str:
    return re.sub(r"\s+", " ", str(text).lower().replace("\xa0", " ")).strip()


def _content_tokens(text: str) -> set[str]:
    toks = re.findall(r"[a-z]{3,}", _clean_text(text))
    return {t for t in toks if t not in ENGLISH_STOP_WORDS}


def _lexicon_score(text: str) -> tuple[float, int, int]:
    """Znormalizowany bilans (hawkish - dovish) na 100 słów."""
    cl = _clean_text(text)
    words = max(len(cl.split()), 1)
    h_cnt = sum(len(re.findall(r"\b" + re.escape(term) + r"\b", cl)) for term in HAWKISH_TERMS)
    d_cnt = sum(len(re.findall(r"\b" + re.escape(term) + r"\b", cl)) for term in DOVISH_TERMS)
    return 100.0 * (h_cnt - d_cnt) / words, h_cnt, d_cnt


def is_regular_decision(row: pd.Series) -> bool:
    """Rozpoznaje regularny komunikat decyzji o stopach FOMC (odrzuca aktualizacje ram długookresowych
    z Jackson Hole i oświadczenia techniczne o bilansie Fed, które nie są decyzjami o 14:00 ET)."""
    if bool(row.get("unscheduled", False)):
        return False
    head = _clean_text(row.get("text", ""))[:260]
    for marker in (
        "statement on longer-run goals",
        "balance sheet normalization",
        "monetary policy implementation",
        "longer-run goals and monetary policy strategy",
    ):
        if marker in head:
            return False
    return True


def compute_fomc_diffs(fomc: pd.DataFrame) -> tuple[pd.DataFrame, list[str]]:
    """Przyczynowe miary zmiany komunikatu FOMC t względem poprzedniego regularnego t-1."""
    df = fomc.copy()
    df["date"] = pd.to_datetime(df["date"]).dt.normalize()
    df = df.sort_values("date").drop_duplicates("date").reset_index(drop=True)
    keep_mask = df.apply(is_regular_decision, axis=1)
    excluded = [str(d.date()) for d in df.loc[~keep_mask, "date"]]
    df = df.loc[keep_mask].reset_index(drop=True)
    texts = [_clean_text(t) for t in df["text"].fillna("")]

    vec = TfidfVectorizer(ngram_range=(1, 2), stop_words="english", min_df=2, sublinear_tf=True)
    X_tf = vec.fit_transform(texts)
    cos_prev = np.full(len(df), np.nan)
    jac_prev = np.full(len(df), np.nan)
    tok_sets = [_content_tokens(t) for t in texts]
    for i in range(1, len(df)):
        sim = float((X_tf[i].multiply(X_tf[i - 1])).sum())
        cos_prev[i] = float(np.clip(1.0 - sim, 0.0, 1.0))
        union = tok_sets[i] | tok_sets[i - 1]
        inter = tok_sets[i] & tok_sets[i - 1]
        jac_prev[i] = 1.0 - (len(inter) / len(union)) if union else np.nan

    hd = [_lexicon_score(t) for t in texts]
    df["novelty_tfidf"] = cos_prev
    df["jaccard_dist"] = jac_prev
    df["words_clean"] = [len(t.split()) for t in texts]
    df["word_chg_pct"] = 100.0 * pd.Series(df["words_clean"]).pct_change()
    df["hd_score"] = [x[0] for x in hd]
    df["hd_hawk_cnt"] = [x[1] for x in hd]
    df["hd_dove_cnt"] = [x[2] for x in hd]
    df["hd_diff"] = df["hd_score"].diff()
    return df, excluded


def _window_stats(idx: Btc5mIndex, start_utc: pd.Timestamp, end_utc: pd.Timestamp) -> dict[str, float]:
    i0, i1 = idx.slice_window(start_utc, end_utc)
    if i1 - i0 < 2:
        return {"ret": np.nan, "abs_ret": np.nan, "rv": np.nan}
    r = idx.r5[i0:i1]
    r = r[np.isfinite(r)]
    if len(r) < 2:
        return {"ret": np.nan, "abs_ret": np.nan, "rv": np.nan}
    p0 = idx.open[i0]
    p1 = idx.close[i1 - 1]
    ret = float(np.log(max(p1, 1e-9) / max(p0, 1e-9)))
    return {"ret": ret, "abs_ret": abs(ret), "rv": float(np.sum(r ** 2))}


def attach_btc_reactions(df: pd.DataFrame, idx: Btc5mIndex, dgs2: pd.Series) -> pd.DataFrame:
    dy_bp = (dgs2.diff() * 100.0).rename("d2y_bp")
    rows = []
    for _, r in df.iterrows():
        t_stmt = _et_to_utc_naive(r["date"], 14, 0)
        if t_stmt < idx.min_ts + pd.Timedelta(days=8) or t_stmt > idx.max_ts - pd.Timedelta(hours=5):
            continue
        t_ctrl = _shift_same_et(t_stmt, -7)
        pre = _window_stats(idx, t_stmt - pd.Timedelta(minutes=15), t_stmt)
        stmt = _window_stats(idx, t_stmt, t_stmt + pd.Timedelta(minutes=30))
        presser = _window_stats(idx, t_stmt + pd.Timedelta(minutes=30), t_stmt + pd.Timedelta(minutes=90))
        w15 = _window_stats(idx, t_stmt, t_stmt + pd.Timedelta(minutes=15))
        w1h = _window_stats(idx, t_stmt, t_stmt + pd.Timedelta(hours=1))
        w4h = _window_stats(idx, t_stmt, t_stmt + pd.Timedelta(hours=4))
        c_stmt = _window_stats(idx, t_ctrl, t_ctrl + pd.Timedelta(minutes=30))
        c_presser = _window_stats(idx, t_ctrl + pd.Timedelta(minutes=30), t_ctrl + pd.Timedelta(minutes=90))
        c_w15 = _window_stats(idx, t_ctrl, t_ctrl + pd.Timedelta(minutes=15))
        rows.append({
            "date": r["date"],
            "event_utc": t_stmt,
            "unscheduled": bool(r.get("unscheduled", False)),
            "novelty_tfidf": r["novelty_tfidf"],
            "jaccard_dist": r["jaccard_dist"],
            "word_chg_pct": r["word_chg_pct"],
            "hd_score": r["hd_score"],
            "hd_diff": r["hd_diff"],
            "d2y_bp": float(dy_bp.get(r["date"], np.nan)),
            "post_etf": int(r["date"] >= ETF_START),
            "pre15_ret_pct": 100.0 * pre["ret"],
            "stmt_ret_pct": 100.0 * stmt["ret"],
            "stmt_abs_pct": 100.0 * stmt["abs_ret"],
            "stmt_rv_ratio": stmt["rv"] / max(c_stmt["rv"], 1e-12),
            "presser_abs_pct": 100.0 * presser["abs_ret"],
            "presser_rv_ratio": presser["rv"] / max(c_presser["rv"], 1e-12),
            "w15_ret_pct": 100.0 * w15["ret"],
            "w15_abs_pct": 100.0 * w15["abs_ret"],
            "w1h_ret_pct": 100.0 * w1h["ret"],
            "w4h_ret_pct": 100.0 * w4h["ret"],
            "ctrl_stmt_ret_pct": 100.0 * c_stmt["ret"],
            "ctrl_w15_abs_pct": 100.0 * c_w15["abs_ret"],
        })
    return pd.DataFrame(rows)


def _hc3_reg(df: pd.DataFrame, y_col: str, x_cols: list[str], target_x: str, label: str, primary: bool = False) -> dict[str, Any]:
    d = df[[y_col] + x_cols].dropna().copy()
    if len(d) < 12:
        return {"test": label, "n": int(len(d)), "primary": primary, "beta": np.nan, "p": np.nan, "r2": np.nan}
    X = pd.DataFrame({"const": 1.0}, index=d.index)
    for c in x_cols:
        sd = d[c].std()
        X[c] = (d[c] - d[c].mean()) / (sd if sd > 1e-12 else 1.0)
    fit = OLS(d[y_col].to_numpy(), X).fit(cov_type="HC3")
    return {
        "test": label,
        "y": y_col,
        "x": target_x,
        "controls": [c for c in x_cols if c != target_x],
        "primary": primary,
        "n": int(fit.nobs),
        "beta_1sd": float(fit.params[target_x]),
        "se_hc3": float(fit.bse[target_x]),
        "t": float(fit.tvalues[target_x]),
        "p": float(fit.pvalues[target_x]),
        "r2": float(fit.rsquared),
    }


def holm(pvals: list[float]) -> list[float]:
    arr = np.asarray(pvals, float)
    m = len(arr)
    order = np.argsort(arr)
    out = np.empty(m)
    running = 0.0
    for rank, i in enumerate(order):
        running = max(running, arr[i] * (m - rank))
        out[i] = min(1.0, running)
    return [float(x) for x in out]


def perm_corr_p(x: np.ndarray, y: np.ndarray, n_perm: int = 5000, seed: int = 0) -> tuple[float, float]:
    ok = np.isfinite(x) & np.isfinite(y)
    xv, yv = x[ok], y[ok]
    if len(xv) < 10:
        return float("nan"), float("nan")
    r_obs = float(spearmanr(xv, yv).statistic)
    rng = np.random.default_rng(seed)
    rx = pd.Series(xv).rank().to_numpy()
    ry = pd.Series(yv).rank().to_numpy()
    rx = (rx - rx.mean()) / np.linalg.norm(rx - rx.mean())
    ry = (ry - ry.mean()) / np.linalg.norm(ry - ry.mean())
    cnt = 0
    for _ in range(n_perm):
        if abs(float(rx @ rng.permutation(ry))) >= abs(r_obs):
            cnt += 1
    return r_obs, float((1 + cnt) / (1 + n_perm))


def continuation_analysis(macro_df: pd.DataFrame) -> list[dict[str, Any]]:
    m = macro_df.copy()
    m["date"] = pd.to_datetime(m["event_time"]).dt.normalize()
    m["post_etf"] = (m["date"] >= ETF_START).astype(int)
    m["r0_15"] = m["w0_15m_ret"] * 100.0
    m["r15_240"] = ((1.0 + m["w15m_1h_ret"]) * (1.0 + m["w1h_4h_ret"]) - 1.0) * 100.0
    m["r15_60"] = m["w15m_1h_ret"] * 100.0

    rows = []
    for ev_type in ("cpi", "fomc", "nfp", "gdp", "wszystkie"):
        sub = m if ev_type == "wszystkie" else m[m["event_type"] == ev_type]
        if len(sub) < 15:
            continue
        med_abs = float(sub["r0_15"].abs().median())
        slices = [
            ("cały okres", sub),
            ("duże szoki (|r15| >= med)", sub[sub["r0_15"].abs() >= med_abs]),
            ("małe szoki (|r15| < med)", sub[sub["r0_15"].abs() < med_abs]),
            ("przed ETF", sub[sub["post_etf"] == 0]),
            ("po ETF", sub[sub["post_etf"] == 1]),
        ]
        for s_name, g in slices:
            if len(g) < 15:
                continue
            rho, p_perm = perm_corr_p(g["r0_15"].to_numpy(), g["r15_240"].to_numpy())
            same_dir = float(100.0 * np.mean(np.sign(g["r0_15"]) == np.sign(g["r15_240"])))
            rows.append({
                "zdarzenie": ev_type,
                "grupa": s_name,
                "n": int(len(g)),
                "med_abs_15m_pct": float(g["r0_15"].abs().median()),
                "spearman_15_240": rho,
                "p_perm": p_perm,
                "ten_sam_kierunek_pct": same_dir,
            })
    # Korekta Holma na testy głównych dużych szoków (cpi, fomc, nfp, gdp)
    mask = [i for i, r in enumerate(rows) if r["zdarzenie"] != "wszystkie" and r["grupa"] == "duże szoki (|r15| >= med)"]
    if mask:
        adj = holm([rows[i]["p_perm"] for i in mask])
        for i, p_h in zip(mask, adj):
            rows[i]["p_holm_duze"] = p_h
    return rows


def _make_figure(ev: pd.DataFrame, cont: list[dict[str, Any]]) -> None:
    os.makedirs(os.path.dirname(FIG_PATH), exist_ok=True)
    fig, axes = plt.subplots(1, 3, figsize=(15.5, 4.6))

    # Panel 1: Nowość komunikatu FOMC vs log(RV ratio 14:00-14:30)
    ax = axes[0]
    d = ev[["novelty_tfidf", "stmt_rv_ratio", "d2y_bp"]].dropna()
    ax.scatter(d["novelty_tfidf"], np.log(d["stmt_rv_ratio"].clip(lower=1e-3)), c="#0f766e", alpha=0.72, s=42)
    z = np.polyfit(d["novelty_tfidf"], np.log(d["stmt_rv_ratio"].clip(lower=1e-3)), 1)
    xs = np.linspace(d["novelty_tfidf"].min(), d["novelty_tfidf"].max(), 50)
    ax.plot(xs, z[0] * xs + z[1], color="#1e293b", lw=1.8, ls="--")
    ax.set_title("Nowość komunikatu FOMC (TF-IDF)\na zmienność BTC 14:00–14:30 ET")
    ax.set_xlabel("Odległość cosinusowa (t vs t−1)")
    ax.set_ylabel("log(RV / kontrola −7d ET)")
    ax.grid(alpha=0.25)

    # Panel 2: Zmiana tonu hawkish-dovish vs zwrot 14:00-14:30 ET
    ax = axes[1]
    d2 = ev[["hd_diff", "stmt_ret_pct"]].dropna()
    colors = ["#dc2626" if v > 0 else "#0f766e" for v in d2["hd_diff"]]
    ax.scatter(d2["hd_diff"], d2["stmt_ret_pct"], c=colors, alpha=0.72, s=42)
    z2 = np.polyfit(d2["hd_diff"], d2["stmt_ret_pct"], 1)
    xs2 = np.linspace(d2["hd_diff"].min(), d2["hd_diff"].max(), 50)
    ax.plot(xs2, z2[0] * xs2 + z2[1], color="#1e293b", lw=1.8, ls="--")
    ax.axhline(0, color="#334155", lw=0.8)
    ax.axvline(0, color="#334155", lw=0.8)
    ax.set_title("Zmiana tonu komunikatu (słownik)\na zwrot BTC 14:00–14:30 ET")
    ax.set_xlabel("Δ (hawkish − dovish) na 100 słów")
    ax.set_ylabel("Zwrot BTC 14:00–14:30 ET (%)")
    ax.grid(alpha=0.25)

    # Panel 3: Kontynuacja vs odwrócenie (duże vs małe szoki)
    ax = axes[2]
    C = pd.DataFrame(cont)
    C = C[C["grupa"].isin(["duże szoki (|r15| >= med)", "małe szoki (|r15| < med)"])]
    piv = C.pivot(index="zdarzenie", columns="grupa", values="spearman_15_240").reindex(["cpi", "fomc", "nfp", "gdp", "wszystkie"]).dropna(how="all")
    x = np.arange(len(piv))
    w = 0.36
    ax.bar(x - w / 2, piv["duże szoki (|r15| >= med)"], w, color="#b45309", label="Duże szoki (|r15| ≥ med)")
    ax.bar(x + w / 2, piv["małe szoki (|r15| < med)"], w, color="#64748b", label="Małe szoki (|r15| < med)")
    ax.axhline(0, color="#334155", lw=0.9)
    ax.set_xticks(x)
    ax.set_xticklabels([s.upper() if s != "wszystkie" else "RAZEM" for s in piv.index])
    ax.set_title("Kontynuacja (>0) vs odwrócenie (<0)\nw oknie [+15m, +4h] po szoku [0, +15m]")
    ax.set_ylabel("Korelacja Spearmana")
    ax.legend(fontsize=8)
    ax.grid(axis="y", alpha=0.25)

    plt.tight_layout()
    plt.savefig(FIG_PATH, dpi=160, bbox_inches="tight")
    plt.close(fig)


def main() -> None:
    t0 = time.time()
    fomc = pd.read_parquet(FOMC_PATH)
    diffs, excluded_dates = compute_fomc_diffs(fomc)
    dgs2 = pd.read_parquet(DGS2_PATH).set_index("date")["dgs2"]
    idx = Btc5mIndex()
    ev = attach_btc_reactions(diffs, idx, dgs2)
    ev["d2y_abs_bp"] = ev["d2y_bp"].abs()
    ev["log_stmt_rv"] = np.log(ev["stmt_rv_ratio"].clip(lower=1e-3))
    ev["log_presser_rv"] = np.log(ev["presser_rv_ratio"].clip(lower=1e-3))

    regs = [
        _hc3_reg(ev, "log_stmt_rv", ["novelty_tfidf", "d2y_abs_bp"], "novelty_tfidf", "Nowość TF-IDF -> log RV komunikat (14:00–14:30)", primary=True),
        _hc3_reg(ev, "stmt_abs_pct", ["novelty_tfidf", "d2y_abs_bp"], "novelty_tfidf", "Nowość TF-IDF -> |zwrot| komunikat (14:00–14:30)", primary=True),
        _hc3_reg(ev, "log_stmt_rv", ["jaccard_dist", "d2y_abs_bp"], "jaccard_dist", "Kontrola Jaccard -> log RV komunikat (14:00–14:30)", primary=False),
        _hc3_reg(ev, "log_presser_rv", ["novelty_tfidf", "d2y_abs_bp"], "novelty_tfidf", "Nowość TF-IDF -> log RV konferencja (14:30–15:30)", primary=False),
        _hc3_reg(ev, "stmt_ret_pct", ["hd_diff", "d2y_bp"], "hd_diff", "Ton ΔHD -> zwrot komunikat (14:00–14:30)", primary=True),
        _hc3_reg(ev, "w15_ret_pct", ["hd_diff", "d2y_bp"], "hd_diff", "Ton ΔHD -> zwrot [0, +15m]", primary=False),
        _hc3_reg(ev, "w1h_ret_pct", ["hd_diff", "d2y_bp"], "hd_diff", "Ton ΔHD -> zwrot [0, +1h]", primary=True),
        _hc3_reg(ev, "w4h_ret_pct", ["hd_diff", "d2y_bp"], "hd_diff", "Ton ΔHD -> zwrot [0, +4h]", primary=False),
        # Kontrola samego d2y_bp dla punktu odniesienia
        _hc3_reg(ev, "stmt_ret_pct", ["d2y_bp", "hd_diff"], "d2y_bp", "Kontrola: d2y_bp -> zwrot komunikat (14:00–14:30)", primary=False),
        # Placebo
        _hc3_reg(ev, "pre15_ret_pct", ["hd_diff", "d2y_bp"], "hd_diff", "Placebo: Ton ΔHD -> pre 15m (13:45–14:00)", primary=False),
        _hc3_reg(ev, "ctrl_stmt_ret_pct", ["hd_diff", "d2y_bp"], "hd_diff", "Placebo: Ton ΔHD -> kontrola -7d ET", primary=False),
        _hc3_reg(ev, "log_stmt_rv", ["novelty_tfidf", "d2y_abs_bp"], "novelty_tfidf", "Placebo check (kontrola): log RV", primary=False),
    ]
    regs.pop()  # usuń zbędny dubel
    prim_i = [i for i, r in enumerate(regs) if r["primary"] and np.isfinite(r["p"])]
    if prim_i:
        for i, ph in zip(prim_i, holm([regs[i]["p"] for i in prim_i])):
            regs[i]["p_holm"] = ph

    # Top 5 największych zmian komunikatu
    top_changes = (
        ev.sort_values("novelty_tfidf", ascending=False)[["date", "unscheduled", "novelty_tfidf", "hd_diff", "d2y_bp", "stmt_ret_pct", "stmt_rv_ratio"]]
        .head(6)
        .assign(date=lambda d: d["date"].dt.strftime("%Y-%m-%d"))
        .to_dict("records")
    )

    macro = pd.read_parquet(MACRO_5M)
    cont = continuation_analysis(macro)
    _make_figure(ev, cont)

    pd.set_option("display.width", 220)
    print(f"FOMC regularne decyzje w próbie BTC 5m: {len(ev)} ({ev['date'].min():%Y-%m-%d} -> {ev['date'].max():%Y-%m-%d}); wykluczono {len(excluded_dates)} nieregularnych: {excluded_dates}")
    print("Korelacja ΔHD z d2y_bp:", round(float(ev[["hd_diff", "d2y_bp"]].corr().iloc[0, 1]), 3))
    print("\n=== Regresje FOMC diff (HC3, z kontrolą d2y_bp) ===")
    print(pd.DataFrame(regs)[["test", "primary", "n", "beta_1sd", "t", "p", "p_holm", "r2"]].round(4).fillna("").to_string(index=False))
    print("\n=== Największe zmiany regularnych komunikatów FOMC ===")
    print(pd.DataFrame(top_changes).round(3).to_string(index=False))
    print("\n=== Kontynuacja vs odwrócenie [+15m, +4h] ===")
    print(pd.DataFrame(cont).round(4).fillna("").to_string(index=False))

    payload = {
        "n_fomc_total": int(len(fomc)),
        "n_fomc_regular_btc": int(len(ev)),
        "excluded_non_decision_dates": excluded_dates,
        "corr_hd_diff_d2y": float(ev[["hd_diff", "d2y_bp"]].corr().iloc[0, 1]),
        "regressions": regs,
        "top_changes": top_changes,
        "continuation": cont,
        "elapsed_s": float(time.time() - t0),
    }
    os.makedirs(os.path.dirname(OUT_JSON), exist_ok=True)
    with open(OUT_JSON, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=1, default=float)
    print(f"\nGotowe w {time.time() - t0:.1f} s -> {OUT_JSON}, {FIG_PATH}")


if __name__ == "__main__":
    main()
