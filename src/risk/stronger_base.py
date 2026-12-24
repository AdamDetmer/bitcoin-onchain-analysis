"""Etap 2: czy wynik H8 zostaje przy silniejszym modelu bazowym (A) i czy ważniejsza jest niezgoda
wewnątrz tłumu niż między grupami (B).

A. Silniejszy model bazowy. HAR + rynek dostaje z danych 5-minutowych to, co literatura uznaje za najlepsze dla BTC
   przy 1 dniu (HARQ-F-J; Shen, Urquhart i Wang, 2020; Bollerslev, Patton i Quaedvlieg, 2016; Patton i Sheppard, 2015),
   w wersji dla modelu logarytmicznego:
   - q_d = pierwiastek(RQ) / RV (dokładność pomiaru zmienności; RQ - realized quarticity) i iloczyn q_d x har_d,
   - rsneg_d, rsneg_w - udział ujemnej semiwariancji w RV (dzień, średnia 7 dni; to samo co skok ze znakiem),
   - jump_d - udział skoków w RV wczoraj (model ma już średnią z 7 dni).
B. Niezgoda wewnątrz tłumu (Antweiler i Frank, 2004; Cookson i Niessner, 2020): sqrt(1 - A^2), gdzie
   A = (pozytywne - negatywne) / (pozytywne + negatywne) wpisy z Reddita bez botów; średnia 7 dni i z-score 365 dni
   jak w src.divergence.index. Tylko Reddit, bo ma jedno źródło bez luk 2014-2026.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - A, test główny: ogon zależny od nastrojów na silnym modelu bazowym vs silny model ze stałym ogonem, łączna
    strata FZ0, po 11.01.2024, DM jednostronny, p < 0,05 = "H8 nie zależy od słabego modelu bazowego";
    pomocniczo: silny model vs HAR + rynek (QLIKE i FZ0);
  - B, test główny: dodanie niezgody wewnątrz tłumu do ogona H8 vs ogon H8, te same zasady; pomocniczo sama niezgoda
    wewnątrz tłumu zamiast czterech warstw oraz regresja H4 z obiema miarami naraz;
  - bez zmiany listy zmiennych po obejrzeniu wyników; model testu na żywo zostaje bez zmian.

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min):
    python -m src.risk.stronger_base [--jobs 5]
Wynik: data/processed/risk/stronger_base.json
"""
from __future__ import annotations

import argparse
import json
import os
import time
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

import src.risk.var_es as V
from src.risk.anatomy import PERIODS
from src.risk.long_eval import ETF, LEVELS
from src.risk.placebo import SCALE, TAIL, _data, _losses

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk", "stronger_base.json")
STRONG = ["q_d", "q_x_har", "rsneg_d", "rsneg_w", "jump_d"]


def intraday_features(k: pd.DataFrame | None = None) -> pd.DataFrame:
    """Miary dzienne ze świec 5-minutowych (te same zasady co src.market.binance_klines.realized_volatility)."""
    k = pd.read_parquet("data/raw/market/btc_5m.parquet", columns=["ts", "close"]) if k is None else k
    s = k.set_index("ts")["close"]
    r = np.log(s).diff()
    r[s.index.to_series().diff() != pd.Timedelta(minutes=5)] = np.nan
    day = r.index.normalize()
    a = r.abs()
    bv = (a * a.shift(1)).where(day == pd.Series(day, index=r.index).shift(1))
    g = pd.DataFrame({"r2": r ** 2, "r4": r ** 4, "neg": (r ** 2).where(r < 0, 0.0), "bv": bv, "ok": r.notna()}).groupby(day).sum()
    g = g[g["ok"] >= 200]
    F = pd.DataFrame({"q_d": np.sqrt(g["ok"] / 3 * g["r4"]) / g["r2"], "rsneg_d": g["neg"] / g["r2"],
                      "jump_d": (1 - np.pi / 2 * g["bv"] / g["r2"]).clip(lower=0)})
    F = F.asfreq("D")
    F["rsneg_w"] = F["rsneg_d"].rolling(7, min_periods=5).mean()
    return F


def crowd_disagreement() -> pd.Series:
    from src.divergence.index import rolling_z
    d = pd.read_parquet("data/raw/sentiment/nlp_twitter_nobots_daily.parquet").set_index("date").asfreq("D")
    p, n = d["snt_pos_reddit"], d["snt_neg_reddit"]
    A = ((p - n) / (p + n)).where(d["snt_n_reddit"] >= 20)
    return rolling_z(np.sqrt(1 - A ** 2).rolling(7, min_periods=3).mean())


def forecasts(X, scale: list[str], tail: list[str], data) -> pd.DataFrame:
    """Skala = OLS(scale); model SCALE ma stały ogon, TAIL - ogon zależny od `tail`."""
    from src.forecast.models import OLS
    _, groups, y1, rn, refits, ends = data
    old = V._vol_specs, V.TAIL_MODELS, V.CORE
    V._vol_specs = lambda g: {SCALE: lambda: OLS(scale)}
    V.TAIL_MODELS, V.CORE = {SCALE: TAIL}, tail
    try:
        D = pd.concat([f for R, Rn in zip(refits, ends) for f in V._vol_step(X, groups, y1, rn, R, Rn)])
    finally:
        V._vol_specs, V.TAIL_MODELS, V.CORE = old
    return D.dropna(subset=["r"])


def main() -> None:
    from scipy.stats import norm
    from src.divergence.index import future_targets
    from src.regimes.evaluation import diebold_mariano, qlike
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=5)
    a = ap.parse_args()
    t0 = time.time()
    data = _data()
    X, groups, y1 = data[0].copy(), data[1], data[2]
    F = intraday_features().reindex(X.index)
    for c in F:
        X[c] = F[c]
    X["q_x_har"] = X["q_d"] * X["har_d"]
    X["crowd_dis"] = crowd_disagreement().reindex(X.index)
    base, core = groups["har"] + groups["rynek"], list(V.CORE)
    strong = base + STRONG
    print("Braki:", X[STRONG + ["crowd_dis"]].isna().mean().round(3).to_dict(), " korelacja niezgody w tłumie z rozrzutem grup:",
          round(X["crowd_dis"].corr(X["div_rozrzut"]), 2))
    jobs = {"baza | warstwy": (base, core), "H8 | warstwy": (base + core, core), "silna | warstwy": (strong, core),
            "silna + warstwy | warstwy": (strong + core, core), "H8 | warstwy + niezgoda w tłumie": (base + core, core + ["crowd_dis"]),
            "baza | niezgoda w tłumie": (base, ["crowd_dis"])}
    res = dict(zip(jobs, Parallel(n_jobs=a.jobs)(delayed(forecasts)(X, s, t, data) for s, t in jobs.values())))
    M = {}                                                     # model -> prognozy; stały ogon zapisany raz na skalę
    for name, D in res.items():
        s, t = name.split(" | ")
        g = {m: x for m, x in D.groupby("model")}
        M[f"{s}, ogon stały"] = g[SCALE].assign(model=f"{s}, ogon stały")
        M[f"{s}, ogon: {t}"] = g[TAIL].assign(model=f"{s}, ogon: {t}")
    L = _losses(pd.concat(M.values(), ignore_index=True))
    v = np.exp(y1)
    v.index = v.index + pd.Timedelta(days=1)
    Q = pd.DataFrame({m: qlike(v.reindex(x["date"]).to_numpy(), x["sigma"].to_numpy() ** 2) for m, x in M.items() if "stały" in m},
                     index=M["baza, ogon stały"]["date"].to_numpy())
    pairs = [("A główny", "silna, ogon: warstwy", "silna, ogon stały"), ("A", "silna + warstwy, ogon: warstwy", "silna, ogon stały"),
             ("A", "silna, ogon stały", "baza, ogon stały"), ("A", "baza, ogon: warstwy", "baza, ogon stały"),
             ("A", "H8, ogon: warstwy", "baza, ogon stały"), ("A", "H8, ogon: warstwy", "silna, ogon stały"),
             ("B główny", "H8, ogon: warstwy + niezgoda w tłumie", "H8, ogon: warstwy"), ("B", "baza, ogon: niezgoda w tłumie", "baza, ogon stały")]
    rows = []
    for per, when in PERIODS.items():
        for kind, m, b in pairs:
            x = {lv: l[when(l.index)][[m, b]].dropna() for lv, l in L.items()}
            j = sum(y / y[b].mean() for y in x.values()) / len(LEVELS)
            t = diebold_mariano(j[m], j[b])
            rows.append({"okres": per, "test": kind, "model": m, "odniesienie": b, "miara": "FZ0", "zmiana_pct": 100 * (j[m].mean() - 1),
                         "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))})
        q = Q[when(Q.index)].dropna()
        t = diebold_mariano(q["silna, ogon stały"], q["baza, ogon stały"])
        rows.append({"okres": per, "test": "A", "model": "silna", "odniesienie": "baza", "miara": "QLIKE",
                     "zmiana_pct": 100 * (q["silna, ogon stały"].mean() / q["baza, ogon stały"].mean() - 1), "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))})
    from statsmodels.regression.linear_model import OLS as SM
    from statsmodels.tools import add_constant
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet")
    T = future_targets(panel).set_index("date")
    ctl, h4 = ["rv_d", "rv_w", "rv_m", "ret_past30"], []
    for per, start in {"od 2018": X.index.min(), "po ETF": ETF}.items():
        for cols in (["crowd_dis"], ["div_rozrzut"], ["crowd_dis", "div_rozrzut"]):
            d = T[["rv_fwd30"] + ctl].join(X[["crowd_dis", "div_rozrzut"]]).loc[start:].dropna()
            x = d[cols + ctl].copy()
            x[cols] = (x[cols] - x[cols].mean()) / x[cols].std()
            r = SM(d["rv_fwd30"], add_constant(x)).fit(cov_type="HAC", cov_kwds={"maxlags": 30})
            h4 += [{"okres": per, "zmienne": " + ".join(cols), "zmienna": c, "beta": float(r.params[c]), "t": float(r.tvalues[c]), "n": int(r.nobs)} for c in cols]
    json.dump({"tests": rows, "h4": h4, "strong": STRONG}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    pd.set_option("display.width", 220)
    R = pd.DataFrame(rows)
    R["wynik"] = [f"{z:+.2f} (p {p:.3f})" for z, p in zip(R["zmiana_pct"], R["p_jednostronne"])]
    print(R.pivot_table(index=["test", "miara", "model", "odniesienie"], columns="okres", values="wynik", aggfunc="first", sort=False).to_string())
    print(pd.DataFrame(h4).round(3).to_string(index=False))
    print(f"Gotowe: {time.time() - t0:.0f} s -> {OUT}")


if __name__ == "__main__":
    main()
