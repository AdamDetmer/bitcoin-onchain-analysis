"""Powtórzenie H8 na Ethereum: czy nastroje grup poprawiają VaR i ES po wejściu spotowych ETF-ów także na ETH.

Naturalny eksperyment: ETF-y na BTC ruszyły 11.01.2024, na ETH 23.07.2024. Jeśli zysk z nastrojów to efekt ery ETF-ów,
powinien pojawić się w ETH po 23.07.2024, a nie wcześniej.

Ten sam kod co dla BTC (src.risk.var_es: skala HAR + rynek + warstwy, ogon - regresja kwantylowa na nastrojach, uczenie co
miesiąc), inne dane (src.market.eth). Zestaw miar okrojony do dostępnych dla obu kryptowalut:
  tłum: Fear & Greed*, long/short wszystkich kont, udział longów Bitfinex, funding Deribit i Binance, kimchi premium, posty*
  wieloryby: przepływy na giełdy, long/short największych traderów (ETH: od 01.2023)
  instytucje: premia Coinbase, zarządzający aktywami na CME, przepływy do ETF-ów        (* wspólne dla całego rynku)
Indeks warstwy = średnia dostępnych miar (min. 1, bo wieloryby mają tylko dwie). Uczenie od 04.2021 (początek zmienności
implikowanej ETH), prognozy od 01.2023. BTC liczony tak samo ("BTC, ten sam zestaw"), żeby porównanie było uczciwe.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny: ETH, H8 vs HAR + rynek, łączna strata FZ0 (1%, 2,5%, 5%), po 23.07.2024, DM jednostronny; p < 0,05 = "H8
    powtarza się na ETH"; ujemna zmiana bez istotności = "znak zgodny, bez potwierdzenia"; dodatnia = "nie powtarza się";
  - różnica w różnicach: zysk po ETF-ach minus zysk przed nimi, osobno ETH i BTC (HAC, jednostronnie);
  - pomocniczo: ETH z nastrojami z BTC zamiast własnych; ETH w okresie 11.01-22.07.2024 (ETF-y ma tylko BTC); tylko rozrzut
    pominięty; placebo z przesunięciem nastrojów ETH w czasie (200 przesunięć);
  - wszystkie wyniki raportowane; zestaw miar i daty bez zmian po obejrzeniu wyników.

Uruchomienie z katalogu głównego repo (CPU, ok. 1-2 min + placebo ok. 5-10 min):
    python -m src.market.eth
    python -m src.risk.eth_replication [--placebo 200] [--jobs 6]
Wynik: data/processed/risk/eth_replication.json, eth_replication.parquet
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
from scipy.stats import norm

import src.risk.var_es as V
from src.divergence.index import build_index
from src.risk.long_eval import ETF, LEVELS, REF
from src.risk.placebo import SCALE, TAIL, _losses

warnings.filterwarnings("ignore")
RAW, OUT = os.path.join("data", "raw", "market"), os.path.join("data", "processed", "risk")
START, OOS, ETH_ETF = pd.Timestamp("2021-04-01"), pd.Timestamp("2023-01-01"), pd.Timestamp("2024-07-23")
CORE = ["tlum", "wieloryby", "instytucje", "div_rozrzut"]
MISSING = ["cdd", "lth_spent_share", "gbtc_premium_pct", "skew_25d", "pc_ratio_log"]            # niedostępne dla ETH


def panels() -> dict[str, pd.DataFrame]:
    btc = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True).drop(columns=MISSING)
    E = lambda n: pd.read_parquet(os.path.join(RAW, "eth", f"{n}.parquet"))
    k = E("klines")
    k["log_return"], k["range_vol"] = np.log(k["price"]).diff(), np.log(k["high"] / k["low"])
    krw = pd.read_parquet(os.path.join(RAW, "kimchi_premium_daily.parquet"))[["date", "usd_krw"]]
    up = E("upbit").merge(k[["date", "price"]], on="date").merge(krw, on="date", how="left")
    up["kimchi_premium_pct"] = 100 * (up["krw"] / (up["usd_krw"].ffill() * up["price"]) - 1)
    pos = pd.read_parquet(os.path.join(RAW, "positioning_ethusdt.parquet"))[["date", "all_acc_ls", "top_pos_ls"]]
    parts = [k, E("dvol"), E("funding"), E("binance_funding"), E("margin"), E("coinbase"), up[["date", "kimchi_premium_pct"]], E("netflow"), E("cot"), E("etf"), pos]
    new = [c for p in parts for c in p.columns if c != "date"]
    eth = btc.drop(columns=[c for c in new if c in btc])
    for p in parts:
        eth = eth.merge(p.drop_duplicates("date"), on="date", how="left")
    return {"BTC": btc, "ETH": eth}


def prepare(panel: pd.DataFrame):
    from src.forecast.features import build
    X, groups, T = build(panel)
    X, y1 = X.loc[START:].copy(), T["y1"].loc[START:]
    core = build_index(panel, min_vars=1).set_index("date")[CORE].reindex(X.index)
    r = 100 * panel.set_index("date")["log_return"]
    refits = list(pd.date_range(OOS, X.index.max(), freq="MS"))
    return X, groups, y1, r.shift(-1).reindex(X.index), refits, refits[1:] + [X.index.max() + pd.Timedelta(days=1)], core


def run(data, core: pd.DataFrame, cols: list[str], ref: bool = True) -> pd.DataFrame:
    from src.forecast.models import OLS
    X, groups, y1, rn, refits, ends, _ = data
    X = X.copy()
    X[CORE] = core[CORE].to_numpy()
    V._vol_specs = lambda g: {**({REF: lambda: OLS(g["har"] + g["rynek"])} if ref else {}), SCALE: lambda: OLS(g["har"] + g["rynek"] + cols)}
    V.TAIL_MODELS, V.CORE = {SCALE: TAIL}, cols
    return pd.concat([f for R, Rn in zip(refits, ends) for f in V._vol_step(X, groups, y1, rn, R, Rn)]).dropna(subset=["r"])


def gain(D: pd.DataFrame, ref: dict | None = None) -> pd.DataFrame:
    """Dzienne straty obu modeli dla każdego poziomu; kolumny (poziom, model)."""
    L = _losses(D)
    return pd.concat({lv: pd.DataFrame({TAIL: L[lv][TAIL], REF: L[lv][REF] if ref is None else ref[lv]}) for lv in LEVELS}, axis=1).dropna()


def test(G: pd.DataFrame, when) -> dict:
    from src.regimes.evaluation import diebold_mariano
    g = G[when(G.index)]
    J = {m: sum(g[(lv, m)] / g[(lv, REF)].mean() for lv in LEVELS) / len(LEVELS) for m in (TAIL, REF)}
    t = diebold_mariano(J[TAIL], J[REF])
    return {"n": len(g), "zmiana_pct": 100 * float((J[TAIL] - J[REF]).mean()), "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))}


def did(G: pd.DataFrame, date: pd.Timestamp) -> dict:
    """Zysk po dacie minus zysk przed nią (strata znormalizowana średnią odniesienia w każdym okresie osobno)."""
    from statsmodels.regression.linear_model import OLS as SM
    post = G.index >= date
    d = pd.Series(0.0, G.index)
    for sel in (post, ~post):
        g = G[sel]
        d[sel] = 100 * sum((g[(lv, TAIL)] - g[(lv, REF)]) / g[(lv, REF)].mean() for lv in LEVELS) / len(LEVELS)
    m = SM(d.to_numpy(), np.column_stack([np.ones(len(d)), post.astype(float)])).fit(cov_type="HAC", cov_kwds={"maxlags": 7})
    return {"przed_pct": float(d[~post].mean()), "po_pct": float(d[post].mean()), "roznica_pct": float(m.params[1]), "t": float(m.tvalues[1]), "p_jednostronne": float(norm.cdf(m.tvalues[1])), "n": [int((~post).sum()), int(post.sum())]}


def shifted(s: int, data, ref) -> dict:
    core = data[-1]
    D = run(data, pd.DataFrame(np.roll(core.to_numpy(), s, axis=0), core.index, core.columns), CORE, ref=False)
    return {"shift": int(s), **test(gain(D, ref), lambda i: i >= ETH_ETF)}


def main() -> None:
    from src.risk.eth_replication import run as job, shifted as sjob                # z modułu, nie z __main__ (procesy loky)
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    ap.add_argument("--placebo", type=int, default=0)
    a = ap.parse_args()
    t0, P = time.time(), panels()
    data = {c: prepare(p) for c, p in P.items()}
    cov = pd.DataFrame({c: P[c].set_index("date").loc["2021-04-01":data[c][0].index.max(), ["rv", "dvol_combined", "all_acc_ls", "margin_long_share", "funding_8h_mean", "binance_funding_8h", "kimchi_premium_pct",
                        "ex_netflow_btc", "top_pos_ls", "coinbase_premium_pct", "cot_assetmgr_net_pct", "etf_flow_total_musd"]].notna().mean() for c in P})
    print("Kompletność danych:\n", cov.round(2).T.to_string())
    print("Korelacja nastrojów ETH i BTC:", {c: round(float(data["ETH"][-1][c].corr(data["BTC"][-1][c])), 2) for c in CORE}, flush=True)
    full = build_index(pd.read_parquet("data/processed/sentiment_panel.parquet")).set_index("date")[CORE]
    jobs = {"ETH": ("ETH", data["ETH"][-1], CORE), "BTC, ten sam zestaw": ("BTC", data["BTC"][-1], CORE), "ETH z nastrojami BTC (pełny zestaw)": ("ETH", full.reindex(data["ETH"][0].index), CORE),
            "ETH bez rozrzutu": ("ETH", data["ETH"][-1], CORE[:3]), "BTC, pełny zestaw, to samo okno": ("BTC", full.reindex(data["BTC"][0].index), CORE)}
    res = dict(zip(jobs, Parallel(n_jobs=a.jobs)(delayed(job)(data[c], core, cols) for c, core, cols in jobs.values())))
    G = {k: gain(D) for k, D in res.items()}
    periods = {"po ETF na ETH (23.07.2024-)": lambda i: i >= ETH_ETF, "tylko BTC ma ETF (11.01-22.07.2024)": lambda i: (i >= ETF) & (i < ETH_ETF), "przed ETF na BTC (2023)": lambda i: i < ETF, "po ETF na BTC (11.01.2024-)": lambda i: i >= ETF}
    rows = [{"model": k, "okres": n, "test": "główny" if (k, n) == ("ETH", next(iter(periods))) else "", **test(g, w)} for k, g in G.items() for n, w in periods.items()]
    dd = [{"model": k, "data": str(d.date()), **did(G[k], d)} for k, d in [("ETH", ETH_ETF), ("BTC, ten sam zestaw", ETF), ("BTC, pełny zestaw, to samo okno", ETF), ("ETH z nastrojami BTC (pełny zestaw)", ETH_ETF)]]
    pd.set_option("display.width", 230)
    T = pd.DataFrame(rows)
    T["wynik"] = [f"{z:+.2f} (p {q:.3f})" for z, q in zip(T["zmiana_pct"], T["p_jednostronne"])]
    print(T.pivot_table(index="model", columns="okres", values="wynik", aggfunc="first", sort=False).to_string())
    print("Dni:", T.groupby("okres", sort=False)["n"].first().to_dict()); print(pd.DataFrame(dd).round(3).to_string(index=False))
    out = {"tests": rows, "did": dd, "kompletnosc": cov.round(3).to_dict()}
    pd.concat([D.assign(wariant=k) for k, D in res.items()]).to_parquet(os.path.join(OUT, "eth_replication.parquet"), index=False)
    path = os.path.join(OUT, "eth_replication.json")
    save = lambda: json.dump(out, open(path, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    save()
    print(f"{time.time() - t0:.0f} s", flush=True)
    if a.placebo:
        L = _losses(res["ETH"])
        ref = {lv: L[lv][REF] for lv in LEVELS}
        n = len(data["ETH"][-1])
        shifts = np.random.default_rng(0).choice(np.arange(90, n - 90), a.placebo, replace=False)
        S = pd.DataFrame(Parallel(n_jobs=a.jobs)(delayed(sjob)(s, data["ETH"], ref) for s in shifts))
        real = rows[0]["zmiana_pct"]
        out["placebo"] = {"n": len(S), "p": float((1 + (S["zmiana_pct"] <= real).sum()) / (1 + len(S))), "mediana": float(S["zmiana_pct"].median()), "wartosci": S["zmiana_pct"].round(4).tolist()}
        save()
        print("Placebo ETH:", {k: v for k, v in out["placebo"].items() if k != "wartosci"}, f"{time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
