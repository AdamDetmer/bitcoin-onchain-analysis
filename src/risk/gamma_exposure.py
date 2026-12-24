"""Ekspozycja gamma (GEX) z transakcji Deribit i jej związek ze stresem oraz z przewagą H8 (pomysł IV-8).

Konwencja praktyków (Glassnode, SpotGamma): animator rynku kupuje opcje call od klientów i sprzedaje im put, więc GEX = suma po opcjach
gamma * wielkość * (+1 call, -1 put). Dodatnia GEX: zabezpieczanie tłumi ruchy ceny; ujemna: wzmacnia je.
Przybliżenia (dwa, oba ważne): (1) pozycji otwartych z przeszłości nie mamy za darmo, więc wielkość = suma obrotu serii od jej początku do dnia t,
co zawyża pozycje; --check porównuje to z dzisiejszymi pozycjami otwartymi z publicznego API Deribit; (2) znak jest umowny, bo kierunku transakcji
nie mamy, a w Deribit i tak zgadza się z heurystyką tylko w ok. dwóch trzecich obrotu. Gamma Blacka-Scholesa ze zmiennością z ostatniej transakcji serii.
Miara: gex = GEX / suma |składników|, od -1 do 1 (bez jednostek, bo wielkości są zawyżone); znana na koniec dnia t.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny (pytanie z pomysłu: czy ujemna gamma wyznacza dni, w których H8 przegrywa): różnica dziennych strat H8 - HAR + rynek, 2021-2026,
    regresja na zmiennej "gex w najniższych 20% z poprzednich 365 dni", HAC, dwustronnie, p < 0,05;
  - pomocniczo: to samo przy kontroli dni stresu (DVOL); korelacja gex z następną zmiennością ponad HAR + rynek (reszta log v, HAC);
    HAR + rynek z gex w skali i ogonie vs HAR + rynek oraz H8 + gex vs H8, po ETF, DM jednostronny.

Uruchomienie z katalogu głównego repo (CPU, ok. 2 min):
    python -m src.risk.gamma_exposure [--jobs 6] [--check]
Wynik: data/processed/risk/gex.parquet, gamma_exposure.json
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from scipy.stats import norm

warnings.filterwarnings("ignore")
TRADES = os.path.join("data", "raw", "market", "deribit_trades")
SERIES = os.path.join("data", "processed", "risk", "gex.parquet")
OUT = os.path.join("data", "processed", "risk", "gamma_exposure.json")


def day_table(path: str) -> pd.DataFrame:
    t = pd.read_parquet(path, columns=["timestamp", "instrument_name", "iv", "index_price", "amount"])
    if t.empty:
        return pd.DataFrame()
    g = t.sort_values("timestamp").groupby("instrument_name")
    return pd.DataFrame({"amount": g["amount"].sum(), "iv": g["iv"].last(), "S": t.sort_values("timestamp")["index_price"].iloc[-1]}).assign(date=pd.Timestamp(os.path.basename(path)[:10])).reset_index()


def build(jobs: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    D = pd.concat(Parallel(n_jobs=jobs)(delayed(day_table)(p) for p in sorted(glob.glob(os.path.join(TRADES, "*.parquet")))), ignore_index=True)
    names = pd.Series(D["instrument_name"].unique())
    x = names.str.extract(r"^BTC-(\d{1,2}[A-Z]{3}\d{2})-(\d+)-([CP])$")
    info = pd.DataFrame({"name": names, "exp": pd.to_datetime(x[0].str.title(), format="%d%b%y", errors="coerce") + pd.Timedelta(hours=8), "K": pd.to_numeric(x[1]), "sign": np.where(x[2] == "C", 1.0, -1.0)}).dropna()
    D = D[D["instrument_name"].isin(info["name"])]
    code = pd.Series(np.arange(len(info)), index=info["name"])
    vol, iv = np.zeros(len(info)), np.full(len(info), np.nan)
    K, sg, ex = info["K"].to_numpy(float), info["sign"].to_numpy(), info["exp"].to_numpy()
    rows = []
    for d, g in D.groupby("date"):
        i = code.loc[g["instrument_name"]].to_numpy()
        vol[i] += g["amount"].to_numpy()
        ok = g["iv"].between(5, 400).to_numpy()
        iv[i[ok]] = g["iv"].to_numpy()[ok] / 100
        S, end = float(g["S"].iloc[0]), d + pd.Timedelta(days=1)
        T = (ex - np.datetime64(end)) / np.timedelta64(1, "D") / 365
        m = (T > 0.2 / 365) & (vol > 0) & np.isfinite(iv)
        if m.sum() < 20:
            continue
        s = iv[m] * np.sqrt(T[m])
        gam = norm.pdf((np.log(S / K[m]) + s ** 2 / 2) / s) / (S * s) * vol[m]
        rows.append({"date": d, "gex": float((sg[m] * gam).sum() / gam.sum()), "gamma_mld_usd_na_1pct": float(gam.sum() * S ** 2 / 100 / 1e9), "serie": int(m.sum())})
    return pd.DataFrame(rows).set_index("date"), pd.DataFrame({"name": info["name"].to_numpy(), "vol": vol, "sign": sg})


def check(vol: pd.DataFrame) -> dict:
    """Czy obrót od początku serii zastępuje pozycje otwarte? Dzisiejszy przekrój z publicznego API."""
    import requests
    r = requests.get("https://www.deribit.com/api/v2/public/get_book_summary_by_currency", params={"currency": "BTC", "kind": "option"}, timeout=60).json()["result"]
    o = pd.DataFrame(r)[["instrument_name", "open_interest"]].merge(vol, left_on="instrument_name", right_on="name")
    o = o[(o["open_interest"] > 0) & (o["vol"] > 0)]
    return {"serie": len(o), "spearman": float(o["open_interest"].corr(o["vol"], method="spearman")), "mediana_obrot_do_pozycji": float((o["vol"] / o["open_interest"]).median())}


def main() -> None:
    from statsmodels.regression.linear_model import OLS
    import src.risk.var_es as V
    from src.divergence.index import build_index, rolling_z
    from src.forecast.models import OLS as Lin
    from src.risk.long_eval import LEVELS, REF, VAR_ES, stress_flags
    from src.risk.placebo import TAIL, _data, _losses
    from src.risk.premium_parts import compare
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    ap.add_argument("--check", action="store_true")
    a = ap.parse_args()
    from src.risk.gamma_exposure import build as _b
    G, vol = _b(a.jobs)
    G.to_parquet(SERIES)
    chk = check(vol) if a.check else None
    print("przybliżenie pozycji obrotem:", chk); print(G.groupby(G.index.year)[["gex", "gamma_mld_usd_na_1pct", "serie"]].median().round(3).to_string())
    g = G["gex"].asfreq("D").ffill(limit=2)
    neg = (g < g.shift(1).rolling(365, min_periods=180).quantile(0.2)).astype(float).where(g.notna())
    old = pd.read_parquet(VAR_ES)
    L = _losses(old[old["model"].isin([REF, TAIL])])
    d = 100 * sum((l[TAIL] - l[REF]) / l[REF].mean() for l in L.values()).dropna() / len(LEVELS)
    info = d.index - pd.Timedelta(days=1)                                         # dzień informacji
    M = pd.DataFrame({"ujemna": neg.reindex(info).to_numpy(), "stres": stress_flags(info).astype(float).to_numpy()}, index=d.index)

    def hac(y, X):
        z = pd.concat([y.rename("y"), X], axis=1).dropna()
        r = OLS(z["y"], z.drop(columns="y").assign(stala=1.0)).fit(cov_type="HAC", cov_kwds={"maxlags": 10})
        return {"n": len(z)} | {c: {"beta": float(r.params[c]), "t": float(r.tvalues[c]), "p": float(r.pvalues[c])} for c in X}

    data = _data()
    X, groups, y1 = data[:3]
    ok = y1.notna().to_numpy()
    res = y1[ok] - Lin(groups["har"] + groups["rynek"]).fit(X[ok], y1[ok].to_numpy()).predict(X[ok])      # opis w próbie, nie prognoza
    z = rolling_z(g).rename("gex")
    R = {"glowny_dni_ujemnej_gammy": hac(d, M[["ujemna"]]), "z_kontrola_stresu": hac(d, M), "srednia_przewaga": {"ujemna": float(d[M["ujemna"] == 1].mean()), "pozostale": float(d[M["ujemna"] == 0].mean())},
         "przyszla_zmiennosc_reszta": hac(res, z.reindex(res.index).to_frame()), "korelacja_ze_stresem": float(M["ujemna"].corr(M["stres"]))}
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    CORE, A = list(V.CORE), build_index(panel).set_index("date").join(z)
    T, vs, _, _ = compare({"H8": (A, CORE), "H8 + gex": (A, CORE + ["gex"]), "gex": (A, ["gex"])}, a.jobs)
    print(json.dumps(R, ensure_ascii=False, indent=1)); print(T[T["okres"] == "po ETF"].round(3).to_string(index=False)); print(pd.DataFrame(vs).round(3).to_string(index=False))
    json.dump({"przyblizenie": chk, "regresje": R, "tests": T.to_dict("records"), "vs_pelny": vs}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
