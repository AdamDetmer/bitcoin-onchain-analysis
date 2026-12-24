"""Memecoiny jako termometr spekulacji detalu (pomysł IV-34). Dane: DefiLlama (publiczne API bez klucza).

Hipoteza z listy: po ETF-ach spekulacyjny tłum przeniósł się z BTC na memecoiny, dlatego posty o BTC nic nie wnoszą.
  pump   - dzienne opłaty pump.fun (USD, od 03.2024), log;
  solana - dzienny obrót giełd zdecentralizowanych na Solanie (USD, od 10.2021), log.
Oba szeregi: średnia 7 dni, z-score z poprzednich 365 dni (min. 120), znane na koniec dnia t.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny: czy obrót na Solanie poprawia H8 (skala i ogon) po 11.01.2024, łączna strata FZ0, DM jednostronny, p < 0,05;
  - "przeniesienie tłumu": korelacja zmian tygodniowych (log) aktywności memecoinów z liczbą postów na r/Bitcoin i r/CryptoCurrency oraz z liczbą
    nowicjuszy po ETF-ach. Hipoteza wymaga korelacji UJEMNEJ (jedno rośnie kosztem drugiego), p < 0,05, Holm na dwie miary memecoinów (posty);
  - pomocniczo: log RV z kolejnych 7 dni na obu miarach z kontrolą HAR + rynek (HAC, od 07.2024).

Uruchomienie z katalogu głównego repo (CPU, ok. 1-2 min):
    python -m src.risk.memecoins [--jobs 6]
Wynik: data/raw/market/memecoins_daily.parquet, data/processed/risk/memecoins.json
"""
import argparse
import json
import os

import numpy as np
import pandas as pd
import requests

RAW, OUT = os.path.join("data", "raw", "market", "memecoins_daily.parquet"), os.path.join("data", "processed", "risk", "memecoins.json")
URL = {"pump": "https://api.llama.fi/summary/fees/pump.fun?dataType=dailyFees", "solana": "https://api.llama.fi/overview/dexs/solana?excludeTotalDataChartBreakdown=true"}


def download() -> pd.DataFrame:
    s = {}
    for k, u in URL.items():
        r = requests.get(u, timeout=60)
        r.raise_for_status()
        c = pd.DataFrame(r.json()["totalDataChart"], columns=["t", "v"])
        s[k] = pd.Series(c["v"].astype(float).to_numpy(), index=pd.to_datetime(c["t"], unit="s").dt.normalize())
    D = pd.DataFrame(s)
    D = D[D.index < pd.Timestamp.now(tz="UTC").tz_localize(None).normalize()]    # bieżąca doba niepełna
    D.rename_axis("date").to_parquet(RAW)
    return D


def main() -> None:
    import src.risk.var_es as V
    from scipy.stats import pearsonr
    from statsmodels.regression.linear_model import OLS
    from src.divergence.index import build_index, rolling_z
    from src.forecast.features import build
    from src.risk.new_measures import holm
    from src.risk.premium_parts import compare
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    L = np.log(download().clip(lower=1)).asfreq("D")
    L["pump"] = L["pump"].where(L.index >= "2024-04-01")
    Z = L.apply(lambda s: rolling_z(s.rolling(7, min_periods=5).mean()))
    E = pd.read_parquet("data/processed/risk/engagement_daily.parquet")
    W = pd.concat([L, np.log(E["posty"]).rename("posty"), E["nowi_log"]], axis=1).resample("W-SUN").mean().loc["2024-01-14":].diff().dropna(subset=["solana", "posty"])
    cor = []
    for m in ("pump", "solana"):
        for c in ("posty", "nowi_log"):
            d = W[[m, c]].dropna()
            r, p = pearsonr(d[m], d[c])
            cor.append({"memecoiny": m, "z": c, "n": len(d), "korelacja": float(r), "p_jednostronne_ujemna": float(p / 2 if r < 0 else 1 - p / 2)})
    cor = pd.DataFrame(cor)
    k = cor["z"] == "posty"
    cor.loc[k, "p_holm"] = holm(cor.loc[k, "p_jednostronne_ujemna"])
    X, g, T = build()
    reg = []
    for m in ("pump", "solana"):
        d = pd.concat([T["y7"].rename("y"), X[g["har"] + g["rynek"]], Z[m]], axis=1).loc["2024-07-01":].dropna()
        r = OLS(d["y"], d.drop(columns="y").assign(stala=1.0)).fit(cov_type="HAC", cov_kwds={"maxlags": 14})
        reg.append({"miara": m, "n": len(d), "beta": float(r.params[m]), "t": float(r.tvalues[m]), "p_dwustronne": float(r.pvalues[m])})
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    CORE, A = list(V.CORE), build_index(panel).set_index("date").join(Z)
    t, vs, _, _ = compare({"H8": (A, CORE), "H8 + Solana": (A, CORE + ["solana"]), "Solana": (A, ["solana"])}, a.jobs)
    vs = pd.DataFrame(vs)
    vs["p_jednostronne"] = np.where(vs["zmiana_pct"] < 0, vs["p_dwustronne"] / 2, 1 - vs["p_dwustronne"] / 2)
    print(cor.round(3).to_string(index=False)); print(pd.DataFrame(reg).round(3).to_string(index=False)); print(vs.round(3).to_string(index=False)); print(t[t["okres"] == "po ETF"].round(3).to_string(index=False))
    json.dump({"tests": vs.drop(columns="p_dwustronne").to_dict("records"), "korelacje": cor.to_dict("records"), "regresje": reg, "vs_ref": t.to_dict("records")}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
