"""Uwaga na X a zmienność i kolejność uwagi: Wikipedia czy X pierwsza? (pomysł 34 z drugiej listy).

USTALONE PRZED URUCHOMIENIEM:
  główny 1 (H2): udział $BTC we wzmiankach na X (średnia 7 dni, z-score jak inne miary uwagi) zapowiada zmienność w kolejnych 7 dniach
                 ponad kontrolami z src.textinfo.analysis (HAR, DVOL, zwrot 30 dni, Fear & Greed); HAC, dwustronnie, p < 0,05;
  główny 2:      odsłony Wikipedii z poprzednich 5 dni wyprzedzają udział $BTC na X ponad jego własną historią, zwrotem i |zwrotem| z tych dni
                 (test Walda HAC, dni tygodnia jako kontrola), p < 0,05;
  pomocniczo:    kierunek odwrotny, Google Trends i Bluesky, zmienność 30 dni, logarytm liczby tweetów zamiast udziału.
Zbiór X kończy się w IV 2026 i zaczyna w I 2024, więc próba jest krótka.

    python -m src.textinfo.x_attention      (ok. 10 s)
Wynik: data/processed/textinfo/x_attention.json
"""
import json
import os

import numpy as np
import pandas as pd
from statsmodels.regression.linear_model import OLS
from statsmodels.tools.tools import add_constant

from src.divergence.index import rolling_z
from src.textinfo.analysis import CTRL, OUT, frame, ols

X_PATH = os.path.join("data", "raw", "sentiment", "x_cashtag_btc_daily.parquet")
LAGS = 5


def leads(S: pd.DataFrame, y: str, x: str) -> dict:
    """Czy opóźnienia x mówią coś o y ponad historią y i ceny?"""
    d = pd.DataFrame({"y": S[y]})
    for k in range(1, LAGS + 1):
        for c in (y, x, "r", "absr"):
            d[f"{c}_l{k}"] = S[c].shift(k)
    dow = pd.get_dummies(d.index.dayofweek, prefix="dow", drop_first=True, dtype=float).set_index(d.index)
    d = d.join(dow).dropna()
    f = OLS(d["y"], add_constant(d.drop(columns="y"))).fit(cov_type="HAC", cov_kwds={"maxlags": 7})
    names = [f"{x}_l{k}" for k in range(1, LAGS + 1)]
    R = np.zeros((LAGS, len(f.params)))
    for i, n in enumerate(names):
        R[i, list(f.params.index).index(n)] = 1
    return {"z": x, "do": y, "suma_wsp": float(f.params[names].sum()), "p": float(f.wald_test(R, use_f=False, scalar=True).pvalue), "n": len(d)}


def main() -> None:
    D, X = frame(), pd.read_parquet(X_PATH).set_index("date")
    P = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date")
    share, cnt = np.log(X["x_btc_share"].replace(0, np.nan)), np.log(X["x_btc_tweets"].replace(0, np.nan))
    m7 = lambda s: s.reindex(D.index).rolling(7, min_periods=3).mean()
    D["x"], D["x_cnt"] = rolling_z(m7(share)), rolling_z(m7(cnt))
    rows = []
    for c, name in (("x", "udział $BTC"), ("x_cnt", "liczba tweetów")):
        for h in (7, 30):
            f, n = ols(D, f"rv_fwd{h}", [c] + CTRL, h)
            rows.append({"miara": name, "h": h, "test": "główny H2" if (c, h) == ("x", 7) else "", "beta": float(f.params[c]), "t": float(f.tvalues[c]), "p": float(f.pvalues[c]), "n": n})
    # te same dni: czy inne miary uwagi działają w tym krótkim oknie?
    w = D.dropna(subset=["x"])
    for c in ("wiki", "gtrends"):
        f, n = ols(w, "rv_fwd7", [c] + CTRL, 7)
        rows.append({"miara": f"{c} (te same dni)", "h": 7, "test": "", "beta": float(f.params[c]), "t": float(f.tvalues[c]), "p": float(f.pvalues[c]), "n": n})
    print(pd.DataFrame(rows).round(3).to_string(), flush=True)
    z = lambda s: (s - s.mean()) / s.std()
    S = pd.DataFrame({"x": z(share), "wiki": P["wiki_en_bitcoin_log"], "gtrends": np.log1p(P["gt_bitcoin"]), "r": 100 * P["log_return"]})
    S["absr"] = S["r"].abs()
    S = S.loc[share.index.min():share.index.max()]
    S["wiki"], S["gtrends"] = z(S["wiki"]), z(S["gtrends"])
    L = [leads(S, "x", "wiki") | {"test": "główny kolejność"}, leads(S, "wiki", "x"), leads(S, "x", "gtrends"), leads(S, "gtrends", "x")]
    print(pd.DataFrame(L).round(4).to_string())
    json.dump({"zmiennosc": rows, "kolejnosc": L, "od": f"{share.index.min():%Y-%m-%d}", "do": f"{share.index.max():%Y-%m-%d}"},
              open(os.path.join(OUT, "x_attention.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
