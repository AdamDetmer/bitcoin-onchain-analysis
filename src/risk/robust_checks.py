"""H8 - cztery krótkie sprawdzenia na gotowych prognozach (pomysły IV-9, 18, 23 i 26).

  Weekend (IV-23): czy przewaga H8 jest w dni robocze, gdy działają instytucje, czy także w weekendy.
  Trzy strefy (IV-18; Fissler, Ziegel i Gneiting, 2016; Nolde i Ziegel, 2017): test porównawczy w języku regulatora. Zielona = H8 istotnie
      lepsza od HAR + rynek, czerwona = istotnie gorsza, żółta = nie wiadomo (dwa testy jednostronne na 5%), osobno dla każdego poziomu.
  Depozyt (IV-26; za Murphy, Vasios i Vause, 2014): VaR 1% jako depozyt zabezpieczający. Miary procykliczności: stosunek szczytu do dołka
      w roku i największy wzrost depozytu w 5 dni.
  Wygasanie opcji (IV-9): ostatni piątek miesiąca, 08:00 UTC (Deribit); kwartalne = marzec, czerwiec, wrzesień, grudzień.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - weekend: różnica przewagi (dni robocze minus weekend) po 11.01.2024, regresja z błędami HAC, test dwustronny;
  - wygasanie: przekroczenia VaR 5% w dniu wygasania vs pozostałe dni, 2021-2026, dokładny test Fishera, dwustronny; przewaga H8 opisowo;
  - depozyt: opis, bez testu; poziom depozytu porównujemy razem z liczbą przekroczeń, bo niższy depozyt to nie zawsze lepszy model.

Uruchomienie z katalogu głównego repo (CPU, kilka sekund):
    python -m src.risk.robust_checks
Wynik: data/processed/risk/robust_checks.json
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd
from scipy.stats import fisher_exact, norm

from src.risk.long_eval import ETF, LEVELS, REF, VAR_ES
from src.risk.placebo import TAIL, _losses

OUT = os.path.join("data", "processed", "risk", "robust_checks.json")


def group_diff(d: pd.Series, g: np.ndarray) -> dict:
    """Średnia w grupie i poza nią oraz test różnicy (OLS ze stałą, HAC)."""
    from statsmodels.regression.linear_model import OLS
    r = OLS(d.to_numpy(), np.column_stack([np.ones(len(d)), g.astype(float)])).fit(cov_type="HAC", cov_kwds={"maxlags": int(4 * (len(d) / 100) ** (2 / 9))})
    return {"w_grupie_pct": float(d[g].mean()), "poza_pct": float(d[~g].mean()), "n_grupa": int(g.sum()), "n": len(d), "t": float(r.tvalues[1]), "p_dwustronne": float(r.pvalues[1])}


def main() -> None:
    from src.regimes.evaluation import diebold_mariano
    D = pd.read_parquet(VAR_ES)
    L = {lv: x[[REF, TAIL]].dropna() for lv, x in _losses(D[D["model"].isin([REF, TAIL])]).items()}

    def adv(when) -> pd.Series:
        return sum(100 * (x[TAIL] - x[REF])[when(x.index)] / x[REF][when(x.index)].mean() for x in L.values()) / len(LEVELS)
    post, whole = adv(lambda i: i >= ETF), adv(lambda i: i >= "2021-01-01")
    out = {"weekend": group_diff(post, np.asarray(post.index.dayofweek < 5))}
    out["dni_tygodnia"] = {n: float(post[post.index.dayofweek == k].mean()) for k, n in enumerate(["pn", "wt", "śr", "cz", "pt", "sb", "nd"])}
    zones = []
    for per, a in (("po ETF", ETF), ("2021–2026", pd.Timestamp("2021-01-01"))):
        for lv, x in L.items():
            x = x[x.index >= a]
            t = diebold_mariano(x[TAIL], x[REF])["DM"]
            zones.append({"okres": per, "poziom": lv, "t": t, "strefa": "zielona" if norm.cdf(t) < 0.05 else "czerwona" if norm.sf(t) < 0.05 else "żółta"})
    out["strefy"] = zones
    G = {m: g.set_index("date").sort_index() for m, g in D[D["model"].isin([REF, TAIL, "GARCH-t", "Symulacja historyczna (500 dni)"])].groupby("model")}
    rows = []
    for m, g in G.items():
        v = -g["VaR0.01"]
        y = v.groupby(v.index.year)
        rows.append({"model": m, "sredni_depozyt": float(v.mean()), "szczyt_do_dolka": float((y.max() / y.min()).median()), "maks_wzrost_5dni": float((v / v.shift(5) - 1).max()),
                     "wzrost_5dni_p99": float((v / v.shift(5) - 1).quantile(.99)), "przekroczenia_pct": 100 * float((g["r"] <= g["VaR0.01"]).mean())})
    out["depozyt"] = rows
    i = whole.index
    exp = (i.dayofweek == 4) & ((i + pd.Timedelta(days=7)).month != i.month)
    q = exp & np.isin(i.month, [3, 6, 9, 12])
    out["wygasanie"] = {}
    for name, e in (("miesięczne", exp), ("kwartalne", q)):
        r = {"przewaga": group_diff(whole, np.asarray(e))}
        for m in (REF, TAIL):
            h = (G[m]["r"] <= G[m]["VaR0.05"]).reindex(i).to_numpy()
            tab = [[int(h[e].sum()), int((~h[e]).sum())], [int(h[~e].sum()), int((~h[~e]).sum())]]
            r[m] = {"przekroczenia_wygasanie_pct": 100 * float(h[e].mean()), "pozostale_pct": 100 * float(h[~e].mean()), "p_dwustronne": float(fisher_exact(tab)[1])}
        out["wygasanie"][name] = r
    print(json.dumps(out["weekend"], ensure_ascii=False), out["dni_tygodnia"]); print(pd.DataFrame(zones).round(2).to_string(index=False)); print(pd.DataFrame(rows).round(2).to_string(index=False)); print(json.dumps(out["wygasanie"], ensure_ascii=False, indent=1))
    json.dump(out, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
