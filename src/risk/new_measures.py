"""Czy nowe miary dodają coś do H8 (pomysły IV-6, IV-29, IV-31 i IV-35; dane: src.market.extra_series).

Każda miara: średnia 7 dni i z-score z poprzednich 365 dni (jak w indeksach; min. 120 dni), potem do skali i ogona modelu H8 obok czterech
indeksów. Miary z sesji USA przenosimy najwyżej 4 dni naprzód. Premia ETF-ów istnieje dopiero od 01.2024, więc jej z-score zaczyna się w 05.2024,
a wcześniejsze dni są w modelu równe średniej.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny każdej miary: H8 + miara vs H8, łączna strata FZ0, po 11.01.2024, DM jednostronny, korekta Holma na 6 miar;
  - pomocniczo: HAR + rynek + sama miara vs HAR + rynek; wszystkie sześć naraz;
  - bazis (IV-29): dodatkowo, czy przepływy do ETF-ów tłumaczy bazis (cash-and-carry): regresja tygodniowego napływu na bazis i zwrot z
    poprzedniego tygodnia, HAC; dodatni i istotny współczynnik przy bazisie = część napływów to arbitraż, a nie popyt kierunkowy;
  - dodatni wynik wchodzi do krzywej specyfikacji, a nie do modelu z prerejestracji.

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min):
    python -m src.risk.new_measures [--jobs 6]
Wynik: data/processed/risk/new_measures.json
"""
from __future__ import annotations

import argparse
import json
import os

import numpy as np
import pandas as pd

import src.risk.var_es as V
from src.divergence.index import build_index, rolling_z
from src.market.extra_series import OUT as SERIES
from src.risk.premium_parts import compare

NAMES = {"liq_cs": "spread Corwina-Schultza", "liq_ar": "spread Abdiego-Ranaldo", "liq_amihud": "Amihud", "cme_basis": "bazis CME", "net_liq_28d": "płynność netto Fed", "etf_premium": "premia ETF-ów"}


def holm(p: pd.Series) -> pd.Series:
    o = p.sort_values()
    return pd.Series(np.minimum(1, np.maximum.accumulate(o.to_numpy() * np.arange(len(o), 0, -1))), index=o.index).reindex(p.index)


def flows() -> dict:
    from statsmodels.regression.linear_model import OLS
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index().loc["2024-01-11":]
    b = pd.read_parquet(SERIES).set_index("date")["cme_basis"]
    W = pd.DataFrame({"naplyw": p["etf_flow_total_musd"].resample("W-FRI").sum(min_count=1), "bazis": b.resample("W-FRI").mean(), "zwrot": 100 * p["log_return"].resample("W-FRI").sum()})
    M = pd.concat([W["naplyw"], W[["bazis", "zwrot"]].shift(1).add_suffix("_t-1"), W["naplyw"].shift(1).rename("naplyw_t-1")], axis=1).dropna()
    r = OLS(M["naplyw"], M.drop(columns="naplyw").assign(stala=1.0)).fit(cov_type="HAC", cov_kwds={"maxlags": 4})
    return {"n": len(M), "wspolczynniki": [{"zmienna": k, "beta": float(r.params[k]), "t": float(r.tvalues[k]), "p_dwustronne": float(r.pvalues[k])} for k in M.columns[1:]]}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    S = pd.read_parquet(SERIES).set_index("date").asfreq("D").ffill(limit=4)
    Z = pd.DataFrame({c: rolling_z(S[c].rolling(7, min_periods=3).mean()) for c in NAMES})
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    CORE, A = list(V.CORE), build_index(panel).set_index("date").join(Z)
    print("korelacje nowych miar z indeksami po ETF:\n", A.loc["2024-01-11":, CORE + list(NAMES)].corr().loc[list(NAMES), CORE].round(2).to_string())
    variants = {"H8": (A, CORE)} | {f"H8 + {n}": (A, CORE + [c]) for c, n in NAMES.items()} | {"H8 + wszystkie": (A, CORE + list(NAMES))} | {n: (A, [c]) for c, n in NAMES.items()}
    T, vs, D, _ = compare(variants, a.jobs)
    from scipy.stats import norm
    vs = pd.DataFrame(vs)
    vs["p_jednostronne"] = np.where(vs["zmiana_pct"] < 0, vs["p_dwustronne"] / 2, 1 - vs["p_dwustronne"] / 2)
    main_ = vs["wariant"].isin([f"H8 + {n}" for n in NAMES.values()])
    vs.loc[main_, "p_holm"] = holm(vs.loc[main_, "p_jednostronne"])
    alone = T[(T["okres"] == "po ETF") & T["wariant"].isin(NAMES.values())]
    f = flows()
    pd.set_option("display.width", 200)
    print(vs[vs["wariant"].str.startswith("H8")].round(3).to_string(index=False)); print("sama miara vs HAR + rynek, po ETF:\n", alone.round(3).to_string(index=False)); print("napływy do ETF-ów, tygodniowo:", f["n"]); print(pd.DataFrame(f["wspolczynniki"]).round(3).to_string(index=False))
    json.dump({"tests": vs[vs["wariant"].str.startswith("H8")].drop(columns="p_dwustronne").to_dict("records"), "vs_ref": T.to_dict("records"), "naplywy": f},
              open(os.path.join("data", "processed", "risk", "new_measures.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
