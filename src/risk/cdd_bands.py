"""H8 - jaki wiek monet i jaki typ transakcji niesie sygnał CDD (pomysły IV-2 i IV-1 w pełnej wersji), z kostki src.market.bigquery_age.

W indeksie wielorybów podmieniamy samą miarę cdd i powtarzamy procedurę H8 (jak src.risk.cdd_clean). Warianty:
  wiek: do 155 dni | 155-365 dni | 1-2 lata | 2-5 lat | 5+ lat | 2+ lata;
  typ:  bez przeniesień (tylko transakcje z 2 i więcej wyjściami, czyli bez konsolidacji i przeniesień całości) | tylko przeniesienia
        (1 wyjście) | bez dużych (transakcje poniżej 1000 BTC);
  inne: binarny CDD (1, gdy CDD dnia przekracza średnią całej dotychczasowej historii) | uśpienie (CDD / wydane BTC).

USTALONE PRZED URUCHOMIENIEM (24.12.2026, przed pobraniem kostki):
  - statystyka i "wkład CDD" jak w src.risk.cdd_clean (po 11.01.2024); wariant "niesie sygnał", gdy zachowuje co najmniej połowę wkładu;
  - teza "sprzedają długoterminowi posiadacze" jest potwierdzona, gdy pasmo 2+ lata niesie sygnał, a pasmo do 155 dni nie;
  - teza "to nie przekładanie monet między własnymi portfelami" jest potwierdzona, gdy wariant bez przeniesień niesie sygnał;
  - poza tym opis; wariantu lepszego od obecnego nie wstawiamy do modelu z prerejestracji.
Kontrola danych: suma CDD z kostki musi się zgadzać z dotychczasowym plikiem (różnica mediany poniżej 0,1%).

Uruchomienie z katalogu głównego repo (CPU, ok. 2 min):
    python -m src.risk.cdd_bands [--jobs 6]
Wynik: data/processed/risk/cdd_bands.json
"""
from __future__ import annotations

import argparse
import json
import os

import numpy as np
import pandas as pd

import src.risk.var_es as V
from src.divergence.index import build_index
from src.market.bigquery_age import OUT as CUBE
from src.risk.premium_parts import compare, swap


def variants() -> pd.DataFrame:
    d = pd.read_parquet(CUBE)
    day = lambda m, c="cdd": d[m].groupby("date")[c].sum()
    b, one = d["pasmo"].astype(str), d["typ"].isin(["konsolidacja", "przeniesienie"])
    tot = d.groupby("date")["cdd"].sum()
    out = {"suma": tot, "do 155 dni": day(b.isin(["0-1d", "1-7d", "7-30d", "30-155d"])), "155-365 dni": day(b == "155-365d"), "1-2 lata": day(b == "1-2l"), "2-5 lat": day(b == "2-5l"),
           "5+ lat": day(b == "5l+"), "2+ lata": day(b.isin(["2-5l", "5l+"])), "bez przeniesień": day(~one), "tylko przeniesienia": day(one), "bez dużych": day(d["rozmiar"] < 2)}
    out["uśpienie"] = tot / d.groupby("date")["btc"].sum()
    # log w indeksie wymaga wartości dodatnich: 0/1 zapisane jako 1/e
    out["binarny"] = pd.Series(np.where(tot > tot.expanding(365).mean().shift(1), np.e, 1.0), index=tot.index)
    return pd.DataFrame(out)


def main() -> None:
    from src.risk.robust_layers import core_without
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    c, P = panel.set_index("date")["cdd"], variants()
    r = (P["suma"] / c).dropna().loc["2015":]
    print(f"kontrola kostki: mediana różnicy {100 * (r.median() - 1):+.4f}%, dni z różnicą ponad 1%: {(abs(r - 1) > .01).sum()} z {len(r)}")
    assert abs(r.median() - 1) < 1e-3
    share = P.div(P["suma"], axis=0).loc["2024-01-11":].mean().drop(["suma", "binarny", "uśpienie"])
    print("udział w CDD po ETF-ach:", share.round(3).to_dict())
    CORE = list(V.CORE)
    P = P.where(c.reindex(P.index).notna())                                     # te same dni co w panelu
    S = {"pełny model": (build_index(panel).set_index("date")[CORE], CORE), "bez CDD": (core_without(panel, "wieloryby", "cdd")[CORE], CORE)}
    S |= {k: (swap(panel, "cdd", P[k]), CORE) for k in P if k != "suma"}
    T, vs, _, _ = compare(S, a.jobs)
    e = T[T["okres"] == "po ETF"].set_index("wariant")["zmiana_pct"]
    kept = {v: float((e["bez CDD"] - e[v]) / (e["bez CDD"] - e["pełny model"])) for v in e.index if v not in ("pełny model", "bez CDD")}
    W = T.pivot(index="wariant", columns="okres", values="zmiana_pct").loc[list(S)]
    W["p po ETF"] = T[T["okres"] == "po ETF"].set_index("wariant")["p_jednostronne"]
    W["zachowana część"] = pd.Series(kept)
    pd.set_option("display.width", 200)
    print(W.round(3).to_string())
    json.dump({"tests": T.to_dict("records"), "vs_pelny": vs, "zachowana_czesc": kept, "udzial_w_cdd": share.to_dict()},
              open(os.path.join("data", "processed", "risk", "cdd_bands.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
