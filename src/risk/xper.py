"""H8 - sprawiedliwy podział zysku między 17 miar: wartości Shapleya dla straty VaR/ES (pomysł IV-10; za XPER, Hué i in., 2022).

Usuwanie po jednej mierze (src.risk.anatomy) nie sumuje się do całości, bo miary działają razem. Tu dla losowych kolejności dokładamy miary
po jednej do indeksów czterech warstw, za każdym razem uczymy model H8 od nowa i mierzymy, o ile zmieniła się strata. Średnia zmiana po wielu
kolejnościach to wartość Shapleya: wkłady wszystkich miar sumują się dokładnie do zysku pełnego modelu względem modelu z pustymi warstwami.
Różnica wobec oryginalnego XPER: tam model jest stały i podstawia się wartości cech, tu model jest uczony od nowa (pytanie "co warto mieć").

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - wartość koalicji: zmiana łącznej straty FZ0 (%) modelu H8 vs HAR + rynek po 11.01.2024; indeks warstwy liczony już od jednej miary
    (w H8 od dwóch), brak miar w warstwie = zero po standaryzacji;
  - 30 losowych kolejności i ich odwrócenia (razem 60, seed 0); błąd standardowy z par;
  - miara "niesie zysk", gdy jej wkład jest ujemny (niższa strata) o więcej niż 2 błędy standardowe. To opis dokładności losowania
    kolejności, a nie test statystyczny na danych;
  - raportujemy wszystkie 17 wkładów i sumy warstw.

Uruchomienie z katalogu głównego repo (CPU, ok. godziny, wznawialne):
    python -m src.risk.xper [--jobs 6] [--pairs 30]
Wynik: data/processed/risk/xper_values.parquet (koalicje), xper.json
"""
from __future__ import annotations

import argparse
import json
import os
import time

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

import src.risk.var_es as V
from src.divergence.index import LAYERS, layer_components
from src.risk.anatomy import forecasts, joint
from src.risk.long_eval import ETF, REF, VAR_ES
from src.risk.placebo import TAIL, _data, _losses

OUT = os.path.join("data", "processed", "risk")
CACHE = os.path.join(OUT, "xper_values.parquet")
VARS = [c for items in LAYERS.values() for c, *_ in items]
LAYER = {c: k for k, items in LAYERS.items() for c, *_ in items}


def core(comps: dict, S: frozenset, min_vars: int = 1) -> pd.DataFrame:
    I = pd.DataFrame({k: (lambda z: z.mean(axis=1).where(z.notna().sum(axis=1) >= min_vars))(z[[c for c in z if c in S]]) for k, z in comps.items()})
    full = I.notna().all(axis=1)
    I["div_rozrzut"] = I[["tlum", "wieloryby", "instytucje"]].std(axis=1, ddof=0).where(full)
    return I


def value(S: frozenset, comps, data, ref) -> dict:
    X = data[0]
    c = core(comps, S).reindex(X.index)[list(V.CORE)]
    use = [k for k in V.CORE if c[k].notna().sum() > 400]                 # warstwa bez miar nie wchodzi do modelu
    key = ",".join(sorted(S))
    if not use:
        c, use = pd.DataFrame({"tlum": 0.0}, index=X.index), ["tlum"]     # puste warstwy: ta sama procedura ogona, bez informacji
    J = joint(forecasts(c[use], use, data), ref, lambda i: i >= ETF)
    return {"key": key, "v": 100 * float(J[TAIL].mean() / J[REF].mean() - 1), "n": len(J)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    ap.add_argument("--pairs", type=int, default=30)
    ap.add_argument("--check", action="store_true", help="tylko koalicja pusta i pełna")
    a = ap.parse_args()
    t0 = time.time()
    X, groups, y1, rn, refits, ends = _data()
    k = [i for i, R in enumerate(refits) if ends[i] > ETF]                # tylko miesiące po ETF-ach; nauka i tak na całej historii
    data = (X, groups, y1, rn, [refits[i] for i in k], [ends[i] for i in k])
    old = pd.read_parquet(VAR_ES)
    ref = {lv: s[REF].dropna() for lv, s in _losses(old[old["model"] == REF]).items()}
    comps = layer_components(pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date"))
    rng = np.random.default_rng(0)
    orders = [o for _ in range(a.pairs) for p in [list(rng.permutation(VARS))] for o in (p, p[::-1])]
    need = [frozenset(), frozenset(VARS)] + ([] if a.check else [frozenset(o[:i]) for o in orders for i in range(1, len(VARS))])
    need = list(dict.fromkeys(need))
    done = pd.read_parquet(CACHE) if os.path.exists(CACHE) else pd.DataFrame({"key": [], "v": [], "n": []})
    left = [S for S in need if ",".join(sorted(S)) not in set(done["key"])]
    print(f"Koalicje: {len(need)}, do policzenia {len(left)}", flush=True)
    with Parallel(n_jobs=a.jobs) as par:
        for i in range(0, len(left), 10 * a.jobs):
            done = pd.concat([done, pd.DataFrame(par(delayed(value)(S, comps, data, ref) for S in left[i:i + 10 * a.jobs]))], ignore_index=True)
            done.to_parquet(CACHE, index=False)
            print(f"  {min(i + 10 * a.jobs, len(left))}/{len(left)}, {time.time() - t0:.0f} s", flush=True)
    v = done.set_index("key")["v"]
    get = lambda S: float(v[",".join(sorted(S))])
    print(f"puste warstwy {get([]):+.2f}%, komplet miar {get(VARS):+.2f}% (min. 1 miara w warstwie)")
    if a.check:
        return
    M = pd.DataFrame([{c: get(o[:i + 1]) - get(o[:i]) for i, c in enumerate(o)} for o in orders])
    P = (M.iloc[0::2].reset_index(drop=True) + M.iloc[1::2].reset_index(drop=True)) / 2
    R = pd.DataFrame({"warstwa": pd.Series(LAYER), "wklad_pkt": P.mean(), "blad": P.std(ddof=1) / np.sqrt(len(P)), "min": M.min(), "max": M.max()})
    R["niesie"] = R["wklad_pkt"] < -2 * R["blad"]
    R = R.sort_values("wklad_pkt")
    print(R.round(3).to_string()); print(R.groupby("warstwa")["wklad_pkt"].sum().round(3).to_dict(), "suma", round(R["wklad_pkt"].sum(), 3))
    json.dump({"puste": get([]), "komplet": get(VARS), "kolejnosci": len(orders), "wklady": R.rename_axis("miara").reset_index().to_dict("records")},
              open(os.path.join(OUT, "xper.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
