"""Krzywa specyfikacji dla H8 (Simonsohn, Simmons i Nelson, 2020): wynik we wszystkich rozsądnych wariantach naraz.

216 modeli = posty (bez botów / z botami / bez postów w ogóle) x pozycje największych traderów (z / bez) x okno
standaryzacji (180 / 365 / 730 dni) x wygładzenie (3 / 7 / 14 dni) x rozrzut w modelu (z / bez) x gdzie działają nastroje
(skala i ogon / tylko ogon). Każdy oceniany dla 3 dat podziału (15.06.2023 wniosek BlackRock, 11.01.2024 start ETF-ów,
11.07.2024 pół roku później) i 4 miar (FZ0 dla 1%, 2,5%, 5% i łącznie), razem 2592 specyfikacje. Odniesienie: HAR + rynek.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - statystyka główna: mediana zmiany straty ze wszystkich 2592 specyfikacji; p z bootstrapu blokowego (kołowy, bloki
    10 dni, 5000 losowań tych samych dni dla wszystkich modeli) przy wymuszonym braku efektu (różnice wyśrodkowane),
    jednostronnie, p < 0,05 = "H8 nie zależy od wyboru wariantu";
  - pomocniczo: odsetek specyfikacji z poprawą i z t < -1,645 oraz ich p z tego samego bootstrapu;
  - wpływ każdego wyboru = różnica median między jego wariantami;
  - wszystkie warianty raportowane; model z prerejestracji (bez botów, z pozycjami, 365, 7, z rozrzutem, skala i ogon) się nie zmienia.

Uruchomienie z katalogu głównego repo (CPU, ok. 20 min przy --jobs 6; wznawialne - każdy wariant to osobny plik):
    python -m src.risk.spec_curve [--jobs 6]
    python -m src.risk.spec_curve --only-eval
Wynik: data/processed/risk/spec_curve.json, spec_curve/*.parquet
"""
from __future__ import annotations

import argparse
import itertools
import json
import os
import time
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

import src.divergence.index as DI
import src.risk.var_es as V
from src.risk.long_eval import LEVELS, REF, VAR_ES
from src.risk.placebo import SCALE, TAIL, _data, _losses

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk")
DIR = os.path.join(OUT, "spec_curve")
DIM = {"posty": ["bez botów", "z botami", "bez postów"], "pozycje traderów": ["z", "bez"], "okno": [365, 180, 730],
       "wygładzenie": [7, 3, 14], "rozrzut": ["z", "bez"], "nastroje w": ["skala i ogon", "tylko ogon"]}
DATES = {"15.06.2023": "2023-06-15", "11.01.2024": "2024-01-11", "11.07.2024": "2024-07-11"}


def core(s: dict, panel: pd.DataFrame, bots: pd.Series) -> pd.DataFrame:
    p = panel.copy()
    if s["posty"] == "z botami":
        p["snt_social"] = p["date"].map(bots)
    elif s["posty"] == "bez postów":
        p = p.drop(columns="snt_social")
    if s["pozycje traderów"] == "bez":
        p = p.drop(columns="top_pos_ls")
    old = DI.WINDOW, DI.SMOOTH
    DI.WINDOW, DI.SMOOTH = s["okno"], s["wygładzenie"]
    try:
        return DI.build_index(p).set_index("date")[["tlum", "wieloryby", "instytucje", "div_rozrzut"]]
    finally:
        DI.WINDOW, DI.SMOOTH = old


def run(i: int, s: dict, data, panel, bots) -> None:
    from src.forecast.models import OLS
    X, groups, y1, rn, refits, ends = data
    X = X.copy()
    C = core(s, panel, bots).reindex(X.index)
    X[C.columns] = C.to_numpy()
    cols = list(C.columns) if s["rozrzut"] == "z" else list(C.columns)[:3]
    V._vol_specs = lambda g: {SCALE: lambda: OLS(g["har"] + g["rynek"] + (cols if s["nastroje w"] == "skala i ogon" else []))}
    V.TAIL_MODELS, V.CORE = {SCALE: TAIL}, cols
    D = pd.concat([f for R, Rn in zip(refits, ends) for f in V._vol_step(X, groups, y1, rn, R, Rn)]).dropna(subset=["r"])
    L = pd.DataFrame({f"{lv:g}": x[TAIL] for lv, x in _losses(D[D["model"] == TAIL]).items()})
    L.to_parquet(os.path.join(DIR, f"{i:03d}.parquet.tmp"))
    os.replace(os.path.join(DIR, f"{i:03d}.parquet.tmp"), os.path.join(DIR, f"{i:03d}.parquet"))


def specs() -> list[dict]:
    return [dict(zip(DIM, v)) for v in itertools.product(*DIM.values())]


def evaluate(B: int = 5000, block: int = 10) -> None:
    S = specs()
    A = [pd.read_parquet(os.path.join(DIR, f"{i:03d}.parquet")) for i in range(len(S))]
    old = pd.read_parquet(VAR_ES)
    ref = pd.DataFrame({f"{lv:g}": x[REF] for lv, x in _losses(old[old["model"] == REF]).items()})
    ix = ref.dropna().index
    for a in A:
        ix = ix.intersection(a.dropna().index)
    rng, rows, null_med, null_neg, null_sig, w = np.random.default_rng(0), [], [], [], [], []
    start = pd.Timestamp(min(DATES.values()))
    days = ix[ix >= start]
    n = len(days)
    pick = (rng.integers(0, n, (B, n // block + 1))[:, :, None] + np.arange(block)).reshape(B, -1)[:, :n] % n
    W = np.stack([np.bincount(p, minlength=n) for p in pick]).astype(np.float32)      # ile razy wylosowano każdy dzień
    Z, SE = [], []
    for name, d0 in DATES.items():
        m = days >= pd.Timestamp(d0)
        R = ref.loc[days[m]]
        D = np.stack([100 * (a.loc[days[m]] - R).div(R.mean()).to_numpy() for a in A])          # (model, dzień, poziom)
        D = np.concatenate([D, D.mean(2, keepdims=True)], axis=2)
        mean = D.mean(1)
        e = D - mean[:, None]
        lags = int(np.floor(4 * (m.sum() / 100) ** (2 / 9)))
        v = (e ** 2).mean(1) + 2 * sum((1 - k / (lags + 1)) * (e[:, k:] * e[:, :-k]).sum(1) / m.sum() for k in range(1, lags + 1))
        se = np.sqrt(v / m.sum())
        Wm = W[:, m]
        for j, lab in enumerate(["1%", "2,5%", "5%", "łącznie"]):
            Z.append((Wm @ e[:, :, j].T.astype(np.float32)) / Wm.sum(1, keepdims=True))                     # (B, model), brak efektu
            SE.append(se[:, j])
            rows += [{**s, "data podziału": name, "miara": lab, "model": i, "zmiana_pct": float(mean[i, j]), "t": float(mean[i, j] / se[i, j])} for i, s in enumerate(S)]
    T, Z, SE = pd.DataFrame(rows), np.concatenate(Z, 1), np.concatenate(SE)
    real = {"mediana": float(T["zmiana_pct"].median()), "odsetek_lepszych": float((T["zmiana_pct"] < 0).mean()), "odsetek_istotnych": float((T["t"] < -1.645).mean())}
    med, neg, sig = np.median(Z, 1), (Z < 0).mean(1), (Z / SE < -1.645).mean(1)
    p = {"mediana": float((1 + (med <= real["mediana"]).sum()) / (B + 1)), "odsetek_lepszych": float((1 + (neg >= real["odsetek_lepszych"]).sum()) / (B + 1)),
         "odsetek_istotnych": float((1 + (sig >= real["odsetek_istotnych"]).sum()) / (B + 1))}
    imp = [{"wybór": k, "wariant": str(v), "mediana": float(g["zmiana_pct"].median()), "odsetek_lepszych": float((g["zmiana_pct"] < 0).mean())}
           for k in [*DIM, "data podziału", "miara"] for v, g in T.groupby(k, sort=False)]
    json.dump({"wynik": real, "p": p, "wplyw": imp, "krzywa": T.to_dict("records"), "dni": n}, open(os.path.join(OUT, "spec_curve.json"), "w", encoding="utf-8"), ensure_ascii=False, default=str)
    print(f"Specyfikacje: {len(T)}, dni od {start.date()}: {n}\n", real, "\n p:", p)
    print(pd.DataFrame(imp).round(3).to_string(index=False)); print(T["zmiana_pct"].describe().round(2).to_dict())
    b = T[(T["model"] == 0) & (T["data podziału"] == "11.01.2024") & (T["miara"] == "łącznie")].iloc[0]
    print(f"Kontrola - model z prerejestracji: {b['zmiana_pct']:+.2f}% (t {b['t']:.2f}); powinno być ok. -2,1%")


def main() -> None:
    from src.risk.spec_curve import run as job                   # z modułu, nie z __main__ (procesy robocze loky)
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    ap.add_argument("--only-eval", action="store_true")
    a = ap.parse_args()
    if not a.only_eval:
        os.makedirs(DIR, exist_ok=True)
        t0, S = time.time(), specs()
        todo = [i for i in range(len(S)) if not os.path.exists(os.path.join(DIR, f"{i:03d}.parquet"))]
        panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
        bots = pd.read_parquet("data/raw/sentiment/nlp_daily.parquet").set_index("date")["snt_social"]
        nob = pd.read_parquet("data/raw/sentiment/nlp_daily_nobots.parquet").set_index("date")["snt_social"]
        c = panel.set_index("date")["snt_social"]
        print(f"Posty w panelu vs bez botów: {c.corr(nob):.4f}, vs z botami: {c.corr(bots):.4f}; do policzenia: {len(todo)}", flush=True)
        data = _data()
        for k in range(0, len(todo), 4 * a.jobs):
            Parallel(n_jobs=a.jobs)(delayed(job)(i, S[i], data, panel, bots) for i in todo[k:k + 4 * a.jobs])
            print(f"  {min(k + 4 * a.jobs, len(todo))}/{len(todo)}, {time.time() - t0:.0f} s", flush=True)
    evaluate()


if __name__ == "__main__":
    main()
