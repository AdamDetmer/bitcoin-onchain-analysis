"""Opcje i nastroje w jednym rozkładzie: Entropy Pooling (Meucci, 2008; pomysł 3 z drugiej listy).

Punkt wyjścia to rynek opcji: jutrzejszy zwrot = zmienność z uśmiechu Deribit (src.risk.option_tail) razy scenariusz z historii, a scenariusze to
dawne zwroty podzielone przez ówczesną zmienność z opcji. Bez poglądów każdy dawny dzień waży tyle samo (opcje skalibrowane historią).
Nastroje wchodzą jako pogląd: zmieniamy wagi dni jak najmniej (najmniejsza dywergencja Kullbacka-Leiblera), ale tak, by średni sygnał w ważonej
historii był równy KAPPA x dzisiejszy sygnał. Dni podobne do dzisiejszego ważą więc więcej. Nie ma tu żadnych uczonych współczynników.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - KAPPA = 0,5; sygnały przycięte do +-3; efektywna liczba scenariuszy (exp entropii wag) co najmniej 25% historii, inaczej pogląd słabnie o połowę;
  - sygnały w teście głównym: wiek monet (CDD) i premia Coinbase; zostały wybrane z listy pomysłów PO analizie wkładów na tych samych danych,
    więc wynik dodatni byłby zbyt optymistyczny, a ujemny jest wiarygodny;
  - test główny: opcje + sygnały vs opcje bez poglądu, łączna strata FZ0, po 11.01.2024, DM jednostronny, p < 0,05;
  - pomocniczo: cztery indeksy H8 zamiast dwóch miar, porównanie z HAR + rynek i z H8, KAPPA 0,25 i 0,75, średnia z H8.
POPRAWIONE PO PIERWSZYM URUCHOMIENIU: cztery indeksy standaryzujemy na przeszłości. Bez tego pogląd był niewykonalny i wariant pomocniczy nic nie robił;
test główny się przy tym nie zmienił.

    python -m src.risk.entropy_pooling [--jobs 6]     (CPU, ok. 1 min)
Wynik: data/processed/risk/entropy_pooling.json
"""
from __future__ import annotations

import argparse
import json
import os

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from scipy.stats import norm

import src.risk.var_es as V
from src.divergence.index import build_index, rolling_z
from src.risk.anatomy import PERIODS
from src.risk.long_eval import LEVELS, REF, VAR_ES
from src.risk.option_tail import DENS
from src.risk.placebo import TAIL, _losses

KAPPA, CLIP, MIN_ENS, START = 0.5, 3.0, 0.25, "2021-01-01"
OUT = os.path.join("data", "processed", "risk", "entropy_pooling.json")


def tilt(Z: np.ndarray, target: np.ndarray) -> np.ndarray:
    """Wagi o najmniejszej dywergencji KL od równych, przy których średnia ważona Z = target (dualna metoda Newtona)."""
    for _ in range(6):
        X, lam = Z - target, np.zeros(Z.shape[1])
        for _ in range(50):
            e = X @ lam
            w = np.exp(e - e.max())
            w /= w.sum()
            g = w @ X
            H = (X * w[:, None]).T @ X - np.outer(g, g) + 1e-8 * np.eye(len(lam))
            d = np.linalg.solve(H, g)
            lam = lam - d * min(1.0, 1.0 / max(np.abs(d).max(), 1e-12))
            if np.abs(g).max() < 1e-6:
                break
        ens = np.exp(-(w * np.log(np.maximum(w, 1e-300))).sum())
        if ens >= MIN_ENS * len(Z) and np.abs(w @ Z - target).max() < 1e-3:
            return w
        target = target / 2
    return np.full(len(Z), 1 / len(Z))


def run(name: str, sig: pd.DataFrame | None, s: pd.Series, r1: pd.Series, kappa: float) -> pd.DataFrame:
    """s: zmienność dzienna z opcji (%) z dnia t, r1: zwrot dnia t+1 (%). Prognoza na t+1 używa scenariuszy zakończonych najpóźniej w dniu t."""
    idx = s.index
    u = (r1 / s).to_numpy()
    F = None if sig is None else sig.reindex(idx).clip(-CLIP, CLIP).fillna(0).to_numpy()
    rows = []
    for i in range(int(idx.searchsorted(pd.Timestamp(START) - pd.Timedelta(days=1))), len(idx)):
        if not np.isfinite(s.iloc[i]) or not np.isfinite(r1.iloc[i]):
            continue
        k = np.flatnonzero(np.isfinite(u[:i]))                                   # u[j] używa zwrotu z dnia j+1 <= i
        w = np.full(len(k), 1 / len(k)) if F is None else tilt(F[k], kappa * F[i])
        o = np.argsort(u[k])
        x, c = u[k][o], np.cumsum(w[o])
        row = {"date": idx[i] + pd.Timedelta(days=1), "model": name, "r": r1.iloc[i], "ens": float(np.exp(-(w * np.log(np.maximum(w, 1e-300))).sum()) / len(k))}
        for lv in LEVELS:
            j = min(int(np.searchsorted(c, lv)), len(x) - 1)
            row[f"VaR{lv:g}"], row[f"ES{lv:g}"] = x[j] * s.iloc[i], float((x[:j + 1] * w[o][:j + 1]).sum() / c[j]) * s.iloc[i]
        rows.append(row)
    return pd.DataFrame(rows)


def main() -> None:
    from src.regimes.evaluation import diebold_mariano
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    p = panel.set_index("date").asfreq("D")
    O = pd.read_parquet(DENS).set_index("date").sort_index().reindex(p.index).ffill(limit=3).loc["2018":]
    s, r1 = 100 * np.exp(O["sm_level"]) / np.sqrt(365), (100 * p["log_return"]).shift(-1).reindex(O.index)
    z = lambda c, f=lambda x: x: rolling_z(f(p[c]).rolling(7, min_periods=3).mean())
    two = pd.DataFrame({"cdd": z("cdd", np.log), "premia": z("coinbase_premium_pct")})
    exp_z = lambda f: (f - f.expanding(200).mean()) / f.expanding(200).std()     # indeksy nie są wyśrodkowane (rozrzut jest zawsze dodatni), a pogląd słabnie w stronę zera
    core = exp_z(build_index(panel).set_index("date")[list(V.CORE)])
    P, M2 = "opcje bez poglądu", "opcje + CDD i premia"
    jobs = [(P, None, KAPPA), (M2, two, KAPPA), ("opcje + cztery indeksy", core, KAPPA), ("opcje + CDD i premia, kappa 0,25", two, .25), ("opcje + CDD i premia, kappa 0,75", two, .75)]
    D = pd.concat(Parallel(n_jobs=a.jobs)(delayed(run)(n, f, s, r1, k) for n, f, k in jobs), ignore_index=True)
    print("efektywny udział historii:", D.groupby("model")["ens"].median().round(2).to_dict())
    old = pd.read_parquet(VAR_ES)
    D = pd.concat([D, old[old["model"].isin([REF, TAIL])]], ignore_index=True)
    keys = [f"{m}{lv:g}" for m in ("VaR", "ES") for lv in LEVELS]
    W = {m: g.set_index("date") for m, g in D.groupby("model")}
    for n, x, y in (("średnia: opcje + sygnały i H8", M2, TAIL), ("średnia: opcje i HAR + rynek", P, REF)):
        c = ((W[x][keys] + W[y][keys]) / 2).dropna()
        D = pd.concat([D, c.assign(model=n, r=W[x]["r"].reindex(c.index)).rename_axis("date").reset_index()], ignore_index=True)
    L = {lv: x.dropna() for lv, x in _losses(D).items()}
    pairs = [("główny", M2, P), ("", "opcje + cztery indeksy", P), ("", "opcje + CDD i premia, kappa 0,25", P), ("", "opcje + CDD i premia, kappa 0,75", P), ("", P, REF), ("", M2, REF), ("", M2, TAIL),
             ("", "średnia: opcje + sygnały i H8", "średnia: opcje i HAR + rynek"), ("", "średnia: opcje + sygnały i H8", TAIL)]
    rows = []
    for per, when in PERIODS.items():
        for t, m, b in pairs:
            j = sum(x[when(x.index)][[m, b]] / x[when(x.index)][b].mean() for x in L.values()) / len(LEVELS)
            d = diebold_mariano(j[m], j[b])
            rows.append({"okres": per, "test": t, "model": m, "odniesienie": b, "n": len(j), "zmiana_pct": 100 * (j[m].mean() - 1), "t": d["DM"], "p_jednostronne": float(norm.cdf(d["DM"]))})
    R = pd.DataFrame(rows)
    cov = [{"model": m, "poziom": lv, "przekroczenia_pct": 100 * float((g["r"] <= g[f"VaR{lv:g}"])[pd.DatetimeIndex(g["date"]) >= "2024-01-11"].mean())} for m, g in D.groupby("model") for lv in LEVELS]
    pd.set_option("display.width", 230)
    R["wynik"] = [f"{v:+.2f} (p {q:.3f})" for v, q in zip(R["zmiana_pct"], R["p_jednostronne"])]
    print(R.pivot_table(index=["test", "model", "odniesienie"], columns="okres", values="wynik", aggfunc="first", sort=False).to_string()); print(R.groupby("okres")["n"].first().to_dict())
    print(pd.DataFrame(cov).pivot(index="model", columns="poziom", values="przekroczenia_pct").round(2).to_string())
    json.dump({"tests": R.drop(columns="wynik").to_dict("records"), "coverage": cov}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
