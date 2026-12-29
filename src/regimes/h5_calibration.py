"""H5: czy p = 0,001 z testu ilorazu wiarygodności nie jest zawyżoną istotnością.

Test LR porównuje się z rozkładem chi-kwadrat (2 stopnie swobody), który obowiązuje w dużych próbach. Niezgoda grup zmienia się jednak powoli,
a przejść między reżimami jest niewiele, więc prawdziwy rozkład może być szerszy. Sprawdzamy to na dwa sposoby:
  A. przesunięcie: niezgoda przesunięta w kole o k dni (co najmniej 60 od prawdziwego położenia) - ta sama uporczywość, zerwany związek z ceną;
  B. symulacja: zwroty z modelu o stałych przejściach (oszacowanego na prawdziwych danych) i prawdziwa niezgoda; oba modele szacowane od nowa.

ZAPISANE PRZED URUCHOMIENIEM (26.12.2026): p = (1 + liczba prób z LR >= prawdziwe) / (1 + liczba prób); 999 prób w A i 999 w B. Obowiązuje większe z dwóch.
Jeśli jest większe od teoretycznego 0,001, zastępuje je w rejestrze testów (to kalibracja istniejącego testu głównego, a nie nowy test).
Prawdziwe dane i próby szacuje ta sama procedura z tymi samymi punktami startowymi.

Pierwszy przebieg przerwało dzielenie przez zero w części B (skrajne parametry w optymalizacji), zanim powstał jakikolwiek wynik; takie punkty są
teraz odrzucane, a próby i ich ziarna zostały te same.

Uruchomienie z katalogu głównego repo (części A i B można puścić równolegle, potem --part suma):
    python -m src.regimes.h5_calibration --part A|B|suma [--jobs 11] [--n 999]
Wynik: data/processed/regimes/h5_calibration.json
"""
import argparse
import json
import os
import time

import numpy as np
from joblib import Parallel, delayed
from scipy import optimize, stats

from src.summary.independent_check import START, moods, panel, two_state

OUT = os.path.join("data", "processed", "regimes", "h5_calibration.json")
X0 = [np.array([-2.0, 1.0, -1.0, 0.5, 2.5, 1.5, 1.0, 1.0, 3.0, 1.0]), np.array([-3.0, 2.5, 0.0, 0.0, 3.0, 1.0, 0.5, 2.0, 2.0, 0.0])]


def pars(x):
    e = np.exp(np.clip(x, -30, 30))
    s = 1 + e[2:4] + e[4:6]
    return e[0:2], e[2:4] / s, e[4:6] / s, 2.05 + e[6:8], x[8:10], (x[10:12] if len(x) == 12 else np.zeros(2))


def nll(x, y2, z, h):
    try:
        v = two_state(y2, z, *pars(x), h)
    except (ZeroDivisionError, OverflowError, ValueError):       # skrajne parametry: punkt odrzucony, próba zostaje
        return 1e10
    return v if np.isfinite(v) else 1e10


def fit(y2, z, h, starts):
    best = None
    for x0 in starts:
        r = optimize.minimize(nll, x0, args=(y2, z, h), method="L-BFGS-B", options={"maxiter": 1000})
        r = optimize.minimize(nll, r.x, args=(y2, z, h), method="Nelder-Mead", options={"maxfev": 2500, "adaptive": True, "xatol": 1e-4, "fatol": 1e-5})
        r = optimize.minimize(nll, r.x, args=(y2, z, h), method="L-BFGS-B", options={"maxiter": 1000})
        if best is None or r.fun < best.fun:
            best = r
    return best


def lr(y2, z, h, m0) -> tuple[float, np.ndarray]:
    m1 = fit(y2, z, h, [np.r_[m0.x, a, b] for a, b in ((0, 0), (-.4, .4), (.4, -.4))])
    return 2 * (m0.fun - m1.fun), m1.x


def simulate(x, n, h, rng):
    w, a, b, nu, c, _ = pars(x)
    stay = 1 / (1 + np.exp(-c))
    s = int(rng.random() > (1 - stay[1]) / (2 - stay.sum()))
    hh, y = np.full(2, h), np.empty(n)
    for t in range(n):
        if t:
            hh = w + a * y[t - 1] ** 2 + b * hh
            s = s if rng.random() < stay[s] else 1 - s
        y[t] = rng.standard_t(nu[s]) * np.sqrt(hh[s] * (nu[s] - 2) / nu[s])
    return y


def one_sim(seed, x, z, h):
    y = simulate(x, len(z), h, np.random.default_rng([2026, seed]))
    y2, h1 = y ** 2, float(np.var(y[:30], ddof=1))
    m0 = fit(y2, z, h1, [x, X0[0]])
    L, x1 = lr(y2, z, h1, m0)
    back = fit(y2, z, h1, [x1[:10]])                              # model prostszy startuje też z końca bogatszego
    return max(L - 2 * max(m0.fun - back.fun, 0), 0.0)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--part", choices=["A", "B", "suma"], required=True)
    ap.add_argument("--jobs", type=int, default=11)
    ap.add_argument("--n", type=int, default=999)
    a = ap.parse_args()
    t0, p = time.time(), panel()
    d = moods(p)["D"].loc[START:].ffill()
    y = (100 * p["log_return"]).loc[START:]
    ok = y.notna() & d.notna()
    y, z = y[ok].to_numpy(), d[ok].to_numpy()
    z = (z - z.mean()) / z.std(ddof=1)
    y2, h = y ** 2, float(np.var(y[:30], ddof=1))
    m0 = fit(y2, z, h, X0)
    real, x1 = lr(y2, z, h, m0)
    print(f"prawdziwe LR {real:.2f}, p teoretyczne {stats.chi2.sf(real, 2):.4f}, {time.time() - t0:.0f} s", flush=True)
    path = {k: OUT.replace(".json", f"_{k}.npy") for k in "AB"}
    shifts = np.unique(np.linspace(60, len(z) - 60, a.n).astype(int))
    if a.part == "A":
        np.save(path["A"], Parallel(a.jobs)(delayed(lambda k: lr(y2, np.roll(z, k), h, m0)[0])(int(k)) for k in shifts))
    if a.part == "B":
        np.save(path["B"], Parallel(a.jobs)(delayed(one_sim)(i, m0.x, z, h) for i in range(a.n)))
    if a.part != "suma":
        print(f"część {a.part} gotowa, {time.time() - t0:.0f} s")
        return
    A, B = np.load(path["A"]), np.load(path["B"])
    assert len(A) == len(shifts) and len(B) == a.n and np.isfinite(A).all() and np.isfinite(B).all()
    res = {"LR": real, "p_teoretyczne": float(stats.chi2.sf(real, 2)), "autokorelacja_niezgody_30dni": float(np.corrcoef(z[30:], z[:-30])[0, 1])}
    for k, v in (("przesuniecie", A), ("symulacja", B)):
        res[k] = {"n": len(v), "p": float((1 + (v >= real).sum()) / (1 + len(v))), "mediana_LR": float(np.median(v)), "kwantyl95_LR": float(np.quantile(v, .95)),
                  "falszywe_alarmy_przy_5pct": float((v >= stats.chi2.ppf(.95, 2)).mean()), "max_LR": float(v.max())}
    res["p"] = max(res["p_teoretyczne"], res["przesuniecie"]["p"], res["symulacja"]["p"])
    json.dump(res, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1), f"\n{time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
