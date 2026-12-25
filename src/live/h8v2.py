"""H8 w wersji 2 - osobny model w teście na żywo, obok H8 z prerejestracji (która się nie zmienia).

Spisane 24.12.2026 PRZED pierwszym policzeniem tego modelu i od tej chwili zamrożone: składniki, wagi i progi się nie zmieniają, także gdy wynik na
danych historycznych jest słaby. Dozwolone są tylko poprawki błędów, opisane w PREREJESTRACJA_H8v2.md. Składniki wybrano PO obejrzeniu wyników
historycznych każdego z nich, więc wynik historyczny jest zbyt optymistyczny i nie jest dowodem. Dowodem mogą być tylko prognozy na żywo.

Prognoza VaR i ES (1%, 2,5%, 5%) na jutro:
  dzień spokojny:  średnia (1/2, 1/2) z  A) H8 i  B) opcji z poglądem;
  dzień stresu:    średnia (1/2, 1/2) z  HAR + rynek i  opcji bez poglądu, czyli model bez nastrojów.
  stres:   log DVOL z dnia t powyżej 80. percentyla własnej historii do dnia t (co najmniej 365 dni), jak w src.risk.stress_models;
  A) H8:   HAR + rynek + cztery indeksy w skali, ogon z regresji kwantylowej na tych indeksach (src.risk.var_es), z jedną zmianą: udział starych monet
           zastępuje CDD / wolumen wyjść z blockchain.com, przeliczone stałym wzorem exp(A0 + B0 log x) (src.risk.lth_proxy), w całej historii;
  B) opcje z poglądem: zmienność z krótkich opcji Deribit razy historyczne zwroty podzielone przez ówczesną zmienność z opcji (scenariusze od 2018 r.);
           wagi scenariuszy najbliższe równym (Kullback-Leibler), przy których średnie CDD i premia Coinbase = 0,5 x ich dzisiejsza wartość;
  opcje bez poglądu: to samo z równymi wagami.
Model odniesienia V2_REF ("bez nastrojów") to średnia HAR + rynek i opcji bez poglądu we WSZYSTKIE dni. W stresie oba modele są więc identyczne, a różnica
między nimi to wyłącznie wkład nastrojów. Gdy brak danych z opcji (dłużej niż 3 dni), obie średnie zastępuje ich pierwszy składnik.

    python -m src.live.h8v2               # historia 2021-2026, moc przyszłego testu (CPU, ok. 1 min)
    python -m src.live.h8v2 --check 2026-12-05   # prognoza na jeden dzień dwiema drogami: jak na żywo i jak w historii
Wynik: data/processed/risk/h8v2.json, h8v2.parquet
"""
from __future__ import annotations

import argparse
import json
import os

import numpy as np
import pandas as pd

V2, V2_REF = "H8 v2 (H8 + opcje, bez nastrojów w stresie)", "H8 v2: odniesienie bez nastrojów"
A0, B0 = -6.61555, 1.00621                                        # regresja logarytmów na danych sprzed 2021 r.
KAPPA, CLIP, MIN_ENS, STRESS_Q, SCEN_START = 0.5, 3.0, 0.25, 0.80, pd.Timestamp("2018-01-01")
PANEL, DENSITY = os.path.join("data", "processed", "sentiment_panel.parquet"), os.path.join("data", "raw", "market", "option_density_daily.parquet")
LEVELS = (0.01, 0.025, 0.05)
KEYS = [f"{m}{lv:g}" for m in ("VaR", "ES") for lv in LEVELS]
_REF, _H8 = "ref", "h8"


def tilt(Z: np.ndarray, target: np.ndarray) -> np.ndarray:
    """Wagi najbliższe równym (KL), przy których średnia ważona Z = target; pogląd słabnie o połowę, gdy zostaje za mało historii."""
    for _ in range(6):
        X, lam = Z - target, np.zeros(Z.shape[1])
        for _ in range(50):
            e = X @ lam
            w = np.exp(e - e.max())
            w /= w.sum()
            g = w @ X
            d = np.linalg.solve((X * w[:, None]).T @ X - np.outer(g, g) + 1e-8 * np.eye(len(lam)), g)
            lam = lam - d * min(1.0, 1.0 / max(np.abs(d).max(), 1e-12))
            if np.abs(g).max() < 1e-6:
                break
        ens = np.exp(-(w * np.log(np.maximum(w, 1e-300))).sum())
        if ens >= MIN_ENS * len(Z) and np.abs(w @ Z - target).max() < 1e-3:
            return w
        target = target / 2
    return np.full(len(Z), 1 / len(Z))


def inputs(panel: pd.DataFrame, density: pd.DataFrame | None, index: pd.DatetimeIndex) -> dict:
    """Wejścia liczone tylko wstecz: indeksy z zamiennikiem udziału starych monet, dwa sygnały poglądu, zmienność z opcji, zwroty."""
    from src.divergence.index import build_index, rolling_z
    from src.risk.var_es import CORE
    q = panel.sort_values("date").reset_index(drop=True).copy()
    q["lth_spent_share"] = np.exp(A0 + B0 * np.log((q["cdd"] / q["output_volume_btc"]).where(lambda x: x > 0)))
    core = build_index(q).set_index("date")[list(CORE)].reindex(index)
    p = q.set_index("date").asfreq("D")
    z = lambda s: rolling_z(s.rolling(7, min_periods=3).mean())
    sig = pd.DataFrame({"cdd": z(np.log(p["cdd"])), "premia": z(p["coinbase_premium_pct"])}).clip(-CLIP, CLIP).fillna(0).loc[SCEN_START:]
    s = pd.Series(np.nan, sig.index)
    if density is not None:
        s = 100 * np.exp(density.set_index("date").sort_index()["sm_level"].reindex(p.index).ffill(limit=3)).reindex(sig.index) / np.sqrt(365)
    return {"core": core, "sig": sig, "s": s, "r1": (100 * p["log_return"]).shift(-1).reindex(sig.index)}


def options(I: dict, days: pd.DatetimeIndex) -> dict[str, pd.DataFrame]:
    """Kwantyle i ES z opcji dla prognoz robionych na koniec dni `days`; scenariusze: dni j < t, których zwrot (j+1) jest już znany."""
    s, u, F = I["s"], (I["r1"] / I["s"]).to_numpy(), I["sig"].to_numpy()
    out = {"bez": {}, "z": {}}
    for t in days:
        i = s.index.get_loc(t)
        if not np.isfinite(s.iloc[i]):
            continue
        k = np.flatnonzero(np.isfinite(u[:i]))
        o = np.argsort(u[k])
        x = u[k][o]
        for name, w in (("bez", np.full(len(k), 1 / len(k))), ("z", tilt(F[k], KAPPA * F[i]))):
            wo = w[o]
            c, row = np.cumsum(wo), {"sigma": s.iloc[i]}
            for lv in LEVELS:
                j = min(int(np.searchsorted(c, lv)), len(x) - 1)
                row[f"VaR{lv:g}"], row[f"ES{lv:g}"] = x[j] * s.iloc[i], float((x[:j + 1] * wo[:j + 1]).sum() / c[j]) * s.iloc[i]
            out[name][t + pd.Timedelta(days=1)] = row
    return {k: pd.DataFrame.from_dict(v, orient="index", columns=["sigma"] + KEYS, dtype=float) for k, v in out.items()}


def har_models(X: pd.DataFrame, groups: dict, y1: pd.Series, rn: pd.Series, core: pd.DataFrame, R: pd.Timestamp, Rn: pd.Timestamp) -> dict[str, pd.DataFrame]:
    import src.risk.var_es as V
    from src.forecast.models import OLS
    X, base, cols = X.copy(), groups["har"] + groups["rynek"], list(V.CORE)
    X[cols] = core[cols].to_numpy()
    old = V._vol_specs, V.TAIL_MODELS
    V._vol_specs, V.TAIL_MODELS = (lambda g: {_REF: lambda: OLS(base), "skala": lambda: OLS(base + cols)}), {"skala": _H8}
    try:
        D = pd.concat(V._vol_step(X, groups, y1, rn, R, Rn))
    finally:
        V._vol_specs, V.TAIL_MODELS = old
    return {m: D[D["model"] == m].set_index("date") for m in (_REF, _H8)}


def stress(X: pd.DataFrame) -> pd.Series:
    iv = X["iv_dvol"].dropna()
    return (iv > iv.expanding(min_periods=365).quantile(STRESS_Q)).reindex(X.index).fillna(False)


def combine(H: dict, O: dict, S: pd.Series) -> list[pd.DataFrame]:
    """H: ref i h8, O: opcje bez poglądu i z poglądem (indeks = dzień prognozowany), S: stres w dniu prognozy (indeks = dzień poprzedni)."""
    C, idx = ["sigma"] + KEYS, H[_REF].index
    def avg(a, b):
        a, b = a[C], b.reindex(idx)[C]
        return ((a + b) / 2).where(b.notna().all(axis=1), a)
    ref, v2 = avg(H[_REF], O["bez"]), avg(H[_H8], O["z"])
    st = S.reindex(idx - pd.Timedelta(days=1)).fillna(False).to_numpy(dtype=bool)
    v2 = v2.mask(pd.Series(st, idx), ref)
    return [f.assign(model=n, r=H[_REF]["r"]).rename_axis("date").reset_index() for n, f in ((V2, v2), (V2_REF, ref))]


def forecasts(X: pd.DataFrame, groups: dict, y1: pd.Series, rn: pd.Series, R: pd.Timestamp, Rn: pd.Timestamp) -> list[pd.DataFrame]:
    """Prognozy na dni [R, Rn) z danych sprzed R (wywołuje src.live.competitors)."""
    panel = pd.read_parquet(PANEL)
    dens = pd.read_parquet(DENSITY) if os.path.exists(DENSITY) else None
    cut = Rn - pd.Timedelta(days=2)                                # ostatni dzień, na którego koniec robimy prognozę
    I = inputs(panel[panel["date"] <= cut], None if dens is None else dens[dens["date"] <= cut], X.index)
    days = X.index[(X.index >= R - pd.Timedelta(days=1)) & (X.index <= cut)]
    out = combine(har_models(X, groups, y1, rn, I["core"], R, Rn), options(I, days), stress(X))
    return [f[np.isfinite(f[KEYS]).all(axis=1)] for f in out]


# --- historia i moc -------------------------------------------------------------------------------

def _joint(D: pd.DataFrame, m: str, b: str, when) -> pd.DataFrame:
    from src.risk.placebo import _losses
    L = {lv: x[[m, b]].dropna() for lv, x in _losses(D[D["model"].isin([m, b])]).items()}
    return sum(x[when(x.index)] / x[when(x.index)][b].mean() for x in L.values()) / len(LEVELS)


def power(d: np.ndarray, n: int, scale: float, B: int = 2000, block: int = 10) -> float:
    """Odsetek istotnych testów (DM z HAC, jednostronnie 5%) na n dniach losowanych blokami; średni efekt przeskalowany do `scale`."""
    from src.regimes.evaluation import diebold_mariano
    rng, x = np.random.default_rng(0), d - d.mean() + scale * d.mean()
    k = int(np.ceil(n / block))
    st = rng.integers(0, len(x) - block, (B, k))
    S = x[(st[:, :, None] + np.arange(block)).reshape(B, -1)[:, :n]]
    return float(np.mean([diebold_mariano(pd.Series(s), pd.Series(np.zeros(n)))["DM"] < -1.645 for s in S]))


def history() -> None:
    from joblib import Parallel, delayed
    from scipy.stats import norm
    from src.regimes.evaluation import diebold_mariano
    from src.risk.anatomy import PERIODS
    from src.risk.long_eval import REF, VAR_ES
    from src.risk.placebo import TAIL, _data
    X, groups, y1, rn, refits, ends = _data()
    I = inputs(pd.read_parquet(PANEL), pd.read_parquet(DENSITY), X.index)
    H = Parallel(n_jobs=5)(delayed(har_models)(X, groups, y1, rn, I["core"], R, Rn) for R, Rn in zip(refits, ends))
    H = {m: pd.concat([h[m] for h in H]) for m in (_REF, _H8)}
    days = H[_REF].index - pd.Timedelta(days=1)
    O = Parallel(n_jobs=5)(delayed(options)(I, c) for c in np.array_split(days, 20))
    O = {k: pd.concat([o[k] for o in O]) for k in ("bez", "z")}
    S = stress(X)
    old = pd.read_parquet(VAR_ES)
    D = pd.concat(combine(H, O, S) + [old[old["model"].isin([REF, TAIL])]], ignore_index=True).dropna(subset=["r"])
    D[D["model"].isin([V2, V2_REF])].to_parquet(os.path.join("data", "processed", "risk", "h8v2.parquet"), index=False)
    rows = []
    for per, when in PERIODS.items():
        for m, b in ((V2, V2_REF), (V2, REF), (V2, TAIL), (V2_REF, REF), (TAIL, REF)):
            j = _joint(D, m, b, when)
            t = diebold_mariano(j[m], j[b])
            rows.append({"okres": per, "model": m, "odniesienie": b, "n": len(j), "zmiana_pct": 100 * float(j[m].mean() - 1), "t": float(t["DM"]), "p_jednostronne": float(norm.cdf(t["DM"]))})
    cov = [{"model": m, "poziom": lv, "przekroczenia_pct": 100 * float((g["r"] <= g[f"VaR{lv:g}"])[g["date"] >= "2024-01-11"].mean())} for m, g in D.groupby("model") for lv in LEVELS]
    st = S.reindex(days).fillna(False)
    j = _joint(D, V2, V2_REF, PERIODS["po ETF"])
    d = (j[V2] - j[V2_REF]).to_numpy()
    j0 = _joint(D, TAIL, REF, PERIODS["po ETF"])
    d0 = (j0[TAIL] - j0[REF]).to_numpy()
    moc = [{"dni": n, "efekt": e, "v2_vs_odniesienie": power(d, n, e), "H8_vs_HAR_rynek": power(d0, n, e)} for n in (160, 365, 730, 1095) for e in (1.0, 0.5, 0.0)]
    pd.set_option("display.width", 220)
    T = pd.DataFrame(rows)
    T["wynik"] = [f"{z:+.2f} (p {q:.3f})" for z, q in zip(T["zmiana_pct"], T["p_jednostronne"])]
    print(T.pivot_table(index=["model", "odniesienie"], columns="okres", values="wynik", aggfunc="first", sort=False).to_string()); print(T.groupby("okres", sort=False)["n"].first().to_dict())
    print(pd.DataFrame(cov).pivot(index="model", columns="poziom", values="przekroczenia_pct").round(2).to_string())
    print("dni stresu: po ETF", f"{100 * st[st.index >= '2024-01-10'].mean():.1f}%, przed {100 * st[st.index < '2024-01-10'].mean():.1f}%"); print(pd.DataFrame(moc).round(3).to_string(index=False))
    json.dump({"tests": T.drop(columns="wynik").to_dict("records"), "przekroczenia": cov, "moc": moc}, open(os.path.join("data", "processed", "risk", "h8v2.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)


def check(day: str) -> None:
    from src.risk.placebo import _data
    X, groups, y1, rn, *_ = _data()
    R = pd.Timestamp(day)
    t = R - pd.Timedelta(days=1)
    live = pd.concat(forecasts(X.loc[:t], groups, y1.loc[:t], rn.loc[:t].where(rn.loc[:t].index < t), R, R + pd.Timedelta(days=1))).set_index("model")[KEYS]
    full = pd.concat(forecasts(X, groups, y1, rn, R, R + pd.Timedelta(days=1))).set_index("model")[KEYS]
    print(live.round(3).to_string(), "\nnajwiększa różnica między ścieżkami:", float((live - full).abs().max().max()))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--check")
    a = ap.parse_args()
    check(a.check) if a.check else history()
