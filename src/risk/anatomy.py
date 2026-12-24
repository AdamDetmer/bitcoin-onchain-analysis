"""H8 - anatomia efektu: z których miar i z których dni pochodzi zysk modelu z ogonem zależnym od niezgody
i czy test w przód (prognozy na żywo) ma szansę go wykryć.

Trzy części:
  A. Moc testu w przód. Z dziennych strat po 11.01.2024 losujemy blokami (stacjonarny bootstrap, średni blok
     10 dni) okna o długości planowanej oceny i liczymy, jak często jednostronny test Diebolda-Mariano
     z prerejestracji (alfa 5%) wykryłby efekt: zerowy (rozmiar testu), połowę historycznego, historyczny.
     Efekt historyczny jest raczej zawyżony (model był wybierany na tych samych danych), więc właściwym
     scenariuszem ostrożnym jest połowa.
  B. Miara po mierze. Usuwamy po jednej z 17 miar składowych warstw, budujemy indeksy od nowa i powtarzamy
     całą procedurę (uczenie co miesiąc od 01.2021). Osobno: usunięcie całej warstwy lub rozrzutu z ogona i skali.
  C. Skupienie w czasie. Zysk po odjęciu k najlepszych dni i (symetrycznie) k najlepszych i k najgorszych,
     półrocza po ETF-ach, dni z przekroczeniem VaR 5% vs pozostałe.

USTALONE PRZED URUCHOMIENIEM (23.12.2026):
  - statystyka: zmiana łącznej straty FZ0 vs HAR + rynek po 11.01.2024 (jak src.risk.long_eval);
  - efekt nazywamy "zależnym od jednej miary", jeżeli jej usunięcie zabiera co najmniej połowę zysku;
  - dla wariantu bez top_pos_ls (znana słabość H4 i H5) dodatkowo placebo z przesunięciem w czasie: te same
    500 przesunięć co src.risk.placebo; "sygnał zostaje bez tej miary", jeżeli p < 0,05;
  - wszystkie warianty raportujemy; żaden nie zastępuje modelu z prerejestracji. Analiza eksploracyjna.

Uruchomienie z katalogu głównego repo (tylko CPU):
    python -m src.risk.anatomy [--jobs 6] [--placebo 500]
Wynik: data/processed/risk/anatomy.json, anatomy_placebo.parquet
"""
from __future__ import annotations

import argparse
import json
import os
import time
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

import src.risk.var_es as V
from src.risk.long_eval import ETF, LEVELS, REF, TEST, VAR_ES
from src.risk.placebo import MIN_SHIFT, SCALE, TAIL, _data, _losses

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk")
TOP = "top_pos_ls"
PERIODS = {"po ETF": lambda i: i >= ETF, "2021–2026": lambda i: i >= V.OOS_START, "przed ETF": lambda i: i < ETF,
           "test 2025–2026": lambda i: i >= TEST}


# --- wspólne --------------------------------------------------------------------------------------

def joint(D: pd.DataFrame, ref: dict[float, pd.Series], when) -> pd.DataFrame:
    """Łączna strata w okresie: średnia z poziomów, każdy dzielony średnią stratą odniesienia w tym okresie."""
    L = _losses(D)
    M = {lv: L[lv].drop(columns=[REF], errors="ignore").join(ref[lv].rename(REF), how="inner").dropna() for lv in LEVELS}
    M = {lv: m[when(m.index)] for lv, m in M.items()}
    return sum(M[lv] / M[lv][REF].mean() for lv in LEVELS) / len(LEVELS)


def forecasts(core: pd.DataFrame, cols: list[str], data) -> pd.DataFrame:
    """Prognozy modelu ze skalą i ogonem zależnymi od `cols` (podzbiór CORE) z podanymi indeksami."""
    from src.forecast.models import OLS
    X, groups, y1, rn, refits, ends = data
    X = X.copy()
    X[core.columns] = core.to_numpy()
    old = V._vol_specs, V.TAIL_MODELS, V.CORE
    V._vol_specs = lambda g: {SCALE: lambda: OLS(g["har"] + g["rynek"] + cols)}
    V.TAIL_MODELS, V.CORE = {SCALE: TAIL}, cols
    try:
        D = pd.concat([f for R, Rn in zip(refits, ends) for f in V._vol_step(X, groups, y1, rn, R, Rn)])
    finally:
        V._vol_specs, V.TAIL_MODELS, V.CORE = old
    return D.dropna(subset=["r"])


def summary(D, ref) -> dict:
    from scipy.stats import norm
    from src.regimes.evaluation import diebold_mariano
    out = {}
    for name, when in PERIODS.items():
        J = joint(D, ref, when)
        t = diebold_mariano(J[TAIL], J[REF])
        out[name] = {"zmiana_pct": 100 * (J[TAIL].mean() / J[REF].mean() - 1), "t": t["DM"],
                     "p_jednostronne": float(norm.cdf(t["DM"])), "n": len(J)}
    return out


# --- A. moc ---------------------------------------------------------------------------------------

def _dm_t(d: np.ndarray) -> np.ndarray:
    """Statystyka DM z błędem HAC (Bartlett, opóźnienia jak w src.regimes.evaluation) dla wierszy macierzy."""
    n = d.shape[1]
    lags = int(np.floor(4 * (n / 100) ** (2 / 9)))
    m = d.mean(axis=1, keepdims=True)
    e = d - m
    s = (e * e).mean(axis=1)
    for k in range(1, lags + 1):
        s += 2 * (1 - k / (lags + 1)) * (e[:, k:] * e[:, :-k]).sum(axis=1) / n
    return m[:, 0] / np.sqrt(np.maximum(s, 1e-18) / n)


def power(ref, D, sizes=(160, 250, 365, 500, 750, 1000), B=4000, block=10, seed=0) -> list[dict]:
    from scipy.stats import norm
    L = _losses(D)
    A = np.stack([L[lv][TAIL].reindex(ref[lv].index) for lv in LEVELS], 1)
    R = np.stack([ref[lv] for lv in LEVELS], 1)
    ok = (ref[LEVELS[0]].index >= ETF) & np.isfinite(A).all(1) & np.isfinite(R).all(1)
    A, R = A[ok], R[ok]
    T, dbar = len(A), (A - R).mean(0)
    rng = np.random.default_rng(seed)
    rows = []
    for n in sizes:
        start, new = rng.integers(0, T, (B, n)), rng.random((B, n)) < 1 / block
        new[:, 0] = True
        pos = np.maximum.accumulate(np.where(new, np.arange(n), 0), axis=1)
        idx = (np.take_along_axis(start, pos, 1) + np.arange(n) - pos) % T
        for label, c in [("brak efektu", 0.0), ("połowa historycznego", 0.5), ("historyczny", 1.0)]:
            a = A[idx] - (1 - c) * dbar                                 # przesunięcie średniej różnicy do c x efekt
            b = R[idx]
            d = ((a - b) / b.mean(1, keepdims=True)).mean(2)
            t = _dm_t(d)
            rows.append({"dni": n, "efekt": label, "moc": float((t < norm.ppf(0.05)).mean()),
                         "znak_ujemny": float((d.mean(1) < 0).mean()),
                         "zmiana_p10": float(100 * np.quantile(d.mean(1), .1)), "zmiana_mediana": float(100 * np.median(d.mean(1))),
                         "zmiana_p90": float(100 * np.quantile(d.mean(1), .9))})
    return rows


# --- C. skupienie ---------------------------------------------------------------------------------

def concentration(D, ref) -> dict:
    J = joint(D, ref, PERIODS["po ETF"])
    d = 100 * (J[TAIL] - J[REF])
    s = d.sort_values()
    n = len(d)
    P = D[D["model"] == TAIL].set_index("date").reindex(d.index)
    hit = P["r"] <= P["VaR0.05"]
    half = d.index.year.astype(str) + "-H" + ((d.index.month > 6) + 1).astype(str)
    return {"n": n, "zmiana_pct": d.mean(), "udzial_dni_lepszych": float((d < 0).mean()), "mediana_dnia": float(d.median()),
            "bez_k_najlepszych": {k: float(s.iloc[k:].mean()) for k in (1, 3, 5, 10, 20)},
            "bez_k_z_obu_stron": {k: float(s.iloc[k:n - k].mean()) for k in (1, 3, 5, 10, 20)},
            "najlepsze_dni": [{"data": f"{i:%Y-%m-%d}", "wklad_pkt": v / n, "zwrot": float(P.loc[i, "r"])} for i, v in s.head(8).items()],
            "najgorsze_dni": [{"data": f"{i:%Y-%m-%d}", "wklad_pkt": v / n, "zwrot": float(P.loc[i, "r"])} for i, v in s.tail(5).items()],
            "polrocza": {h: {"zmiana_pct": float(g.mean()), "n": len(g)} for h, g in d.groupby(half)},
            "wklad_dni_przekroczen": float(d[hit].sum() / n), "n_przekroczen": int(hit.sum()),
            "wklad_pozostalych": float(d[~hit].sum() / n)}


# --- główne ---------------------------------------------------------------------------------------

def _placebo_one(shift, core, data, ref) -> dict:
    c = pd.DataFrame(np.roll(core.to_numpy(), shift, axis=0), index=core.index, columns=core.columns)
    D = forecasts(c, list(core.columns), data)
    row = {"shift": shift}
    for name, when in PERIODS.items():
        J = joint(D, ref, when)
        row[name] = 100 * (J[TAIL].mean() / J[REF].mean() - 1)
    return row


def main() -> None:
    from src.divergence.index import LAYERS
    from src.risk.robust_layers import core_without
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    ap.add_argument("--placebo", type=int, default=500)
    ap.add_argument("--fresh", action="store_true", help="policz placebo od nowa (po zmianie danych)")
    a = ap.parse_args()
    t0 = time.time()
    data = _data()
    X = data[0]
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
    old = pd.read_parquet(VAR_ES)
    ref = {lv: s[REF].dropna() for lv, s in _losses(old[old["model"] == REF]).items()}
    CORE = list(V.CORE)
    base = X[CORE].copy()

    variants = {"pełny model": (base, CORE)}
    for layer, items in LAYERS.items():
        for col, *_ in items:
            variants[f"bez: {col}"] = (core_without(panel, layer, col).reindex(X.index)[CORE], CORE)
    for c in CORE:
        variants[f"bez indeksu: {c}"] = (base, [k for k in CORE if k != c])
    variants["tylko rozrzut"] = (base, ["div_rozrzut"])
    variants["tylko trzy indeksy"] = (base, CORE[:3])
    res = Parallel(n_jobs=a.jobs)(delayed(forecasts)(c, k, data) for c, k in variants.values())
    layer_of = {f"bez: {col}": layer for layer, items in LAYERS.items() for col, *_ in items}
    rows = [{"wariant": v, "warstwa": layer_of.get(v, ""), "okres": per, **s}
            for v, D in zip(variants, res) for per, s in summary(D, ref).items()]
    T = pd.DataFrame(rows)
    pd.set_option("display.width", 200)
    print(T.pivot(index="wariant", columns="okres", values="zmiana_pct").loc[list(variants)].round(2).to_string())
    print(T[T["okres"] == "po ETF"].round(3).to_string(index=False), flush=True)

    full = res[0]
    chk = joint(old[old["model"] == TAIL], ref, PERIODS["po ETF"])
    print(f"Kontrola: pełny model tu {T.iloc[0]['zmiana_pct']:+.3f}%, w var_es.parquet "
          f"{100 * (chk[TAIL].mean() / chk[REF].mean() - 1):+.3f}%")
    pw, con = power(ref, full), concentration(full, ref)
    con_top = concentration(res[list(variants).index(f"bez: {TOP}")], ref)
    print(pd.DataFrame(pw).round(3).to_string(index=False))
    print(json.dumps(con, ensure_ascii=False, indent=1, default=float), flush=True)
    out = {"variants": rows, "power": pw, "concentration": con, "concentration_bez_top": con_top}
    path = os.path.join(OUT, "anatomy.json")
    json.dump(out, open(path, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    print(f"Części A-C: {time.time() - t0:.0f} s", flush=True)

    if a.placebo:
        core = variants[f"bez: {TOP}"][0]
        shifts = np.random.default_rng(0).choice(np.arange(MIN_SHIFT, len(X) - MIN_SHIFT + 1), size=a.placebo, replace=False)
        pl_path = os.path.join(OUT, "anatomy_placebo.parquet")             # zapis po kawałku: przerwany przebieg jest wznawiany
        todo = [0, *map(int, shifts)]
        pl = pd.read_parquet(pl_path) if os.path.exists(pl_path) and not a.fresh else pd.DataFrame({"shift": []})
        left = [s for s in todo if s not in set(pl["shift"])]
        for i in range(0, len(left), 5 * a.jobs):
            part = Parallel(n_jobs=a.jobs)(delayed(_placebo_one)(s, core, data, ref) for s in left[i:i + 5 * a.jobs])
            pl = pd.concat([pl, pd.DataFrame(part)], ignore_index=True)
            pl.to_parquet(pl_path, index=False)
            print(f"  placebo {len(pl)}/{len(todo)}, {time.time() - t0:.0f} s", flush=True)
        pl = pl.set_index("shift").loc[todo].reset_index()
        out["placebo_bez_top"] = {}
        for c in PERIODS:
            real, fake = pl[c].iloc[0], pl[c].iloc[1:]
            out["placebo_bez_top"][c] = {"prawdziwe": real, "mediana": fake.median(), "p": (1 + (fake <= real).sum()) / (1 + len(fake))}
            print(f"placebo bez {TOP}, {c}: {real:+.2f}%, mediana {fake.median():+.2f}%, p = {out['placebo_bez_top'][c]['p']:.4f}")
        json.dump(out, open(path, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    print(f"Gotowe: {time.time() - t0:.0f} s -> {path}")


if __name__ == "__main__":
    main()
