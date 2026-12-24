"""H8 - dłuższa ocena: test od 2021 r., okresy stresu i poprawka na wielokrotne porównania.

Po co: główny test turnieju (notebook 04) trwa tylko 2 lata (2025-2026), więc przy 7 i 30 dniach modeli
nie da się rozdzielić, a w H8 (notebook 05) pojedyncze p ~ 0,02-0,05 nie przechodzą poprawki na wiele
porównań. Tu:

A. Turniej zmienności, schemat C: prognozy kroczące od 01.2021 (6 lat zamiast 2), model uczony
   ponownie na początku każdego miesiąca na wszystkich danych do tego dnia (jak schemat B z notebooka 04).
   XGBoost ze stałymi hiperparametrami (src.risk.var_es.XGB_FIXED) - te strojone na 2024 r. byłyby dla
   lat 2021-2024 zaglądaniem w przyszłość. Strata QLIKE na wariancji, Diebold-Mariano (HAC) i
   Clark-West (modele zagnieżdżone, na log-wariancji), Model Confidence Set.
B. Okresy stresu wyznaczone z góry: dzień prognozy, przed którym zmienność implikowana (DVOL, dzień t)
   była powyżej 80. percentyla swojej dotychczasowej historii (okno rozszerzające, bez przyszłości).
C. VaR/ES (var_es.parquet, od 2021): łączna strata FZ0 z trzech poziomów (1%, 2,5%, 5%; każdy
   znormalizowany średnią stratą modelu odniesienia) - jedno porównanie na parę modeli zamiast trzech,
   większa moc; poprawka Romano-Wolfa (stepdown, bootstrap blokowy) dla całej rodziny porównań
   "z informacją o nastrojach / reżimie vs bez niej".

Uruchomienie z katalogu głównego repo (tylko CPU):
    python -m src.risk.long_eval [--jobs 4] [--skip-tournament]
Wynik: data/processed/forecast/preds_long.parquet, data/processed/risk/long_eval.json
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

warnings.filterwarnings("ignore")

LONG_START = pd.Timestamp("2021-01-01")
ETF = pd.Timestamp("2024-01-11")
TEST = pd.Timestamp("2025-01-01")
PREDS_LONG = os.path.join("data", "processed", "forecast", "preds_long.parquet")
VAR_ES = os.path.join("data", "processed", "risk", "var_es.parquet")
OUT_JSON = os.path.join("data", "processed", "risk", "long_eval.json")
REF = "HAR + rynek"
STRESS_Q = 0.80
LEVELS = (0.01, 0.025, 0.05)

PERIODS = {
    "2021–2026": lambda d: d,
    "przed ETF": lambda d: d[d.index < ETF],
    "po ETF": lambda d: d[d.index >= ETF],
    "test 2025–2026": lambda d: d[d.index >= TEST],
}

VOL_PAIRS = [("HAR + rynek + warstwy", "HAR + rynek", "warstwy ponad rynkiem"),
             ("HAR + rynek + uwaga", "HAR + rynek", "uwaga ponad rynkiem"),
             ("HAR + rynek + warstwy + Baa", "HAR + rynek", "warstwy + Baa ponad rynkiem"),
             ("XGBoost: wszystko", "XGBoost: HAR + rynek", "warstwy i uwaga w XGBoost")]

RISK_PAIRS = [("HAR + rynek + warstwy", "HAR + rynek", "warstwy ponad rynkiem (skala)"),
              ("HAR + rynek + warstwy, ogon zależny od niezgody", "HAR + rynek + warstwy", "niezgoda w kształcie ogona"),
              ("HAR + rynek + warstwy, ogon zależny od niezgody", "HAR + rynek", "warstwy: skala + ogon"),
              ("HAR + rynek + warstwy + Baa, ogon zależny od niezgody", "HAR + rynek", "warstwy + Baa: skala + ogon"),
              ("MS(2)-GARCH-t + rozrzut (TVTP)", "MS(2)-GARCH-t", "niezgoda w przejściach reżimów"),
              ("XGBoost: wszystko", "HAR + rynek", "wszystkie zmienne (XGBoost)")]


# --- A: turniej od 2021 ------------------------------------------------------------------------

def tournament_long(jobs: int) -> pd.DataFrame:
    from src.forecast.features import HORIZONS, build
    from src.forecast.run import _b_step, specs
    from src.risk.var_es import XGB_FIXED

    X, groups, T = build()
    params = {f"{name}|{h}": XGB_FIXED for h in HORIZONS for name in specs(groups, h=h) if "XGBoost" in name}
    refits = list(pd.date_range(LONG_START, X.index.max(), freq="MS"))
    ends = refits[1:] + [X.index.max() + pd.Timedelta(days=1)]
    parts = Parallel(n_jobs=jobs)(delayed(_b_step)(X, T, groups, params, R, Rn) for R, Rn in zip(refits, ends))
    out = pd.concat([f for p in parts for f in p], ignore_index=True)
    out["scheme"] = "C"
    out = out.merge(X[["iv_dvol"]].rename(columns={"iv_dvol": "iv_t"}), left_on="date", right_index=True, how="left")
    out.to_parquet(PREDS_LONG)
    print(f"  turniej od 2021: {len(refits)} miesięcy, {len(out):,} prognoz")
    return out


def stress_flags(dates: pd.DatetimeIndex) -> pd.Series:
    """True, gdy log DVOL z dnia t jest powyżej 80. percentyla historii do dnia t (okno rozszerzające)."""
    from src.forecast.features import build
    X, _, _ = build()
    iv = X["iv_dvol"].dropna()
    thr = iv.expanding(min_periods=365).quantile(STRESS_Q)
    flag = (iv > thr)
    return flag.reindex(dates).fillna(False)


# --- testy -------------------------------------------------------------------------------------

def _hac_se(d: np.ndarray, lags: int) -> float:
    d = d - d.mean()
    n = len(d)
    s = d @ d / n
    for k in range(1, lags + 1):
        s += 2 * (1 - k / (lags + 1)) * (d[k:] @ d[:-k]) / n
    return float(np.sqrt(max(s, 1e-18) / n))


def romano_wolf(diffs: pd.DataFrame, B: int = 2000, block: int = 10, seed: int = 0) -> pd.DataFrame:
    """Romano i Wolf (2005), stepdown, statystyki studentyzowane, kołowy bootstrap blokowy.

    diffs: kolumny = porównania, wartości = strata(model z informacją) - strata(model bez); < 0 = lepiej.
    H0_k: średnia >= 0 (informacja nie pomaga); test jednostronny. Zwraca t, p surowe i p skorygowane
    (kontrola FWER - prawdopodobieństwa choć jednego fałszywego odkrycia w całej rodzinie)."""
    from scipy.stats import norm
    D = diffs.dropna().to_numpy()
    n, K = D.shape
    lags = int(np.floor(4 * (n / 100) ** (2 / 9)))
    mean = D.mean(axis=0)
    se = np.array([_hac_se(D[:, k], lags) for k in range(K)])
    t = -mean / se
    rng = np.random.default_rng(seed)
    nb = int(np.ceil(n / block))
    tstar = np.empty((B, K))
    for b in range(B):
        starts = rng.integers(0, n, nb)
        idx = (starts[:, None] + np.arange(block)[None, :]).ravel()[:n] % n
        tstar[b] = -(D[idx].mean(axis=0) - mean) / se
    order = np.argsort(-t)
    p_adj = np.empty(K)
    prev = 0.0
    for j, k in enumerate(order):
        remaining = order[j:]
        mx = tstar[:, remaining].max(axis=1)
        p = float((mx >= t[k]).mean())
        prev = max(prev, p)
        p_adj[k] = prev
    return pd.DataFrame({"t": t, "p_raw": 1 - norm.cdf(t), "p_rw": p_adj, "mean_diff": mean, "n": n},
                        index=diffs.columns)


def eval_tournament(P: pd.DataFrame, stress: pd.Series) -> dict:
    from src.regimes.evaluation import clark_west, diebold_mariano, model_confidence_set, qlike
    res: dict = {"vol": [], "mcs": {}, "rw": {}}
    for h in sorted(P["h"].unique()):
        g = P[P["h"] == h]
        y = g.pivot(index="date", columns="model", values="y")
        pv = g.pivot(index="date", columns="model", values="pred_var")
        pl = g.pivot(index="date", columns="model", values="pred_log")
        v = np.exp(y.iloc[:, 0])
        L = pd.DataFrame({m: qlike(v, pv[m]) for m in pv.columns}).dropna()
        lags = max(h, int(np.floor(4 * (len(L) / 100) ** (2 / 9))))
        periods = dict(PERIODS)
        periods["stres (DVOL > p80)"] = lambda d: d[stress.reindex(d.index).fillna(False).astype(bool).to_numpy()]
        periods["spokój"] = lambda d: d[~stress.reindex(d.index).fillna(False).astype(bool).to_numpy()]
        for pname, f in periods.items():
            Lp = f(L)
            for m in Lp.columns:
                if m == REF:
                    continue
                dm = diebold_mariano(Lp[m], Lp[REF], lags=lags)
                row = {"h": int(h), "okres": pname, "model": m, "n": int(len(Lp)),
                       "zmiana_qlike_pct": float(100 * (Lp[m].mean() / Lp[REF].mean() - 1)), "p_dm": dm["p"]}
                pair = [p for p in VOL_PAIRS if p[0] == m]
                if pair:
                    small = pair[0][1]
                    yy = f(y[[m]]).iloc[:, 0]
                    cw = clark_west(yy, f(pl[[small]]).iloc[:, 0], f(pl[[m]]).iloc[:, 0], lags=lags)
                    row["p_cw_vs_" + small] = cw["p"]
                    row["zmiana_vs_mniejszy_pct"] = float(100 * (Lp[m].mean() / Lp[small].mean() - 1))
                res["vol"].append(row)
        mcs = model_confidence_set(L, alpha=0.10, block=max(10, h))
        res["mcs"][str(h)] = mcs.reset_index().to_dict(orient="records")
        diffs = pd.DataFrame({label: L[a] - L[b] for a, b, label in VOL_PAIRS if a in L and b in L})
        res["rw"][str(h)] = romano_wolf(diffs, block=max(10, h)).reset_index(names="porównanie").to_dict(orient="records")
    return res


def eval_risk(stress: pd.Series) -> dict:
    from src.regimes.evaluation import diebold_mariano, fz0_loss
    D = pd.read_parquet(VAR_ES)
    D = D[D["date"] >= LONG_START]
    models = set(D["model"])
    L = {}
    for lv in LEVELS:
        L[lv] = pd.DataFrame({m: fz0_loss(g.set_index("date")["r"], g.set_index("date")[f"VaR{lv:g}"],
                                          g.set_index("date")[f"ES{lv:g}"], lv)
                              for m, g in D.groupby("model")}).dropna()
    # łączna strata: każdy poziom dzielony średnią stratą modelu odniesienia (bez przyszłości: stała
    # normalizacja nie zmienia rankingu w obrębie poziomu, wyrównuje wagi poziomów)
    joint = sum(L[lv] / L[lv][REF].mean() for lv in LEVELS) / len(LEVELS)
    out: dict = {"pairs": [], "rw": {}}
    periods = dict(PERIODS)
    periods["stres (DVOL > p80)"] = lambda d: d[stress.reindex(d.index).fillna(False).astype(bool).to_numpy()]
    periods["spokój"] = lambda d: d[~stress.reindex(d.index).fillna(False).astype(bool).to_numpy()]
    for a, b, label in RISK_PAIRS:
        if a not in models or b not in models:
            continue
        for lvname, LL in [("łącznie", joint)] + [(f"{lv:.1%}", L[lv]) for lv in LEVELS]:
            for pname, f in periods.items():
                X = f(LL)
                dm = diebold_mariano(X[a], X[b])
                out["pairs"].append({"porównanie": label, "poziom": lvname, "okres": pname, "n": int(len(X)),
                                     "zmiana_fz0_pct": float(100 * (X[a].mean() / X[b].mean() - 1)), "p_dm": dm["p"]})
    # Romano-Wolf: rodzina = wszystkie pary x poziomy (łączna strata osobno) w danym okresie
    for pname in ("2021–2026", "po ETF", "stres (DVOL > p80)"):
        f = periods[pname]
        fam = {}
        for a, b, label in RISK_PAIRS:
            if a in models and b in models:
                for lv in LEVELS:
                    fam[f"{label} | {lv:.1%}"] = f(L[lv])[a] - f(L[lv])[b]
        out["rw"][pname] = romano_wolf(pd.DataFrame(fam)).reset_index(names="porównanie").to_dict(orient="records")
        famj = {label: f(joint)[a] - f(joint)[b] for a, b, label in RISK_PAIRS if a in models and b in models}
        out["rw"][pname + " | łącznie"] = romano_wolf(pd.DataFrame(famj)).reset_index(names="porównanie").to_dict(orient="records")
    out["stress_share"] = float(stress.reindex(joint.index).fillna(False).astype(bool).mean())
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=4)
    ap.add_argument("--skip-tournament", action="store_true", help="użyj zapisanych preds_long.parquet")
    a = ap.parse_args()
    t0 = time.time()
    P = pd.read_parquet(PREDS_LONG) if a.skip_tournament and os.path.exists(PREDS_LONG) else tournament_long(a.jobs)
    stress = stress_flags(pd.DatetimeIndex(sorted(P["date"].unique())))
    res = {"tournament": eval_tournament(P, stress)}
    D_dates = pd.DatetimeIndex(sorted(pd.read_parquet(VAR_ES, columns=["date"])["date"].unique()))
    # w VaR/ES "date" to dzień prognozowany; stan stresu bierzemy z dnia poprzedniego (znany w chwili prognozy)
    stress_r = stress_flags(D_dates - pd.Timedelta(days=1))
    stress_r.index = D_dates
    res["risk"] = eval_risk(stress_r)
    res["meta"] = {"start": str(LONG_START.date()), "end": str(P["date"].max().date()),
                   "stress_rule": f"log DVOL(t) > rozszerzający kwantyl {STRESS_Q:.0%}",
                   "stress_share_tournament": float(stress.mean()),
                   "policzono": pd.Timestamp.now().isoformat(timespec="minutes")}
    with open(OUT_JSON, "w", encoding="utf-8") as fh:
        json.dump(res, fh, indent=1, ensure_ascii=False, default=float)
    print(f"Gotowe: {time.time() - t0:.0f} s -> {OUT_JSON}")


if __name__ == "__main__":
    main()
