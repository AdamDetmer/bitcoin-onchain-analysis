"""Czy wnioski zależą od ziarna losowania (pomysł IV-24): 20 ziaren dla XGBoost, lasów kwantylowych i LSTM.

  xgb    - turniej zmienności, scenariusz A (uczenie do końca 2024, test od 01.2025), h = 1, 7, 30, parametry z turnieju: XGBoost na wszystkich
           zmiennych i XGBoost na HAR + rynek; miara QLIKE względem HAR + rynek (OLS);
  forest - VaR/ES po 11.01.2024: las kwantylowy i las na standaryzowanych zwrotach, z warstwami i bez; łączna strata FZ0 względem HAR + rynek;
  lstm   - turniej, scenariusz A: 20 pojedynczych sieci zamiast średniej z 5, z tą samą procedurą doboru liczby epok (GPU).

USTALONE PRZED URUCHOMIENIEM (24.12.2026): wniosek z pracy (znak różnicy) jest odporny, gdy powtarza się w co najmniej 18 z 20 ziaren.
Sprawdzane wnioski: warstwy i teksty nie poprawiają XGBoost ani lasów; żaden z tych modeli nie jest lepszy od HAR + rynek w swoim teście.

Uruchomienie z katalogu głównego repo:
    python -m src.risk.seed_check --part xgb [--jobs 6]
    python -m src.risk.seed_check --part forest [--jobs 6]
    python -m src.risk.seed_check --part lstm                   # GPU
Wynik: data/processed/risk/seeds_<część>.parquet, podsumowanie w seeds.json
"""
from __future__ import annotations

import argparse
import json
import os
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk")
N = 20
REF = "HAR + rynek"


def qlike(y_log: np.ndarray, var: np.ndarray) -> float:
    e = np.exp(y_log) / var
    return float((e - np.log(e) - 1).mean())


def xgb_one(seed: int, h: int, params: dict) -> list[dict]:
    from src.forecast.features import build
    from src.forecast.models import OLS, XGB
    from src.forecast.run import TEST_START, TRAIN_END
    X, g, T = build()
    y = T[f"y{h}"]
    tr = (X.index <= TRAIN_END - pd.Timedelta(days=h)) & y.notna().to_numpy()
    te = (X.index >= TEST_START) & y.notna().to_numpy()
    har = g["har"] + g["rynek"]
    base = qlike(y[te].to_numpy(), OLS(har).fit(X[tr], y[tr].to_numpy()).predict_var(X[te]))
    rows = []
    for name, cols in (("XGBoost: HAR + rynek", har), ("XGBoost: wszystko", har + g["warstwy"] + g["uwaga"])):
        m = XGB(cols, params=dict(params[f"{name}|{h}"]) | {"n_jobs": 1}, seed=seed).fit(X[tr], y[tr].to_numpy())
        rows.append({"model": name, "h": h, "seed": seed, "zmiana_pct": 100 * (qlike(y[te].to_numpy(), m.predict_var(X[te])) / base - 1)})
    return rows


def forest_month(data, R, Rn, seeds) -> pd.DataFrame:
    from src.forecast.models import OLS
    from src.risk.literature import CORE, _ordered, forest_quantiles
    from src.risk.var_es import _rows
    X, groups, y1, _, rn, _, _, _ = data
    i = X.index
    train = np.asarray(i <= R - pd.Timedelta(days=2)) & np.isfinite(rn.to_numpy())
    seg = np.asarray((i >= R - pd.Timedelta(days=1)) & (i <= Rn - pd.Timedelta(days=2)))
    base, full, y = groups["har"] + groups["rynek"], groups["har"] + groups["rynek"] + CORE, rn.to_numpy()
    Z = ((X[full] - X.loc[train, full].mean()) / X.loc[train, full].std().replace(0, 1)).fillna(0)
    ok = train & y1.notna().to_numpy()
    s = np.sqrt(OLS(base).fit(X[ok], y1[ok].to_numpy()).predict_var(X))
    out = []
    for sd in seeds:
        for cols, suf in ((base, ""), (full, " + warstwy")):
            F = Z[cols].to_numpy()
            for name, a in (("Las kwantylowy", None), ("Las na z", s)):
                V, E = forest_quantiles(F[train], y[train] / (1 if a is None else a[train]), F[seg], 100000 * (sd + 1) + R.year * 100 + R.month)
                k = 1 if a is None else a[seg]
                V, E = _ordered({q: v * k for q, v in V.items()}, {q: v * k for q, v in E.items()})
                out.append(_rows(i[seg] + pd.Timedelta(days=1), name + suf, y[seg], np.nan, V, E).assign(seed=sd))
    return pd.concat(out)


def forest(jobs: int) -> pd.DataFrame:
    from src.risk.literature import data
    from src.risk.long_eval import LEVELS, VAR_ES
    from src.risk.placebo import _losses
    D = data()
    months = [(R, Rn) for R, Rn in zip(D[6], D[7]) if Rn > pd.Timestamp("2024-01-11")]
    from src.risk.seed_check import forest_month as f
    P = pd.concat(Parallel(n_jobs=jobs)(delayed(f)(D, R, Rn, b) for R, Rn in months for b in np.array_split(np.arange(N), 4)))
    P = P[(P["date"] >= "2024-01-11")].dropna(subset=["r"])
    old = pd.read_parquet(VAR_ES)
    ref = {lv: s[REF].dropna() for lv, s in _losses(old[(old["model"] == REF) & (old["date"] >= "2024-01-11")]).items()}
    rows = []
    for sd, g in P.groupby("seed"):
        L = {lv: l.join(ref[lv].rename(REF), how="inner").dropna() for lv, l in _losses(g).items()}
        J = sum(l / l[REF].mean() for l in L.values()) / len(LEVELS)
        rows += [{"model": m, "h": 1, "seed": int(sd), "zmiana_pct": 100 * (J[m].mean() - 1)} for m in J if m != REF]
    return pd.DataFrame(rows)


def lstm() -> pd.DataFrame:
    import src.forecast.deep as deep
    from src.forecast.features import HORIZONS, build
    from src.forecast.models import OLS
    from src.forecast.run import TEST_START, TRAIN_END, VAL_START
    X, g, T = build()
    dates, Y = X.index, T[deep.YCOLS].reindex(X.index)
    Yv, har = Y.to_numpy(dtype=np.float32), g["har"] + g["rynek"]
    fit = np.where(dates < VAL_START)[0]
    val = np.where((dates >= VAL_START) & (dates <= TRAIN_END))[0]
    tr, te = np.where(dates <= TRAIN_END)[0], np.where(dates >= TEST_START)[0]
    M = deep._mask(dates, Y, TRAIN_END)
    Mf = M.copy()
    Mf[fit] = deep._mask(dates, Y, VAL_START - pd.Timedelta(days=1))[fit]
    rows = []
    for name, cols in (("LSTM: HAR + rynek", har), ("LSTM: wszystko", sum(g.values(), []))):
        mu, sd = X.loc[dates <= TRAIN_END, cols].mean(), X.loc[dates <= TRAIN_END, cols].std().replace(0, 1).fillna(1)
        W = deep._windows(((X[cols] - mu) / sd).fillna(0).clip(-10, 10).to_numpy())
        for s in range(100, 100 + N):                                            # inne ziarna niż pięć z turnieju
            _, ep = deep._train(W, Yv, Mf, fit, s, val=(val, M[val]))
            net, _ = deep._train(W, Yv, M, tr, s, epochs=max(ep, 5))
            a, b = deep._predict(net, W, tr), deep._predict(net, W, te)
            for j, h in enumerate(HORIZONS):
                ok, k = M[tr][:, j] > 0, ~np.isnan(Yv[te, j])
                var = np.exp(b[k, j]) * np.mean(np.exp(Yv[tr][ok, j] - a[ok, j]))
                y = T[f"y{h}"]
                t0 = (dates <= TRAIN_END - pd.Timedelta(days=h)) & y.notna().to_numpy()
                base = OLS(har).fit(X[t0], y[t0].to_numpy()).predict_var(X.iloc[te[k]])
                rows.append({"model": name, "h": h, "seed": s, "zmiana_pct": 100 * (qlike(Yv[te][k, j], var) / qlike(Yv[te][k, j], base) - 1)})
        print(f"  {name}: {N} ziaren", flush=True)
    return pd.DataFrame(rows)


def summarize() -> None:
    parts = [pd.read_parquet(p).assign(czesc=c) for c in ("xgb", "forest", "lstm") for p in [os.path.join(OUT, f"seeds_{c}.parquet")] if os.path.exists(p)]
    D = pd.concat(parts)
    S = D.groupby(["czesc", "model", "h"])["zmiana_pct"].agg(["min", "median", "max", "std", lambda x: int((x > 0).sum())]).rename(columns={"<lambda_0>": "gorszy_od_HAR_rynek"}).reset_index()
    rows = []
    for a, b in (("XGBoost: wszystko", "XGBoost: HAR + rynek"), ("Las kwantylowy + warstwy", "Las kwantylowy"), ("Las na z + warstwy", "Las na z"), ("LSTM: wszystko", "LSTM: HAR + rynek")):
        W = D[D["model"].isin([a, b])].pivot_table(index=["h", "seed"], columns="model", values="zmiana_pct")
        if a in W:
            for h, d in (W[a] - W[b]).groupby("h"):
                rows.append({"porownanie": f"{a} vs {b}", "h": int(h), "mediana_pkt": float(d.median()), "min": float(d.min()), "max": float(d.max()), "ziarna_gorsze": int((d > 0).sum())})
    pd.set_option("display.width", 200)
    print(S.round(2).to_string(index=False)); print(pd.DataFrame(rows).round(2).to_string(index=False))
    json.dump({"modele": S.to_dict("records"), "dodane_dane": rows}, open(os.path.join(OUT, "seeds.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


def main() -> None:
    from src.risk.seed_check import xgb_one as one
    ap = argparse.ArgumentParser()
    ap.add_argument("--part", choices=["xgb", "forest", "lstm"], required=True)
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    if a.part == "xgb":
        params = json.load(open("data/processed/forecast/xgb_params.json", encoding="utf-8"))
        D = pd.DataFrame([r for p in Parallel(n_jobs=a.jobs)(delayed(one)(s, h, params) for h in (1, 7, 30) for s in range(N)) for r in p])
    else:
        D = forest(a.jobs) if a.part == "forest" else lstm()
    D.to_parquet(os.path.join(OUT, f"seeds_{a.part}.parquet"), index=False)
    summarize()


if __name__ == "__main__":
    main()
