"""Turniej modeli prognozujących zmienność BTC: uczenie do końca 2024, test 01.2025 - dziś.

Scenariusze:
    A "stały"     - każdy model uczony raz na danych 02.2018-12.2024 (XGBoost strojony na 2024
                    jako zbiorze walidacyjnym), potem prognozuje cały okres testowy bez zmian,
    B "kroczący"  - model uczony ponownie na początku każdego miesiąca testu na wszystkich danych
                    dostępnych do tego dnia (hiperparametry XGBoost z A).
Przy uczeniu usuwamy obserwacje, których okno celu (t+1 ... t+h) sięga poza koniec próby uczącej -
inaczej przy h = 30 model widziałby fragment okresu testowego.

Modele: naiwny, HAR, HAR z grupami zmiennych (OLS), Elastic Net i XGBoost na wszystkich zmiennych,
XGBoost bez naszych warstw, GARCH-t (h = 1, 7, 30), MS(2)-GARCH-t i MS(2)-GARCH-t z rozrzutem
w przejściach (h = 1). Do tego cel kontrolny - kierunek zwrotu w 7 dni (logit, XGBoost).

Uruchomienie z katalogu głównego repo:
    python -m src.forecast.run [--jobs 4]
Wynik: data/processed/forecast/
"""
import argparse
import json
import os
import time
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

from src.forecast.features import HORIZONS, build
from src.forecast.models import ENet, Logit, Naive, OLS, XGB, XGBClass

warnings.filterwarnings("ignore")

OUT = os.path.join("data", "processed", "forecast")
TRAIN_END = pd.Timestamp("2024-12-31")
VAL_START = pd.Timestamp("2024-01-01")
TEST_START = pd.Timestamp("2025-01-01")
NAIVE_COL = {1: "har_d", 7: "har_w", 30: "har_m"}


def specs(groups: dict, xgb_params: dict | None = None, h: int | None = None) -> dict:
    har, rynek, uwaga = groups["har"], groups["rynek"], groups["uwaga"]
    # 3 indeksy + rozrzut; różnice (tłum - wieloryby itd.) są liniowymi kombinacjami indeksów, więc w OLS
    # dawałyby nieidentyfikowalne współczynniki (Elastic Net i XGBoost dostają pełny zestaw)
    core = ["tlum", "wieloryby", "instytucje", "div_rozrzut"]
    everything = har + rynek + groups["warstwy"] + uwaga
    xp = (xgb_params or {}).get
    return {
        "Naiwny": lambda: Naive(NAIVE_COL[h]),
        "HAR": lambda: OLS(har),
        "HAR + rynek": lambda: OLS(har + rynek),
        "HAR + warstwy": lambda: OLS(har + core),
        "HAR + rynek + warstwy": lambda: OLS(har + rynek + core),
        "HAR + rynek + uwaga": lambda: OLS(har + rynek + uwaga),
        "HAR + rynek + warstwy + Baa": lambda: OLS(har + rynek + core + groups["makro"]),
        "Elastic Net: wszystko": lambda: ENet(everything),
        "XGBoost: HAR + rynek": lambda: XGB(har + rynek, params=xp(f"XGBoost: HAR + rynek|{h}")),
        "XGBoost: wszystko": lambda: XGB(everything, params=xp(f"XGBoost: wszystko|{h}")),
    }


def _frame(model, X, y, name, h, scheme):
    return pd.DataFrame({"date": X.index, "h": h, "scheme": scheme, "model": name, "y": y,
                         "pred_log": model.predict(X), "pred_var": model.predict_var(X)})


# --- modele statystyczne / ML ------------------------------------------------------------------

def scheme_a(X, T, groups):
    preds, params, extras = [], {}, {}
    for h in HORIZONS:
        d = X.join(T[f"y{h}"]).dropna(subset=[f"y{h}"])
        y = d.pop(f"y{h}")
        train = d.index <= TRAIN_END - pd.Timedelta(days=h)
        fit_tr = d.index <= VAL_START - pd.Timedelta(days=h + 1)
        val = (d.index >= VAL_START) & train
        test = d.index >= TEST_START
        for name, make in specs(groups, h=h).items():
            m = make()
            if isinstance(m, XGB):
                m.fit(d[fit_tr], y[fit_tr].to_numpy(), d[val], y[val].to_numpy())
                params[f"{name}|{h}"] = m.params
            else:
                m.fit(d[train], y[train].to_numpy())
            preds.append(_frame(m, d[test], y[test].to_numpy(), name, h, "A"))
            if name == "XGBoost: wszystko":
                extras[f"shap_{h}"] = m.contributions(d[test])
            if name in ("HAR + rynek + warstwy", "Elastic Net: wszystko"):
                extras[f"coef_{name}_{h}"] = m.coef
        print(f"  A h={h}: {test.sum()} dni testu")
    return preds, params, extras


def _b_step(X, T, groups, params, R, R_next):
    out = []
    for h in HORIZONS:
        d = X.join(T[f"y{h}"]).dropna(subset=[f"y{h}"])
        y = d.pop(f"y{h}")
        train = d.index <= R - pd.Timedelta(days=h + 1)
        test = (d.index >= R) & (d.index < R_next)
        if not test.any():
            continue
        for name, make in specs(groups, params, h).items():
            m = make().fit(d[train], y[train].to_numpy())
            out.append(_frame(m, d[test], y[test].to_numpy(), name, h, "B"))
    return out


def scheme_b(X, T, groups, params, jobs):
    refits = list(pd.date_range(TEST_START, X.index.max(), freq="MS"))
    ends = refits[1:] + [X.index.max() + pd.Timedelta(days=1)]
    parts = Parallel(n_jobs=jobs, verbose=0)(delayed(_b_step)(X, T, groups, params, R, Rn) for R, Rn in zip(refits, ends))
    print(f"  B: {len(refits)} miesięcy")
    return [f for p in parts for f in p]


# --- modele GARCH z silnika reżimów ------------------------------------------------------------

GARCH_SPECS = {"GARCH-t": (1, []), "MS(2)-GARCH-t": (2, []), "MS(2)-GARCH-t + rozrzut (TVTP)": (2, ["div_rozrzut"])}


def _garch_fit_predict(r, z, v, R, R_next, scheme):
    """Szacuje modele na danych do R-1, prognozuje dni [R, R_next). Prognoza dla celu z dnia t
    (wariancja dnia t+1 lub średnia t+1..t+h) = wariancja warunkowa filtru dla dnia t+1.
    Kalibracja (jak smearing w modelach log): skala = średnia v / prognoza na próbie uczącej."""
    from src.regimes.markov import MarkovSwitching, forecast
    tr = r.index < R
    m = r[tr].mean()
    rows = []
    for name, (k, zc) in GARCH_SPECS.items():
        spec = MarkovSwitching(k, "garch", "t", mean=False, n_z=len(zc))
        res = spec.fit(r[tr] - m, z.loc[tr, zc] if zc else None, n_starts=3, hessian=False)
        f = forecast(spec, res, r[r.index < R_next] - m, z.loc[r.index < R_next, zc] if zc else None)
        nxt = f["var"].shift(-1)                                     # wariancja na t+1, znana w t
        hs = HORIZONS if k == 1 else (1,)
        for h in hs:
            if h == 1:
                pv = nxt
            else:                                                    # GARCH(1,1): prognoza wielookresowa
                om, pers = res.params.loc[0, "omega"], res.params.loc[0, "persistence"]
                s2 = om / (1 - pers)
                pv = s2 + (nxt - s2) * (1 - pers ** h) / (h * (1 - pers))
            fut = v[::-1].rolling(h, min_periods=h).mean()[::-1].shift(-1)
            both = pd.concat([pv.rename("p"), fut.rename("v")], axis=1).dropna()
            cal = both.loc[both.index < R - pd.Timedelta(days=h)]
            scale = float((cal["v"] / cal["p"]).mean())
            shift = float((np.log(cal["v"]) - np.log(cal["p"])).mean())
            te = both[(both.index >= R) & (both.index < R_next)]
            rows.append(pd.DataFrame({"date": te.index, "h": h, "scheme": scheme, "model": name, "y": np.log(te["v"]),
                                      "pred_log": np.log(te["p"]) + shift, "pred_var": te["p"] * scale}))
    return rows


def garch_all(jobs):
    from src.divergence.index import build_index
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
    p = panel.set_index("date")
    z = build_index(panel).set_index("date")[["div_rozrzut"]]
    r = (100 * p["log_return"]).loc["2018-02-01":]
    z = z.reindex(r.index).ffill()
    v = ((100 * p["rv"]) ** 2).reindex(r.index)
    refits = list(pd.date_range(TEST_START, r.index.max(), freq="MS"))
    ends = refits[1:] + [r.index.max() + pd.Timedelta(days=1)]
    tasks = [(TEST_START, r.index.max() + pd.Timedelta(days=1), "A")] + [(R, Rn, "B") for R, Rn in zip(refits, ends)]
    parts = Parallel(n_jobs=jobs, verbose=0)(delayed(_garch_fit_predict)(r, z, v, R, Rn, s) for R, Rn, s in tasks)
    print(f"  GARCH: {len(tasks)} estymacji")
    return [f for p in parts for f in p]


# --- cel kontrolny: kierunek ------------------------------------------------------------------

def direction(X, T, groups):
    from sklearn.metrics import accuracy_score, roc_auc_score
    d = X.join(T["dir7"]).dropna(subset=["dir7"])
    y = d.pop("dir7")
    train, test = d.index <= TRAIN_END - pd.Timedelta(days=7), d.index >= TEST_START
    everything = sum(groups.values(), [])
    rows, probs = [], {}
    base = float(y[train].mean())
    rows.append({"model": "zawsze 'wzrost' (częstość z nauki)", "AUC": 0.5,
                 "trafność": accuracy_score(y[test], np.full(test.sum(), float(base > 0.5)))})
    for name, m in {"Logit: wszystko": Logit(everything), "XGBoost: wszystko": XGBClass(everything),
                    "Logit: tylko warstwy": Logit(groups["warstwy"])}.items():
        m.fit(d[train], y[train].to_numpy())
        pr = m.predict_proba(d[test])
        probs[name] = pr
        rows.append({"model": name, "AUC": roc_auc_score(y[test], pr), "trafność": accuracy_score(y[test], pr > 0.5)})
    out = pd.DataFrame(rows)
    out["udział wzrostów w teście"] = float(y[test].mean())
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=4)
    ap.add_argument("--skip-garch", action="store_true")
    a = ap.parse_args()
    os.makedirs(OUT, exist_ok=True)
    t0 = time.time()
    X, groups, T = build()
    print(f"Zmienne: {X.shape[1]} ({', '.join(f'{k}: {len(v)}' for k, v in groups.items())}); dni: {len(X)}")
    preds, params, extras = scheme_a(X, T, groups)
    json.dump(params, open(os.path.join(OUT, "xgb_params.json"), "w"), indent=1)
    for k, v in extras.items():
        (v.to_frame("coef") if isinstance(v, pd.Series) else v).to_parquet(os.path.join(OUT, f"{k.replace(' ', '_').replace(':', '').replace('+', 'plus')}.parquet"))
    preds += scheme_b(X, T, groups, params, a.jobs)
    print(f"  modele statystyczne i ML: {time.time() - t0:.0f} s")
    if not a.skip_garch:
        preds += garch_all(max(a.jobs * 3, 1))
    elif os.path.exists(os.path.join(OUT, "preds.parquet")):      # GARCH nie zależy od zmiennych - zachowaj
        old = pd.read_parquet(os.path.join(OUT, "preds.parquet"))
        preds.append(old[old["model"].isin(GARCH_SPECS)])
        print("  GARCH: zachowane poprzednie prognozy")
    pd.concat(preds, ignore_index=True).to_parquet(os.path.join(OUT, "preds.parquet"))
    direction(X, T, groups).to_csv(os.path.join(OUT, "direction.csv"), index=False)
    json.dump({"groups": groups, "train_end": str(TRAIN_END.date()), "test_start": str(TEST_START.date()),
               "test_end": str(X.index.max().date()), "policzono": pd.Timestamp.now().isoformat(timespec="minutes")},
              open(os.path.join(OUT, "meta.json"), "w"), indent=1)
    print(f"Gotowe: {time.time() - t0:.0f} s -> {OUT}")


if __name__ == "__main__":
    main()
