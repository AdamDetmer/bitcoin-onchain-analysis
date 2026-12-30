"""Sprawdzenie odporności wyników src.risk.orderflow_risk oraz test połączenia dwóch czystych ulepszeń H8:
  1. HAR+ + warstwy (skala) + ogon L1 (dobór kary raz w roku wewnątrz próby uczącej) vs REF, HAR+ i H8.
  2. Rozbicie zaskakującego wyniku `ogon: mikro` w stresie (-4,49%, p=0,004) po pojedynczych cechach,
     latach oraz po odrzuceniu 5 najlepszych dni stresu (czy to nie artefakt kilku dni 2021–2022).
  3. Stabilność `H8 (ogon L1)` i `HAR+ + warstwy (ogon L1)` rok po roku, kalibracja przekroczeń oraz
     wynik po odrzuceniu 5 najlepszych dni.

Uruchomienie z katalogu głównego repo (CPU, ok. 30-45 s):
    python -m src.risk.orderflow_robustness [--jobs 6]
Wynik: data/processed/risk/orderflow_robustness.json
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
from scipy.stats import norm

import src.risk.var_es as V
from src.risk.anatomy import PERIODS
from src.risk.long_eval import ETF, LEVELS, stress_flags
from src.risk.orderflow_risk import (
    BTC_5M,
    MICRO_TAIL,
    _eval_pair,
    _joint_fz0,
    _run_model,
    orderflow_features,
)
from src.risk.placebo import _data, _losses
from src.risk.stronger_base import STRONG, intraday_features

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk", "orderflow_robustness.json")


def _drop_top_k_dm(la: pd.Series, lb: pd.Series, k: int = 5) -> dict:
    from src.regimes.evaluation import diebold_mariano
    j = pd.concat([la, lb], axis=1, keys=["a", "b"]).dropna()
    diff = j["b"] - j["a"]                      # >0 oznacza przewagę modelu a
    drop_idx = diff.nlargest(k).index
    j2 = j.drop(index=drop_idx)
    t = diebold_mariano(j2["a"], j2["b"])
    return {
        "n": int(len(j2)),
        "zmiana_pct": float(100.0 * (j2["a"].mean() / j2["b"].mean() - 1.0)),
        "t": float(t["DM"]),
        "p_jednostronne": float(norm.cdf(t["DM"])),
        "usuniete_daty": [str(d.date()) for d in drop_idx],
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    t0 = time.time()

    data = _data()
    X, groups, y1, rn, refits, ends = data
    X = X.copy()
    k5 = pd.read_parquet(BTC_5M, columns=["ts", "close", "volume_usdt", "trades"])
    S_feat = intraday_features(k5[["ts", "close"]]).reindex(X.index)
    for c in S_feat:
        X[c] = S_feat[c]
    X["q_x_har"] = X["q_d"] * X["har_d"]
    M_feat = orderflow_features(k5).reindex(X.index)
    for c in MICRO_TAIL:
        X[c] = M_feat[c]

    base = groups["har"] + groups["rynek"]
    strong = base + STRONG
    core = list(V.CORE)

    specs = [
        ("REF", base, "ols", None, False),
        ("HAR+", strong, "ols", None, False),
        ("H8", base + core, "ols", core, False),
        ("H8_L1", base + core, "ols", core, True),
        ("HAR+_H8", strong + core, "ols", core, False),
        ("HAR+_H8_L1", strong + core, "ols", core, True),
        ("mikro_all", base, "ols", MICRO_TAIL, False),
        ("mikro_avg_sz_z", base, "ols", ["avg_sz_z"], False),
        ("mikro_sz_asym_w", base, "ols", ["sz_asym_w"], False),
        ("mikro_down_vol_w", base, "ols", ["down_vol_w"], False),
    ]

    results = Parallel(n_jobs=a.jobs)(
        delayed(_run_model)(X, y1, rn, refits, ends, name, sc, sk, tc, tl1)
        for name, sc, sk, tc, tl1 in specs
    )
    all_df = pd.concat([r[0] for r in results], ignore_index=True)
    alpha_logs = {spec[0]: r[1] for spec, r in zip(specs, results) if r[1]}
    L = _losses(all_df)

    stress = stress_flags(pd.date_range(V.OOS_START, X.index.max(), freq="D"))
    per_map = dict(PERIODS)
    per_map["stres"] = lambda i: stress.reindex(i).fillna(False).astype(bool).to_numpy()
    per_map["spokoj"] = lambda i: ~stress.reindex(i).fillna(False).astype(bool).to_numpy()

    pairs = [
        ("HAR+_H8_L1 vs REF", "HAR+_H8_L1", "REF"),
        ("HAR+_H8_L1 vs HAR+", "HAR+_H8_L1", "HAR+"),
        ("HAR+_H8_L1 vs H8", "HAR+_H8_L1", "H8"),
        ("HAR+_H8_L1 vs H8_L1", "HAR+_H8_L1", "H8_L1"),
        ("HAR+_H8_L1 vs HAR+_H8", "HAR+_H8_L1", "HAR+_H8"),
        ("H8_L1 vs REF", "H8_L1", "REF"),
        ("H8_L1 vs H8", "H8_L1", "H8"),
        ("HAR+_H8 vs H8", "HAR+_H8", "H8"),
        ("mikro_all vs REF", "mikro_all", "REF"),
        ("mikro_avg_sz_z vs REF", "mikro_avg_sz_z", "REF"),
        ("mikro_sz_asym_w vs REF", "mikro_sz_asym_w", "REF"),
        ("mikro_down_vol_w vs REF", "mikro_down_vol_w", "REF"),
    ]

    rows = []
    for per in ("2021–2026", "przed ETF", "po ETF", "test 2025–2026", "stres", "spokoj"):
        for lbl, m, b in pairs:
            la, lb = _joint_fz0(L, m, b, per_map[per])
            rows.append(_eval_pair(la, lb, per, m, b, "FZ0", lbl))

    # Rok po roku
    yr_rows = []
    years = sorted(pd.DatetimeIndex(all_df["date"]).year.unique())
    for yr in years:
        when_y = lambda i, y=yr: (pd.DatetimeIndex(i).year == y)
        for lbl, m, b in [
            ("H8 vs REF", "H8", "REF"),
            ("H8_L1 vs REF", "H8_L1", "REF"),
            ("HAR+_H8_L1 vs REF", "HAR+_H8_L1", "REF"),
            ("HAR+_H8_L1 vs HAR+", "HAR+_H8_L1", "HAR+"),
            ("mikro_all vs REF", "mikro_all", "REF"),
            ("mikro_avg_sz_z vs REF", "mikro_avg_sz_z", "REF"),
            ("mikro_sz_asym_w vs REF", "mikro_sz_asym_w", "REF"),
            ("mikro_down_vol_w vs REF", "mikro_down_vol_w", "REF"),
        ]:
            la, lb = _joint_fz0(L, m, b, when_y)
            yr_rows.append({"rok": int(yr), "test": lbl, "n": int(len(la)), "zmiana_pct": float(100.0 * (la.mean() / lb.mean() - 1.0))})

    # Test po odrzuceniu 5 najlepszych dni
    drop5 = {}
    for per, lbl, m, b in [
        ("2021–2026", "HAR+_H8_L1 vs REF", "HAR+_H8_L1", "REF"),
        ("po ETF", "HAR+_H8_L1 vs REF", "HAR+_H8_L1", "REF"),
        ("2021–2026", "HAR+_H8_L1 vs H8", "HAR+_H8_L1", "H8"),
        ("po ETF", "H8_L1 vs REF", "H8_L1", "REF"),
        ("stres", "H8_L1 vs H8", "H8_L1", "H8"),
        ("stres", "HAR+_H8_L1 vs H8", "HAR+_H8_L1", "H8"),
        ("stres", "mikro_all vs REF", "mikro_all", "REF"),
        ("stres", "mikro_avg_sz_z vs REF", "mikro_avg_sz_z", "REF"),
        ("stres", "mikro_sz_asym_w vs REF", "mikro_sz_asym_w", "REF"),
        ("stres", "mikro_down_vol_w vs REF", "mikro_down_vol_w", "REF"),
    ]:
        la, lb = _joint_fz0(L, m, b, per_map[per])
        drop5[f"{lbl} ({per})"] = _drop_top_k_dm(la, lb, k=5)

    # Kalibracja przekroczeń VaR (Kupiec)
    from src.regimes.evaluation import kupiec
    cov = []
    for m in ("REF", "HAR+", "H8", "H8_L1", "HAR+_H8_L1", "mikro_all"):
        g = all_df[all_df["model"] == m].set_index("date").sort_index()
        for per in ("2021–2026", "po ETF"):
            gp = g[per_map[per](g.index)]
            for lv in LEVELS:
                h = (gp["r"] <= gp[f"VaR{lv:g}"]).to_numpy()
                cov.append({
                    "model": m, "okres": per, "poziom": lv,
                    "przekroczenia_pct": float(100.0 * h.mean()),
                    "p_kupiec": float(kupiec(h, lv)),
                })

    pd.set_option("display.width", 240)
    R = pd.DataFrame(rows)
    R["wynik"] = [f"{z:+.2f}% (p={p:.3f})" for z, p in zip(R["zmiana_pct"], R["p_jednostronne"])]
    print("\n=== FZ0: połączenie HAR+ + L1 oraz rozbicie mikro ===")
    print(R.pivot_table(index="test", columns="okres", values="wynik", aggfunc="first", sort=False)[
        ["2021–2026", "przed ETF", "po ETF", "test 2025–2026", "stres", "spokoj"]
    ].to_string())

    print("\n=== Rok po roku (zmiana FZ0 %) ===")
    Y = pd.DataFrame(yr_rows)
    print(Y.pivot_table(index="test", columns="rok", values="zmiana_pct", sort=False).round(2).to_string())

    print("\n=== Po odrzuceniu 5 najlepszych dni ===")
    print(pd.DataFrame(drop5).T[["n", "zmiana_pct", "p_jednostronne", "usuniete_daty"]].round(3).to_string())

    print("\n=== Przekroczenia VaR % (p Kupca) ===")
    C = pd.DataFrame(cov)
    C["wynik"] = [f"{a:.2f}% (p={p:.2f})" for a, p in zip(C["przekroczenia_pct"], C["p_kupiec"])]
    print(C.pivot_table(index="model", columns=["okres", "poziom"], values="wynik", aggfunc="first", sort=False).to_string())

    # Zapis JSON
    payload = {
        "tests": rows,
        "by_year": yr_rows,
        "drop_top5": drop5,
        "coverage": cov,
        "alphas": {
            k: {c: pd.DataFrame(v)[c].value_counts().sort_index().to_dict() for c in pd.DataFrame(v).columns if c.startswith("a_")}
            for k, v in alpha_logs.items() if v
        },
        "elapsed_s": float(time.time() - t0),
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=1, default=float)
    print(f"\nGotowe w {time.time() - t0:.1f} s -> {OUT}")


if __name__ == "__main__":
    main()
