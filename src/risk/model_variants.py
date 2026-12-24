"""H8 - cztery sprawdzenia z drugiej listy pomysłów (pomysly_i_notatki_2.md, pkt 1, 2, 4 i 35b).

USTALONE PRZED URUCHOMIENIEM (24.12.2026). Wspólnie: łączna strata FZ0 (1%, 2,5%, 5%), DM jednostronny, uczenie co miesiąc od 01.2021.

  prawy (pkt 4)      - prawy ogon: ta sama procedura na zwrocie ze zmienionym znakiem, czyli ryzyko pozycji krótkiej.
                       Test główny: H8 vs HAR + rynek po ETF-ach, p < 0,05. Pomocniczo: czy zysk różni się od zysku w lewym ogonie (dwustronnie).
  laczny (pkt 1)     - VaR i ES uczone razem: kwantyle i ES to wspólne przesunięcie exp(beta * warstwy), a w dniach stresu (DVOL powyżej 80.
                       percentyla wcześniejszej historii) wpływ warstw mnożony przez uczoną wagę 1 - delta, delta w [0, 1]. Minimalizowana wygładzona
                       strata FZ0 z karą L2; karę wybiera co rok ostatnie 365 dni próby uczącej z {0; 0,01; 0,1; 1}.
                       Test główny: vs HAR + rynek, 2021-2026 (stres był prawie wyłącznie przed ETF-ami), p < 0,05. Pomocniczo: vs H8, dni stresu.
  stablecoiny (pkt 2) - kurs USDT wyjęty z premii Coinbase i dodany jako osobny czynnik.
                       Test główny: "premia bez USDT + kurs USDT osobno" vs H8 po ETF-ach, p < 0,05. Pomocniczo: |odchylenie| USDT i zmiana podaży
                       stablecoinów dodane do H8 (Holm na dwa).
  dvol (pkt 35b)     - indeks strachu sprzed 03.2021 odtworzono z cen opcji i przeskalowano regresją na danych PÓŹNIEJSZYCH, więc skala zna
                       przyszłość. Tu wersja bez przeskalowania, w obu modelach. Przeciek uznajemy za nieszkodliwy, gdy H8 po ETF-ach nadal
                       ma p < 0,05 i zmienia się o mniej niż 0,5 pkt proc.

Uruchomienie z katalogu głównego repo (CPU, ok. 2-5 min):
    python -m src.risk.model_variants [--jobs 8]
Wynik: data/processed/risk/model_variants.json
"""
from __future__ import annotations

import argparse
import json
import os

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

import src.risk.var_es as V
from src.risk.anatomy import PERIODS, forecasts, joint
from src.risk.long_eval import LEVELS, REF, stress_flags
from src.risk.placebo import SCALE, TAIL, _data, _losses

OUT = os.path.join("data", "processed", "risk", "model_variants.json")
JOINT, PEN = "VaR i ES uczone razem", (0.0, 0.01, 0.1, 1.0)


def base(data) -> pd.DataFrame:
    """Prognozy HAR + rynek policzone od nowa (potrzebne, gdy zmienia się zwrot albo wejście)."""
    from src.forecast.models import OLS
    X, groups, y1, rn, refits, ends = data
    old = V._vol_specs, V.TAIL_MODELS
    V._vol_specs, V.TAIL_MODELS = (lambda g: {REF: lambda: OLS(g["har"] + g["rynek"])}), {}
    try:
        D = pd.concat([f for R, Rn in zip(refits, ends) for f in V._vol_step(X, groups, y1, rn, R, Rn)])
    finally:
        V._vol_specs, V.TAIL_MODELS = old
    return D.dropna(subset=["r"])


def h8(data) -> pd.DataFrame:
    return forecasts(data[0][list(V.CORE)], list(V.CORE), data)


# --- VaR i ES uczone razem ------------------------------------------------------------------------

def _fz(theta, F, D, z, q0, k, pen):
    """Wygładzona strata FZ0 na standaryzowanych zwrotach; theta = [3 poziomy VaR, 3 poziomy ES/VaR, beta (k), delta]."""
    b = theta[6:6 + k]
    s = F @ b * (1 - theta[-1] * D)
    tot = 0.0
    for i, lv in enumerate(LEVELS):
        v = q0[i] * np.exp(np.clip(theta[i] + s, -0.7, 0.7))
        e = v * (1 + np.exp(theta[3 + i]))
        hit = 1 / (1 + np.exp(np.clip((z - v) / 0.05, -50, 50)))
        tot += np.mean(-hit * (v - z) / (lv * e) + v / e + np.log(-e) - 1)
    return tot / 3 + pen * float(b @ b)


def _fit(F, D, z, pen):
    from scipy.optimize import minimize
    q0 = np.quantile(z, LEVELS)
    es = np.array([z[z <= q].mean() for q in q0])
    k = F.shape[1]
    x0 = np.r_[np.zeros(3), np.log(es / q0 - 1), np.zeros(k), 0.5]
    r = minimize(_fz, x0, args=(F, D, z, q0, k, pen), method="L-BFGS-B", bounds=[(-0.7, 0.7)] * 3 + [(-4, 2)] * 3 + [(-0.5, 0.5)] * k + [(0, 1)])
    return r.x, q0


def _predict(theta, q0, F, D):
    s = F @ theta[6:-1] * (1 - theta[-1] * D)
    Q = np.sort(np.column_stack([q0[i] * np.exp(np.clip(theta[i] + s, -0.7, 0.7)) for i in range(3)]), axis=1)
    return Q, np.sort(Q * (1 + np.exp(theta[3:6])), axis=1)


def _joint_step(data, S, R, Rn, pen):
    from src.forecast.models import OLS
    X, groups, y1, rn, *_ = data
    core, idx = list(V.CORE), X.index
    tr, seg = idx <= R - pd.Timedelta(days=2), (idx >= R - pd.Timedelta(days=1)) & (idx <= Rn - pd.Timedelta(days=2))
    ok = tr & y1.notna().to_numpy()
    m = OLS(groups["har"] + groups["rynek"] + core).fit(X[ok], y1[ok].to_numpy())
    s_tr, sig = np.sqrt(m.predict_var(X[tr])), np.sqrt(m.predict_var(X[seg]))
    mu, sd = X.loc[tr, core].mean(), X.loc[tr, core].std()
    F = ((X[core] - mu) / sd).fillna(0).to_numpy()
    z = (rn[tr] / s_tr).to_numpy()
    keep = np.isfinite(z)
    Ftr, Dtr, z = F[tr][keep], S[tr][keep], z[keep]
    if pen is None:                                                                # wybór kary: ostatnie 365 dni próby uczącej
        def val(p):
            th, q0 = _fit(Ftr[:-365], Dtr[:-365], z[:-365], p)
            return _fz(np.r_[th], Ftr[-365:], Dtr[-365:], z[-365:], q0, Ftr.shape[1], 0.0)
        return min(PEN, key=val)
    th, q0 = _fit(Ftr, Dtr, z, pen)
    Q, E = _predict(th, q0, F[seg], S[seg])
    f = V._rows(idx[seg] + pd.Timedelta(days=1), JOINT, rn[seg].to_numpy(), sig, {lv: sig * Q[:, i] for i, lv in enumerate(LEVELS)}, {lv: sig * E[:, i] for i, lv in enumerate(LEVELS)})
    return f, {"date": str(R.date()), "kara": pen, "delta": float(th[-1]), "max_beta": float(np.abs(th[6:-1]).max())}


def joint_model(data, jobs):
    S = stress_flags(data[0].index).reindex(data[0].index).fillna(False).astype(float).to_numpy()
    refits, ends = data[4], data[5]
    years = sorted({R.year for R in refits})
    first = {y: next((R, Rn) for R, Rn in zip(refits, ends) if R.year == y) for y in years}
    pen = dict(zip(years, Parallel(n_jobs=jobs)(delayed(_joint_step)(data, S, *first[y], None) for y in years)))
    out = Parallel(n_jobs=jobs)(delayed(_joint_step)(data, S, R, Rn, pen[R.year]) for R, Rn in zip(refits, ends))
    return pd.concat([o[0] for o in out]).dropna(subset=["r"]), [o[1] for o in out], pd.Series(S.astype(bool), index=data[0].index)


# --- wspólna ocena --------------------------------------------------------------------------------

def test(a: pd.Series, b: pd.Series, part: str, who: str, vs: str, per: str, main_: bool = False, both: bool = False) -> dict:
    from scipy.stats import norm
    from src.regimes.evaluation import diebold_mariano
    j = pd.concat([a, b], axis=1, keys=["a", "b"]).dropna()
    t = diebold_mariano(j["a"], j["b"])
    return {"czesc": part, "model": who, "odniesienie": vs, "okres": per, "test": "główny" if main_ else "", "n": len(j),
            "zmiana_pct": 100 * float(j["a"].mean() / j["b"].mean() - 1), "t": float(t["DM"]), ("p_dwustronne" if both else "p_jednostronne"): float(t["p"]) if both else float(norm.cdf(t["DM"]))}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=8)
    a = ap.parse_args()
    data, rows, extra = _data(), [], {}
    X, groups, y1, rn, refits, ends = data
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    # wejście bez przeskalowania DVOL na przyszłości
    rec = pd.read_parquet("data/raw/market/deribit_iv30_reconstructed.parquet").set_index("date")["iv30_atm"]
    dv = panel.set_index("date")["dvol_close"]
    X2 = X.copy()
    X2["iv_dvol"] = np.log(dv.fillna(rec.reindex(dv.index))).reindex(X.index).where(X["iv_dvol"].notna())
    flip, raw = (X, groups, y1, -rn, refits, ends), (X2, groups, y1, rn, refits, ends)
    B, H, Br, Hr, Bd, Hd = Parallel(n_jobs=min(a.jobs, 6))(delayed(f)(d) for d in (data, flip, raw) for f in (base, h8))
    ref = {k: {lv: s[REF].dropna() for lv, s in _losses(x).items()} for k, x in (("lewy", B), ("prawy", Br), ("dvol", Bd))}
    # 1. prawy ogon
    for per, w in PERIODS.items():
        L, R_ = joint(H, ref["lewy"], w), joint(Hr, ref["prawy"], w)
        rows += [test(L[TAIL], L[REF], "prawy", "H8, lewy ogon", REF, per), test(R_[TAIL], R_[REF], "prawy", "H8, prawy ogon", REF, per, per == "po ETF"),
                 test(1 + R_[TAIL] - R_[REF], 1 + L[TAIL] - L[REF], "prawy", "zysk w prawym ogonie", "zysk w lewym ogonie", per, both=True)]
        U = joint(Hd, ref["dvol"], w)
        rows.append(test(U[TAIL], U[REF], "dvol", "H8, DVOL bez przeskalowania", REF, per, per == "po ETF"))
    extra["prawy_przekroczenia_pct"] = {m: {f"{lv:g}": 100 * float((d.loc[d["date"] >= "2024-01-11", "r"] <= d.loc[d["date"] >= "2024-01-11", f"VaR{lv:g}"]).mean()) for lv in LEVELS} for m, d in (("HAR + rynek", Br), ("H8", Hr[Hr["model"] == TAIL]))}
    # 2. VaR i ES razem
    Jm, par, S = joint_model(data, a.jobs)
    for per, w in PERIODS.items():
        K = joint(pd.concat([H, Jm]), ref["lewy"], w)
        rows += [test(K[JOINT], K[REF], "laczny", JOINT, REF, per, per == "2021–2026"), test(K[JOINT], K[TAIL], "laczny", JOINT, "H8", per)]
        if per == "2021–2026":
            s = S.shift(1, freq="D").reindex(K.index).fillna(False).astype(bool)        # flaga z dnia informacji, strata z dnia następnego
            rows += [test(K.loc[s, m], K.loc[s, REF], "laczny", n, REF, "dni stresu") for m, n in ((JOINT, JOINT), (TAIL, "H8"))]
    P = pd.DataFrame(par)
    extra["laczny_parametry"] = {"kary": P.groupby(P["date"].str[:4])["kara"].first().to_dict(), "delta_mediana": float(P["delta"].median()), "max_beta": float(P["max_beta"].max())}
    # 3. stablecoiny
    from src.divergence.index import build_index, rolling_z
    from src.risk.new_measures import holm
    from src.risk.premium_parts import COL, compare, swap
    CORE, pv = list(V.CORE), pd.read_parquet("data/processed/risk/premium_variants.parquet")
    st = pd.read_parquet("data/raw/market/stablecoins_daily.parquet").set_index("date")["stable_total_chg7_pct"]
    Z = pd.DataFrame({"kurs": rolling_z(pv["sam USDT"].rolling(7, min_periods=3).mean()), "odchylenie": rolling_z(pv["sam USDT"].abs().rolling(7, min_periods=3).mean()), "podaz": rolling_z(st)})
    A, C = build_index(panel).set_index("date").join(Z), swap(panel, COL, pv["bez USDT"]).join(Z)
    names = {"H8": (A, CORE), "premia bez USDT + kurs USDT osobno": (C, CORE + ["kurs"]), "H8 + odchylenie USDT": (A, CORE + ["odchylenie"]), "H8 + podaż stablecoinów": (A, CORE + ["podaz"])}
    T, vs, _, _ = compare(names, min(a.jobs, 4))
    one = lambda r: r["p_dwustronne"] / 2 if r["zmiana_pct"] < 0 else 1 - r["p_dwustronne"] / 2
    st_rows = [{"czesc": "stablecoiny", "model": r["wariant"], "odniesienie": "H8", "okres": "po ETF", "test": "główny" if "osobno" in r["wariant"] else "", "n": r["n"], "zmiana_pct": r["zmiana_pct"], "p_jednostronne": one(r)} for r in vs]
    for r, p in zip(st_rows[1:], holm(pd.Series([r["p_jednostronne"] for r in st_rows[1:]]))):
        r["p_holm"] = float(p)
    rows += st_rows
    D = pd.DataFrame(rows)
    pd.set_option("display.width", 220)
    print(D.round(3).fillna("").to_string(index=False)); print(json.dumps(extra, ensure_ascii=False, indent=1))
    json.dump({"tests": D.to_dict("records"), **extra}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
