"""Samokorygujący się VaR i ES: Adaptive Conformal Inference (Gibbs i Candès, 2021; dla VaR kryptowalut: Fantazzini, 2024).

Wynik s_t = r_t / VaR_t (przekroczenie, gdy s_t >= 1). Mnożnik m_t = kwantyl rzędu 1 - a_t z dotychczasowych s, a poziom
uczy się na błędach: a_(t+1) = a_t + gamma * (poziom - przekroczenie_t). Po przekroczeniu model robi się ostrożniejszy, po
spokojnym okresie mniej ostrożny; długookresowe pokrycie jest gwarantowane bez założeń o rozkładzie.
VaR = m_t * VaR modelu, ES = VaR modelu * średnia z dotychczasowych s >= m_t (poprawia też zbyt ostrożny ES modeli HAR).
Używane są tylko dane do dnia t-1.

USTALONE PRZED URUCHOMIENIEM (24.12.2026): gamma = 0,005 (wartość z pracy Gibbsa i Candèsa), historia rosnąca, rozgrzewka 250 dni
(stąd ocena od IX 2021); test główny: H8 z korektą vs H8 bez korekty, łączna strata FZ0, po 11.01.2024, DM jednostronny, p < 0,05.
Pomocniczo: czy zysk z nastrojów zostaje, gdy oba modele same się korygują; kalibracja (Nolde i Ziegel, 2017); dni stresu;
gamma 0,002 i 0,01 jako wrażliwość.

Uruchomienie z katalogu głównego repo (CPU, kilka sekund):
    python -m src.risk.conformal
Wynik: data/processed/risk/conformal.json
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd
from scipy.stats import norm

from src.risk.anatomy import PERIODS
from src.risk.eval_tools import calibration
from src.risk.long_eval import LEVELS, REF, VAR_ES, stress_flags
from src.risk.placebo import TAIL, _losses

OUT = os.path.join("data", "processed", "risk", "conformal.json")
GAMMA, WARMUP = 0.005, 250


def aci(g: pd.DataFrame, gamma: float = GAMMA) -> pd.DataFrame:
    """Korekta prognoz jednego modelu; wiersze posortowane po dacie. Dni rozgrzewki = NaN."""
    out = g.copy()
    r = g["r"].to_numpy()
    for lv in LEVELS:
        v = g[f"VaR{lv:g}"].to_numpy()
        s = r / v
        V, E, a = np.full(len(r), np.nan), np.full(len(r), np.nan), lv
        for t in range(WARMUP, len(r)):
            past = s[:t]
            m = np.quantile(past, 1 - np.clip(a, 0, 1))
            m = max(m, 0.1)                                      # VaR zawsze ujemny (wymaga tego FZ0)
            V[t], E[t] = m * v[t], past[past >= m].mean() * v[t]
            a += gamma * (lv - (r[t] <= V[t]))
        out[f"VaR{lv:g}"], out[f"ES{lv:g}"] = V, E
    return out


def main() -> None:
    from src.regimes.evaluation import diebold_mariano
    D = pd.read_parquet(VAR_ES)
    base = {m: D[D["model"] == m].sort_values("date").reset_index(drop=True) for m in (REF, TAIL, "GARCH-t")}
    F = {**base, **{f"{m} + ACI": aci(g) for m, g in base.items()}}
    for gm in (0.002, 0.01):
        F[f"{TAIL} + ACI {gm}"] = aci(base[TAIL], gm)
    A = pd.concat([g.assign(model=m) for m, g in F.items()], ignore_index=True)
    L = {lv: x.dropna() for lv, x in _losses(A).items()}
    st = stress_flags(L[LEVELS[0]].index)
    pairs = [("główny", f"{TAIL} + ACI", TAIL), ("", f"{REF} + ACI", REF), ("", f"{TAIL} + ACI", f"{REF} + ACI"), ("", f"{TAIL} + ACI", REF), ("", TAIL, REF),
             ("", "GARCH-t + ACI", "GARCH-t"), ("wrażliwość", f"{TAIL} + ACI 0.002", TAIL), ("wrażliwość", f"{TAIL} + ACI 0.01", TAIL)]
    rows, cal, stress = [], [], []
    for per, when in PERIODS.items():
        J = sum(x[when(x.index)] / x.loc[when(x.index), REF].mean() for x in L.values()) / len(LEVELS)
        s = st.reindex(J.index).fillna(False).astype(bool)
        for kind, m, b in pairs:
            t = diebold_mariano(J[m], J[b])
            rows.append({"okres": per, "test": kind, "model": m, "odniesienie": b, "n": len(J), "zmiana_pct": 100 * (J[m].mean() / J[b].mean() - 1), "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))})
            stress.append({"okres": per, "model": m, "odniesienie": b, "dni_stresu": int(s.sum()), "stres_pct": 100 * (J[m] - J[b])[s].mean() if s.any() else None, "spokoj_pct": 100 * (J[m] - J[b])[~s].mean()})
        for m in (REF, f"{REF} + ACI", TAIL, f"{TAIL} + ACI", "GARCH-t", "GARCH-t + ACI"):
            g = F[m].set_index("date").loc[J.index]
            for lv in LEVELS:
                cal.append({"okres": per, "model": m, "poziom": lv, **calibration(g, lv)})
    json.dump({"tests": rows, "kalibracja": cal, "stres": stress}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    pd.set_option("display.width", 240); pd.set_option("display.max_colwidth", 70)
    T = pd.DataFrame(rows)
    print("Dni:", T.groupby("okres", sort=False)["n"].first().to_dict())
    T["wynik"] = [f"{z:+.2f} (p {q:.3f})" for z, q in zip(T["zmiana_pct"], T["p_jednostronne"])]
    print(T.pivot_table(index=["test", "model", "odniesienie"], columns="okres", values="wynik", aggfunc="first", sort=False).to_string())
    K = pd.DataFrame(cal)
    print(K[K["okres"].isin(["po ETF", "2021–2026"])].drop(columns=["okres"]).assign(okres=K["okres"]).round(3).to_string(index=False))
    print(pd.DataFrame(stress).query("okres == '2021–2026'").round(2).to_string(index=False))


if __name__ == "__main__":
    main()
