"""Czy ogon z rynku opcji jest mniej zależny od godziny końca doby niż H8 (uzupełnienie IV-22 i IV-8, eksploracja).

Po teście godzin (src.risk.measure_checks --hours) H8 ma medianę -0,6% i istotny wynik tylko dla północy UTC. Tutaj ta sama procedura dla ogonów
zależnych od: kształtu uśmiechu opcji (nachylenie, krzywizna, krótki termin względem DVOL), ekspozycji gamma, czterech indeksów H8 oraz opcji i
indeksów razem. Skala we wszystkich to HAR + rynek z tej samej doby, więc różnice dotyczą wyłącznie ogona. Dane opcyjne mają dobę UTC, więc dla doby
kończącej się o godzinie g > 0 używamy wartości z poprzedniego dnia UTC (opóźnienie o g godzin), tak jak dla indeksów.

EKSPLORACJA po obejrzeniu wyników; reguła zapisana przed uruchomieniem (24.12.2026): ogon jest "odporny na godzinę", gdy średnia strat z sześciu
godzin (0, 4, ..., 20 UTC) jest niższa niż HAR + rynek z p < 0,05 (DM jednostronny, po 11.01.2024) po korekcie Holma na cztery ogony.

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min; wymaga gex.parquet i option_density.parquet):
    python -m src.risk.hours_options [--jobs 6]
Wynik: data/processed/risk/hours_options.json
"""
from __future__ import annotations

import argparse
import json
import os
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from scipy.stats import norm

warnings.filterwarnings("ignore")
HOURS = (0, 4, 8, 12, 16, 20)


def one(h: int) -> pd.DataFrame:
    """Dzienne różnice łącznej straty (ogon - HAR + rynek) po ETF dla doby kończącej się o godzinie h UTC."""
    import src.risk.var_es as V
    from src.divergence.index import rolling_z
    from src.forecast.features import build
    from src.forecast.models import OLS
    from src.risk.long_eval import LEVELS, REF
    from src.risk.measure_checks import PANEL, lagged, ny_days
    from src.risk.option_tail import DENS, SMILE
    from src.risk.placebo import _losses
    p = pd.read_parquet(PANEL).sort_values("date").reset_index(drop=True)
    panel = p if h == 0 else lagged(p, ny_days(h))
    X, g, T = build(panel)
    r = 100 * panel.set_index("date").sort_index()["log_return"]
    O = pd.read_parquet(DENS).set_index("date").sort_index().asfreq("D").ffill(limit=3)
    G = rolling_z(pd.read_parquet("data/processed/risk/gex.parquet")["gex"].asfreq("D").ffill(limit=2).rolling(7, min_periods=3).mean())
    if h:
        O, G = O.shift(1), G.shift(1)
    X = X.replace([np.inf, -np.inf], np.nan)
    O = O.reindex(X.index)
    X["sm_slope"], X["sm_curv"], X["sm_term"], X["gex"] = O["sm_slope"], O["sm_curv"], np.log(100 * np.exp(O["sm_level"])) - X["iv_dvol"], G.reindex(X.index)
    tails = {"opcje": SMILE, "gamma": ["gex"], "indeksy H8": list(V.CORE), "opcje + indeksy": SMILE + list(V.CORE)}
    base, y1, rn = g["har"] + g["rynek"], T["y1"].replace([np.inf, -np.inf], np.nan), r.shift(-1).reindex(X.index)
    refits = list(pd.date_range(V.OOS_START, X.index.max(), freq="MS"))
    out = []
    for R, Rn in zip(refits, refits[1:] + [X.index.max() + pd.Timedelta(days=1)]):
        if Rn < pd.Timestamp("2024-01-11"):
            continue
        tr, seg = X.index <= R - pd.Timedelta(days=2), (X.index >= R - pd.Timedelta(days=1)) & (X.index <= Rn - pd.Timedelta(days=2))
        ok = tr & y1.notna().to_numpy()
        s = np.sqrt(OLS(base).fit(X[ok], y1[ok].to_numpy()).predict_var(X))
        z = rn.to_numpy() / s
        k = tr & np.isfinite(z)
        q = {lv: np.quantile(z[k], lv) for lv in LEVELS}
        e = {lv: z[k][z[k] <= q[lv]].mean() for lv in LEVELS}
        d = X.index[seg] + pd.Timedelta(days=1)
        out.append(V._rows(d, REF, rn[seg].to_numpy(), s[seg], {lv: s[seg] * q[lv] for lv in LEVELS}, {lv: s[seg] * e[lv] for lv in LEVELS}))
        for n, c in tails.items():
            F = ((X[c] - X.loc[tr, c].mean()) / X.loc[tr, c].std()).fillna(0).to_numpy()
            Q, E = V._tail_quantiles(F[k], z[k], F[seg], {lv: e[lv] / q[lv] for lv in LEVELS})
            out.append(V._rows(d, n, rn[seg].to_numpy(), s[seg], {lv: s[seg] * Q[lv] for lv in LEVELS}, {lv: s[seg] * E[lv] for lv in LEVELS}))
    D = pd.concat(out).dropna(subset=["r"])
    L = {lv: x.dropna() for lv, x in _losses(D[D["date"] >= "2024-01-11"]).items()}
    J = sum(x / x[REF].mean() for x in L.values()) / len(LEVELS)
    return J.drop(columns=REF).sub(J[REF], axis=0)


def main() -> None:
    from src.regimes.evaluation import diebold_mariano
    from src.risk.hours_options import one as _one
    from src.risk.new_measures import holm
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    D = dict(zip(HOURS, Parallel(n_jobs=a.jobs)(delayed(_one)(h) for h in HOURS)))
    dm = lambda d: (lambda t: {"zmiana_pct": 100 * float(d.mean()), "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))})(diebold_mariano(d, 0 * d))
    names = list(D[0].columns)
    by = [{"ogon": n, "godzina_utc": h, **dm(D[h][n])} for n in names for h in HOURS]
    joint = []
    for n in names:
        x = pd.concat({h: D[h][n] for h in HOURS}, axis=1)
        joint.append({"ogon": n, "n": len(x), **dm(x.mean(axis=1)), "mediana_godzin": float(np.median([100 * D[h][n].mean() for h in HOURS]))})
    J = pd.DataFrame(joint)
    J["p_holm"] = holm(J["p_jednostronne"])
    print(pd.DataFrame(by).pivot(index="godzina_utc", columns="ogon", values="zmiana_pct").round(2).to_string()); print(J.round(3).to_string(index=False))
    json.dump({"godziny": by, "laczne": J.to_dict("records")}, open(os.path.join("data", "processed", "risk", "hours_options.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
