"""Drugie metody dla hipotez pobocznych: modele skoków (IV-45), wykrywanie punktów zmiany (IV-46) i TVP-VAR (IV-47).

IV-45, model skoków (Shu, Yu i Mulvey; Bemporad i in., 2018): dwa stany, każdy dzień przypisany do środka stanu, a za każdą zmianę stanu płaci się
karę lambda (programowanie dynamiczne). Cechy dnia: log zmienności zrealizowanej, jej średnia z 7 dni i |zwrot| 7-dniowy, standaryzowane.
    H5: czy rozrzut z dnia t-1 zmienia szansę wyjścia ze spokoju (logit na dniach spokoju, kontrola: zmienność z 7 dni).
IV-46, punkty zmiany (Adams i MacKay, 2007): bayesowska długość bieżącego odcinka dla log zmienności (rozkład normalny o nieznanej średniej i
    wariancji, średnia długość odcinka 60 dni). Zdarzenie: prawdopodobieństwo, że odcinek trwa najwyżej 5 dni, przekracza 0,5 (pierwszy taki dzień).
    H2: czy ton zapowiada wzrost zmienności (zdarzenie "w górę" w kolejnych 7 dniach); w teście MS-GARCH było tylko 6-9 przejść.
IV-47, TVP-VAR (Antonakakis i in., 2020): współczynniki VAR(1) zmieniają się codziennie (filtr Kalmana, zapominanie 0,99 i 0,96), więc nie ma
    dowolnej długości okna. Ta sama sieć siedmiu rynków co w notebooku 08, także osobno dla spadków i wzrostów (min(r,0), max(r,0)).

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - IV-45, test główny: współczynnik rozrzutu przy lambda = 30, dodatni, p jednostronne < 0,05; pomocniczo lambda 10 i 100 oraz po ETF;
    lambda nie jest dobierana do wyniku; model oceniamy w próbie, jak TVTP w notebooku 03;
  - IV-46, testy główne: ton postów i ton mediów (GDELT), dwustronnie, korekta Holma na dwa; kontrole: zmienność 1, 7 i 30 dni i Fear & Greed;
    błędy HAC (7 dni); pomocniczo uwaga (Wikipedia, Google Trends) i rozrzut;
  - IV-47: opis. Wniosek z notebooka 08 ("po ETF-ach BTC przyjmuje więcej szoków niż przed 2020 r. i jest odbiorcą netto") uznajemy za odporny,
    gdy oba znaki się powtarzają.

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min):
    python -m src.regimes.side_checks
Wynik: data/processed/regimes/side_checks.json, side_daily.parquet, data/processed/macro/spillover_tvp.parquet
"""
from __future__ import annotations

import json
import os
import warnings

import numpy as np
import pandas as pd
from scipy.special import gammaln
from scipy.stats import norm

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "regimes")
LAMBDAS, MAIN_L, START = (10.0, 30.0, 100.0), 30.0, "2018-02-01"
ETF = "2024-01-11"


# --- IV-45 -----------------------------------------------------------------------------------------------------------------------------------

def jump_path(X: np.ndarray, C: np.ndarray, lam: float) -> tuple[np.ndarray, float]:
    D = 0.5 * ((X[:, None, :] - C[None]) ** 2).sum(-1)
    V, B = D[0].copy(), np.zeros((len(X), 2), int)
    for t in range(1, len(X)):
        sw = V[::-1] + lam
        B[t] = np.where(sw < V, [1, 0], [0, 1])
        V = np.minimum(V, sw) + D[t]
    s = np.empty(len(X), int)
    s[-1] = int(np.argmin(V))
    for t in range(len(X) - 1, 0, -1):
        s[t - 1] = B[t, s[t]]
    return s, float(V.min())


def jump_model(X: np.ndarray, lam: float, starts: int = 8) -> np.ndarray:
    rng, best = np.random.default_rng(0), None
    for k in range(starts):
        C = np.quantile(X, [0.25, 0.85], axis=0) if k == 0 else X[rng.choice(len(X), 2, replace=False)]
        old = np.inf
        for _ in range(100):
            s, f = jump_path(X, C, lam)
            C = np.array([X[s == j].mean(0) if (s == j).any() else C[j] for j in (0, 1)])
            if old - f < 1e-6:
                break
            old = f
        if best is None or f < best[0]:
            best = (f, s, C)
    s, C = best[1], best[2]
    return s if C[1, 0] > C[0, 0] else 1 - s


# --- IV-46 -----------------------------------------------------------------------------------------------------------------------------------

def bocpd(x: np.ndarray, hazard: float = 1 / 60, prior=(0.0, 0.1, 2.0, 0.5), keep: int = 600) -> np.ndarray:
    """P(długość odcinka <= 5 | dane do dnia t); x standaryzowane; prior: mu, kappa, alfa, beta (normalny-odwrotny gamma)."""
    m, k, a, b = (np.array([v]) for v in prior)
    R, out = np.array([1.0]), np.empty(len(x))
    for t, v in enumerate(x):
        s2 = b * (k + 1) / (a * k)
        lp = gammaln(a + .5) - gammaln(a) - .5 * np.log(2 * np.pi * a * s2) - (a + .5) * np.log1p((v - m) ** 2 / (2 * a * s2))
        p = R * np.exp(lp)
        R = np.r_[p.sum() * hazard, p * (1 - hazard)][:keep]
        R /= R.sum()
        out[t] = R[:6].sum() if t >= 30 else 0.0
        m, k, a, b = (np.r_[q0, q][:keep] for q0, q in zip(prior, ((k * m + v) / (k + 1), k + 1, a + .5, b + k * (v - m) ** 2 / (2 * (k + 1)))))
    return out


# --- IV-47 -----------------------------------------------------------------------------------------------------------------------------------

def tvp_spillover(Y: pd.DataFrame, k1: float = 0.99, k2: float = 0.96, H: int = 10, warm: int = 250, every: int = 5) -> pd.DataFrame:
    """TVP-VAR(1) z zapominaniem (Koop i Korobilis, 2014) i uogólniona dekompozycja wariancji co `every` dni."""
    from src.macro.spillover import spillover_table
    y = ((Y - Y.iloc[:warm].mean()) / Y.iloc[:warm].std()).to_numpy()
    n = y.shape[1]
    Z0 = np.c_[np.ones(warm - 1), y[:warm - 1]]
    XX = np.linalg.inv(Z0.T @ Z0 + 1e-3 * np.eye(n + 1))
    A = (XX @ Z0.T @ y[1:warm]).T                                                # n x (n+1)
    S = np.cov((y[1:warm] - Z0 @ A.T).T)
    P, rows = XX.copy(), []                                                      # kowariancja wspólna: P (kron) S
    for t in range(warm, len(y)):
        z = np.r_[1.0, y[t - 1]]
        Pp = P / k1
        e = y[t] - A @ z
        S = k2 * S + (1 - k2) * np.outer(e, e)
        q = 1 + z @ Pp @ z
        K = Pp @ z / q
        A = A + np.outer(e, K)
        P = Pp - np.outer(K, z @ Pp)
        if (t - warm) % every:
            continue
        num, den, M = np.zeros((n, n)), np.zeros(n), np.eye(n)
        for _ in range(H):
            MS = M @ S
            num += MS ** 2 / np.diag(S)[None]
            den += np.diag(MS @ M.T)
            M = A[:, 1:] @ M
        th = num / den[:, None]
        T = spillover_table(pd.DataFrame(th / th.sum(1, keepdims=True), index=Y.columns, columns=Y.columns))
        rows.append({"date": Y.index[t], "całkowity": T["total"], "do BTC": T["do"]["BTC"], "od BTC": T["od"]["BTC"], "netto BTC": T["netto"]["BTC"]})
    return pd.DataFrame(rows).set_index("date")


def main() -> None:
    from statsmodels.discrete.discrete_model import Logit
    from src.divergence.index import rolling_z
    from src.macro.data import daily_frame
    from src.macro.run import RET_NET
    from src.regimes.run import load
    from src.risk.new_measures import holm
    panel, idx, ft, r = load()
    p = panel.set_index("date")
    lv = np.log(p["rv"]).loc[START:].interpolate(limit=5)
    F = pd.DataFrame({"lv": lv, "lv7": lv.rolling(7, min_periods=5).mean(), "r7": r.rolling(7).sum().abs().reindex(lv.index)}).dropna()
    Xs = ((F - F.mean()) / F.std()).to_numpy()
    std = lambda s: (s - s.mean()) / s.std()

    def logit(y, X, hac=None):
        d = pd.concat([y.rename("y"), X.apply(std)], axis=1).replace([np.inf, -np.inf], np.nan).dropna()
        m = Logit(d["y"], d.drop(columns="y").assign(stala=1.0))
        f = m.fit(disp=0, **({"cov_type": "HAC", "cov_kwds": {"maxlags": hac}} if hac else {}))
        return {"n": len(d), "zdarzenia": int(d["y"].sum()), "beta": float(f.params.iloc[0]), "z": float(f.tvalues.iloc[0]), "p_dwustronne": float(f.pvalues.iloc[0])}

    daily, R45 = pd.DataFrame(index=F.index), []
    ms = pd.read_parquet(os.path.join(OUT, "daily_regimes.parquet"))
    for lam in LAMBDAS:
        s = pd.Series(jump_model(Xs, lam), index=F.index)
        daily[f"skoki_{lam:g}"] = s
        runs = s.ne(s.shift()).cumsum()
        calm = s.shift(1) == 0
        y = (s == 1).astype(float)[calm]
        X = pd.DataFrame({"rozrzut": idx["div_rozrzut"].shift(1), "vol7": ft["vol7"].shift(1)}).reindex(y.index)
        for per, k in (("2018–2026", y.index >= START), ("po ETF", y.index >= ETF)):
            q = logit(y[k], X[k])
            R45.append({"lambda": lam, "okres": per, "przejscia_w_burze": q.pop("zdarzenia"), "udzial_burzy": float(s[s.index >= (START if per[0] == "2" else ETF)].mean()), "mediana_dni_burzy": float(runs[s == 1].value_counts().median()),
                        "mediana_dni_spokoju": float(runs[s == 0].value_counts().median()), **q, "p_jednostronne": float(1 - norm.cdf(q["z"]))})
    R45 = pd.DataFrame(R45)

    x = lv.dropna()
    P = pd.Series(bocpd(std(x).to_numpy()), index=x.index)
    ev = P[(P > .5) & (P.shift(1) <= .5)].index
    ev = [d for i, d in enumerate(ev) if i == 0 or (d - ev[i - 1]).days > 5]
    up = pd.Series(0.0, index=x.index)
    for d in ev:
        a, b = x.loc[d - pd.Timedelta(days=4):d].mean(), x.loc[d - pd.Timedelta(days=34):d - pd.Timedelta(days=5)].mean()
        up[d] = 1.0 if a > b else -1.0
    daily["punkt_zmiany"], daily["p_krotki_odcinek"] = up.reindex(daily.index), P.reindex(daily.index)
    y = (up == 1).astype(float)[::-1].rolling(7, min_periods=7).max()[::-1].shift(-1)       # zdarzenie w dniach t+1..t+7
    ctrl = pd.DataFrame({"lv": x, "lv7": x.rolling(7).mean(), "lv30": x.rolling(30).mean(), "fng": p["fng_value"].reindex(x.index)})
    sm = lambda s: rolling_z(s.rolling(7, min_periods=3).mean())
    V = {"ton postów": p["snt_social"], "ton mediów (GDELT)": p["gkg1_tone"], "uwaga: Wikipedia": p["wiki_en_bitcoin_log"], "uwaga: Google Trends": np.log1p(p["gt_bitcoin"]), "rozrzut": None}
    R46 = pd.DataFrame([{"zmienna": n, **logit(y.dropna(), pd.concat([(idx["div_rozrzut"] if s is None else sm(s)).rename("v").reindex(x.index), ctrl], axis=1), 7)} for n, s in V.items()])
    k = R46["zmienna"].str.startswith("ton")
    R46.loc[k, "p_holm"] = holm(R46.loc[k, "p_dwustronne"])

    D = daily_frame()[RET_NET].dropna()
    T = {"zwroty": tvp_spillover(D), "spadki": tvp_spillover(D.clip(upper=0)), "wzrosty": tvp_spillover(D.clip(lower=0))}
    pd.concat(T, axis=1).to_parquet(os.path.join("data", "processed", "macro", "spillover_tvp.parquet"))
    old = pd.read_parquet("data/processed/macro/spillover_returns.parquet")
    per = {"2018–2019": ("2018", "2019-12-31"), "2020–ETF": ("2020", "2024-01-10"), "po ETF": (ETF, None)}
    R47 = pd.DataFrame([{"siec": n, "okres": o, **t.loc[a:b].mean().to_dict()} for n, t in {"okno 250 dni": old, **T}.items() for o, (a, b) in per.items()])
    pd.set_option("display.width", 220)
    print("IV-45, wyjście ze spokoju ~ rozrzut:\n", R45.round(3).to_string(index=False))
    common = ms.index.intersection(daily.index) if isinstance(ms.index, pd.DatetimeIndex) else []
    print("dni zgodne między karami:", round(float((daily["skoki_10"] == daily["skoki_100"]).mean()), 3), "| kolumny MS:", list(ms.columns)[:6], len(common))
    print("IV-46: zdarzeń", len(ev), "w górę", int((up == 1).sum()), "\n", R46.round(3).to_string(index=False)); print("IV-47:\n", R47.round(1).to_string(index=False))
    daily.to_parquet(os.path.join(OUT, "side_daily.parquet"))
    json.dump({"skoki": R45.to_dict("records"), "punkty_zmiany": {"zdarzenia": len(ev), "w_gore": int((up == 1).sum()), "testy": R46.to_dict("records")}, "tvp": R47.to_dict("records")},
              open(os.path.join(OUT, "side_checks.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
