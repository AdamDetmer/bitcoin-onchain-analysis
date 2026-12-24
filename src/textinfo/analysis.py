"""H1 i H2: czy teksty i uwaga niosą informację ponad rynkiem.

H1: sentyment z tekstów niesie informację, której nie ma w miarach rynkowych ani w Fear & Greed.
H2: uwaga (ile się mówi) przewiduje zmienność, ton (jak się mówi) - kierunek reżimu.

1. echo rynku: ile tonu tekstów wyjaśniają Fear & Greed, przeszłe zwroty i zmienność,
2. ton -> przyszłe zwroty i zmienność ponad kontrolami rynkowymi (HAR, DVOL, zwrot 30 dni, Fear & Greed),
3. kolejność: czy ton tekstów wyprzedza zmianę Fear & Greed w kolejnym tygodniu,
4. uwaga -> przyszła zmienność (te same kontrole),
5. ton i uwaga -> przejścia reżimów (tygodniowo, logit: wejście w burzę i wyjście z niej w kolejnym tygodniu).

Wszystkie zmienne tekstowe i uwagi: średnie 7-dniowe, standaryzowane na próbie. Regresje dzienne z błędami HAC.

Uruchomienie z katalogu głównego repo:
    python -m src.textinfo.analysis
Wyniki: data/processed/textinfo/
"""
import os

import numpy as np
import pandas as pd
from statsmodels.discrete.discrete_model import Logit
from statsmodels.regression.linear_model import OLS   # nie statsmodels.api (Windows blokuje _ets_smooth)
from statsmodels.tools.tools import add_constant

from src.divergence.index import future_targets, rolling_z

OUT = os.path.join("data", "processed", "textinfo")
START = "2018-02-01"
TONE = {"snt_social": "posty (tweety, Reddit, Bluesky)", "snt_cryptovision": "newsy krypto (CryptoVision)",
        "snt_hackernews": "Hacker News", "gkg1_tone": "ton mediów na świecie (GDELT)"}
ATT = {"wiki": "Wikipedia (odsłony)", "gtrends": "Google Trends", "gdelt_att": "GDELT (liczba artykułów)",
       "guardian": "The Guardian (udział artykułów o BTC)", "news_share": "newsy krypto (udział o BTC)"}
CTRL = ["rv_d", "rv_w", "rv_m", "ret_past30", "dvol", "fng"]


def _z(s: pd.Series) -> pd.Series:
    return (s - s.mean()) / s.std()


def frame() -> pd.DataFrame:
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
    p = panel.set_index("date")
    m7 = lambda s: s.rolling(7, min_periods=3).mean()
    D = pd.DataFrame(index=p.index)
    for c in TONE:
        D[c] = m7(p[c])
    att = {"wiki": p["wiki_en_bitcoin_log"], "gtrends": np.log1p(p["gt_bitcoin"]), "gdelt_att": p["gkg1_attention"],
           "guardian": p["guardian_btc_share"], "news_share": p["cv_btc_share"]}
    for k, s in att.items():
        D[k] = rolling_z(m7(s))                       # uwaga ma trendy - z-score względem poprzednich 365 dni
    D["fng"] = p["fng_value"]
    D["dvol"] = np.log(p["dvol_combined"])
    D["ret_past7"] = p["log_return"].rolling(7).sum()
    for h in (1, 7, 30):
        t = future_targets(panel, h).set_index("date")
        D[f"ret_fwd{h}"] = t[f"ret_fwd{h}"] * 100
        if h > 1:
            D[f"rv_fwd{h}"] = t[f"rv_fwd{h}"]
        if h == 30:
            D[["rv_d", "rv_w", "rv_m", "ret_past30"]] = t[["rv_d", "rv_w", "rv_m", "ret_past30"]]
    D["fng_chg7"] = p["fng_value"].shift(-7) - p["fng_value"]
    D = D.loc[START:]
    for c in list(TONE) + list(ATT) + ["fng", "dvol"]:
        D[c] = _z(D[c])
    return D


def ols(d, y, xs, lags):
    dd = d[[y] + xs].dropna()
    return OLS(dd[y], add_constant(dd[xs])).fit(cov_type="HAC", cov_kwds={"maxlags": lags}), len(dd)


def echo(D) -> pd.DataFrame:
    rows = []
    for c, name in TONE.items():
        r, n = ols(D, c, ["fng", "ret_past7", "ret_past30", "rv_m"], 30)
        rows.append({"tekst": name, "R² (echo rynku)": r.rsquared, "korelacja z F&G": D[[c, "fng"]].corr().iloc[0, 1],
                     "t: F&G": r.tvalues["fng"], "t: zwrot 7 dni": r.tvalues["ret_past7"], "t: zwrot 30 dni": r.tvalues["ret_past30"],
                     "t: zmienność": r.tvalues["rv_m"], "n": n, "od": f"{D[c].dropna().index.min():%Y-%m}"})
    return pd.DataFrame(rows)


def predictive(D, vars_: dict, targets: dict) -> pd.DataFrame:
    rows = []
    for c, name in vars_.items():
        for y, yname in targets.items():
            h = int("".join(ch for ch in y if ch.isdigit()))
            r, n = ols(D, y, [c] + CTRL, max(h, 5))
            r0, _ = ols(D, y, [c] + [x for x in CTRL if x != "fng"], max(h, 5))
            rows.append({"zmienna": name, "cel": yname, "beta": r.params[c], "t": r.tvalues[c],
                         "t bez F&G": r0.tvalues[c], "n": n})
    return pd.DataFrame(rows)


def lead_fng(D) -> pd.DataFrame:
    rows = []
    for c, name in TONE.items():
        r, n = ols(D, "fng_chg7", [c, "fng", "ret_past7", "ret_past30", "rv_m"], 7)
        rows.append({"tekst": name, "beta": r.params[c], "t": r.tvalues[c], "n": n})
    return pd.DataFrame(rows)


def regimes(D) -> pd.DataFrame:
    from src.macro.data import regime_by_day
    W = D.resample("W-SUN").last()
    W["turb"] = regime_by_day(W.index).to_numpy()
    W["turb_next"] = W["turb"].shift(-1)
    rows = []
    for state, label, target in [(0.0, "wejście w burzę (spokój → burza)", 1.0), (1.0, "wyjście z burzy (burza → spokój)", 0.0)]:
        S = W[W["turb"] == state].copy()
        S["y"] = (S["turb_next"] == target).astype(float)
        S = S[W.loc[S.index, "turb_next"].notna()]
        for c, name in {**TONE, **ATT}.items():
            dd = S[["y", c, "rv_w", "fng"]].dropna()
            if dd["y"].sum() < 5:
                continue
            try:
                res = Logit(dd["y"], add_constant(dd[[c, "rv_w", "fng"]])).fit(disp=0)
            except Exception:
                continue
            rows.append({"przejście": label, "zmienna": name, "rodzaj": "ton" if c in TONE else "uwaga",
                         "beta": res.params[c], "t": res.tvalues[c], "p": res.pvalues[c],
                         "tygodnie": len(dd), "przejścia": int(dd["y"].sum())})
    return pd.DataFrame(rows)


def main() -> None:
    os.makedirs(OUT, exist_ok=True)
    D = frame()
    echo(D).to_csv(os.path.join(OUT, "echo.csv"), index=False)
    predictive(D, TONE, {"ret_fwd1": "zwrot 1 d.", "ret_fwd7": "zwrot 7 d.", "ret_fwd30": "zwrot 30 d.",
                         "rv_fwd7": "zmienność 7 d.", "rv_fwd30": "zmienność 30 d."}).to_csv(os.path.join(OUT, "tone_pred.csv"), index=False)
    lead_fng(D).to_csv(os.path.join(OUT, "lead_fng.csv"), index=False)
    predictive(D, ATT, {"rv_fwd7": "zmienność 7 d.", "rv_fwd30": "zmienność 30 d.", "ret_fwd7": "zwrot 7 d.",
                        "ret_fwd30": "zwrot 30 d."}).to_csv(os.path.join(OUT, "att_pred.csv"), index=False)
    regimes(D).to_csv(os.path.join(OUT, "regimes.csv"), index=False)
    cov = D[list(TONE) + list(ATT)].notna().groupby(D.index.year).mean().round(2)
    cov.to_csv(os.path.join(OUT, "coverage.csv"))
    print(f"Gotowe -> {OUT}")


if __name__ == "__main__":
    main()
