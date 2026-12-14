"""Estymacja modeli reżimów i testy H5 - wyniki do data/processed/regimes/ (czyta je notebook 03).

1. Dzienne MS-GARCH (porównanie jak u Ardii i in., 2019): GARCH / GJR, rozkład normalny / t,
   1, 2 i 3 reżimy, cała historia ceny.
2. Tygodniowe reżimy zmienności: Markov-switching na logarytmie zmienności tygodniowej (2 i 3 reżimy)
   oraz opisowy HMM na parze (zwrot tygodniowy, log zmienności), 2-4 stany.
3. H5 - przejścia zależne od nastrojów i rozbieżności (TVTP), od 02.2018 (wszystkie trzy warstwy):
   - dziennie: MS(2)-GARCH-t (wybrany przez BIC w kroku 1), zmienne z dnia t-1,
   - tygodniowo: MS(2) zmienności, zmienne = średnia z poprzedniego tygodnia,
   każda zmienna osobno vs przejścia stałe, a rozrzut także ponad kontrolami (bieżąca zmienność,
   zwrot, poziomy trzech indeksów).

Uruchomienie z katalogu głównego repo (ok. 30-40 min):
    python -m src.regimes.run [--only daily|weekly|hmm|tvtp]
"""
import argparse
import json
import os
import time
import warnings

import numpy as np
import pandas as pd

from src.divergence.index import build_index, future_targets
from src.regimes.markov import MarkovSwitching, tvtp_test

warnings.filterwarnings("ignore")

PANEL = os.path.join("data", "processed", "sentiment_panel.parquet")
OUT = os.path.join("data", "processed", "regimes")
START_H5 = "2018-02-01"
LAYERS = ["tlum", "wieloryby", "instytucje"]
DIVS = ["div_rozrzut", "div_tlum_wieloryby", "div_tlum_instytucje", "div_wieloryby_instytucje"]

DAILY_SPECS = [(k, m, d) for k in (1, 2) for m in ("garch", "gjr") for d in ("norm", "t")] + \
              [(3, "garch", "t"), (3, "gjr", "t")]


def load():
    panel = pd.read_parquet(PANEL).sort_values("date")
    idx = build_index(panel).set_index("date")
    ft = future_targets(panel).set_index("date")
    r = 100 * panel.set_index("date")["log_return"]
    # kontrola zmienności do TVTP: z dziennych zwrotów z ostatnich 7 dni (zawsze dostępna; zmienność
    # zrealizowana z danych śróddziennych ma luki, m.in. 49 dni w 2025-2026)
    ft["vol7"] = np.log(np.sqrt((r ** 2).rolling(7).mean()))
    return panel, idx, ft, r


def weekly_frame(r: pd.Series, idx: pd.DataFrame) -> pd.DataFrame:
    """Tygodnie (pon.-niedz.) z pełnymi 7 dniami: zwrot, log zmienności (% rocznie) i miary z poprzedniego tygodnia."""
    g = r.dropna().resample("W-SUN")
    W = pd.DataFrame({"ret": g.sum(), "lvol": np.log(g.std() * np.sqrt(365)), "days": g.count()})
    W = W[W["days"] == 7].drop(columns="days")
    W["lvol_lag"] = W["lvol"].shift(1)
    W["ret_lag"] = W["ret"].shift(1)
    lagged = idx[LAYERS + DIVS].resample("W-SUN").mean().shift(1)
    return W.join(lagged)


def _row(res, **extra):
    return {**extra, "model": res.name, "k": res.k, "loglik": res.loglik, "n_params": res.n_params,
            "nobs": res.nobs, "AIC": res.aic, "BIC": res.bic}


def run_daily(r: pd.Series) -> None:
    e = r.dropna()
    e = e - e.mean()
    rows, fits = [], {}
    for k, m, d in DAILY_SPECS:
        t0 = time.time()
        res = MarkovSwitching(k, m, d, mean=False).fit(e, n_starts=6 if k < 3 else 4)
        fits[res.name] = res
        rows.append(_row(res))
        print(f"  {res.name}: ll {res.loglik:.1f}, BIC {res.bic:.1f} ({time.time() - t0:.0f} s)")
    tab = pd.DataFrame(rows).sort_values("BIC")
    tab.to_csv(os.path.join(OUT, "daily_comparison.csv"), index=False)
    for name, res in fits.items():
        if res.k > 1:
            res.summary().assign(model=name).to_csv(os.path.join(OUT, f"daily_params_{name}.csv"))
    best = fits[tab[tab["k"] > 1].iloc[0]["model"]]
    single = fits[tab[tab["k"] == 1].iloc[0]["model"]]
    out = pd.concat({"ret": e, **{f"p_{c}": best.smoothed[c] for c in best.smoothed},
                     **{f"filt_{c}": best.filtered[c] for c in best.filtered},
                     "sd_ms": np.sqrt((best.predicted * best.variance).sum(axis=1)),
                     "sd_single": np.sqrt(single.variance["r0"]),
                     "var1_ms": best.var_forecast(0.01), "var1_single": single.var_forecast(0.01)}, axis=1)
    out.to_parquet(os.path.join(OUT, "daily_regimes.parquet"))
    json.dump({"best_ms": best.name, "best_single": single.name},
              open(os.path.join(OUT, "daily_meta.json"), "w"))


def run_weekly(W: pd.DataFrame) -> None:
    y = W["lvol"].dropna()
    rows, probs = [], {}
    for k in (1, 2, 3):
        res = MarkovSwitching(k, "const", order_by="mean").fit(y, n_starts=8)
        rows.append(_row(res))
        res.summary().assign(model=res.name).to_csv(os.path.join(OUT, f"weekly_params_MS{k}.csv"))
        if k > 1:
            probs[k] = res.smoothed.add_prefix(f"k{k}_")
        print(f"  {res.name}: ll {res.loglik:.1f}, BIC {res.bic:.1f}")
    pd.DataFrame(rows).to_csv(os.path.join(OUT, "weekly_comparison.csv"), index=False)
    pd.concat([W[["ret", "lvol"]], *probs.values()], axis=1).to_parquet(os.path.join(OUT, "weekly_regimes.parquet"))


def run_hmm(W: pd.DataFrame) -> None:
    from hmmlearn.hmm import GaussianHMM
    d = W[["ret", "lvol"]].dropna()
    X = d.to_numpy()
    rows, states = [], {}
    for k in (2, 3, 4):
        best = None
        for s in range(30):
            h = GaussianHMM(k, covariance_type="full", n_iter=1000, tol=1e-6, random_state=s).fit(X)
            sc = h.score(X)
            if best is None or sc > best[0]:
                best = (sc, h)
        sc, h = best
        n_par = k * (k - 1) + (k - 1) + 2 * k + 3 * k
        rows.append({"model": f"HMM({k})", "k": k, "loglik": sc, "n_params": n_par, "nobs": len(X),
                     "AIC": -2 * sc + 2 * n_par, "BIC": -2 * sc + np.log(len(X)) * n_par})
        order = np.argsort(h.means_[:, 1])          # rosnąco według zmienności
        post = h.predict_proba(X)[:, order]
        states[k] = pd.DataFrame(post, index=d.index, columns=[f"k{k}_s{i}" for i in range(k)])
        pd.DataFrame({"ret_mean": h.means_[order, 0], "vol_ann_%": np.exp(h.means_[order, 1]),
                      "ret_sd": np.sqrt(h.covars_[order, 0, 0]),
                      "duration_weeks": 1 / (1 - np.diag(h.transmat_)[order])}) \
            .to_csv(os.path.join(OUT, f"hmm_params_{k}.csv"), index_label="stan")
        print(f"  HMM({k}): ll {sc:.1f}")
    pd.DataFrame(rows).to_csv(os.path.join(OUT, "hmm_comparison.csv"), index=False)
    pd.concat(states.values(), axis=1).to_parquet(os.path.join(OUT, "hmm_states.parquet"))


def run_tvtp(r: pd.Series, idx: pd.DataFrame, ft: pd.DataFrame, W: pd.DataFrame) -> None:
    d = pd.concat([r.rename("r"), idx[LAYERS + DIVS], ft[["vol7", "ret_past30"]]], axis=1) \
        .loc[START_H5:].dropna()
    e = d["r"] - d["r"].mean()
    w = W.loc[START_H5:].dropna()
    setups = {
        "dzienne MS(2)-GARCH-t": dict(y=e, data=d, kw=dict(model="garch", dist="t", mean=False),
                                   vol_ctrl=["vol7"], full_ctrl=["vol7", "ret_past30"]),
        "tygodniowe MS(2) zmienności": dict(y=w["lvol"], data=w, kw=dict(model="const", order_by="mean"),
                                           vol_ctrl=["lvol_lag"], full_ctrl=["lvol_lag", "ret_lag"]),
    }
    tests, coefs, probs = [], [], {}
    for freq, s in setups.items():
        base = None
        variants = [(z, None) for z in ["div_rozrzut"] + LAYERS + DIVS[1:]]
        variants += [("div_rozrzut", s["vol_ctrl"]), ("div_rozrzut", s["full_ctrl"]), ("div_rozrzut", LAYERS)]
        for z, ctrl in variants:
            t0 = time.time()
            o = tvtp_test(s["y"], s["data"][z], controls=None if ctrl is None else s["data"][ctrl],
                          base=base if ctrl is None else None, **s["kw"])
            if ctrl is None:
                base = o["base"]
            label = "brak (przejścia stałe)" if ctrl is None else " + ".join(ctrl)
            tests.append({"model": freq, "zmienna": z, "kontrole": label, "LR": o["LR"], "df": o["df"],
                          "p": o["p"], "ll_ograniczony": o["base"].loglik, "ll_pelny": o["full"].loglik,
                          "nobs": o["full"].nobs})
            coefs.append(o["full"].tvtp_coef.assign(model=freq, test_zmienna=z, kontrole=label))
            if z == "div_rozrzut" and ctrl is None:
                probs[freq] = pd.concat({"tvtp": o["full"].smoothed, "stale": o["base"].smoothed}, axis=1)
            print(f"  {freq} | {z} | {label}: LR {o['LR']:.2f}, p {o['p']:.4f} ({time.time() - t0:.0f} s)")
    pd.DataFrame(tests).to_csv(os.path.join(OUT, "tvtp_tests.csv"), index=False)
    pd.concat(coefs).to_csv(os.path.join(OUT, "tvtp_coefs.csv"), index=False)
    for freq, df in probs.items():
        df.columns = [f"{a}_{b}" for a, b in df.columns]
        name = "daily" if freq.startswith("dzienne") else "weekly"
        df.to_parquet(os.path.join(OUT, f"tvtp_probs_{name}.parquet"))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", choices=["daily", "weekly", "hmm", "tvtp"])
    a = ap.parse_args()
    os.makedirs(OUT, exist_ok=True)
    panel, idx, ft, r = load()
    W = weekly_frame(r, idx)
    steps = {"daily": lambda: run_daily(r), "weekly": lambda: run_weekly(W), "hmm": lambda: run_hmm(W),
             "tvtp": lambda: run_tvtp(r, idx, ft, W)}
    for name, fn in steps.items():
        if a.only and a.only != name:
            continue
        print(f"[{name}]")
        t0 = time.time()
        fn()
        print(f"[{name}] {time.time() - t0:.0f} s")
    json.dump({"panel_do": f"{panel['date'].max():%Y-%m-%d}", "policzono": pd.Timestamp.now().isoformat(timespec="minutes")},
              open(os.path.join(OUT, "meta.json"), "w"))


if __name__ == "__main__":
    main()
