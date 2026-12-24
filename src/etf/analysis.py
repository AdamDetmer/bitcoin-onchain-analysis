"""H6: czy wejście spotowych ETF-ów (11.01.2024) zmieniło rolę tłumu, wielorybów i instytucji.

Formalne testy zmiany na specyfikacji z H4 (notebook 02):
    y = log średniej zmienności zrealizowanej w kolejnych h dniach,
    x = kontrole HAR (zmienność z dnia, tygodnia, miesiąca) + zwrot z 30 dni
        + poziomy trzech indeksów i rozrzut (standaryzowane na całej próbie).

1. test Chowa z interakcjami: wszystkie współczynniki mogą się zmienić 11.01.2024; Wald (HAC) dla zmiany
   współczynników czterech zmiennych grup (osobno i łącznie),
2. załamanie w nieznanym momencie: statystyka Walda dla każdej daty z przedziału 15-85% próby i jej
   maksimum (sup-Wald, Andrews 1993); wartości krytyczne z symulacji granicy (q-wymiarowy most Browna),
3. współczynniki kroczące (okno 2 lata),
4. przepływ informacji między grupami: spillover Diebolda-Yilmaza i przyczynowość Grangera
   w VAR(tłum, wieloryby, instytucje, log zmienność) przed i po ETF-ach,
5. reżimy: czy wpływ rozrzutu na przejścia MS-GARCH zmienił się po ETF-ach (TVTP z interakcją, test LR).
6. odporność na skład indeksów: indeks o stałym składzie i wpływ każdej miary dochodzącej w trakcie próby.

Uruchomienie z katalogu głównego repo:
    python -m src.etf.analysis [--skip-tvtp]
Wyniki: data/processed/etf/
"""
import argparse
import json
import os
import time

import numpy as np
import pandas as pd
from scipy import stats
from statsmodels.regression.linear_model import OLS   # nie statsmodels.api (Windows blokuje _ets_smooth)
from statsmodels.tools.tools import add_constant

from src.divergence.index import build_index, future_targets
from src.macro.spillover import gfevd, spillover_table

OUT = os.path.join("data", "processed", "etf")
ETF = pd.Timestamp("2024-01-11")
START = "2018-02-01"
CONTROLS = ["rv_d", "rv_w", "rv_m", "ret_past30"]
LAYERS = ["tlum", "wieloryby", "instytucje", "div_rozrzut"]
NAMES = {"tlum": "tłum", "wieloryby": "wieloryby", "instytucje": "instytucje", "div_rozrzut": "rozrzut trzech grup"}
TRIM = 0.15


def frame(h: int = 30, fixed: bool = False) -> pd.DataFrame:
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
    idx = build_index(panel, fixed=fixed).set_index("date")
    t = future_targets(panel, horizon=h).set_index("date")
    d = idx[LAYERS].join(t[[f"rv_fwd{h}"] + CONTROLS]).rename(columns={f"rv_fwd{h}": "y"}).loc[START:].dropna()
    for c in LAYERS:
        d[c] = (d[c] - d[c].mean()) / d[c].std()
    return d


def split_fit(d: pd.DataFrame, date: pd.Timestamp, lags: int):
    """Model z pełną zmianą wszystkich współczynników w dniu `date`."""
    post = (d.index >= date).astype(float)
    base = d[CONTROLS + LAYERS]
    X = pd.concat([base, base.mul(post, axis=0).add_suffix("_po")], axis=1)
    X["po"] = post
    return OLS(d["y"], add_constant(X)).fit(cov_type="HAC", cov_kwds={"maxlags": lags})


def wald(res, cols) -> tuple[float, float]:
    b = res.params[cols].to_numpy()
    V = res.cov_params().loc[cols, cols].to_numpy()
    w = float(b @ np.linalg.solve(V, b))
    return w, float(stats.chi2.sf(w, len(cols)))


def chow(d: pd.DataFrame, lags: int) -> tuple[pd.DataFrame, dict]:
    res = split_fit(d, ETF, lags)
    rows = []
    for c in LAYERS:
        pre, dlt = res.params[c], res.params[f"{c}_po"]
        V = res.cov_params()
        se_post = np.sqrt(V.loc[c, c] + V.loc[f"{c}_po", f"{c}_po"] + 2 * V.loc[c, f"{c}_po"])
        rows.append({"zmienna": NAMES[c], "beta przed": pre, "t przed": res.tvalues[c],
                     "beta po": pre + dlt, "t po": (pre + dlt) / se_post,
                     "zmiana": dlt, "t zmiany": res.tvalues[f"{c}_po"], "p zmiany": res.pvalues[f"{c}_po"]})
    w_l, p_l = wald(res, [f"{c}_po" for c in LAYERS])
    w_a, p_a = wald(res, [c for c in res.params.index if c.endswith("_po") or c == "po"])
    return pd.DataFrame(rows), {"wald_grupy": w_l, "p_grupy": p_l, "df_grupy": len(LAYERS),
                                "wald_wszystko": w_a, "p_wszystko": p_a, "n": int(res.nobs),
                                "n_po": int((d.index >= ETF).sum())}


def supwald_null(q: int, n_steps: int = 2000, reps: int = 20000, trim: float = TRIM, seed: int = 0) -> np.ndarray:
    """Rozkład graniczny sup-Wald: sup_{pi in [trim, 1-trim]} |B(pi) - pi B(1)|^2 / (pi (1 - pi))."""
    rng = np.random.default_rng(seed)
    pis = np.arange(1, n_steps + 1) / n_steps
    keep = (pis >= trim) & (pis <= 1 - trim)
    out = np.empty(reps)
    for i in range(0, reps, 1000):
        k = min(1000, reps - i)
        W = np.cumsum(rng.standard_normal((k, n_steps, q)), axis=1) / np.sqrt(n_steps)
        BB = W[:, keep] - pis[keep][None, :, None] * W[:, -1:, :]
        out[i:i + k] = ((BB ** 2).sum(-1) / (pis[keep] * (1 - pis[keep]))[None]).max(1)
    return out


def sup_wald(d: pd.DataFrame, lags: int, step: int = 7) -> tuple[pd.DataFrame, dict]:
    n = len(d)
    cand = d.index[int(TRIM * n):int((1 - TRIM) * n)][::step]
    if ETF not in cand and d.index[int(TRIM * n)] <= ETF <= d.index[int((1 - TRIM) * n) - 1]:
        cand = cand.append(pd.DatetimeIndex([ETF])).sort_values()
    rows = []
    for t in cand:
        w, _ = wald(split_fit(d, t, lags), [f"{c}_po" for c in LAYERS])
        rows.append({"date": t, "wald": w})
    seq = pd.DataFrame(rows).set_index("date")["wald"]
    null = supwald_null(len(LAYERS))
    sup = float(seq.max())
    info = {"sup_wald": sup, "data_max": f"{seq.idxmax():%Y-%m-%d}", "p_sup": float((null >= sup).mean()),
            "kryt_10": float(np.quantile(null, 0.90)), "kryt_5": float(np.quantile(null, 0.95)), "kryt_1": float(np.quantile(null, 0.99)),
            "wald_etf": float(seq.get(ETF, np.nan)), "ranga_etf": float((seq <= seq.get(ETF, np.nan)).mean()),
            "zakres": f"{cand.min():%Y-%m-%d} – {cand.max():%Y-%m-%d}"}
    return seq.to_frame(), info


def rolling_coefs(d: pd.DataFrame, window: int = 730, step: int = 14, lags: int = 30) -> pd.DataFrame:
    rows = []
    for end in range(window, len(d) + 1, step):
        w = d.iloc[end - window:end]
        x = w[CONTROLS + LAYERS].copy()
        for c in LAYERS:
            x[c] = (x[c] - x[c].mean()) / x[c].std()
        r = OLS(w["y"], add_constant(x)).fit(cov_type="HAC", cov_kwds={"maxlags": lags})
        rows.append({"date": w.index[-1], **{f"b_{c}": r.params[c] for c in LAYERS}, **{f"se_{c}": r.bse[c] for c in LAYERS}})
    return pd.DataFrame(rows).set_index("date")


def flows(lags: int = 2, horizon: int = 10) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Spillover i Granger w VAR(tłum, wieloryby, instytucje, log zmienność dzienna) przed i po ETF-ach."""
    from statsmodels.tsa.vector_ar.var_model import VAR
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").set_index("date")
    idx = build_index(panel.reset_index()).set_index("date")
    V = pd.DataFrame({"tłum": idx["tlum"], "wieloryby": idx["wieloryby"], "instytucje": idx["instytucje"],
                      "zmienność": np.log((100 * panel["rv"]) ** 2)}).loc[START:].dropna()
    periods = {"przed ETF": V.loc[:ETF - pd.Timedelta(days=1)], "po ETF": V.loc[ETF:]}
    tabs, gr = [], []
    for name, D in periods.items():
        th = gfevd(D, lags=lags, horizon=horizon)
        sp = spillover_table(th)
        # spillover_table: "do" = co zmienna odbiera od innych, "od" = co przekazuje innym, netto = przekazuje - odbiera
        tabs.append(pd.DataFrame({"okres": name, "zmienna": D.columns, "przekazuje innym": sp["od"].to_numpy(),
                                  "odbiera od innych": sp["do"].to_numpy(), "netto": sp["netto"].to_numpy(),
                                  "całkowity": sp["total"]}))
        res = VAR(D).fit(lags)
        for cause in D.columns:
            for eff in D.columns:
                if cause == eff:
                    continue
                t = res.test_causality(eff, [cause], kind="f")
                gr.append({"okres": name, "przyczyna": cause, "skutek": eff, "F": float(t.test_statistic), "p": float(t.pvalue)})
    roll = []
    for end in range(365, len(V) + 1, 7):
        D = V.iloc[end - 365:end]
        sp = spillover_table(gfevd(D, lags=lags, horizon=horizon))
        net = sp["netto"]
        roll.append({"date": D.index[-1], "całkowity": sp["total"], **{f"netto {k}": float(net[k]) for k in V.columns}})
    return pd.concat(tabs, ignore_index=True), pd.DataFrame(gr), pd.DataFrame(roll).set_index("date")


def tvtp_interaction() -> dict:
    from src.regimes.markov import tvtp_test
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
    idx = build_index(panel).set_index("date")
    r = 100 * panel.set_index("date")["log_return"]
    d = pd.concat([r.rename("r"), idx["div_rozrzut"]], axis=1).loc[START:].dropna()
    d["div_rozrzut"] = (d["div_rozrzut"] - d["div_rozrzut"].mean()) / d["div_rozrzut"].std()
    d["po"] = (d.index >= ETF).astype(float)
    d["rozrzut_po"] = d["div_rozrzut"] * d["po"]
    e = d["r"] - d["r"].mean()
    o = tvtp_test(e, d[["rozrzut_po"]], controls=d[["div_rozrzut", "po"]], model="garch", dist="t", mean=False)
    c = o["full"].tvtp_coef
    return {"LR": o["LR"], "df": o["df"], "p": o["p"], "coef": c.to_dict(orient="records")}


def composition() -> pd.DataFrame:
    """Odporność na skład indeksów: t rozrzutu (zmienność 30 dni) dla pełnego indeksu, stałego składu,
    pełnego bez każdej z miar spoza stałego składu i stałego z każdą z nich; w podokresach
    (cały, przed ETF, po ETF, wspólna próba od 2021 r. przed ETF) - bez i z kontrolą poziomów grup."""
    from src.divergence.index import FIXED, _transform, layer_components, rolling_z
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    comps = layer_components(panel)
    # dodatkowa miara pozycjonowania dużych graczy z długą historią: fundusze lewarowane na CME (od 04.2018)
    lev = panel["cot_levfund_net_pct"].astype(float).ffill(limit=4)
    comps["wieloryby"] = comps["wieloryby"].assign(
        cot_levfund_net_pct=(rolling_z(_transform(lev, "level", panel["date"]))).to_numpy())
    t = future_targets(panel, 30).set_index("date")
    full = {k: list(v.columns) for k, v in comps.items()}

    def index(sel):
        I = pd.DataFrame({k: comps[k][sel[k]].mean(axis=1).where(comps[k][sel[k]].notna().sum(axis=1) >= 2) for k in comps})
        I["div_rozrzut"] = I[["tlum", "wieloryby", "instytucje"]].std(axis=1, ddof=0)
        return I.join(t[["rv_fwd30"] + CONTROLS]).loc[START:]

    periods = {"cały": (START, None), "przed ETF": (START, ETF - pd.Timedelta(days=1)), "po ETF": (ETF, None),
               "2021 – przed ETF": ("2021-01-15", ETF - pd.Timedelta(days=1))}

    def tstat(d, joint):
        xs = CONTROLS + (["tlum", "wieloryby", "instytucje"] if joint else []) + ["div_rozrzut"]
        dd = d[["rv_fwd30"] + xs].dropna()
        x = dd[xs].copy()
        for c in xs[len(CONTROLS):]:
            x[c] = (x[c] - x[c].mean()) / x[c].std()
        return float(OLS(dd["rv_fwd30"], add_constant(x)).fit(cov_type="HAC", cov_kwds={"maxlags": 30}).tvalues["div_rozrzut"])

    def row(name, sel):
        d = index(sel)
        r = {"wariant": name}
        for pn, (a, b) in periods.items():
            dd = d.loc[a:b]
            r[f"{pn}: t"] = tstat(dd, False)
            r[f"{pn}: t | poziomy"] = tstat(dd, True)
        return r

    full["wieloryby"].remove("cot_levfund_net_pct")       # nie jest w indeksie - tylko wariant "stały z:"
    rows = [row("pełny indeks", full), row("stały skład", FIXED)]
    for k, cols in {**full, "wieloryby": full["wieloryby"] + ["cot_levfund_net_pct"]}.items():
        for c in cols:
            if c in FIXED[k]:
                continue
            if c in full[k]:
                s = {kk: [x for x in v if not (kk == k and x == c)] for kk, v in full.items()}
                rows.append(row(f"pełny bez: {c}", s))
            s = {kk: list(v) + ([c] if kk == k else []) for kk, v in FIXED.items()}
            rows.append(row(f"stały z: {c}", s))
    return pd.DataFrame(rows)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-tvtp", action="store_true")
    a = ap.parse_args()
    os.makedirs(OUT, exist_ok=True)
    info = {}
    t0 = time.time()
    for h in (30, 7):
        d = frame(h)
        lags = max(h, 7)
        tab, ch = chow(d, lags)
        tab.to_csv(os.path.join(OUT, f"chow_h{h}.csv"), index=False)
        seq, sw = sup_wald(d, lags)
        seq.to_parquet(os.path.join(OUT, f"supwald_h{h}.parquet"))
        info[f"h{h}"] = {**ch, **sw}
        print(f"  h={h}: Chow grupy W={ch['wald_grupy']:.1f} p={ch['p_grupy']:.4f}; sup-Wald {sw['sup_wald']:.1f} ({sw['data_max']}) "
              f"p={sw['p_sup']:.3f}, ETF W={sw['wald_etf']:.1f} (ranga {sw['ranga_etf']:.2f}) [{time.time() - t0:.0f} s]", flush=True)
        if h == 30:
            rolling_coefs(d).to_parquet(os.path.join(OUT, "rolling_coefs.parquet"))
        # odporność: indeks o stałym składzie (bez źródeł, które dochodzą lub znikają w trakcie próby)
        tab_f, ch_f = chow(frame(h, fixed=True), lags)
        tab_f.to_csv(os.path.join(OUT, f"chow_fixed_h{h}.csv"), index=False)
        info[f"h{h}_staly_sklad"] = ch_f
        print(f"  h={h} stały skład: Chow grupy W={ch_f['wald_grupy']:.1f} p={ch_f['p_grupy']:.4f}", flush=True)
    composition().to_csv(os.path.join(OUT, "composition.csv"), index=False)
    print(f"  skład indeksów: gotowe [{time.time() - t0:.0f} s]", flush=True)
    sp, gr, roll = flows()
    sp.to_csv(os.path.join(OUT, "spillover_groups.csv"), index=False)
    gr.to_csv(os.path.join(OUT, "granger_groups.csv"), index=False)
    roll.to_parquet(os.path.join(OUT, "spillover_groups_rolling.parquet"))
    print(f"  przepływy: gotowe [{time.time() - t0:.0f} s]", flush=True)
    if not a.skip_tvtp:
        tv = tvtp_interaction()
        info["tvtp"] = tv
        print(f"  TVTP rozrzut x po ETF: LR {tv['LR']:.2f}, p {tv['p']:.4f} [{time.time() - t0:.0f} s]")
    elif os.path.exists(os.path.join(OUT, "info.json")):
        info["tvtp"] = json.load(open(os.path.join(OUT, "info.json"), encoding="utf-8")).get("tvtp")
    json.dump(info, open(os.path.join(OUT, "info.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=str)
    print(f"Gotowe -> {OUT}")


if __name__ == "__main__":
    main()
