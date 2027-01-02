"""Raport stanu projektu dla promotora: jeden samodzielny plik HTML (wykresy osadzone w pliku).

Liczby i wykresy są liczone z aktualnych wyników, więc po każdym przeliczeniu wystarczy:
    python -m src.summary.report
Wymaga: panel (src.sentiment.panel), src.regimes.run, src.regimes.oos, src.forecast.run.
Wynik: thesis/raport/stan_projektu.html
"""
import base64
import html
import io
import json
import os
import warnings

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402
from statsmodels.regression.linear_model import OLS  # noqa: E402
from statsmodels.tools.tools import add_constant  # noqa: E402

from src.divergence.index import LAYERS, build_index, future_targets  # noqa: E402
from src.regimes.evaluation import clark_west, diebold_mariano, model_confidence_set, qlike  # noqa: E402

warnings.filterwarnings("ignore")
OUT = os.path.join("thesis", "raport", "stan_projektu.html")
REG, FC = "data/processed/regimes", "data/processed/forecast"
ETF = pd.Timestamp("2024-01-11")

CROWD, WHALE, INST, ATT = "#e2692c", "#2a78d6", "#18a174", "#d9a21b"
INK, INK2, GRID, MUTED, RED = "#12161c", "#4a5361", "#e3e6eb", "#a3a9b3", "#c8384a"
plt.rcParams.update({
    "figure.dpi": 160, "figure.facecolor": "#ffffff", "axes.facecolor": "#ffffff", "savefig.facecolor": "#ffffff",
    "axes.edgecolor": "#c9ced6", "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
    "axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 10.5, "axes.titleweight": "bold",
    "axes.titlelocation": "left", "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2, "text.color": INK,
    "font.size": 9, "lines.linewidth": 1.1, "legend.frameon": False, "axes.axisbelow": True,
    "font.family": ["DejaVu Sans"],
})


def _png(fig) -> str:
    buf = io.BytesIO()
    fig.savefig(buf, format="png", bbox_inches="tight")
    plt.close(fig)
    return "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode()


def _years(ax):
    ax.xaxis.set_major_locator(mdates.YearLocator())
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))


def pl(x: float, d: int = 2) -> str:
    """Liczba po polsku (przecinek dziesiętny, spacja tysięcy)."""
    s = f"{x:,.{d}f}".replace(",", " ").replace(".", ",")
    return s.replace("-", "−")


def pval(p: float) -> str:
    return "&lt; 0,001" if p < 0.001 else pl(p, 3)      # tekst trafia do HTML


# ------------------------------------------------------------------------------------------------
# liczby i wykresy
# ------------------------------------------------------------------------------------------------

def compute() -> tuple[dict, dict]:
    N, F = {}, {}
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
    P = panel.set_index("date")
    idx = build_index(panel).set_index("date")
    nlp = pd.read_parquet("data/raw/sentiment/nlp_daily.parquet").set_index("date")
    import pyarrow.parquet as pq
    N["days"], N["vars"] = len(P), P.shape[1]
    N["start"], N["end"] = f"{P.index.min():%d.%m.%Y}", f"{P.index.max():%d.%m.%Y}"
    N["texts"] = int(nlp[[c for c in nlp if c.startswith("snt_n_")]].sum().sum())
    N["candles"] = pq.ParquetFile("data/raw/market/btc_5m.parquet").metadata.num_rows

    # F1: pokrycie danych
    groups = {
        "Tłum": [(c, d) for c, _, _, d in LAYERS["tlum"]],
        "Wieloryby": [(c, d) for c, _, _, d in LAYERS["wieloryby"]] + [("whale_tx_1k", "Transakcje > 1000 BTC (BigQuery)"),
                                                                     ("sopr_lth", "SOPR długoterminowych posiadaczy")],
        "Instytucje": [(c, d) for c, _, _, d in LAYERS["instytucje"]],
        "Teksty i uwaga": [("snt_n_tweets", "Tweety (Kaggle)"), ("snt_n_reddit", "Reddit"), ("snt_n_bluesky", "Bluesky"),
                           ("snt_n_hackernews", "Hacker News"), ("snt_n_cryptovision", "Newsy krypto (CryptoVision)"),
                           ("guardian_btc_share", "The Guardian"), ("wiki_en_bitcoin", "Wikipedia"), ("gt_bitcoin", "Google Trends")],
    }
    gcol = {"Tłum": CROWD, "Wieloryby": WHALE, "Instytucje": INST, "Teksty i uwaga": ATT}
    src = P.join(nlp[[c for c in nlp if c not in P]], how="left")
    rows = [(g, c, d) for g, items in groups.items() for c, d in items if c in src and src[c].notna().any()]
    N["n_measures"] = len(rows)
    fig, ax = plt.subplots(figsize=(9.6, 0.25 * len(rows) + 0.7))
    for i, (g, c, d) in enumerate(rows[::-1]):
        s = (src[c].where(src[c] > 0) if c.startswith("snt_n_") else src[c].ffill(limit=4)).notna().astype(int)
        seg_id = s.diff().fillna(s.iloc[0]).ne(0).cumsum()[s == 1]
        for _, seg in seg_id.groupby(seg_id):
            if len(seg) > 6:
                ax.barh(i, (seg.index[-1] - seg.index[0]).days, left=seg.index[0], color=gcol[g], height=0.62)
        ax.text(P.index.min() - pd.Timedelta(days=40), i, d, ha="right", va="center", fontsize=8, color=INK2)
    ax.set_yticks([]); ax.axvline(ETF, color=INK2, lw=0.8, ls=":"); _years(ax)
    ax.set_xlim(P.index.min(), P.index.max()); ax.grid(axis="y", visible=False)
    ax.legend(handles=[Patch(color=c, label=g) for g, c in gcol.items()], loc="lower left", ncol=4, bbox_to_anchor=(0, 1.0))
    F["coverage"] = _png(fig)

    # F2: trzy warstwy
    d = idx.loc["2018-02-01":]
    c = d[list(LAYERS)].corr()
    N["corr_ti"], N["corr_tw"], N["corr_wi"] = c.loc["tlum", "instytucje"], c.loc["tlum", "wieloryby"], c.loc["wieloryby", "instytucje"]
    fig, axes = plt.subplots(2, 1, figsize=(9.6, 4.6), sharex=True, gridspec_kw={"height_ratios": [1, 1.3]})
    axes[0].plot(P.loc[d.index.min():, "price"], color=INK); axes[0].set_yscale("log"); axes[0].set_title("Cena BTC (USD, skala log.)")
    for layer, col, name in [("tlum", CROWD, "Tłum"), ("wieloryby", WHALE, "Wieloryby"), ("instytucje", INST, "Instytucje")]:
        axes[1].plot(d.index, d[layer].rolling(30, min_periods=15).mean(), color=col, label=name)
    axes[1].axhline(0, color="#c9ced6", lw=0.8); axes[1].legend(loc="upper left", ncol=3)
    axes[1].set_title("Nastawienie trzech grup (średnia z 30 dni; > 0 = optymizm, kupowanie)")
    for ax in axes:
        ax.axvline(ETF, color=INK2, lw=0.8, ls=":")
    _years(axes[1])
    F["layers"] = _png(fig)

    # F3 + liczby H4
    t = future_targets(panel, 30).set_index("date")
    data = idx.join(t).loc["2018-02-01":]
    q = pd.qcut(data["div_rozrzut"], 5, labels=["Q1\nzgoda", "Q2", "Q3", "Q4", "Q5\nniezgoda"])
    vol = data.groupby(q, observed=True)["rv_fwd30"].apply(lambda x: 100 * np.sqrt(365) * np.exp(x).mean())
    N["q1"], N["q5"] = vol.iloc[0], vol.iloc[-1]
    CTRL = ["rv_d", "rv_w", "rv_m", "ret_past30"]

    def reg(df, target, extra=()):
        cols = ["div_rozrzut", *extra, *CTRL]
        x = df[[target] + cols].dropna()
        X = x[cols].copy()
        for cc in ["div_rozrzut", *extra]:
            X[cc] = (X[cc] - X[cc].mean()) / X[cc].std()
        r = OLS(x[target], add_constant(X)).fit(cov_type="HAC", cov_kwds={"maxlags": 30})
        return r.tvalues["div_rozrzut"]

    N["h4_t"] = reg(data, "rv_fwd30")
    N["h4_t_levels"] = reg(data, "rv_fwd30", ("tlum", "wieloryby", "instytucje"))
    N["h4_t_ret"] = reg(data, "ret_fwd30")
    N["h4_t_pre"] = reg(data[data.index < ETF], "rv_fwd30", ("tlum", "wieloryby", "instytucje"))
    N["h4_t_post"] = reg(data[data.index >= ETF], "rv_fwd30", ("tlum", "wieloryby", "instytucje"))
    fig, ax = plt.subplots(figsize=(5.2, 3.0))
    ax.bar([s for s in vol.index.astype(str)], vol, color=[MUTED] * 4 + [RED], width=0.7)
    for i, v in enumerate(vol):
        ax.text(i, v + 1, f"{v:.0f}%", ha="center", fontsize=8.5)
    ax.set_ylim(0, vol.max() * 1.18); ax.grid(axis="x", visible=False)
    ax.set_title("Zmienność w kolejnych 30 dniach (% rocznie)"); ax.set_xlabel("kwintyl niezgody trzech grup (dziś)")
    F["h4"] = _png(fig)

    # F4 + liczby H5
    wk = pd.read_parquet(f"{REG}/weekly_regimes.parquet")
    pw = pd.read_csv(f"{REG}/weekly_params_MS2.csv", index_col=0)
    N["calm_vol"], N["turb_vol"] = np.exp(pw["mu"].iloc[0]), np.exp(pw["mu"].iloc[1])
    N["calm_dur"], N["turb_dur"] = pw["duration"].iloc[0], pw["duration"].iloc[1]
    fig, ax = plt.subplots(figsize=(9.6, 2.7))
    ax.plot(P.loc[wk.index.min():, "price"], color=INK); ax.set_yscale("log")
    for d0, on in (wk["k2_r1"] > 0.5).items():
        if on:
            ax.axvspan(d0 - pd.Timedelta(days=6), d0, color=RED, alpha=0.16, lw=0)
    ax.axvline(ETF, color=INK2, lw=0.8, ls=":"); _years(ax)
    ax.set_title("Cena BTC; czerwone tło = reżim burzliwy (model Markowa na zmienności tygodniowej)")
    turb = wk["k2_r1"] > 0.5
    N["turb_now"] = bool(turb.iloc[-1])
    start = turb[::-1].ne(turb.iloc[-1]).idxmax()          # ostatni tydzień w innym reżimie
    N["regime_since"] = (start + pd.Timedelta(days=1)).strftime("%d.%m.%Y")
    F["regimes"] = _png(fig)
    tests = pd.read_csv(f"{REG}/tvtp_tests.csv")
    dz = tests[tests["model"].str.startswith("dzienne")]
    g = lambda z, k: dz[(dz["zmienna"] == z) & (dz["kontrole"] == k)].iloc[0]  # noqa: E731
    N["h5_lr"], N["h5_p"] = g("div_rozrzut", "brak (przejścia stałe)")[["LR", "p"]]
    N["h5_p_vol"] = g("div_rozrzut", "vol7")["p"]
    N["h5_p_volret"] = g("div_rozrzut", "vol7 + ret_past30")["p"]
    N["h5_p_levels"] = g("div_rozrzut", "tlum + wieloryby + instytucje")["p"]
    N["h5_p_crowd"] = g("tlum", "brak (przejścia stałe)")["p"]
    N["h5_p_whale"] = g("wieloryby", "brak (przejścia stałe)")["p"]
    N["h5_p_inst"] = g("instytucje", "brak (przejścia stałe)")["p"]
    od = pd.read_parquet(f"{REG}/oos_daily.parquet").set_index("date")
    var = od.pivot_table(index=od.index, columns="model", values="var")
    rv2 = np.exp(2 * od.groupby(level=0)["lrv"].first())
    post = var.index >= ETF
    a, b = qlike(rv2[post], var.loc[post, "TVTP: rozrzut"]), qlike(rv2[post], var.loc[post, "MS(2) stałe"])
    N["oos03_post"], N["oos03_post_p"] = 100 * (a.mean() / b.mean() - 1), diebold_mariano(a, b)["p"]
    pre = ~post
    a, b = qlike(rv2[pre], var.loc[pre, "TVTP: rozrzut"]), qlike(rv2[pre], var.loc[pre, "MS(2) stałe"])
    N["oos03_pre"], N["oos03_pre_p"] = 100 * (a.mean() / b.mean() - 1), diebold_mariano(a, b)["p"]

    # F5 + liczby turnieju
    fp = pd.read_parquet(f"{FC}/preds.parquet")
    if os.path.exists(f"{FC}/preds_deep.parquet"):
        fp = pd.concat([fp, pd.read_parquet(f"{FC}/preds_deep.parquet")], ignore_index=True)
    fp["ql"] = qlike(np.exp(fp["y"]), fp["pred_var"])
    fp["se"] = (fp["y"] - fp["pred_log"]) ** 2
    fmeta = json.load(open(f"{FC}/meta.json"))
    N["test_start"], N["test_end"] = pd.Timestamp(fmeta["test_start"]).strftime("%m.%Y"), pd.Timestamp(fmeta["test_end"]).strftime("%d.%m.%Y")
    SHOW = ["HAR", "HAR + rynek", "HAR + warstwy", "HAR + rynek + warstwy", "HAR + rynek + uwaga",
            "Elastic Net: wszystko", "XGBoost: HAR + rynek", "XGBoost: wszystko",
            "LSTM: HAR + rynek", "LSTM: wszystko", "Chronos-2: sama zmienność", "Chronos-2: + rynek i warstwy",
            "Chronos-2 dostrojony: sama zmienność", "Chronos-2 dostrojony: + rynek i warstwy",
            "GARCH-t", "MS(2)-GARCH-t", "MS(2)-GARCH-t + rozrzut (TVTP)"]
    res = {}
    for s in "AB":
        for h in (1, 7, 30):
            dd = fp[(fp["scheme"] == s) & (fp["h"] == h)]
            ql = dd.pivot(index="date", columns="model", values="ql").dropna()
            se = dd.pivot(index="date", columns="model", values="se").dropna()
            mcs = model_confidence_set(ql, block=max(h, 10))
            res[(s, h)] = pd.DataFrame({"vs": 100 * (ql.mean() / ql["HAR"].mean() - 1),
                                        "r2": 1 - se.mean() / se["HAR"].mean(), "mcs": mcs["w_zbiorze"]})

    def pair(a, b, s, h):
        dd = fp[(fp["scheme"] == s) & (fp["h"] == h)].pivot(index="date", columns="model", values="ql")
        r = diebold_mariano(dd[a], dd[b], lags=max(h, 5))
        return 100 * (dd[a].mean() / dd[b].mean() - 1), r["p"]

    N["t_market"] = {h: res[("B", h)].loc["HAR + rynek", "vs"] for h in (1, 7, 30)}
    N["t_best30"] = {s: res[(s, 30)].loc["HAR + rynek + warstwy", ["vs", "r2"]] for s in "AB"}
    N["t_lay30"] = {s: pair("HAR + rynek + warstwy", "HAR + rynek", s, 30) for s in "AB"}
    N["t_lay1"] = {s: pair("HAR + rynek + warstwy", "HAR + rynek", s, 1) for s in "AB"}
    N["t_layhar7"] = {s: pair("HAR + warstwy", "HAR", s, 7) for s in "AB"}
    N["t_tvtp"] = {s: pair("MS(2)-GARCH-t + rozrzut (TVTP)", "MS(2)-GARCH-t", s, 1) for s in "AB"}
    N["t_att30"] = {s: pair("HAR + rynek + uwaga", "HAR + rynek", s, 30) for s in "AB"}
    N["t_xgb1"] = res[("B", 1)].loc["XGBoost: wszystko", "vs"]

    def cw(big, small, s, h):
        dd = fp[(fp["scheme"] == s) & (fp["h"] == h)]
        pv_ = dd.pivot(index="date", columns="model", values="pred_log")
        y_ = dd[dd["model"] == "HAR"].set_index("date")["y"]
        return clark_west(y_, pv_[small], pv_[big], lags=max(h, 5))["p"]

    N["cw_lay"] = {(s, h): cw("HAR + rynek + warstwy", "HAR + rynek", s, h) for s in "AB" for h in (1, 7, 30)}
    N["t_lin_vs_chronos"] = pair("HAR + rynek + warstwy", "Chronos-2: + rynek i warstwy", "B", 30)
    direc = pd.read_csv(f"{FC}/direction.csv").set_index("model")
    N["dir_auc"] = direc.loc[["Logit: wszystko", "XGBoost: wszystko"], "AUC"].tolist()

    fig, axes = plt.subplots(1, 2, figsize=(9.6, 5.6), sharey=True)
    for ax, s, title in [(axes[0], "A", "A: uczony raz (do 12.2024)"), (axes[1], "B", "B: uczony ponownie co miesiąc")]:
        M = pd.DataFrame({h: res[(s, h)]["vs"] for h in (1, 7, 30)}).reindex(SHOW)
        S = pd.DataFrame({h: res[(s, h)]["mcs"] for h in (1, 7, 30)}).reindex(SHOW)
        ax.imshow(M.clip(-35, 35).to_numpy(), cmap="RdYlGn_r", vmin=-35, vmax=35, aspect="auto")
        for i in range(M.shape[0]):
            for j in range(3):
                v = M.iat[i, j]
                txt = "—" if pd.isna(v) else ("0%" if abs(v) < 0.5 else f"{v:+.0f}%".replace("-", "−")) + (" ★" if S.iat[i, j] == True else "")  # noqa: E712
                ax.text(j, i, txt, ha="center", va="center", fontsize=8, color=MUTED if pd.isna(v) else INK)
        ax.set_xticks(range(3)); ax.set_xticklabels(["1 dzień", "7 dni", "30 dni"])
        ax.set_yticks(range(len(SHOW))); ax.set_yticklabels(SHOW); ax.set_title(title); ax.grid(False)
    fig.tight_layout()
    F["tournament"] = _png(fig)

    # NLP
    v = pd.read_csv("data/processed/nlp/walidacja_stocktwits.csv").set_index("model")
    m = pd.read_csv("data/processed/nlp/walidacja_rynkowa.csv")
    N["auc"] = v["AUC bull vs bear"].to_dict()
    pv = m.pivot(index="korpus", columns="model", values="corr z F&G (7 dni)")
    N["fg_bluesky"] = pv.loc["bluesky", ["twitter", "cryptobert"]].tolist()
    N["fg_cv"] = pv.loc["cryptovision", "finbert"]
    mn = {"finbert": "FinBERT", "cryptobert": "CryptoBERT", "twitter": "Twitter-RoBERTa"}
    cn = {"tweets": "Tweety\n2012–2019", "reddit": "Reddit", "bluesky": "Bluesky\n2023–2026", "hackernews": "Hacker News",
          "cryptovision": "Newsy krypto"}
    fig, axes = plt.subplots(1, 2, figsize=(9.6, 3.0), gridspec_kw={"width_ratios": [1, 2]})
    x = v["AUC bull vs bear"].rename(index=mn)
    axes[0].barh(x.index, x, color=[MUTED, RED, WHALE]); axes[0].set_xlim(0.5, 1)
    for i, val in enumerate(x):
        axes[0].text(val + 0.01, i, f"{val:.2f}".replace(".", ","), va="center", fontsize=8.5)
    axes[0].set_title("Test na StockTwits (AUC)"); axes[0].grid(axis="y", visible=False)
    pv = pv.reindex([c for c in cn if c in pv.index])
    for j, (mod, col) in enumerate([("finbert", MUTED), ("cryptobert", RED), ("twitter", WHALE)]):
        if mod in pv:
            axes[1].bar(np.arange(len(pv)) + (j - 1) * 0.27, pv[mod], width=0.27, color=col, label=mn[mod])
    axes[1].set_xticks(range(len(pv))); axes[1].set_xticklabels([cn[c] for c in pv.index], fontsize=8)
    axes[1].set_title("Niezależny test: korelacja z Fear & Greed"); axes[1].legend(loc="upper left", ncol=3, fontsize=7.5)
    axes[1].grid(axis="x", visible=False)
    fig.tight_layout()
    F["nlp"] = _png(fig)

    # ocena poza próbą modeli reżimów (notebook 03)
    ls = od.pivot_table(index=od.index, columns="model", values="logscore")
    fig, ax = plt.subplots(figsize=(9.6, 2.8))
    ax.plot(ls.index, (ls["TVTP: rozrzut"] - ls["MS(2) stałe"]).cumsum(), color=RED, label="z niezgodą w przejściach")
    ax.plot(ls.index, (ls["TVTP: zmienność"] - ls["MS(2) stałe"]).cumsum(), color=WHALE, label="z samą bieżącą zmiennością")
    ax.axhline(0, color="#c9ced6", lw=0.8); ax.axvline(ETF, color=INK2, lw=0.8, ls=":"); _years(ax)
    ax.legend(loc="upper left", ncol=2); ax.set_title("Skumulowana przewaga log score nad modelem ze stałymi przejściami")
    F["oos03"] = _png(fig)
    N["oos03_gain"] = float((ls["TVTP: rozrzut"] - ls["MS(2) stałe"]).sum())
    N["oos03_days"] = len(ls)

    # turniej: prognoza a realizacja (30 dni, scenariusz B) i wkład grup (SHAP)
    dd = fp[(fp["scheme"] == "B") & (fp["h"] == 30)]
    pvv = dd.pivot(index="date", columns="model", values="pred_var")
    act = dd[dd["model"] == "HAR"].set_index("date")["y"]
    ann = lambda z: np.sqrt(365 * z)  # noqa: E731
    fig, ax = plt.subplots(figsize=(9.6, 3.0))
    ax.plot(act.index, ann(np.exp(act)), color=INK, lw=1.5, label="zrealizowana")
    for mname, col in [("HAR", MUTED), ("HAR + rynek", WHALE), ("HAR + rynek + warstwy", RED)]:
        ax.plot(pvv.index, ann(pvv[mname]), color=col, lw=1.0, label=mname)
    ax.legend(loc="upper right", ncol=4, fontsize=7.5)
    ax.xaxis.set_major_locator(mdates.MonthLocator(interval=3)); ax.xaxis.set_major_formatter(mdates.DateFormatter("%m.%Y"))
    ax.set_title("Zmienność w kolejnych 30 dniach (% rocznie): realizacja i prognozy z dnia prognozy")
    F["fc30"] = _png(fig)
    groups = fmeta["groups"]
    gof = {c: g for g, cols in groups.items() for c in cols}
    G = {}
    for h in (1, 7, 30):
        sh = pd.read_parquet(f"{FC}/shap_{h}.parquet").abs().mean()
        G[f"{h} d."] = sh.groupby(sh.index.map(gof)).sum()
    G = pd.DataFrame(G)
    G = 100 * G / G.sum()
    N["shap"] = G
    fig, ax = plt.subplots(figsize=(9.6, 1.9))
    left = np.zeros(3)
    names = {"har": "HAR", "rynek": "rynek", "warstwy": "warstwy (tłum, wieloryby, instytucje)", "uwaga": "uwaga i teksty",
             "makro": "spread Baa"}
    for g_, col in [("har", INK2), ("rynek", WHALE), ("warstwy", RED), ("uwaga", ATT), ("makro", INST)]:
        if g_ not in G.index:
            continue
        vals = G.loc[g_].to_numpy()
        ax.barh(G.columns, vals, left=left, color=col, label=names[g_], height=0.6)
        for i, (l_, w_) in enumerate(zip(left, vals)):
            if w_ > 7:
                ax.text(l_ + w_ / 2, i, f"{w_:.0f}%", ha="center", va="center", fontsize=8, color="white")
        left += vals
    ax.set_xlim(0, 100); ax.invert_yaxis(); ax.grid(axis="y", visible=False)
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1.0), ncol=4, fontsize=7.5)
    F["shap"] = _png(fig)

    # H8: VaR i ES poza próbą (notebook 05)
    from src.regimes.evaluation import fz0_loss, var_table
    from src.risk.economic import capital_charge, capital_stats, sharpe_diff_ci, strategy_stats, weekly_target_returns
    V = pd.read_parquet("data/processed/risk/var_es.parquet")
    HS = "Symulacja historyczna (500 dni)"

    def fzL(df, lv):
        return pd.DataFrame({m: fz0_loss(g.set_index("date")["r"], g.set_index("date")[f"VaR{lv:g}"],
                                         g.set_index("date")[f"ES{lv:g}"], lv) for m, g in df.groupby("model")}).dropna()

    pre_v, post_v = V[V["date"] < ETF], V[V["date"] >= ETF]
    show8 = ["GARCH-t", "MS(2)-GARCH-t", "MS(2)-GARCH-t + rozrzut (TVTP)", "HAR", "HAR + rynek", "HAR + rynek + warstwy",
             "HAR + rynek + warstwy, ogon zależny od niezgody", "XGBoost: wszystko"]
    rel = {}
    for pn, d in {"przed ETF (2021 – 01.2024)": pre_v, "po ETF (01.2024 – 2026)": post_v}.items():
        L = fzL(d, 0.025)
        rel[pn] = 100 * (L.mean() / L[HS].mean() - 1)
    RR = pd.DataFrame(rel).reindex(show8)
    N["h8_rel"] = RR
    fig, ax = plt.subplots(figsize=(9.6, 3.6))
    y = np.arange(len(RR))
    for j, (pn, col) in enumerate([(RR.columns[0], MUTED), (RR.columns[1], RED)]):
        ax.barh(y + (j - 0.5) * 0.38, RR[pn], height=0.38, color=col, label=pn)
    ax.set_yticks(y); ax.set_yticklabels(RR.index, fontsize=8); ax.invert_yaxis(); ax.axvline(0, color=INK2, lw=0.8)
    ax.set_xlabel("zmiana łącznej straty VaR–ES 2,5% względem symulacji historycznej (%)"); ax.grid(axis="y", visible=False)
    ax.legend(loc="lower right", fontsize=8)
    F["h8"] = _png(fig)
    Lp25, Lp5 = fzL(post_v, 0.025), fzL(post_v, 0.05)
    N["h8_tvtp"] = {lv: (100 * (L["MS(2)-GARCH-t + rozrzut (TVTP)"].mean() / L["MS(2)-GARCH-t"].mean() - 1),
                         diebold_mariano(L["MS(2)-GARCH-t + rozrzut (TVTP)"], L["MS(2)-GARCH-t"])["p"]) for lv, L in [(0.025, Lp25), (0.05, Lp5)]}
    tail = "HAR + rynek + warstwy, ogon zależny od niezgody"
    N["h8_tail5"] = (100 * (Lp5[tail].mean() / Lp5["HAR + rynek"].mean() - 1), diebold_mariano(Lp5[tail], Lp5["HAR + rynek"])["p"])
    fail1 = []
    for m, g in V.groupby("model"):
        t = var_table(g.set_index("date")["r"], g.set_index("date")["VaR0.01"], 0.01)
        if min(t["p Kupiec"], t["p Christoffersen (CC)"], t["p DQ"]) < 0.05:
            fail1.append(m)
    N["h8_fail1"] = fail1
    M7 = pd.read_parquet("data/processed/risk/var_es_multi.parquet").query("h == 7")
    rs = np.expm1(P["log_return"]).loc["2021-01-01":]
    W = {m: weekly_target_returns(g, rs) for m, g in M7.groupby("model")}
    N["h8_track"] = {m: strategy_stats(W[m])["odchylenie od celu ryzyka (pp)"] for m in [HS, "HAR + rynek", "HAR + rynek + warstwy"]}
    N["h8_sharpe_ci"] = sharpe_diff_ci(W["HAR + rynek"]["ret"], W["HAR + rynek + warstwy"]["ret"], block=28)
    N["h8_cap"] = {m: capital_stats(capital_charge(g))["średni kapitał (% pozycji)"] for m, g in V.groupby("model")}

    # infrastruktura
    import glob
    N["texts_raw"] = sum(pq.ParquetFile(f).metadata.num_rows for d in ["tweets", "bluesky", "hackernews", "cryptovision", "reddit", "guardian"]
                         for f in glob.glob(f"data/raw/text/{d}/**/*.parquet", recursive=True))
    N["tweets_raw"] = sum(pq.ParquetFile(f).metadata.num_rows for f in glob.glob("data/raw/text/tweets/*.parquet"))
    N["stocktwits"] = pq.ParquetFile("data/raw/text/stocktwits_labeled.parquet").metadata.num_rows
    N["iv_corr"] = P[["dvol_close", "dvol_reconstructed"]].corr().iloc[0, 1]
    ours = ["market", "sentiment", "text", "events", "divergence", "regimes", "forecast", "summary", "dashboard", "literature"]
    N["code_lines"] = sum(sum(1 for _ in open(f, encoding="utf-8")) for d in ours for f in glob.glob(f"src/{d}/*.py"))
    N["code_files"] = sum(len(glob.glob(f"src/{d}/*.py")) for d in ours)
    N["data_gb"] = sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk("data") for f in fs) / 1e9
    N["bq_start"] = pd.read_parquet("data/raw/market/bigquery_onchain_daily.parquet", columns=["date"])["date"].min().year
    try:
        N["slr_candidates"] = len(pd.read_csv("thesis/slr/kandydaci_openalex.csv"))
    except Exception:
        N["slr_candidates"] = 0
    return N, F


# ------------------------------------------------------------------------------------------------
# HTML
# ------------------------------------------------------------------------------------------------

CSS = """
/* Układ: wąska kolumna raportu + przyklejony spis treści po lewej (na telefonie nad treścią).
   Trzy kolory grup uczestników (tłum, wieloryby, instytucje) są stałym kodem w całym raporcie. */
:root {
  --bg: #f4f6f9; --surface: #ffffff; --ink: #12161c; --ink-2: #4a5361; --ink-3: #6b7482; --line: #dde2e9;
  --accent: #2448b8; --crowd: #e2692c; --whale: #2a78d6; --inst: #18a174; --att: #c8901a;
  --ok: #1f8a5b; --ok-bg: #e3f4ec; --wip: #a86a12; --wip-bg: #fbf0dc; --data: #4a5361; --data-bg: #e9ecf1;
  --plan: #5b4bb5; --plan-bg: #ecebfa; --warn-bg: #fdecec; --warn: #b42f3c;
  --display: "Archivo", "Segoe UI", system-ui, sans-serif;
  --body: "IBM Plex Sans", "Segoe UI", system-ui, sans-serif;
  --mono: "IBM Plex Mono", ui-monospace, "Cascadia Mono", Consolas, monospace;
}
@media (prefers-color-scheme: dark) { :root:not([data-theme="light"]) {
  --bg: #0f1217; --surface: #171b22; --ink: #e8ebf0; --ink-2: #b3bac6; --ink-3: #8a93a1; --line: #2a313b;
  --accent: #8fb0ff; --ok: #5cc898; --ok-bg: #16302a; --wip: #e3a94d; --wip-bg: #33280f; --data: #b3bac6; --data-bg: #252b34;
  --plan: #aea2ff; --plan-bg: #26223f; --warn-bg: #3a1c20; --warn: #ff8a94; color-scheme: dark } }
:root[data-theme="dark"] {
  --bg: #0f1217; --surface: #171b22; --ink: #e8ebf0; --ink-2: #b3bac6; --ink-3: #8a93a1; --line: #2a313b;
  --accent: #8fb0ff; --ok: #5cc898; --ok-bg: #16302a; --wip: #e3a94d; --wip-bg: #33280f; --data: #b3bac6; --data-bg: #252b34;
  --plan: #aea2ff; --plan-bg: #26223f; --warn-bg: #3a1c20; --warn: #ff8a94; color-scheme: dark }
* { box-sizing: border-box }
body { margin: 0; background: var(--bg); color: var(--ink); font: 15px/1.6 var(--body);
  padding-left: max(16px, env(safe-area-inset-left, 0px)); padding-right: max(16px, env(safe-area-inset-right, 0px)); }
.page { max-width: 1120px; margin: 0 auto; padding-block: 40px 80px; display: grid; grid-template-columns: 220px minmax(0, 1fr); gap: 48px; }
nav.toc { position: sticky; top: 24px; align-self: start; font-size: 13.5px; }
nav.toc .label { font: 600 11px/1 var(--body); letter-spacing: .08em; text-transform: uppercase; color: var(--ink-3); margin-bottom: 12px; }
nav.toc ol { list-style: none; margin: 0; padding: 0; display: grid; gap: 2px; counter-reset: s; }
nav.toc li { counter-increment: s; }
nav.toc a { display: grid; grid-template-columns: 22px 1fr; color: var(--ink-2); text-decoration: none; padding: 4px 0; border-radius: 4px; }
nav.toc a::before { content: counter(s); font: 500 12px/1.6 var(--mono); color: var(--ink-3); }
nav.toc a:hover, nav.toc a:focus-visible { color: var(--accent); outline: none; }
nav.toc ol ol { padding-left: 22px; margin: 2px 0 6px; counter-reset: none; }
nav.toc ol ol li { counter-increment: none; }
nav.toc ol ol a { grid-template-columns: 1fr; font-size: 12.5px; padding: 2px 0; }
nav.toc ol ol a::before { content: none; }
main { min-width: 0; }
header.cover { padding-bottom: 28px; border-bottom: 1px solid var(--line); margin-bottom: 8px; }
.stripe { display: flex; height: 4px; width: 132px; margin-bottom: 22px; border-radius: 2px; overflow: hidden; }
.stripe span { flex: 1 } .stripe span:nth-child(1) { background: var(--crowd) } .stripe span:nth-child(2) { background: var(--whale) } .stripe span:nth-child(3) { background: var(--inst) }
.kicker { font: 600 12px/1 var(--body); letter-spacing: .08em; text-transform: uppercase; color: var(--ink-3); }
h1 { font: 700 clamp(28px, 4.2vw, 40px)/1.12 var(--display); letter-spacing: -.01em; margin: 10px 0 12px; text-wrap: balance; }
.sub { font-size: 17px; color: var(--ink-2); max-width: 62ch; margin: 0 0 18px; }
.meta { display: flex; flex-wrap: wrap; gap: 6px 20px; font-size: 13px; color: var(--ink-3); }
.meta b { color: var(--ink-2); font-weight: 600 }
section { padding-top: 36px; scroll-margin-top: 16px; }
h2 { font: 700 23px/1.25 var(--display); margin: 0 0 12px; text-wrap: balance; display: flex; gap: 12px; align-items: baseline; }
h2 .n { font: 500 14px/1 var(--mono); color: var(--ink-3); }
h3 { font: 650 16.5px/1.35 var(--body); margin: 26px 0 8px; scroll-margin-top: 16px; }
p { margin: 0 0 12px; max-width: 70ch; }
.lead { font-size: 16px; color: var(--ink-2); }
ul.tight { margin: 0 0 12px; padding-left: 20px; max-width: 70ch; } ul.tight li { margin: 3px 0 }
.num { font-family: var(--mono); font-variant-numeric: tabular-nums; font-size: .93em; white-space: nowrap; }
.crowd { color: var(--crowd); font-weight: 600 } .whale { color: var(--whale); font-weight: 600 } .inst { color: var(--inst); font-weight: 600 }
.thesis { margin: 20px 0 6px; padding: 18px 22px; background: var(--surface); border: 1px solid var(--line); border-left: 4px solid var(--ink); border-radius: 6px; }
.thesis p { margin: 0; font-size: 16.5px; max-width: none } .thesis .kicker { display: block; margin-bottom: 8px }
.stats { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 1px; background: var(--line); border: 1px solid var(--line); border-radius: 6px; overflow: hidden; margin: 18px 0 6px; }
.stats div { background: var(--surface); padding: 14px 16px; }
.stats .v { font: 600 22px/1.1 var(--mono); font-variant-numeric: tabular-nums; }
.stats .k { font-size: 12.5px; color: var(--ink-3); margin-top: 4px; }
.tablewrap { overflow-x: auto; margin: 12px 0 16px; border: 1px solid var(--line); border-radius: 6px; background: var(--surface); }
table { border-collapse: collapse; width: 100%; font-size: 13.5px; }
th, td { text-align: left; padding: 9px 12px; border-bottom: 1px solid var(--line); vertical-align: top; }
th { font: 600 11.5px/1.3 var(--body); letter-spacing: .05em; text-transform: uppercase; color: var(--ink-3); background: var(--surface); }
tr:last-child td { border-bottom: 0 }
td.h { font: 600 13px/1.5 var(--mono); white-space: nowrap; }
.pill { display: inline-block; font: 600 11.5px/1 var(--body); padding: 5px 8px; border-radius: 999px; white-space: nowrap; }
.pill.ok { color: var(--ok); background: var(--ok-bg) } .pill.wip { color: var(--wip); background: var(--wip-bg) }
.pill.data { color: var(--data); background: var(--data-bg) } .pill.plan { color: var(--plan); background: var(--plan-bg) }
.bar { height: 6px; border-radius: 3px; background: var(--data-bg); overflow: hidden; min-width: 70px; margin-top: 6px; }
.bar i { display: block; height: 100%; background: var(--ok); }
figure { margin: 14px 0 18px; }
figure .img { background: #ffffff; border: 1px solid var(--line); border-radius: 6px; padding: 10px; }
figure img { display: block; width: 100%; height: auto; }
figcaption { font-size: 13px; color: var(--ink-3); margin-top: 8px; max-width: 75ch; }
.explain { display: grid; gap: 6px; margin-top: 10px; max-width: 75ch; }
.explain p { margin: 0; font-size: 14px; color: var(--ink-2); max-width: none; }
.explain .lbl { display: block; font: 600 11px/1.4 var(--body); letter-spacing: .07em; text-transform: uppercase; color: var(--ink-3); margin-bottom: 1px; }
.note { color: var(--ink-3); font-size: 12.5px; margin-top: 3px; }
.dot { display: inline-block; width: 9px; height: 9px; border-radius: 50%; margin-right: 8px; vertical-align: 1px; }
.dot.crowd { background: var(--crowd) } .dot.whale { background: var(--whale) } .dot.inst { background: var(--inst) }
.dot.att { background: var(--att) } .dot.muted { background: var(--ink-3) }
.two { display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 1.1fr); gap: 24px; align-items: start; }
.finding { display: grid; grid-template-columns: 28px minmax(0, 1fr); gap: 10px; margin: 10px 0; max-width: 72ch; }
.finding .mark { font: 700 13px/1.6 var(--mono); }
.finding .mark.y { color: var(--ok) } .finding .mark.n { color: var(--warn) } .finding .mark.q { color: var(--wip) }
.checks { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 12px 28px; margin: 12px 0; }
.checks div { font-size: 14px; } .checks b { display: block; font-weight: 600; }
.timeline { display: grid; gap: 8px; margin: 14px 0 18px; }
.trow { display: grid; grid-template-columns: 96px minmax(0, 1fr); gap: 16px; padding: 12px 0; border-top: 1px solid var(--line); }
.trow .when { font: 600 13px/1.5 var(--mono); color: var(--ink-2); }
.trow ul { margin: 0; padding-left: 18px; } .trow li { margin: 2px 0; font-size: 14.5px; }
.tag { font: 600 11px/1 var(--mono); padding: 3px 6px; border-radius: 4px; background: var(--data-bg); color: var(--ink-2); margin-left: 6px; white-space: nowrap; }
.cost { font: 600 12px/1 var(--mono); white-space: nowrap; }
.warn { background: var(--warn-bg); border-radius: 6px; padding: 14px 18px; margin: 12px 0; }
.warn p:last-child { margin-bottom: 0 }
ol.questions { padding-left: 22px; max-width: 72ch; } ol.questions li { margin: 8px 0; }
footer { margin-top: 48px; padding-top: 16px; border-top: 1px solid var(--line); font-size: 12.5px; color: var(--ink-3); }
a { color: var(--accent); }
@media (max-width: 860px) {
  .page { grid-template-columns: minmax(0, 1fr); gap: 8px; padding-block: 24px 56px; }
  nav.toc { position: static; border: 1px solid var(--line); border-radius: 6px; padding: 14px 16px; background: var(--surface); }
  .stats { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .two, .checks { grid-template-columns: minmax(0, 1fr); }
}
@media (prefers-reduced-motion: no-preference) { html { scroll-behavior: smooth } }
"""


def render(N: dict, F: dict) -> str:
    e = html.escape

    def fig(key, alt, read, takeaway):
        return (f'<figure><div class="img"><img src="{F[key]}" alt="{e(alt)}"></div>'
                f'<div class="explain"><p><span class="lbl">Jak czytać</span>{read}</p>'
                f'<p><span class="lbl">Co z tego wynika</span>{takeaway}</p></div></figure>')

    hyp = [
        ("H8", "<b>Hipoteza główna.</b> Modele ryzyka z sentymentem i reżimem dają lepsze prognozy VaR i ES poza próbą",
         "ok", "zrobione", 80, "Częściowe potwierdzenie: modele z bogatszą informacją wyraźnie lepsze od standardu; nastroje trzech grup dokładają 1–2% po wejściu ETF-ów. Odporne na filtr botów, spread Baa, test z 500 „fałszywymi tłumami” (p = 0,002) i usunięcie dowolnej z 17 miar (zysk maleje, znak zostaje). Efekt nie powtarza się jednak w innych klasach modeli (GAS, ES-CAViaR, lasy) i pochodzi z niewielu dni (notebook 12). Zostaje przy silniejszym modelu bazowym (−1,6%, p = 0,015), ale nie w dniach stresu; pozycje traderów z ETH nie potwierdzają sygnału z BTC. Ryzyko wyczytane z samych cen opcji daje równie dobrą prognozę, a wkład nastrojów ponad opcje jest kruchy (−1,4%, p = 0,024; przed poprawieniem cen 0,058; notebook 13). Zysk dotyczy tylko prognozy na 1 dzień; dla 7 i 30 dni go nie ma. W 2592 wariantach analizy 92% daje poprawę, ale typowa to ok. 1,2% (p = 0,052), więc 2,0% naszego modelu jest raczej zawyżone. Przy innych godzinach końca doby poprawa jest mniejsza: średnio 0,7% (p = 0,10; notebook 16). Na cenach z samej Binance wynosi 1,6% (p = 0,02), ale przed poprawkami danych ten test nie przeszedł (p = 0,07). Na Ethereum wynik się nie powtarza (+1,0%; notebook 14): efekt niosą wiek monet i opcje, których dla ETH nie mamy. Dalej: nowe źródła informacji z rozszerzeń (sekcja 7)."),
        ("H1", "Sentyment z tekstów niesie informację, której nie ma w miarach rynkowych ani w Fear &amp; Greed",
         "wip", "prawie gotowe", 80, "W większości niepotwierdzona, także na pełnym archiwum Reddita 2014–2026 (notebook 10): ton postów nie przewiduje zwrotów ani zmienności ponad rynkiem i Fear &amp; Greed, newsy krypto to w 46% echo rynku; jedynie ton mediów na świecie (GDELT) działa — przekornie (pozytywny ton → niższe zwroty, t ≈ −2,6). LLM (Qwen3-4B) też nie przewiduje zwrotów, a własny model douczony na jego etykietach nie okazał się lepszy od gotowego (notebook 11). Zostaje sprawdzenie na ręcznych etykietach."),
        ("H2", "Uwaga (ile się mówi) przewiduje zmienność, ton (jak się mówi) — kierunek reżimu",
         "ok", "zrobione", 70, "Uwaga → zmienność potwierdzona (Guardian t ≈ 3,5, Wikipedia 2,9, Google 2,3 ponad zmiennością zrealizowaną i implikowaną); ton → przejścia reżimów niepotwierdzone (mało przejść). Propozycja: „ton → kierunek ceny” (notebook 10)."),
        ("H3", "Zdarzenia informacyjne wywołują asymetryczne reakcje ceny i zachowań on-chain",
         "ok", "zrobione", 85, "Częściowe potwierdzenie (notebook 07): CPI, FOMC i NFP wywołują silny, ale krótki szok zmienności (po CPI 2,4×, wygasa w 10–20 minut), silniejszy po jastrzębich niespodziankach i w bessie. Inflacja wyższa od oczekiwań rynku zakładów Kalshi obniża cenę o ok. 0,8% w 15 minut (p = 0,028), a przed publikacją cena nie reaguje. Wpisy influencerów i kanałów z Telegrama i Bluesky opisują ruch ceny, a nie go wywołują."),
        ("H4", "Rozbieżność tłumu, wielorybów i instytucji wyprzedza wzrost ryzyka",
         "ok", "zrobione", 90, "Częściowe potwierdzenie: zapowiada zmienność, nie kierunek ceny; ponad nastrojem tłumu tylko po wejściu ETF-ów; sygnał niesie głównie pozycjonowanie największych traderów Binance (notebook 09)."),
        ("H5", "Sentyment i rozbieżność sterują przejściami między reżimami",
         "ok", "zrobione", 90, "Częściowe potwierdzenie: działa niezgoda (p = 0,004 po kalibracji symulacją), poziomy nastrojów grup nie. Poza próbą potwierdzone tylko po wejściu ETF-ów; bez pozycji top traderów Binance efekt słabnie, ale na pełnej próbie zostaje istotny (p 0,001 → 0,02), a od 2021 r. już nie (0,02 → 0,28)."),
        ("H6", "Wejście spotowych ETF-ów (01.2024) zmieniło rolę uczestników rynku",
         "ok", "zrobione", 70, "Słabe potwierdzenie (notebook 09): po ETF-ach zmienność zapowiada niezgoda grup, której wcześniej nie było widać, a instytucje silniej prowadzą tłum (spillover netto +5 → +12 pp); formalne testy zmiany są nieistotne (p 0,09–0,53), a największe załamanie przypada na 2020–2021 — ETF-y to kolejny etap instytucjonalizacji."),
        ("H7", "Powiązania BTC z rynkami tradycyjnymi zależą od reżimu", "ok", "zrobione", 75, "Nie potwierdzona w tej postaci: powiązania zależą od okresu (instytucjonalizacja), nie od reżimu. Korelacja z S&amp;P 500 ok. 0 przed 2020 r., ok. 0,45 po 2022 r.; BTC po ETF-ach silniej odbiera wstrząsy z rynków (spillover 12% → 29%). Z miar niepewności zmienność BTC zapowiadają tylko MOVE i uwaga krypto (ICEA); niezgoda grup istotna ponad VIX, MOVE, EPU, GPR i Baa (notebook 08)."),
    ]
    hyp_rows = "".join(
        f'<tr><td class="h">{h}</td><td>{t}<div class="note">{note}</div></td>'
        f'<td><span class="pill {cls}">{lab}</span><div class="bar" aria-hidden="true"><i style="width:{pct}%"></i></div></td></tr>'
        for h, t, cls, lab, pct, note in hyp)

    sources = [
        ("Rynek i derywaty", "crowd",
         f"Cena dzienna i świece 5-minutowe Binance ({pl(N['candles'] / 1e6, 2)} mln), Deribit (DVOL, funding, opcje: skośność, put/call), "
         f"rekonstrukcja zmienności implikowanej 2017–2021 z transakcji opcjami (korelacja z DVOL {pl(N['iv_corr'])}), Binance futures "
         "(pozycje long/short, otwarte kontrakty), Bitfinex (lewar), kimchi premium (Upbit), premia Coinbase."),
        ("Blockchain (wieloryby)", "whale",
         f"Pełny blockchain BTC od {N['bq_start']} r. w Google BigQuery (ok. 420 GB przetworzonych): duże transakcje, Coin Days Destroyed, "
         "wiek wydawanych monet, SOPR — liczone samodzielnie. CoinMetrics (przepływy na giełdy, MVRV), blockchain.com (sieć, górnicy)."),
        ("Instytucje", "inst",
         "Pozycje na CME (CFTC COT), przepływy do spotowych ETF-ów, premia GBTC liczona z raportów SEC (instytucje przed ETF-ami), rynek opcji."),
        ("Teksty", "att",
         f"Tweety ({pl(N['tweets_raw'] / 1e6, 1)} mln, 2012–2019, Kaggle), Bluesky, Reddit, Hacker News, newsy krypto (CryptoVision), The Guardian, "
         f"komunikaty FOMC; StockTwits z etykietami autorów ({pl(N['stocktwits'] / 1e6, 1)} mln) do walidacji. Razem {pl(N['texts_raw'] / 1e6, 1)} mln tekstów."),
        ("Uwaga", "att", "Odsłony Wikipedii (z archiwalnymi zrzutami), Google Trends, GDELT (liczba i ton artykułów na świecie)."),
        ("Makro, niepewność, zdarzenia", "muted",
         "S&amp;P 500, VIX, MOVE, dolar, złoto, ropa, rentowności, akcje COIN i MSTR; indeksy niepewności (EPU, GPR, UCRY, ICEA, TEU); "
         "kalendarz publikacji makro (ALFRED, wersje z dnia publikacji) i zdarzeń krypto 2012–2025."),
    ]
    src_rows = "".join(f'<tr><td><span class="dot {c}"></span><b>{g}</b></td><td>{t}</td></tr>' for g, c, t in sources)

    build = [
        ("Aktualizacja jednym poleceniem", "23 kroki pobierania i przeliczania; każde źródło dociąga tylko nowe dane."),
        ("Panel dzienny", f"{pl(N['days'], 0)} dni × {N['vars']} zmiennych, z opisem pochodzenia każdej kolumny."),
        ("Raport jakości danych", "Braki, najdłuższe luki, podejrzane skoki (odporny z-score) i znane zmiany metodologii źródeł."),
        ("Przegląd danych", "Samodzielna strona HTML z pokryciem i wykresem każdego szeregu — do szybkiej kontroli po aktualizacji."),
        ("Indeks trzech grup", "Standaryzacja tylko na przeszłości, kierunki miar ustawione tak, by plus oznaczał optymizm; miary rozbieżności."),
        ("Silnik modeli reżimów", "Markov-switching i MS-GARCH z przejściami zależnymi od zmiennych (TVTP), filtr Hamiltona i wygładzanie Kima; napisany od zera, zgodny ze statsmodels co do wiarygodności."),
        ("Biblioteka testów prognoz", "Diebold-Mariano, Model Confidence Set, Kupiec, Christoffersen, DQ, QLIKE, strata kwantylowa."),
        ("Turniej modeli", "Wspólny schemat nauki i testu dla 21 modeli: HAR, regresje, Elastic Net, XGBoost, LSTM (GPU), Chronos-2 bez uczenia i dostrojony, GARCH i MS-GARCH; dwa scenariusze, SHAP."),
        ("Filtr botów", "Reguły na poziomie konta i kampanii dla 3,2 mln kont; sentyment liczony ponownie bez botów, z porównaniem wpływu na wszystkie wyniki (notebook 06)."),
        ("Analiza wstępna", "Notebook 01: uwaga a zmienność, sentyment a zwroty, pierwszy model HMM, prognoza z wyjaśnieniem SHAP."),
        ("Kod i notebooki", f"Ok. {pl(N['code_lines'] / 1000, 1)} tys. linii w {N['code_files']} modułach; notebooki 00–10 i ten raport generowane z kodu; {pl(N['data_gb'], 1)} GB danych."),
    ]
    build_html = "".join(f"<div><b>{e(t)}</b>{e(d)}</div>" for t, d in build)

    G = N["shap"]
    lay30 = N["t_lay30"]
    tvtp = N["t_tvtp"]
    best30 = N["t_best30"]
    att30 = N["t_att30"]
    toc = [("streszczenie", "Streszczenie", []), ("hipotezy", "Hipotezy i stan", []),
           ("zbudowane", "Co zbudowaliśmy", [("dane", "Dane"), ("narzedzia", "Infrastruktura i narzędzia"),
                                             ("nlp", "Sentyment tekstów"), ("slr", "Przegląd literatury")]),
           ("wyniki", "Wyniki", [("h8", "Prognozy ryzyka (H8, główna)"), ("grupy", "Trzy grupy uczestników"), ("h4", "Niezgoda a ryzyko (H4)"),
                                  ("h5", "Reżimy rynku (H5)"), ("turniej", "Turniej modeli 2025–2026"),
                                  ("odpornosc", "Odporność: źródło sygnału niezgody"), ("inne", "H1, H2, H6, H7")]),
           ("metoda", "Zabezpieczenia metodyczne", []), ("plan", "Plan do czerwca 2027", []),
           ("propozycje", "Dalsze prace", [("uzgodnione", "Uzgodnione z promotorem"), ("wzmocnienie", "Wzmocnienie wyników"), ("rozszerzenia", "Do rozważenia")]),
           ("pytania", "Pytania do promotora", [])]
    toc_html = "".join(
        f'<li><a href="#{a}">{e(t)}</a>' + (("<ol>" + "".join(f'<li><a href="#{sa}">{e(st)}</a></li>' for sa, st in sub) + "</ol>") if sub else "") + "</li>"
        for a, t, sub in toc)

    strengthen = [
        ("Uzupełnienie luki w postach 2020–2023 — ZROBIONE", "Archiwum Reddita 2012–2026 (3,55 mln postów, bez botów) daje sentyment postów na każdy dzień od 2014 r. Po przeliczeniu całości: H5 i H8 silniejsze, H6 słabsza, a słaby ślad wyprzedzania Fear & Greed przez posty (H1) zniknął.", "S", "H1, H4"),
        ("Indeks o stałym składzie — ZROBIONE", "Wynik: sygnał niezgody w H4 i H5 niesie jedna miara — pozycje long/short największych traderów Binance (od 2021 r.); bez niej rozrzut nie zapowiada zmienności. Większa rola niezgody po ETF-ach utrzymuje się na wspólnej próbie od 2021 r., a model ogona z H8 dla ES 5% przetrwa usunięcie tej miary (−1,3%, p ≈ 0,04). Do rozważenia: przebudowa indeksu wielorybów wokół pozycjonowania dużych graczy (więcej giełd, CME, opcje).", "M", "H4–H8"),
        ("Oczyszczenie danych on-chain", "Duże transakcje zawierają resztę wracającą do nadawcy i przelewy wewnątrz giełd. Filtr takich transakcji (heurystyki adresów giełd) wzmocni warstwę wielorybów.", "M", "H4"),
    ]
    agreed = [
        ("Filtr botów — ZROBIONE", "Reguły dla kont i kampanii, sentyment bez botów, porównanie wpływu na H4, H5, turniej i H8 (notebook 06). Zostaje sprawdzenie precyzji filtra etykietami z LLM.", "M", "H1, H8"),
        ("LLM jako klasyfikator i test przecieku — ZROBIONE", "Qwen3-4B lepiej niż Twitter-RoBERTa odczytuje nastawienie autora (StockTwits: AUC 0,80 wobec 0,70), ale nie przewiduje zwrotów. W prognozie zwrotów przecieku nie wykryto. Przewaga w zgodności z Fear & Greed istnieje jednak tylko przed datą wiedzy modelu (04.2024), więc przecieku nie można tam wykluczyć. Drugi test, na modelach ChronoBERT, które nie znają przyszłości, też nie wykrył przecieku w prognozie zwrotu (p = 0,18). Trzeci, na czterech modelach o różnych datach wiedzy, nie rozstrzyga, bo nie wyszła kontrola metody (notebook 11).", "L", "H1, H8"),
        ("Własny model sentymentu krypto — ZROBIONY", "Dwa podejścia: nauka na StockTwits i destylacja 190 tys. etykiet LLM z podziałem czasowym (notebook 11). Drugi model dobrze naśladuje LLM (korelacja 0,77) i lepiej rozpoznaje nastawienie na StockTwits (AUC 0,77 wobec 0,70), ale nie spełnił kryterium ustalonego przed nauką: z Fear & Greed jest silniej związany tylko w 1 z 4 korpusów. W warstwie tłumu zostaje Twitter-RoBERTa. Do rozstrzygnięcia: ok. 500 ręcznych etykiet.", "L", "H1, H8"),
        ("Dostrojenie modelu typu foundation — ZROBIONE", "Chronos-2 dostrojony na historii zmienności BTC (LoRA i pełne dostrajanie, ustawienia wybrane na 2024 r., notebook 04, sekcja 3a). Wynik negatywny: na walidacji do −6% błędu względem zero-shot, ale w teście 2025–2026 bez trwałej poprawy — wariant z samą zmiennością pogorszył się o 6–34%, wariant z rynkiem i warstwami poprawił się przy 30 dniach o 13% (p ≈ 0,02) tylko przy dostrojeniu raz. Model liniowy z rynkiem i warstwami pozostaje lepszy, więc Chronos-2 nie wchodzi do VaR/ES. Do rozważenia: porównanie z TimesFM.", "L", "H8"),
        ("Makro, niepewność i zdarzenia — ZROBIONE (H7)", "Zależności BTC od S&P 500, VIX, MOVE, dolara, złota, ropy, rentowności, akcji COIN i MSTR, indeksów niepewności (EPU, GPR, UCRY, ICEA, TEU) oraz publikacji makro i zdarzeń krypto — w tym zmienne w czasie i zależne od reżimu korelacje, spillover Diebolda-Yilmaza, niepewność w przejściach reżimów (notebook 08). W H8: cała grupa makro pogarsza prognozy, pomaga tylko spread Baa. Reakcja na zdarzenia (H3) — notebook 07.", "L", "H7, H3, H8"),
    ]
    extensions = [
        ("Narracje w wiadomościach — ZROBIONE", "40 tematów z 117 tys. nagłówków Crypto News (kroki jak w BERTopic). Nie poprawiają prognozy zmienności (7 dni: +0,2% błędu, p = 0,77). Gdy zmienność rośnie, przybywa tekstów o cenie, rekordach i inflacji, więc narracje idą za rynkiem (notebook 10).", "M", "H2"),
        ("Przepływ informacji między grupami — ZROBIONE", "Transfer entropy między tłumem, wielorybami, instytucjami i ceną (notebook 09): przepływ instytucje → tłum rośnie po ETF-ach, ale nieistotnie (p ≈ 0,32); najsilniejsze przepływy idą od ceny do nastrojów.", "M", "H6"),
        ("Test zewnętrzny na Ethereum — ZROBIONY", "H8 nie powtarza się na ETH (+1,0% po starcie ETF-ów na ETH, p = 0,90). Z miarami dostępnymi dla obu kryptowalut efekt znika także na BTC, więc test pokazuje głównie, skąd bierze się zysk: z wieku monet na blockchainie i z opcji razem (−3,2%, p = 0,010; rozkład dodany po wynikach, notebook 14).", "M", "H8"),
        ("Solana jako trzecia kryptowaluta — ZROBIONA", "Nastroje zmierzone na Bitcoinie mają na SOL właściwy znak (−1,2%, p = 0,15), ale nie wygrywają istotnie z samym rynkiem. Własne nastroje SOL dają po starcie ETF-ów −1,3% (p = 0,04 po poprawce), lecz bez 5 najlepszych dni zysk znika. H8 pozostaje efektem Bitcoina (notebook 17).", "M", "H8"),
        ("Pułapki modeli godzinowych — ZROBIONE", "Kontrolowany eksperyment: same błędy oceny (dane z przyszłości, próg wybrany na teście, nakładanie pozycji) dają zwykłemu modelowi Sharpe w setkach. Po ich usunięciu średnia transakcja traci 0,08% (p = 0,76), a AUC samego kierunku to 0,51 (notebook 17).", "M", "metoda"),
    ]

    def rows(items):
        return "".join(f'<tr><td><b>{e(t)}</b><div class="note">{e(d)}</div></td>'
                       f'<td class="cost">{c}</td><td class="num">{e(h)}</td></tr>' for t, d, c, h in items)

    timeline = [
        ("XII 2026", ["Zrobione: filtr botów, archiwum Reddita, LLM i test przecieku, własny model sentymentu, zdarzenia (H3), makro (H7), test ETF (H6), Chronos-2", "Start prognoz na żywo i prerejestracja testu w przód H8 (22.12); osobna wersja 2 z oceną po 31.12.2028 (25.12)"]),
        ("I 2027", ["Ręczne etykiety ok. 500 postów: który model sentymentu jest lepszy", "Aktualizacja BigQuery; decyzja o warstwie pozycjonowania dużych graczy"]),
        ("II 2027", ["Jeśli własny model wygra na ręcznych etykietach: ponowny test H1 i H8", "Zaskoczenia makro i rynki zakładów w modelach ryzyka"]),
        ("III 2027", ["Wszystkie nowe źródła informacji w modelach ryzyka: ostateczny test H8", "Uwaga vs ton (H2)"]),
        ("IV 2027", ["Zamrożenie danych, ostateczne przeliczenie wszystkiego", "Testy odporności"]),
        ("V–VI 2027", ["Tekst pracy, przegląd literatury (SLR), poprawki"]),
    ]
    tl_html = "".join(f'<div class="trow"><div class="when">{w}</div><ul>' + "".join(f"<li>{e(i)}</li>" for i in items) + "</ul></div>"
                      for w, items in timeline)

    def plus(x, d=0):
        return ("+" if x > 0 else "") + pl(x, d)

    regime_now = "burzliwym" if N["turb_now"] else "spokojnym"
    HS_NAME = "Symulacja historyczna (500 dni)"

    return f"""<title>Tłum, wieloryby i instytucje</title>
<meta name="claude:viewport-fit-sides" content="cover">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<link rel="preconnect" href="https://fonts.googleapis.com"><link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Archivo:wght@600;700&family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:wght@400;500;600;700&display=swap">
<style>{CSS}</style>
<div class="page">
<nav class="toc" aria-label="Spis treści"><div class="label">Spis treści</div><ol>{toc_html}</ol></nav>
<main>
<header class="cover">
  <div class="stripe" aria-hidden="true"><span></span><span></span><span></span></div>
  <div class="kicker">Praca magisterska · stan projektu</div>
  <h1>Tłum, wieloryby i instytucje</h1>
  <p class="sub">Wielowarstwowa analiza wpływu sentymentu i zachowań uczestników rynku na reżimy i ryzyko Bitcoina</p>
  <div class="meta"><span><b>Dane do</b> {N['end']}</span><span><b>Rama</b> hipoteza rynków adaptacyjnych (Lo, 2004)</span><span><b>Termin</b> czerwiec 2027</span></div>
</header>

<section id="streszczenie"><h2><span class="n">1</span>Streszczenie</h2>
<p class="lead">Budujemy dzienne indeksy nastawienia trzech grup uczestników rynku — <span class="crowd">tłumu</span> (inwestorzy detaliczni), <span class="whale">wielorybów</span> (duzi posiadacze, dane z blockchainu) i <span class="inst">instytucji</span> (CME, ETF-y, opcje) — i sprawdzamy, czy ich nastroje i wzajemna niezgoda mówią coś o reżimie rynku i ryzyku. Rama teoretyczna: hipoteza rynków adaptacyjnych — dynamika rynku zależy od składu i zachowania jego uczestników.</p>
<div class="thesis"><span class="kicker">Wniosek na dziś</span>
<p><b>Modele ryzyka z bogatszą informacją są wyraźnie lepsze od standardu praktyki. Nastroje trzech grup dają małą, zależną od ustawień poprawę po ETF-ach, ale główny test nie przechodzi korekty BH obejmującej 97 testów.</b> Niezgoda tłumu, wielorybów i instytucji wiąże się z przyszłą zmiennością, nie z kierunkiem ceny; także ten efekt nie przechodzi globalnej korekty testów. W modelu VaR i ES informacja o grupach poprawia prognozę przez kształt ogona; sam wskaźnik niezgody tego nie robi. Przed ETF-ami ryzyko zapowiadała raczej euforia tłumu niż niezgoda — ETF-y zmieniły, kto napędza ryzyko (H6). Krachów nikt nie przewiduje.</p></div>
<div class="stats">
  <div><div class="v">{pl(N['days'], 0)}</div><div class="k">dni w panelu ({N['start'][-4:]}–{N['end'][-4:]}), {N['vars']} zmiennych</div></div>
  <div><div class="v">{pl(N['texts_raw'] / 1e6, 1)} mln</div><div class="k">zebranych tekstów, {pl(N['texts'] / 1e6, 1)} mln ocenionych modelami</div></div>
  <div><div class="v">{N['bq_start']}–{N['end'][-4:]}</div><div class="k">cały blockchain BTC przeliczony w BigQuery</div></div>
  <div><div class="v">7</div><div class="k">notebooków z wynikami; raport generowany z kodu</div></div>
</div>
</section>

<section id="hipotezy"><h2><span class="n">2</span>Hipotezy i stan</h2>
<p>Zgodnie z ustaleniem z promotorem <b>hipotezą główną jest H8</b>: praca ma przede wszystkim pokazać, czy informacja o nastrojach uczestników rynku i reżimach poprawia prognozy ryzyka. H4–H6 opisują mechanizm, z którego ta informacja pochodzi. Pasek pokazuje szacowany postęp prac.</p>
<div class="tablewrap"><table><thead><tr><th></th><th>Hipoteza</th><th>Stan</th></tr></thead><tbody>{hyp_rows}</tbody></table></div>
</section>

<section id="zbudowane"><h2><span class="n">3</span>Co zbudowaliśmy</h2>
<p class="lead">Większość dotychczasowej pracy to zebranie i oczyszczenie danych z kilkudziesięciu źródeł oraz narzędzia, na których stoją wyniki. Wszystko jest powtarzalne: od pobrania danych po ten raport.</p>

<h3 id="dane">Dane</h3>
<div class="tablewrap"><table><thead><tr><th>Grupa</th><th>Źródła i miary</th></tr></thead><tbody>{src_rows}</tbody></table></div>
{fig("coverage", "Wykres dostępności danych według grup",
     f"Każdy wiersz to jedna z {N['n_measures']} głównych miar, a pasek to okres, w którym są dla niej dane. Kolor oznacza grupę uczestników. Pionowa kropkowana linia to start spotowych ETF-ów (11.01.2024).",
     "Miary wielorybów z blockchainu obejmują całą historię, a miary instytucji zaczynają się dopiero w latach 2017–2018 (opcje, CME), przepływy ETF — w 2024 r. Dlatego analizy łączące trzy grupy zaczynają się w lutym 2018 r. W tekstach tweety kończą się w 2019 r., a Bluesky zaczyna w 2023 r.; ciągłość daje archiwum Reddita (2012–2026).")}

<h3 id="narzedzia">Infrastruktura i narzędzia</h3>
<div class="checks">{build_html}</div>

<h3 id="nlp">Sentyment tekstów</h3>
<p>Potok NLP: filtr języka, <b>filtr botów</b>, losowanie do 3000 tekstów dziennie z każdego korpusu, trzy gotowe modele językowe (FinBERT, CryptoBERT, Twitter-RoBERTa) uruchomione na GPU, dzienne indeksy sentymentu każdego korpusu i wspólny indeks postów, który wszedł do warstwy tłumu.</p>
<p><b>Filtr botów</b> (notebook 06): jawne reguły na poziomie konta (nazwa, wolumen, powtarzany szablon, notowania cen, linki, aktywność całodobowa, regularność publikacji) i odrzucanie akcji kopiuj-wklej. Skala zjawiska jest duża: ok. 1% kont na Twitterze publikuje połowę postów o Bitcoinie, na Bluesky 0,7% kont — 61% postów (udział botów rośnie tam do ok. 70% w latach 2025–2026), na Reddicie boty to ok. 1%. Boty głównie powtarzają ruchy ceny: na Bluesky sentyment samych ludzi jest silniej związany z nastrojem rynku (korelacja z Fear &amp; Greed 0,61 wobec 0,46) i słabiej z samym zwrotem dnia. Przy okazji odzyskaliśmy daty 28% postów Bluesky (błąd wczytywania), które wcześniej nie trafiały do sentymentu.</p>
{fig("nlp", "Walidacja modeli sentymentu",
     "Lewy panel: jak dobrze model odróżnia wpisy, które ich autorzy oznaczyli jako „bull” i „bear” (AUC; 0,5 = losowo, 1 = bezbłędnie). Prawy panel: korelacja dziennego sentymentu z indeksem Fear &amp; Greed, który nie korzysta z tych tekstów. To niezależny sprawdzian, czy model mierzy nastrój rynku.",
     f"CryptoBERT wygrywa pierwszy test (AUC {pl(N['auc']['cryptobert'])}), ale był trenowany właśnie na StockTwits, więc jego wynik jest zawyżony. Na niezależnych danych wypada najsłabiej (Bluesky: {pl(N['fg_bluesky'][1])} wobec {pl(N['fg_bluesky'][0])} dla Twitter-RoBERTa). Wybraliśmy Twitter-RoBERTa dla postów i FinBERT dla newsów ({pl(N['fg_cv'])}). Żaden model nie przewiduje zwrotu następnego dnia: sentyment reaguje na rynek, a nie go wyprzedza.")}

<h3 id="slr">Przegląd literatury</h3>
<p>Systematyczny przegląd (protokół PRISMA 2020) w siedmiu nurtach: sentyment tłumu, wieloryby i on-chain, instytucje i ETF-y, reżimy, ryzyko i zmienność z sentymentem, NLP i LLM, zdarzenia i regulacje. Kandydaci zebrani przez OpenAlex metodą kuli śnieżnej ({pl(N['slr_candidates'], 0)} prac); karty pilotażowe siedmiu prac w LaTeX-u (ok. 17 stron). Prace nad przeglądem są wstrzymane na rzecz analiz.</p>
</section>

<section id="wyniki"><h2><span class="n">4</span>Wyniki</h2>

<h3 id="h8">Prognozy ryzyka poza próbą (H8, hipoteza główna)</h3>
<p>Jednodniowy Value at Risk i Expected Shortfall zwrotu BTC (poziomy 1%, 2,5% — standard bazylejski — i 5%) z dziesięciu modeli, prognozy kroczące: od 01.2021 modele uczone co miesiąc wyłącznie na przeszłych danych. Dwa okresy oceny: przed wejściem ETF-ów i po nim. Porównanie łączną stratą VaR–ES (FZ0; Fissler i Ziegel, 2016), testy wsteczne Kupca, Christoffersena, DQ i test ES.</p>
{fig("h8", "Łączna strata VaR–ES modeli względem symulacji historycznej",
     "Każdy słupek to zmiana łącznej straty VaR–ES (poziom 2,5%) danego modelu względem symulacji historycznej z 500 dni — standardu praktyki. Wartość ujemna = model prognozuje ryzyko lepiej. Szare słupki: okres przed ETF-ami, czerwone: po nich.",
     f"Modele oparte na zmienności z danych 5-minutowych i rynku opcji mają stratę niższą o ok. <span class='num'>{pl(-N['h8_rel'].loc['HAR + rynek'].iloc[0], 0)}%</span> przed ETF-ami i <span class='num'>{pl(-N['h8_rel'].loc['HAR + rynek'].iloc[1], 0)}%</span> po nich; modele GARCH ze zwrotów dziennych są w środku. Testy wsteczne VaR 1% w latach 2021–2026 odrzucają: {', '.join(N['h8_fail1'])}; wszystkie modele z danymi 5-minutowymi je przechodzą.")}
<div class="finding"><span class="mark y">1</span><span><b>Nastroje grup zmieniają kształt ogona, nie tylko skalę</b>: model, w którym nastroje i niezgoda przesuwają kwantyl zwrotu, po ETF-ach obniża stratę VaR–ES 5% o <span class="num">{pl(-N['h8_tail5'][0], 1)}%</span> względem modelu z samym rynkiem (<span class="num">p = {pval(N['h8_tail5'][1])}</span>); wynik jest odporny na filtr botów. Same warstwy w skali ryzyka nic nie dodają. Zysk dają indeksy trzech grup, a nie sam rozrzut między nimi (notebook 12).</span></div>
<div class="finding"><span class="mark q">2</span><span><b>Niezgoda w modelu reżimów: mała poprawa po ETF-ach</b>: MS-GARCH z rozrzutem trzech grup w przejściach ma stratę niższą o <span class="num">{pl(-N['h8_tvtp'][0.025][0], 1)}%</span> (ES 2,5%, <span class="num">p = {pval(N['h8_tvtp'][0.025][1])}</span>) i <span class="num">{pl(-N['h8_tvtp'][0.05][0], 1)}%</span> (5%, <span class="num">p = {pval(N['h8_tvtp'][0.05][1])}</span>) niż ten sam model bez niej; przed ETF-ami różnicy nie ma. Oba modele są jednak słabsze od prostego HAR + rynek.</span></div>
<div class="finding"><span class="mark q">3</span><span><b>Wartość ekonomiczna to precyzja kontroli ryzyka, nie zysk</b>: w strategii ze stałym ryzykiem 40% rocznie (zmiana pozycji co tydzień) odchylenie od celu wynosi <span class="num">{pl(N['h8_track']['HAR + rynek + warstwy'], 1)}</span> pp z warstwami, <span class="num">{pl(N['h8_track']['HAR + rynek'], 1)}</span> pp bez nich i <span class="num">{pl(N['h8_track'][HS_NAME], 1)}</span> pp dla symulacji historycznej. Różnica Sharpe'a z warstwami (<span class="num">{plus(N['h8_sharpe_ci'][0], 2)}</span>, 90% przedział od <span class="num">{pl(N['h8_sharpe_ci'][1], 2)}</span> do <span class="num">{pl(N['h8_sharpe_ci'][2], 2)}</span>) jest nieodróżnialna od szumu, bo zysk zależy od trendu ceny. Wymóg kapitałowy w stylu Bazylei: <span class="num">{pl(N['h8_cap']['HAR + rynek + warstwy, ogon zależny od niezgody'], 1)}%</span> wartości pozycji z ogonem zależnym od niezgody wobec <span class="num">{pl(N['h8_cap']['HAR + rynek'], 1)}%</span> bez warstw.</span></div>
<div class="finding"><span class="mark n">4</span><span><b>Gdzie efektu nie ma</b>: w VaR i ES na 7 i 30 dni różnice są nieistotne (ogon zwrotów wielodniowych zależy od trendu), a prawdopodobieństwa krachu (spadek o ponad 10% w tydzień) nie przewiduje żaden model.</span></div>
<div class="finding"><span class="mark y">5</span><span><b>To treść nastrojów, nie dodatkowe parametry</b>: ten sam model karmiony nastrojami przesuniętymi w czasie (500 „fałszywych tłumów”) ani razu nie dorównał po ETF-ach prawdziwym nastrojom (<span class="num">−2,0%</span> wobec mediany <span class="num">+0,6%</span>, <span class="num">p = 0,002</span>; notebook 12).</span></div>
<div class="finding"><span class="mark q">6</span><span><b>Efekt zależy od klasy modelu</b>: nastroje dodane do GAS, ES-CAViaR i dwóch lasów kwantylowych zmieniają stratę po ETF-ach średnio o <span class="num">−0,2%</span> (<span class="num">p = 0,12</span>); w żadnym z czterech modeli poprawa nie jest istotna.</span></div>

<div class="finding"><span class="mark q">7</span><span><b>Efekt zależy od godziny końca doby</b>: przy 12 różnych godzinach poprawa wynosi średnio <span class="num">0,7%</span> (<span class="num">p = 0,10</span>), a istotna jest tylko o północy UTC, używanej w całej pracy (<span class="num">2,0%</span>). Znak jest wszędzie ten sam. Od sposobu liczenia zmienności wynik nie zależy (notebook 16).</span></div>
<div class="finding"><span class="mark q">!</span><span><b>Dane poprawione i całość przeliczona 24.12.2026</b>: Yahoo miało ok. 175 dni z ceną niezgodną z giełdami, prawie wszystkie sprzed 2023 r., a raporty CFTC po zamknięciach rządu USA wchodziły za wcześnie. Po poprawkach H8 daje <span class="num">2,0%</span> (<span class="num">p = 0,006</span>), a na cenach wyłącznie z Binance <span class="num">1,6%</span> (<span class="num">p = 0,02</span>). Ten drugi test przed poprawkami nie przeszedł (<span class="num">p = 0,07</span>), więc wynik jest kruchy (notebook 16).</span></div>
<div class="finding"><span class="mark q">8</span><span><b>Zysk niosą pozycje i ceny, nie wpisy</b>: najwięcej wnosi premia Coinbase (<span class="num">−1,1</span> pkt proc.) i proporcja pozycji wszystkich kont na Binance (<span class="num">−0,9</span>); ton postów lekko szkodzi (<span class="num">+0,1</span>). Pozycje największych traderów z OKX nie powtarzają sygnału z Binance (<span class="num">p = 0,47</span>). Nastroje pomagają tylko przy ryzyku spadków, nie wzrostów (notebook 16).</span></div>

<h3 id="grupy">Trzy grupy uczestników</h3>
{fig("layers", "Cena BTC i indeksy trzech grup",
     "Górny panel to cena w skali logarytmicznej. Dolny to indeksy trzech grup wygładzone średnią z 30 dni; zero to typowy poziom z ostatniego roku, wartości dodatnie oznaczają optymizm, kupowanie albo pozycje długie.",
     f"Tłum i instytucje poruszają się podobnie (korelacja {pl(N['corr_ti'])}), a wieloryby często w przeciwną stronę niż tłum ({pl(N['corr_tw'])}) i niezależnie od instytucji ({pl(N['corr_wi'])}). Trzy indeksy nie mierzą więc tego samego nastroju. To uzasadnia osobne warstwy zamiast jednego „indeksu sentymentu” i sens mierzenia niezgody między nimi.")}

<h3 id="h4">Niezgoda grup zapowiada ryzyko (H4)</h3>
<div class="two"><div>
<p>Miara niezgody to odchylenie standardowe indeksów trzech grup w danym dniu. Regresje predykcyjne z kontrolą bieżącej zmienności (model HAR) i błędami Neweya-Westa:</p>
<div class="finding"><span class="mark y">TAK</span><span>Większa niezgoda dziś → wyższa zmienność w kolejnym miesiącu (<span class="num">t = {pl(N['h4_t'], 1)}</span>){", także ponad nastrojami samych grup" if N['h4_t_levels'] > 1.96 else "; na całym okresie nie ponad nastrojami samych grup — wtedy dominuje euforia tłumu"} (<span class="num">t = {pl(N['h4_t_levels'], 1)}</span>).</span></div>
<div class="finding"><span class="mark n">NIE</span><span>Kierunku ceny niezgoda nie przewiduje (<span class="num">t = {pl(N['h4_t_ret'], 1)}</span>).</span></div>
<div class="finding"><span class="mark q">ETF</span><span>Ponad nastrojami grup: przed ETF-ami <span class="num">t = {pl(N['h4_t_pre'], 1)}</span>, po ETF-ach <span class="num">t = {pl(N['h4_t_post'], 1)}</span>.</span></div>
</div>
{fig("h4", "Zmienność według kwintyli niezgody",
     "Dni od 02.2018 podzielone na pięć równych grup według poziomu niezgody w danym dniu; słupek to średnia zmienność, która wystąpiła w kolejnych 30 dniach.",
     f"Zmienność rośnie od <span class='num'>{pl(N['q1'], 0)}%</span> przy największej zgodzie do <span class='num'>{pl(N['q5'], 0)}%</span> przy największej niezgodzie. Regresje obok pokazują, że nie jest to tylko skutek tego, że rynek był już niespokojny.")}
</div>

<h3 id="h5">Reżimy rynku i przejścia między nimi (H5)</h3>
{fig("regimes", "Cena BTC z zaznaczonym reżimem burzliwym",
     "Model Markowa dzieli tygodnie na spokojne i burzliwe wyłącznie na podstawie zmienności; czerwone tło to tygodnie, w których prawdopodobieństwo burzy przekracza 0,5. Nastroje grup nie są tu używane, więc można je potem uczciwie testować.",
     f"Reżim spokojny ma ok. <span class='num'>{pl(N['calm_vol'], 0)}%</span> zmienności rocznie i trwa średnio <span class='num'>{pl(N['calm_dur'], 0)}</span> tygodni, burzliwy — ok. <span class='num'>{pl(N['turb_vol'], 0)}%</span> i <span class='num'>{pl(N['turb_dur'], 0)}</span> tygodni. Po 2022 r. burz jest wyraźnie mniej. Od tygodnia zaczynającego się {N['regime_since']} rynek jest w reżimie {regime_now}.")}
<p>Test: w modelu MS-GARCH z prawdopodobieństwami przejść zależnymi od zmiennych (TVTP) sprawdzamy, co zmienia szansę wyjścia ze spokoju (dzień po dniu, 02.2018–12.2026).</p>
<div class="tablewrap"><table><thead><tr><th>Zmienna sterująca przejściami</th><th>p (test LR)</th></tr></thead><tbody>
<tr><td><b>Niezgoda (rozrzut trzech grup)</b></td><td class="num"><b>{pval(N['h5_p'])}</b></td></tr>
<tr><td>niezgoda ponad bieżącą zmiennością</td><td class="num">{pval(N['h5_p_vol'])}</td></tr>
<tr><td>niezgoda ponad zmiennością i zwrotem</td><td class="num">{pval(N['h5_p_volret'])}</td></tr>
<tr><td>niezgoda ponad nastrojami trzech grup</td><td class="num">{pval(N['h5_p_levels'])}</td></tr>
<tr><td><span class="crowd">Tłum</span> / <span class="whale">wieloryby</span> / <span class="inst">instytucje</span> (osobno)</td><td class="num">{pval(N['h5_p_crowd'])} / {pval(N['h5_p_whale'])} / {pval(N['h5_p_inst'])}</td></tr>
</tbody></table></div>
<p>Wysoka niezgoda skraca okresy spokoju. Dotyczy to wejść w kilkudniowe wybuchy zmienności; długich okresów burzy niezgoda nie wyprzedza. Instytucje nie zmieniają przejść wcale.</p>
{fig("oos03", "Ocena poza próbą modelu reżimów",
     "Modele są szacowane co kwartał od 2021 r. wyłącznie na danych z przeszłości i prognozują kolejne dni. Krzywa rośnie, gdy model z niezgodą w przejściach daje lepszą prognozę rozkładu zwrotu (log score) niż model ze stałymi przejściami, a spada, gdy gorszą. Niebieska krzywa to kontrola: model z samą bieżącą zmiennością.",
     f"Na całym okresie ({pl(N['oos03_days'], 0)} dni) model z niezgodą nie jest istotnie lepszy od modelu bez niej. Pomaga dopiero po wejściu ETF-ów, w prognozie samej zmienności: błąd niższy o <span class='num'>{pl(-N['oos03_post'], 1)}%</span> (<span class='num'>p = {pval(N['oos03_post_p'])}</span>); przed nim różnica jest nieistotna (<span class='num'>p = {pval(N['oos03_pre_p'])}</span>).")}

<h3 id="turniej">Turniej modeli: nauka do 2024, test {N['test_start']} – {N['test_end']}</h3>
<p>Dziewiętnaście modeli — od HAR przez XGBoost i sieć LSTM po Chronos-2, wstępnie wytrenowany model szeregów czasowych używany bez uczenia i po dostrojeniu na danych BTC — prognozuje zmienność w kolejnych 1, 7 i 30 dniach. Dane testowe nie są używane do żadnej decyzji; z nauki usuwamy dni, których okno prognozy sięga w okres testu. Miara błędu: QLIKE (Patton, 2011), punkt odniesienia: model HAR (Corsi, 2009), standard w prognozowaniu zmienności.</p>
{fig("tournament", "Mapa wyników turnieju modeli",
     "Wiersze to modele, kolumny to horyzonty prognozy. Liczba to zmiana błędu względem HAR na okresie testowym (−20% = błąd o 20% mniejszy niż w HAR); zielone = lepiej, czerwone = gorzej. Gwiazdka oznacza model w zbiorze najlepszych modeli, których nie da się od siebie odróżnić statystycznie (Model Confidence Set, 10%). Lewy panel: model uczony raz na danych do 2024 r.; prawy: uczony ponownie co miesiąc. Kreska: model GARCH z reżimami liczony tylko na 1 dzień.",
     f"Najwięcej daje rynek opcji: dodanie zmienności implikowanej obniża błąd o <span class='num'>{pl(-N['t_market'][1], 0)}%</span>, <span class='num'>{pl(-N['t_market'][7], 0)}%</span> i <span class='num'>{pl(-N['t_market'][30], 0)}%</span>. Model z naszymi warstwami jest najlepszy przy 30 dniach w obu scenariuszach (R² poza próbą <span class='num'>{pl(best30['A']['r2'])}</span> i <span class='num'>{pl(best30['B']['r2'])}</span>), a jego przewaga nad modelem bez warstw (<span class='num'>{pl(lay30['A'][0], 0)}%</span> i <span class='num'>{pl(lay30['B'][0], 0)}%</span>) jest <b>istotna w teście Clarka-Westa</b> (<span class='num'>p = {pval(N['cw_lay'][('A', 30)])}</span> i <span class='num'>{pval(N['cw_lay'][('B', 30)])}</span>), właściwym dla porównania modelu z dodatkowymi zmiennymi z modelem bez nich; zwykły test Diebolda-Mariano jest tu zbyt ostrożny (<span class='num'>p = {pval(lay30['A'][1])}</span> i <span class='num'>{pval(lay30['B'][1])}</span>). Przy 1 i 7 dniach warstwy ponad rynkiem nic nie dodają. MS-GARCH z niezgodą w przejściach bije ten sam model bez niej (<span class='num'>{pl(tvtp['A'][0], 1)}%</span>, <span class='num'>p = {pval(tvtp['A'][1])}</span>), co potwierdza H5 na nowych danych. Przy 1 dniu najlepszy jest XGBoost (<span class='num'>{pl(N['t_xgb1'], 0)}%</span>): nieliniowo łączy dzień tygodnia z poziomem zmienności. Przy 7 i 30 dniach wygrywają modele liniowe. LSTM i Chronos-2 nie pokonują modelu liniowego z rynkiem i warstwami; przy 30 dniach model liniowy jest lepszy od Chronos-2 z tymi samymi zmiennymi, na granicy istotności (<span class='num'>{pl(N['t_lin_vs_chronos'][0], 0)}%</span>, <span class='num'>p = {pval(N['t_lin_vs_chronos'][1])}</span>). Dostrojenie Chronos-2 na historii BTC nie zmienia tego obrazu: na walidacji w 2024 r. obniżało błąd do 6%, ale w teście ta przewaga się nie utrzymała (wynik negatywny, notebook 04). LSTM na wszystkich zmiennych jest przeuczony. Modele GARCH liczone z dziennych zwrotów przegrywają przy 1 dniu z modelami opartymi na zmienności z danych 5-minutowych, co jest znanym wynikiem w literaturze. Przy 7 i 30 dniach prawie wszystkie modele są w zbiorze najlepszych: dwa lata testu to za mało, żeby je statystycznie rozdzielić (propozycje w sekcji 7).")}
{fig("fc30", "Prognozy i realizacja zmienności na 30 dni",
     "Czarna linia to zmienność, która faktycznie wystąpiła w kolejnych 30 dniach, przypisana do dnia, w którym robiono prognozę. Kolorowe linie to prognozy trzech modeli z tego samego dnia (scenariusz z uczeniem co miesiąc).",
     "Wszystkie modele trzymają się raczej średniego poziomu zmienności: nie przewidują nagłych skoków (10.2025, 01.2026, 11.2026) i zawyżają prognozę w długich spokojnych okresach (połowa 2025 r.). HAR (szary) zawyża najbardziej, bo po skoku zmienności długo trzyma wysoką prognozę. Modele ze zmiennością implikowaną i warstwami szybciej schodzą w dół w spokojnych okresach i stąd biorą przewagę. Niebieska i czerwona linia są blisko siebie, co zgadza się z brakiem istotnej różnicy między nimi w testach.")}
{fig("shap", "Wkład grup zmiennych w prognozę XGBoost",
     "Dla modelu XGBoost na wszystkich zmiennych: jaka część średniego wpływu na prognozę przypada na każdą grupę zmiennych (wartości SHAP na okresie testowym), osobno dla każdego horyzontu.",
     f"Najwięcej wnoszą przeszła zmienność z dniem tygodnia (HAR) i rynek; przy 1 dniu trzecią najważniejszą zmienną jest to, czy prognozowany dzień to sobota. Udział warstw jest największy przy 7 dniach (<span class='num'>{pl(G.loc['warstwy', '7 d.'], 0)}%</span>), a przy 1 i 30 dniach wynosi <span class='num'>{pl(G.loc['warstwy', '1 d.'], 0)}%</span> i <span class='num'>{pl(G.loc['warstwy', '30 d.'], 0)}%</span>: nastroje grup najwięcej mówią o ryzyku w horyzoncie tygodni. XGBoost przy dłuższych horyzontach przegrywa jednak z modelem liniowym, który lepiej wykorzystuje te same zmienne. Zmienne uwagi i tekstów szkodzą przy 30 dniach (błąd <span class='num'>{plus(att30['B'][0])}%</span>), bo źródło postów zmienia się między nauką (tweety) a testem (Bluesky).")}
<div class="finding"><span class="mark n">!</span><span><b>Kierunku ceny nie przewiduje żaden model</b>: te same zmienne w zadaniu „czy za 7 dni cena będzie wyższa” dają AUC <span class="num">{pl(min(N['dir_auc']))}–{pl(max(N['dir_auc']))}</span> (0,5 = zgadywanie).</span></div>

<h3 id="odpornosc">Odporność: skąd bierze się sygnał niezgody</h3>
<p>Skład indeksów zmienia się w czasie, bo źródła mają różną historię. Indeks o stałym składzie (tylko miary dostępne od 2018 r.) i test miara po mierze (notebook 09) pokazały, że <b>sygnał niezgody niesie jedna miara: stosunek long/short największych traderów Binance</b> w indeksie wielorybów (od 01.2021).</p>
<div class="finding"><span class="mark n">!</span><span>Bez niej rozrzut nie zapowiada zmienności (<span class="num">t = 0,7</span> zamiast 2,2), a jego wpływ na przejścia reżimów słabnie (<span class="num">p 0,003 → 0,03</span>, a od 2021 r. <span class="num">0,02 → 0,26</span>). Pozycje funduszy lewarowanych z CME (od 2018 r.) jej nie zastępują.</span></div>
<div class="finding"><span class="mark y">✓</span><span>Większa rola niezgody po ETF-ach nie jest artefaktem dochodzenia źródeł: na wspólnej próbie od 2021 r. rozrzut ponad poziomami grup przed ETF-ami <span class="num">t = 0,2</span>, po nich <span class="num">t = 2,5</span>.</span></div>
<div class="finding"><span class="mark y">✓</span><span>H8 częściowo odporna: model ogona dla ES 5% po ETF-ach nadal lepszy bez tej miary (<span class="num">−1,3%, p ≈ 0,04</span>), a łączna strata niższa o <span class="num">1,4%</span> (<span class="num">p = 0,03</span>).</span></div>
<p>Wniosek: mierzona „niezgoda” to w praktyce rozbieżność między pozycjami dużych traderów na derywatach a nastrojem reszty rynku. To można obrócić w mocną stronę pracy — przebudować warstwę wielorybów wokół pozycjonowania dużych graczy (więcej giełd i instrumentów).</p>

<h3 id="inne">Teksty, makro i ETF-y (H1, H2, H6, H7)</h3>
<div class="finding"><span class="mark n">H1</span><span><b>Teksty ponad rynkiem — nie.</b> Ton postów (bez botów) nie przewiduje zwrotów ani zmienności ponad miarami rynkowymi i Fear &amp; Greed; newsy krypto w 46% powtarzają rynek. Wyjątek: ton mediów na świecie (GDELT) działa przekornie — pozytywny ton zapowiada niższe zwroty (<span class="num">t ≈ −2,6</span> dla 7 dni). Wynik utrzymał się na pełnym archiwum Reddita; zostaje test z własnym modelem sentymentu (notebook 10).</span></div>
<div class="finding"><span class="mark y">H2</span><span><b>Uwaga zapowiada zmienność.</b> Udział artykułów o BTC w The Guardian (<span class="num">t ≈ 3,5</span>), odsłony Wikipedii (2,9) i Google Trends (2,3) ponad zmiennością zrealizowaną i implikowaną. Ton nie zmienia przejść między reżimami (notebook 10).</span></div>
<div class="finding"><span class="mark q">H6</span><span><b>Po ETF-ach liczy się niezgoda — słabe potwierdzenie.</b> Rozrzut grup zapowiada zmienność dopiero po ETF-ach (<span class="num">t ≈ 0,8 → 2,5</span>), a tłum słabnie tylko trochę (<span class="num">2,4 → 1,7</span>); instytucje silniej prowadzą tłum (spillover netto +5 → +12 pp). Formalne testy zmiany są nieistotne, a największe załamanie przypada na 2020–2021 (notebook 09).</span></div>
<div class="finding"><span class="mark n">H7</span><span><b>Powiązania z rynkami zależą od okresu, nie od reżimu.</b> Korelacja z S&amp;P 500 rośnie z ok. 0 (2018–19) do ok. 0,45; po ETF-ach BTC silniej przyjmuje wstrząsy z innych rynków (12% → 29%). Z makro do prognoz ryzyka pomaga tylko spread kredytowy Baa (notebook 08).</span></div>
</section>

<section id="metoda"><h2><span class="n">5</span>Zabezpieczenia metodyczne</h2>
<p>Decyzje, które chronią wyniki przed najczęstszymi błędami w badaniach rynku kryptowalut.</p>
<div class="checks">
<div><b>Bez zaglądania w przyszłość</b>Standaryzacja tylko na przeszłych 365 dniach; zmienne w prawdopodobieństwach przejść z opóźnieniem; prognozy z informacją do dnia poprzedniego.</div>
<div><b>Czysty okres testowy</b>Test 2025–2026 nieużywany do strojenia; usuwanie obserwacji, których okno celu wchodzi w test (purging).</div>
<div><b>Uczciwe testy zagnieżdżone</b>Modele z przejściami stałymi i zmiennymi szacowane z krzyżowym inicjowaniem; statsmodels dawał tu niewiarygodne optima, więc silnik reżimów jest napisany od zera.</div>
<div><b>Walidacja poza zbiorem treningowym</b>Modele językowe oceniane na niezależnych danych rynkowych; odrzucony CryptoBERT, którego wynik był zawyżony.</div>
<div><b>Jakość danych</b>Zmienność zrealizowana z 5-minutowych świec z oficjalnego archiwum Binance (poprzednie źródło gubiło 2 godziny dziennie od 2025 r.); po zmianie wszystkie wyniki przeliczone.</div>
<div><b>Testy porównań</b>Diebold-Mariano z błędami HAC, Clark-West dla modeli zagnieżdżonych, Model Confidence Set z bootstrapem blokowym, poprawka na liczbę testów. W całej pracy jest 97 testów głównych: 21 z p &lt; 0,05, a po poprawce Benjaminiego-Hochberga 4. H5 (q ≈ 0,061) i główny test H8 (q ≈ 0,065) są tuż za granicą. Wyniki H8, H5 i H3 powtórzono osobnym kodem z tym samym rezultatem.</div>
<div><b>Efekt weekendowy</b>Chronos-2 początkowo wyprzedzał HAR o ok. 20% przy 1 dniu. Sprawdziliśmy, że to nie przeciek, tylko sezonowość: po wejściu ETF-ów zmienność BTC w typową sobotę jest ok. 2 razy niższa niż w dni robocze. Wszystkie modele dostały dzień tygodnia prognozowanego dnia; przewaga Chronos-2 zniknęła.</div>
<div><b>Boty</b>Sentyment „tłumu” liczony tylko z postów ludzi; wersja z botami zachowana jako test odporności — kluczowe wnioski utrzymują się w obu.</div>
<div><b>Uśrednianie sieci</b>Każda prognoza LSTM to średnia z 5 sieci o różnych ziarnach losowania, a liczba epok jest wybierana na walidacji 2024 — wynik nie zależy od jednego szczęśliwego losowania.</div>
</div>
</section>

<section id="plan"><h2><span class="n">6</span>Plan do czerwca 2027</h2>
<div class="timeline">{tl_html}</div>
</section>

<section id="propozycje"><h2><span class="n">7</span>Dalsze prace</h2>
<p>Koszt: S — kilka dni, M — 1–2 tygodnie, L — miesiąc.</p>
<h3 id="uzgodnione">Uzgodnione z promotorem</h3>
<p>Zakres obowiązkowy, realizowany w pełni: każde rozszerzenie z oceną poza próbą i sprawdzeniem, czy poprawia prognozy ryzyka (H8).</p>
<div class="tablewrap"><table><thead><tr><th>Zadanie</th><th>Koszt</th><th>Wspiera</th></tr></thead><tbody>{rows(agreed)}</tbody></table></div>
<h3 id="wzmocnienie">Wzmocnienie obecnych wyników</h3>
<p>Kroki, które odpowiadają na ograniczenia dzisiejszych wyników i mogą zmienić siłę wniosków.</p>
<div class="tablewrap"><table><thead><tr><th>Propozycja</th><th>Koszt</th><th>Wspiera</th></tr></thead><tbody>{rows(strengthen)}</tbody></table></div>
<h3 id="rozszerzenia">Do rozważenia</h3>
<div class="tablewrap"><table><thead><tr><th>Propozycja</th><th>Koszt</th><th>Wspiera</th></tr></thead><tbody>{rows(extensions)}</tbody></table></div>
</section>

<section id="pytania"><h2><span class="n">8</span>Pytania do promotora</h2>
<ol class="questions">
<li><b>H2 — przeformułować?</b> Ton nie zmienia przejść między reżimami (notebook 10), a reżimy BTC różnią się ryzykiem, nie kierunkiem. Propozycja: „ton przewiduje kierunek ceny” — tu jest wynik (przekorny ton GDELT).</li>
<li><b>Sygnał niezgody z jednej miary:</b> efekt niezgody (H4, H5; w H8 ok. 30% zysku) niesie pozycjonowanie największych traderów Binance. Czy przebudować warstwę wielorybów wokół pozycjonowania dużych graczy (więcej giełd, opcje), czy raczej pokazać to uczciwie jako ograniczenie?</li>
<li><b>Jak sformułować wynik H8?</b> Najmocniejsza i pewna jest teza, że modele z bogatszą informacją (dane 5-minutowe, rynek opcji) prognozują ryzyko znacznie lepiej niż standard; wkład samych nastrojów jest mały (1–2%), istotny tylko po ETF-ach i widoczny głównie w modelu z ogonem zależnym od nastrojów. Czy taka postać hipotezy głównej — „informacja o uczestnikach rynku poprawia prognozy ryzyka, a jej rola rośnie po instytucjonalizacji rynku” — jest do przyjęcia? Ważne przy tej decyzji: efekt jest istotny tylko dla doby kończącej się o północy UTC (średnio dla 12 godzin 0,7%, p = 0,10).</li>
<li><b>Miara wartości ekonomicznej:</b> zysk strategii zależy od trendu ceny, więc proponujemy jako główną miarę precyzję kontroli ryzyka i wymóg kapitałowy, a Sharpe'a pokazywać pomocniczo. Czy to właściwe?</li>
<li><b>Które z propozycji</b> „do rozważenia” (sekcja 7) włączyć do pracy, a które pominąć?</li>
</ol>
</section>

<footer>Raport generowany z aktualnych wyników (<span class="num">python -m src.summary.report</span>). Szczegóły i kod: notebooki praca_00 – praca_17 w repozytorium projektu.</footer>
</main></div>
"""


def main() -> None:
    N, F = compute()
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    page = "<!doctype html>\n<html lang=\"pl\">\n<head>\n" + render(N, F).replace("<div class=\"page\">", "</head>\n<body>\n<div class=\"page\">", 1) + "\n</body>\n</html>\n"
    with open(OUT, "w", encoding="utf-8") as f:
        f.write(page)
    print(f"Zapisano {OUT} ({os.path.getsize(OUT) / 1e6:.1f} MB)")


if __name__ == "__main__":
    main()
