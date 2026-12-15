"""Buduje notebook 00: krótkie podsumowanie stanu projektu (dla promotora).

Czyta gotowe wyniki: panel, indeks rozbieżności, data/processed/regimes, data/processed/nlp.
Wymaga wcześniejszego uruchomienia: src.sentiment.panel, src.regimes.run, src.regimes.oos.
Uruchomienie z katalogu głównego repo:
    python -m src.summary.build_notebook
Wynik: notebooks/praca_00_podsumowanie.ipynb i .html (HTML bez kodu - do pokazania).
"""
import asyncio
import os
import sys

import nbformat as nbf
from nbclient import NotebookClient
from nbconvert import HTMLExporter

NB_PATH = os.path.join("notebooks", "praca_00_podsumowanie.ipynb")
MD, CODE = nbf.v4.new_markdown_cell, nbf.v4.new_code_cell

CELLS = [
    MD("""# Tłum, wieloryby i instytucje — stan projektu

*Wielowarstwowa analiza wpływu sentymentu i zachowań uczestników rynku na reżimy i ryzyko Bitcoina*

**Pytanie:** czy nastroje i zachowania trzech grup uczestników rynku — inwestorów detalicznych (tłum), dużych posiadaczy (wieloryby) i instytucji — mówią coś o tym, w jakim reżimie jest rynek i jakie jest ryzyko? Rama teoretyczna: hipoteza rynków adaptacyjnych (Lo, 2004) — dynamika rynku zależy od składu i zachowania jego uczestników.

| | Hipoteza | Stan |
|---|---|---|
| H1 | Sentyment z tekstów niesie informację, której nie ma w miarach rynkowych i w Fear & Greed | w toku — modele tekstowe gotowe i zwalidowane |
| H2 | Uwaga przewiduje zmienność, ton — kierunek reżimu | dane gotowe |
| H3 | Zdarzenia informacyjne wywołują asymetryczne reakcje ceny i on-chain | dane gotowe |
| **H4** | **Rozbieżność tłum – wieloryby – instytucje wyprzedza wzrost ryzyka i zmiany reżimu** | **zrobione — częściowe potwierdzenie** |
| **H5** | **Sentyment i rozbieżność sterują przejściami między reżimami** | **zrobione — częściowe potwierdzenie** |
| H6 | Wejście spotowych ETF-ów (01.2024) zmieniło rolę aktorów | wstępne sygnały w H4 i H5 |
| H7 | Powiązania BTC z rynkami tradycyjnymi zależą od reżimu | dane gotowe |
| H8 | Modele ryzyka z sentymentem i reżimem dają lepsze VaR/ES poza próbą | w toku — pierwsze wyniki |"""),
    CODE("""import os, json, glob
from pathlib import Path
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from statsmodels.regression.linear_model import OLS   # nie statsmodels.api: Windows blokuje jeden z jego modułów (_ets_smooth)
from statsmodels.tools.tools import add_constant
import warnings
warnings.filterwarnings("ignore")

root = Path.cwd()
while not (root / "src").exists() and root != root.parent:
    root = root.parent
os.chdir(root)

from src.divergence.index import LAYERS, build_index, future_targets
from src.regimes.evaluation import diebold_mariano, qlike

BLUE, ORANGE, AQUA, RED, YELLOW = "#2a78d6", "#eb6834", "#1baf7a", "#c8384a", "#e7b13c"
INK, INK2, GRID, MUTED = "#0b0b0b", "#52514e", "#e1e0d9", "#9b9a93"
COLORS = {"tlum": ORANGE, "wieloryby": BLUE, "instytucje": AQUA}
NAMES = {"tlum": "Tłum", "wieloryby": "Wieloryby", "instytucje": "Instytucje"}
plt.rcParams.update({
    "figure.dpi": 110, "figure.facecolor": "#fcfcfb", "axes.facecolor": "#fcfcfb",
    "axes.edgecolor": "#c3c2b7", "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
    "axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 11, "axes.titleweight": "bold",
    "axes.titlelocation": "left", "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "font.size": 9.5, "lines.linewidth": 1.1, "legend.frameon": False, "axes.axisbelow": True,
})
pd.set_option("display.float_format", lambda v: f"{v:,.3f}")
ETF = pd.Timestamp("2024-01-11")
REG = "data/processed/regimes"

def years(ax):
    ax.xaxis.set_major_locator(mdates.YearLocator()); ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))

panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
P = panel.set_index("date")
idx = build_index(panel).set_index("date")
nlp = pd.read_parquet("data/raw/sentiment/nlp_daily.parquet").set_index("date")
n_texts = int(nlp[[c for c in nlp if c.startswith("snt_n_")]].sum().sum())
print(f"Panel dzienny: {P.index.min():%d.%m.%Y} – {P.index.max():%d.%m.%Y}, {len(P):,} dni, {P.shape[1]} zmiennych; "
      f"teksty ocenione modelami językowymi: {n_texts:,}".replace(",", " "))"""),
    MD("""## 1. Dane: trzy warstwy uczestników rynku

Każda grupa jest opisana kilkoma miarami z niezależnych źródeł (giełdy, blockchain, rynek opcji, CFTC, ETF-y, teksty). Pasek = okres dostępności miary."""),
    CODE("""groups = {
    "Tłum": [(c, d) for c, _, _, d in LAYERS["tlum"]],
    "Wieloryby": [(c, d) for c, _, _, d in LAYERS["wieloryby"]] + [("whale_tx_1k", "Transakcje > 1000 BTC (BigQuery)"), ("sopr_lth", "SOPR długoterminowych posiadaczy")],
    "Instytucje": [(c, d) for c, _, _, d in LAYERS["instytucje"]],
    "Teksty i uwaga": [("snt_n_tweets", "Tweety (Kaggle)"), ("snt_n_reddit", "Reddit"), ("snt_n_bluesky", "Bluesky"),
                       ("snt_n_hackernews", "Hacker News"), ("snt_n_cryptovision", "Newsy krypto (CryptoVision)"),
                       ("guardian_btc_share", "The Guardian"),
                       ("wiki_en_bitcoin", "Wikipedia — odsłony"), ("gt_bitcoin", "Google Trends")],
}
gcol = {"Tłum": ORANGE, "Wieloryby": BLUE, "Instytucje": AQUA, "Teksty i uwaga": YELLOW}
src = P.join(nlp[[c for c in nlp if c not in P]], how="left")
rows = [(g, c, d) for g, items in groups.items() for c, d in items if c in src and src[c].notna().any()]
fig, ax = plt.subplots(figsize=(11, 0.28 * len(rows) + 0.8))
for i, (g, c, d) in enumerate(rows[::-1]):
    s = src[c].where(src[c] > 0) if c.startswith("snt_n_") else src[c].ffill(limit=4)   # teksty: dni z ocenionymi tekstami
    s = s.notna().astype(int)
    on = s.diff().fillna(s.iloc[0]).ne(0).cumsum()[s == 1]
    for _, seg in on.groupby(on):
        if len(seg) > 6:
            ax.barh(i, (seg.index[-1] - seg.index[0]).days, left=seg.index[0], color=gcol[g], height=0.6)
    ax.text(P.index.min() - pd.Timedelta(days=40), i, d, ha="right", va="center", fontsize=8.5, color=INK2)
ax.set_yticks([]); ax.axvline(ETF, color=INK2, lw=0.8, ls=":"); years(ax)
ax.set_xlim(P.index.min(), P.index.max())
from matplotlib.patches import Patch
ax.legend(handles=[Patch(color=c, label=g) for g, c in gcol.items()], loc="lower left", ncol=4, bbox_to_anchor=(0, 1.0))
ax.grid(axis="y", visible=False)
fig.tight_layout(); plt.show()"""),
    MD("""## 2. Indeks nastawienia każdej grupy

Miary standaryzowane względem poprzednich 365 dni (bez zaglądania w przyszłość), ustawione tak, by wartość dodatnia = optymizm / kupowanie. Indeks grupy = średnia jej miar."""),
    CODE("""d = idx.loc["2018-02-01":]
fig, axes = plt.subplots(2, 1, figsize=(11, 5.5), sharex=True, gridspec_kw={"height_ratios": [1, 1.3]})
axes[0].plot(P.loc[d.index.min():, "price"], color=INK); axes[0].set_yscale("log"); axes[0].set_title("Cena BTC (USD, skala log.)")
for layer in LAYERS:
    axes[1].plot(d.index, d[layer].rolling(30, min_periods=15).mean(), color=COLORS[layer], label=NAMES[layer])
axes[1].axhline(0, color="#c3c2b7", lw=0.8); axes[1].legend(loc="upper left", ncol=3)
axes[1].set_title("Nastawienie trzech grup (średnia z 30 dni)")
for ax in axes: ax.axvline(ETF, color=INK2, lw=0.8, ls=":")
years(axes[1]); fig.tight_layout(); plt.show()
c = d[list(LAYERS)].corr()
print(f"Korelacje: tłum–instytucje {c.loc['tlum','instytucje']:.2f}, tłum–wieloryby {c.loc['tlum','wieloryby']:.2f}, "
      f"wieloryby–instytucje {c.loc['wieloryby','instytucje']:.2f}")"""),
    MD("""**Wniosek:** grupy zachowują się różnie — tłum i instytucje reagują na rynek podobnie, wieloryby często działają wbrew tłumowi. To uzasadnia osobne warstwy zamiast jednego „indeksu sentymentu”.

## 3. H4: niezgoda grup zapowiada ryzyko

Miara niezgody: **rozrzut** (odchylenie standardowe) indeksów trzech grup."""),
    CODE("""t = future_targets(panel, 30).set_index("date")
data = idx.join(t).loc["2018-02-01":]
q = pd.qcut(data["div_rozrzut"], 5, labels=["Q1\\nzgoda", "Q2", "Q3", "Q4", "Q5\\nniezgoda"])
g = data.groupby(q, observed=True)
vol = g["rv_fwd30"].apply(lambda x: 100 * np.sqrt(365) * np.exp(x).mean())
ret = g["ret_fwd30"].mean() * 100

CTRL = ["rv_d", "rv_w", "rv_m", "ret_past30"]
def reg(df, target, extra=()):
    cols = ["div_rozrzut", *extra, *CTRL]
    x = df[[target] + cols].dropna()
    X = x[cols].copy()
    for c in ["div_rozrzut", *extra]: X[c] = (X[c] - X[c].mean()) / X[c].std()
    r = OLS(x[target], add_constant(X)).fit(cov_type="HAC", cov_kwds={"maxlags": 30})
    return r.params["div_rozrzut"], r.tvalues["div_rozrzut"]

fig, axes = plt.subplots(1, 2, figsize=(11, 3.2))
axes[0].bar(vol.index.astype(str), vol, color=[MUTED] * 4 + [RED]); axes[0].set_title("Zmienność w kolejnych 30 dniach (% rocznie)")
axes[0].set_ylim(0, vol.max() * 1.15)
for i, v in enumerate(vol): axes[0].text(i, v + 1, f"{v:.0f}%", ha="center", fontsize=9)
axes[1].bar(ret.index.astype(str), ret, color=MUTED); axes[1].set_title("Zwrot w kolejnych 30 dniach (%)"); axes[1].axhline(0, color=INK2, lw=0.8)
for ax in axes: ax.set_xlabel("kwintyl niezgody (dziś)"); ax.grid(axis="x", visible=False)
fig.tight_layout(); plt.show()

rows = []
for name, df in {"2018–2026": data, "przed ETF": data[data.index < ETF], "po ETF": data[data.index >= ETF]}.items():
    b, tv = reg(df, "rv_fwd30"); b2, tv2 = reg(df, "rv_fwd30", ("tlum", "wieloryby", "instytucje")); b3, tv3 = reg(df, "ret_fwd30")
    rows.append({"okres": name, "zmienność: t": tv, "zmienność ponad poziomami grup: t": tv2, "zwrot: t": tv3})
print("Regresje predykcyjne (cel: kolejne 30 dni; kontrola bieżącej zmienności HAR i zwrotu; błędy HAC) — statystyki t dla niezgody:")
pd.DataFrame(rows).set_index("okres").round(2)"""),
    MD("""**Wniosek H4:** im większa niezgoda grup dziś, tym wyższa zmienność w kolejnym miesiącu — także po kontroli bieżącej zmienności i nastrojów samych grup. Kierunku ceny niezgoda **nie** przewiduje: różnice w zwrotach między kwintylami (prawy wykres) są statystycznie nieistotne (t ≈ 0,1). Po wejściu ETF-ów efekt jest silniejszy.

## 4. H5: niezgoda a reżimy rynku

Reżimy wyznaczone modelem Markowa (spokój / burza). Test: czy prawdopodobieństwo przejścia między reżimami zależy od niezgody z dnia poprzedniego (model z przejściami zależnymi od zmiennych, TVTP)."""),
    CODE("""wk = pd.read_parquet(f"{REG}/weekly_regimes.parquet")
fig, ax = plt.subplots(figsize=(11, 3))
ax.plot(P.loc[wk.index.min():, "price"], color=INK); ax.set_yscale("log")
for d0, on in (wk["k2_r1"] > 0.5).items():
    if on: ax.axvspan(d0 - pd.Timedelta(days=6), d0, color=RED, alpha=0.15, lw=0)
pw = pd.read_csv(f"{REG}/weekly_params_MS2.csv", index_col=0)
dur = pw["duration"].to_numpy(); v = np.exp(pw["mu"].to_numpy())
ax.set_title(f"Cena BTC; czerwone tło = reżim burzliwy (zmienność ok. {v[1]:.0f}% vs {v[0]:.0f}% rocznie, średnio {dur[1]:.0f} vs {dur[0]:.0f} tygodni)")
ax.axvline(ETF, color=INK2, lw=0.8, ls=":"); years(ax); fig.tight_layout(); plt.show()

tests = pd.read_csv(f"{REG}/tvtp_tests.csv")
dz = tests[tests["model"].str.startswith("dzienne")].copy()
label = {"div_rozrzut": "Niezgoda (rozrzut)", "tlum": "Tłum", "wieloryby": "Wieloryby", "instytucje": "Instytucje"}
ctrl = {"brak (przejścia stałe)": "—", "vol7": "bieżąca zmienność", "vol7 + ret_past30": "zmienność i zwrot",
        "tlum + wieloryby + instytucje": "nastroje trzech grup"}
dz = dz[dz["zmienna"].isin(label) & dz["kontrole"].isin(ctrl)]
dz = dz[(dz["kontrole"].str.startswith("brak")) | (dz["zmienna"] == "div_rozrzut")]
out = pd.DataFrame({"zmienna sterująca przejściami": dz["zmienna"].map(label), "ponad kontrolą": dz["kontrole"].map(ctrl),
                    "LR": dz["LR"], "p": dz["p"]})
print("Dzienny model MS(2)-GARCH-t, 02.2018–12.2026: czy zmienna zmienia prawdopodobieństwa przejść? (test LR)")
out.style.hide(axis="index").format({"LR": "{:.1f}", "p": "{:.3f}"})"""),
    MD("""**Wniosek H5 (w próbie):** z nastrojów grup i miar rozbieżności przejścia zmienia istotnie tylko **niezgoda** — wysoka niezgoda skraca okresy spokoju (wzrost o 1 odch. std.: dzienna szansa wyjścia ze spokoju z ok. 18% do 24%). Efekt dotyczy wejść w krótkie wybuchy zmienności; długich, wielotygodniowych okresów burzy niezgoda nie wyprzedza.

**Poza próbą** (prognozy kroczące 2021–2026, modele szacowane co kwartał na danych z przeszłości):"""),
    CODE("""od = pd.read_parquet(f"{REG}/oos_daily.parquet").set_index("date")
ls = od.pivot_table(index=od.index, columns="model", values="logscore")
var = od.pivot_table(index=od.index, columns="model", values="var")
rv2 = np.exp(2 * od.groupby(level=0)["lrv"].first())
fig, ax = plt.subplots(figsize=(11, 3))
ax.plot(ls.index, (ls["TVTP: rozrzut"] - ls["MS(2) stałe"]).cumsum(), color=RED, label="z niezgodą")
ax.plot(ls.index, (ls["TVTP: zmienność"] - ls["MS(2) stałe"]).cumsum(), color=BLUE, label="z samą bieżącą zmiennością")
ax.axhline(0, color="#c3c2b7", lw=0.8); ax.axvline(ETF, color=INK2, lw=0.8, ls=":"); ax.legend(loc="upper left", ncol=2)
ax.set_title("Skumulowana przewaga w jakości prognozy (log score) nad modelem ze stałymi przejściami"); years(ax)
fig.tight_layout(); plt.show()
rows = []
for name, m in {"przed ETF (2021 – 01.2024)": od.index < ETF, "po ETF (01.2024 – 12.2026)": od.index >= ETF}.items():
    m = pd.Series(m, index=od.index).groupby(level=0).first()
    a = qlike(rv2[m], var.loc[m, "TVTP: rozrzut"]); b = qlike(rv2[m], var.loc[m, "MS(2) stałe"])
    r = diebold_mariano(a, b)
    rows.append({"okres": name, "błąd prognozy zmienności (QLIKE): zmiana z niezgodą": f"{100 * (a.mean() / b.mean() - 1):+.1f}%", "p (Diebold-Mariano)": r["p"]})
pd.DataFrame(rows).set_index("okres")"""),
    MD("""**Wniosek:** poza próbą model z niezgodą prognozuje lepiej niż model ze stałymi przejściami, ale przewaga jest mała — istotna dla prognozy zmienności **tylko po wejściu ETF-ów**.

## 5. H1 (w toku): sentyment z tekstów

Teksty ocenione gotowymi modelami językowymi; wybór modelu według zgodności z rynkiem, nie według testu na zbiorze, na którym model był trenowany."""),
    CODE("""v = pd.read_csv("data/processed/nlp/walidacja_stocktwits.csv").set_index("model")
m = pd.read_csv("data/processed/nlp/walidacja_rynkowa.csv")
mn = {"finbert": "FinBERT", "cryptobert": "CryptoBERT", "twitter": "Twitter-RoBERTa"}
cn = {"tweets": "Tweety\\n2012–2019", "reddit": "Reddit", "bluesky": "Bluesky\\n2023–2026", "hackernews": "Hacker News", "cryptovision": "Newsy krypto"}
fig, axes = plt.subplots(1, 2, figsize=(11, 3.2), gridspec_kw={"width_ratios": [1, 2]})
x = v["AUC bull vs bear"].rename(index=mn)
axes[0].barh(x.index, x, color=[MUTED, RED, MUTED]); axes[0].set_xlim(0.5, 1)
axes[0].set_title("Test na StockTwits (AUC)")
for i, val in enumerate(x): axes[0].text(val + 0.01, i, f"{val:.2f}", va="center", fontsize=9)
pv = m.pivot(index="korpus", columns="model", values="corr z F&G (7 dni)").reindex([c for c in cn if c in set(m["korpus"])])
w = 0.27
for j, (mod, col) in enumerate([("finbert", MUTED), ("cryptobert", RED), ("twitter", BLUE)]):
    if mod in pv: axes[1].bar(np.arange(len(pv)) + (j - 1) * w, pv[mod], width=w, color=col, label=mn[mod])
axes[1].set_xticks(range(len(pv))); axes[1].set_xticklabels([cn[c] for c in pv.index], fontsize=8.5)
axes[1].set_title("Niezależny test: korelacja z Fear & Greed"); axes[1].legend(loc="upper left", ncol=3, fontsize=8)
for ax in axes: ax.grid(axis="y" if ax is axes[1] else "x", visible=True)
fig.tight_layout(); plt.show()"""),
    MD("""**Wniosek:** CryptoBERT wygrywa na StockTwits (AUC 0,99), ale był na nich trenowany — na niezależnych danych wypada najsłabiej. Używamy Twitter-RoBERTa (posty) i FinBERT (newsy). Żaden model nie przewiduje zwrotu następnego dnia — sentyment reaguje na rynek. Sentyment postów jest już w indeksie tłumu.

## 6. Wniosek na dziś

> **Niezgoda między grupami uczestników rynku jest miarą ryzyka, a nie kierunku ceny.** Zapowiada wyższą zmienność (H4) i szybsze wyjście ze spokoju (H5); nastroje pojedynczych grup — w tym instytucji — wnoszą niewiele. Po wejściu spotowych ETF-ów rola niezgody rośnie (wstępnie H6).

**Słabości, nad którymi pracujemy**
- luka w sentymencie postów 2020–2023 (uzupełniamy archiwum Reddita),
- efekty poza próbą są małe; wynik po ETF-ach opiera się na ok. 3 latach danych,
- reżimy BTC różnią się ryzykiem, nie kierunkiem — część H2 („ton przewiduje kierunek reżimu”) może wymagać przeformułowania.

**Dalej:** modele ryzyka VaR/ES z niezgodą w równaniu wariancji (H8) · formalny test zmiany po ETF-ach (H6) · reakcje na zdarzenia (H3) · własny model sentymentu dostrojony do krypto i test „sentyment tekstów ponad miarami rynkowymi” (H1) · uwaga vs ton (H2) · powiązania z rynkami tradycyjnymi w reżimach (H7)."""),
]


def build() -> None:
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    nb = nbf.v4.new_notebook()
    nb["cells"] = [c.copy() for c in CELLS]
    nb["metadata"]["kernelspec"] = {"display_name": "Python 3", "language": "python", "name": "python3"}
    NotebookClient(nb, timeout=600, kernel_name="python3", resources={"metadata": {"path": "."}}).execute()
    nbf.write(nb, NB_PATH)
    exporter = HTMLExporter(exclude_input=True, exclude_input_prompt=True, exclude_output_prompt=True)
    html, _ = exporter.from_notebook_node(nb)
    with open(NB_PATH.replace(".ipynb", ".html"), "w", encoding="utf-8") as f:
        f.write(html)
    print(f"Zapisano {NB_PATH} i .html (bez kodu)")


if __name__ == "__main__":
    build()
