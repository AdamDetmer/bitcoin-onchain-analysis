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
| H1 | Sentyment z tekstów niesie informację, której nie ma w miarach rynkowych i w Fear & Greed | w większości niepotwierdzona; czekają ręczne etykiety |
| H2 | Uwaga przewiduje zmienność, ton — kierunek reżimu | uwaga: tak, ton: nie |
| H3 | Zdarzenia informacyjne wywołują asymetryczne reakcje ceny i on-chain | częściowo potwierdzona: silny, krótki szok po danych makro |
| **H4** | **Rozbieżność tłum – wieloryby – instytucje wyprzedza wzrost ryzyka i zmiany reżimu** | **częściowo potwierdzona: zapowiada zmienność, nie kierunek ceny** |
| **H5** | **Sentyment i rozbieżność sterują przejściami między reżimami** | **częściowo potwierdzona: działa niezgoda, a nie poziom nastrojów** |
| H6 | Wejście spotowych ETF-ów (01.2024) zmieniło rolę aktorów | słabo potwierdzona: testy zmiany nieistotne |
| H7 | Powiązania BTC z rynkami tradycyjnymi zależą od reżimu | niepotwierdzona: zależą od okresu, nie od reżimu |
| **H8** (główna) | **Modele ryzyka z sentymentem i reżimem dają lepsze VaR/ES poza próbą** | **częściowo potwierdzona: ok. 2% po ETF-ach; trwa test na żywo** |"""),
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
nlp = pd.read_parquet("data/raw/sentiment/zamrozone_praca/nlp_daily.parquet" if os.path.exists("data/raw/sentiment/zamrozone_praca") else "data/raw/sentiment/nlp_daily.parquet").set_index("date")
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
    MD("""**Wniosek H4:** im większa niezgoda grup dziś, tym wyższa zmienność w kolejnym miesiącu — także po kontroli bieżącej zmienności. Ponad nastrojami samych grup niezgoda działa jednak **tylko po wejściu ETF-ów**; wcześniej ryzyko zapowiadała głównie euforia tłumu (test zmiany: notebook 09, H6). Kierunku ceny niezgoda **nie** przewiduje: różnice w zwrotach między kwintylami (prawy wykres) są statystycznie nieistotne.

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
    MD("""**Wniosek:** poza próbą model z niezgodą prognozuje lepiej niż model ze stałymi przejściami, ale przewaga jest istotna **tylko po wejściu ETF-ów**; przed nimi model z niezgodą jest nieco gorszy.

## 5. H1: sentyment z tekstów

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

## 6. Sygnał czy szum? Wszystkie testy na jednym wykresie

Gdyby żaden z badanych efektów nie istniał, wartości p rozłożyłyby się równo, po tyle samo w każdym słupku (linia przerywana). Prawdziwe efekty zbierają się przy zerze."""),
    CODE("""from src.summary.test_registry import PRIMARY
R = pd.DataFrame([{"h": h, "q": q, "p": float(get()[0])} for h, q, _, get in PRIMARY])
n, sig, h8 = len(R), R[R["p"] < 0.05], R["h"] == "H8"
fig, axes = plt.subplots(1, 2, figsize=(11, 3.4), gridspec_kw={"width_ratios": [1.7, 1]})
for ax, edges, exp, d in ((axes[0], np.linspace(0, 1, 21), n / 20, R), (axes[1], np.linspace(0, 0.05, 6), len(sig) / 5, sig)):
    w = edges[1] - edges[0]
    a, b = (np.histogram(d.loc[m, "p"], edges)[0] for m in (d["h"] == "H8", d["h"] != "H8"))
    ax.bar(edges[:-1] + w / 2, a, width=w * 0.86, color=BLUE, label="H8 (hipoteza główna)")
    ax.bar(edges[:-1] + w / 2, b, bottom=a, width=w * 0.86, color=ORANGE, edgecolor="#fcfcfb", linewidth=1.2, label="pozostałe hipotezy")
    ax.axhline(exp, color=INK2, lw=1, ls="--"); ax.grid(axis="x", visible=False)
    for i, t in enumerate(a + b):
        if ax is axes[1] or i == 0: ax.text(edges[i] + w / 2, t + 0.25, str(t), ha="center", fontsize=9, color=INK2)
    ax.set_xlabel("wartość p"); ax.set_ylabel("liczba testów")
    ax.xaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:.2f}".replace(".", ",")))
axes[0].set_title(f"Wszystkie testy główne ({n})"); axes[1].set_title(f"Tylko p < 0,05 ({len(sig)})")
axes[0].text(1.0, 6.4, "linia przerywana: sam przypadek", ha="right", fontsize=9, color=INK2)
axes[0].legend(loc="upper center"); axes[0].set_ylim(0, 23); axes[1].set_ylim(0, 13.5); fig.tight_layout(); plt.show()
g = lambda m: {"testy": int(m.sum()), "p < 0,05": int((R.loc[m, "p"] < 0.05).sum()), "tyle dałby przypadek": f"{0.05 * m.sum():.1f}".replace(".", ","),
               "p < 0,01": int((R.loc[m, "p"] < 0.01).sum()), "przypadek ": f"{0.01 * m.sum():.1f}".replace(".", ",")}
pd.DataFrame({"wszystkie": g(R["p"] >= 0), "H8": g(h8), "pozostałe hipotezy": g(~h8)}).T"""),
    MD("""**Wniosek:** to nie jest sam szum. Wyników z p < 0,05 jest 21, a przypadek dałby ok. 5; poza H8 jest ich 6 zamiast ok. 2. Wśród istotnych 17 z 21 ma p < 0,025, a przy samym przypadku byłaby to połowa. Jednocześnie wyników z p > 0,5 jest tyle, że z grubsza **dwie trzecie sprawdzonych pytań prawdopodobnie nie ma żadnego efektu**.

**Czego ten wykres nie dowodzi:** testy są zależne. 61 z 97 dotyczy H8 i korzysta z tych samych dni, więc 15 udanych testów H8 to jeden wynik sprawdzony na wiele sposobów, a nie 15 dowodów. Dlatego o tym, co zostaje, decyduje poprawka na liczbę testów (4 z 97), a nie ten obrazek. Klasycznego wykresu lejkowego nie robimy, bo efekty są w różnych jednostkach.

### Brak efektu czy za mało danych?

Nieistotny wynik może znaczyć „efektu nie ma” albo „danych jest za mało”. Wykres rozdziela te przypadki dla testów, w których mierzymy zmianę straty prognozy. Kropka to zmierzona zmiana, kreska to zakres zgodny z danymi (90%). Im dalej w lewo sięga kreska, tym większa poprawa jest jeszcze możliwa."""),
    CODE("""from src.summary.null_strength import VERDICTS
NS = json.load(open("data/processed/summary/null_strength.json", encoding="utf-8"))
T = pd.DataFrame(NS["testy"]).sort_values("najwieksza_poprawa_pct", ascending=False).reset_index(drop=True)
cols = dict(zip(VERDICTS, (BLUE, AQUA, ORANGE)))
names = {"wyklucza 1%": "poprawa o 1% wykluczona", "wyklucza 2%": "poprawa o 2% wykluczona", "nie rozstrzyga": "nie rozstrzyga"}
fig, ax = plt.subplots(figsize=(11, 9.6))
for v in VERDICTS:
    t = T[T["wniosek"] == v]
    lo, hi = t["zmiana_pct"] - 1.645 * t["blad_pct"], t["zmiana_pct"] + 1.645 * t["blad_pct"]
    ax.hlines(t.index, lo, hi.clip(upper=4), color=cols[v], lw=2)
    ax.scatter(t["zmiana_pct"].clip(upper=4), t.index, s=36, color=cols[v], edgecolor="#fcfcfb", linewidth=1, zorder=3, label=f"{names[v]} ({len(t)})")
for i, r in T[T["zmiana_pct"] > 4].iterrows(): ax.annotate(f"{r['zmiana_pct']:+.1f}% →".replace(".", ","), (4, i), (-2, 5), textcoords="offset points", ha="right", va="bottom", fontsize=8, color=INK2)
for x in (0, -1, -2): ax.axvline(x, color=INK2, lw=1, ls="-" if x == 0 else "--", zorder=0)
ax.set_yticks(T.index); ax.set_yticklabels(T["pytanie"].str.replace(" (wybrana z 8 wariantów)", "", regex=False), fontsize=8); ax.set_ylim(-0.8, len(T) - 0.2); ax.set_xlim(-3.6, 4.15); ax.grid(axis="y", visible=False)
ax.xaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:+.0f}%".replace("-", "−") if v else "0"))
ax.set_xlabel("zmiana straty prognozy (w lewo: poprawa)"); ax.set_title(f"Negatywne testy prognoz ({len(T)}): jaka poprawa jest jeszcze możliwa")
ax.legend(loc="lower right", fontsize=9); fig.tight_layout(); plt.show()
pd.DataFrame([{"gdyby prawdziwy efekt H8 wynosił": f"{z['prawdziwy_efekt_pct']:.1f}%".replace(".", ","), "szansa na istotny wynik": f"{z['szansa_istotnosci']:.0%}",
               "istotny wynik zawyża średnio": f"{z['zawyzenie']:.1f} raza".replace(".", ","), "dni do 80% szans": z["dni_na_80pct"], "czyli lat": f"{z['dni_na_80pct'] / 365.25:.1f}".replace(".", ",")} for z in NS["test_glowny"]["zawyzenie"]]).set_index("gdyby prawdziwy efekt H8 wynosił")"""),
    MD("""**Wniosek: większość wyników negatywnych to prawdziwa informacja, a nie brak danych.** Z 45 takich testów 27 wyklucza poprawę nawet o 1%, a 12 kolejnych poprawę o 2%, czyli taką, jaką daje H8. Dotyczy to m.in. Ethereum, modeli z literatury, modeli foundation i wszystkich miar dokładanych do H8, także płynności, dźwigni i memecoinów. Tylko 6 testów niczego nie rozstrzyga, w tym ceny opcji poprawione o nastroje i ryzyko Solany; o nich nie wolno pisać, że efektu nie ma.

**Druga strona: wynik główny H8 jest raczej zawyżony.** Jeśli prawdziwa poprawa to ok. 1,2% (mediana 2592 wariantów), test wykrywa ją w 44% przypadków, a gdy już wykryje, pokazuje średnio 1,6 raza za dużo. Zmierzone 2,0% nie kłóci się więc z ostrożnym szacunkiem 1,2%. Żeby taki efekt wykryć z szansą 80%, trzeba ok. 8 lat danych po ETF-ach, a są niecałe 3. **H8 nie da się więc dziś ani potwierdzić, ani obalić samym dokładaniem modeli; potrzeba czasu.**

*Zastrzeżenia: to opis policzony po obejrzeniu wyników, a granica jest osobna dla każdego testu. Przy H8 na mocniejszej bazie kreska nie uwzględnia tego, że wybrano ją z 8 wariantów, więc wygląda lepiej, niż powinna. „Wykluczona poprawa” dotyczy sprawdzonego modelu, a nie każdego możliwego użycia danej miary.*

## 7. Ile kosztuje model, a ile daje

Koszt to czas uczenia co miesiąc i prognoz na cały okres testu. Oś pozioma jest logarytmiczna: każda podziałka to dziesięć razy więcej obliczeń."""),
    CODE("""K = pd.read_csv("data/processed/summary/compute_cost.csv")
def czas(s):
    return f"{s:.0f} s" if s < 90 else (f"{s / 60:.0f} min" if s < 5400 else f"{s / 3600:.1f} h".replace(".", ","))
TAIL = "HAR + rynek + warstwy, ogon zależny od niezgody"
show = {"zmienność": {"HAR": ("HAR", 7, -11), "HAR + rynek": ("HAR + rynek", -8, -12), "HAR + rynek + warstwy": ("HAR + rynek\\n+ warstwy", -14, 8),
                      "Elastic Net: wszystko": ("Elastic Net", -30, -14), "XGBoost: wszystko": ("XGBoost", 7, 3), "LSTM: wszystko": ("LSTM", 7, -3),
                      "Chronos-2: + rynek i warstwy": ("Chronos-2", -14, 8), "TimesFM 3.0: + rynek i warstwy": ("TimesFM 3.0", 5, 6),
                      "Chronos-2 dostrojony: + rynek i warstwy": ("Chronos-2 dostrojony", -48, -14), "GARCH-t": ("GARCH-t", 7, 2), "MS(2)-GARCH-t": ("GARCH z reżimami", -30, 9)},
        "ryzyko": {"HAR": ("HAR", 7, -4), "HAR + rynek": ("HAR + rynek", 7, 4), TAIL: ("H8: z nastrojami", 7, 3), "Elastic Net: wszystko": ("Elastic Net", -20, 8),
                   "XGBoost: wszystko": ("XGBoost", 7, -10), "Chronos-2: nastroje": ("Chronos-2", -20, 8), "TimesFM 3.0: nastroje": ("TimesFM 3.0", 6, 6),
                   "GARCH-t": ("GARCH-t", -44, -6), "MS(2)-GARCH-t": ("GARCH z reżimami", -50, -13)}}
fig, axes = plt.subplots(1, 2, figsize=(11, 4.3))
for ax, (task, S), low in zip(axes, show.items(), (-32, -8.2)):
    ax.axhline(0, color="#c3c2b7", lw=1)
    for hw, col, mk in (("procesor", BLUE, "o"), ("karta", ORANGE, "s")):
        ax.scatter([], [], color=col, marker=mk, s=45, label={"procesor": "zwykły procesor, 1 wątek", "karta": "karta graficzna"}[hw])
    for m, (lab, dx, dy) in S.items():
        r = K[(K["zadanie"] == task) & (K["model"] == m)].iloc[0]
        cpu, cut = r["sprzet"] == "procesor", r["zysk_h1"] < low
        y = low + 2 if cut else r["zysk_h1"]
        ax.scatter(r["sekundy"], y, s=55, color=BLUE if cpu else ORANGE, marker="v" if cut else ("o" if cpu else "s"), edgecolor="#fcfcfb", linewidth=1.2, zorder=3)
        ax.annotate(lab + (f" ({r['zysk_h1']:.0f}%)".replace("-", "−") if cut else ""), (r["sekundy"], y), (dx, dy), textcoords="offset points", fontsize=8.5, color=INK2)
    ax.set_xscale("log"); ax.set_xlim(0.4, 9000); ax.set_ylim(low - 1, 23 if task == "zmienność" else 3.6)
    ax.set_xticks([1, 10, 60, 600, 3600]); ax.set_xticklabels(["1 s", "10 s", "1 min", "10 min", "1 h"]); ax.minorticks_off()
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:+.0f}%".replace("-", "−") if v else "0"))
axes[0].set_title("Zmienność następnego dnia: zysk względem HAR"); axes[1].set_title("Ryzyko straty (VaR i ES): zysk względem HAR + rynek")
axes[0].legend(loc="lower left", fontsize=8.5); fig.tight_layout(); plt.show()
f = lambda v: "—" if pd.isna(v) else f"{v:+.1f}%".replace("-0.0%", "0.0%").replace("+0.0%", "0.0%").replace("-", "−").replace(".", ",")
t = K[K["zadanie"] == "zmienność"].sort_values("sekundy")
t = pd.DataFrame({"czas": t["sekundy"].map(czas).to_numpy(), "sprzęt": t["sprzet"].to_numpy(), "1 dzień": t["zysk_h1"].map(f).to_numpy(), "7 dni": t["zysk_h7"].map(f).to_numpy(), "30 dni": t["zysk_h30"].map(f).to_numpy()}, index=t["model"].rename("prognoza zmienności, zysk względem HAR"))
t"""),
    CODE("""t = K[K["zadanie"] == "ryzyko"].sort_values("sekundy")
pd.DataFrame({"czas": t["sekundy"].map(czas).to_numpy(), "sprzęt": t["sprzet"].to_numpy(), "zysk po ETF-ach": t["zysk_h1"].map(f).to_numpy()}, index=t["model"].rename("prognoza VaR i ES, zysk względem HAR + rynek"))"""),
    MD("""**Wniosek: więcej dały dane niż moc obliczeniowa.** Zwykła regresja z rynkiem opcji i nastrojami liczy się ok. sekundy i ma błąd o 14%, 17% i 29% niższy niż HAR (1, 7 i 30 dni). Dostrojony Chronos-2 potrzebuje na to samo ok. pół godziny karty graficznej i daje 5–11%. Wyjątkiem jest prognoza na jeden dzień, gdzie nieco lepszy jest XGBoost (17%, 12 s), ale przy 7 dniach przegrywa on z HAR. W ryzyku straty model H8 liczy się ok. minuty i jest najlepszy z porównanych; modele typu foundation i GARCH są gorsze i droższe.

**Teksty to wyjątek, w którym duży model kupuje jakość, ale nie wynik.** Te same 305 tys. wpisów Twitter-RoBERTa oceniła w 4 minuty, a Qwen3-4B w 6 godzin i 43 minuty. LLM trafniej czyta nastawienie autora (AUC 0,80 wobec 0,70), lecz też nie przewiduje zwrotów.

*Zastrzeżenia: test ma dwa lata, więc przy 7 i 30 dniach większość różnic między modelami nie jest istotna statystycznie (notebook 04). Procesor i karta to różny sprzęt, więc porównujemy rzędy wielkości. Czas na procesorze zmierzono dla trzech miesięcy i przeliczono na cały okres; czas na karcie pochodzi z prawdziwych przebiegów. Strojenie ustawień (np. siatka dostrajania Chronos-2) nie jest wliczone, więc modele złożone kosztują w praktyce więcej. Prognozy ryzyka z modeli foundation obejmują też lata 2019–2020 potrzebne do kalibracji.*

## 8. Stan rynku: spokój czy burza?

Karta pokazuje, **jak jest dziś na tle ostatniego roku**. Kropka to miejsce dzisiejszej wartości wśród poprzednich 365 dni: po lewej najniższe, po prawej najwyższe. Szary pas to zwykły zakres. To opis, a nie prognoza ceny."""),
    CODE("""from IPython.display import Markdown
MS = json.load(open("data/processed/summary/market_state.json", encoding="utf-8"))
pl = lambda v, n=1, s=False: f"{v:{'+' if s else ''},.{n}f}".replace(",", " ").replace(".", ",").replace("-", "−")
dm = lambda s: f"{pd.Timestamp(s):%d.%m.%Y}"
S = pd.DataFrame(MS["stan"]["miary"])
fig, ax = plt.subplots(figsize=(11, 4.4))
y = np.arange(len(S))[::-1]
ax.barh(y, 100, height=0.34, color="#efeee8"); ax.barh(y, 60, left=20, height=0.34, color="#dcdbd3")
hot = ~S["percentyl_rok"].between(20, 80)
ax.scatter(S["percentyl_rok"], y, s=95, color=[ORANGE if h else BLUE for h in hot], edgecolor="#fcfcfb", linewidth=1.5, zorder=3, clip_on=False)
for i, r in zip(y, S.itertuples()):
    n = 2 if r.jednostka == "odch. std." else 1
    ax.text(103, i, f"{pl(r.wartosc, n)}{'' if r.jednostka[0] == '%' else ' '}{r.jednostka}  (zwykle {pl(r.mediana_roku, n)})", va="center", fontsize=9, color=INK2)
ax.set_yticks(y); ax.set_yticklabels(S["miara"]); ax.set_xlim(-2, 100); ax.grid(False); ax.spines["left"].set_visible(False); ax.tick_params(length=0)
ax.set_xticks([0, 20, 80, 100]); ax.set_xticklabels(["najniżej\\nw roku", "20%", "80%", "najwyżej\\nw roku"])
for c, l in ((ORANGE, "poza zwykłym zakresem"), (BLUE, "w zwykłym zakresie")): ax.scatter([], [], s=60, color=c, label=l)
ax.legend(loc="lower left", bbox_to_anchor=(0, 1.0), ncol=2, fontsize=9); fig.suptitle(f"Stan rynku na {dm(S['dzien'].max())}", x=0.01, ha="left", fontsize=11, fontweight="bold")
fig.tight_layout(); plt.show()
g, v, c = MS["stan"]["rezim"], MS["stan"]["var5"], MS["stan"]["cena"]
hi, lo = (", ".join(S.loc[S["poziom"] == w, "miara"].str.lower().str.replace("dvol", "DVOL").str.replace("btc", "BTC").str.replace("cdd", "CDD")) or "nic" for w in ("wysoko", "nisko"))
Markdown(f'''**{'Burza' if g['burza'] else 'Spokój'}.** Model reżimów, który widzi tylko wcześniejsze tygodnie, dawał burzy {100 * g['p_burzy']:.0f}% szans w tygodniu do {dm(g['tydzien_do'])}. BTC kosztuje {pl(c['usd'], 0)} USD ({dm(c['dzien'])}).

- **Niezwykle wysoko:** {hi}.
- **Niezwykle nisko:** {lo}.
- **Ryzyko według H8 na {dm(v['dzien'])}:** w jednym dniu na dwadzieścia strata powinna przekroczyć {pl(-v['wartosc'])}% (zwykle w ostatnim roku: {pl(-v['mediana_roku'])}%).''')"""),
    MD("""Część miar przychodzi z opóźnieniem, więc ich ostatni dzień może być o 2–3 dni wcześniejszy. Ruch starych monet to wydane monety pomnożone przez ich wiek; duże wartości mogą też oznaczać porządkowanie portfeli przez giełdy, a nie sprzedaż.

### Które informacje pomagają w spokoju, a które w burzy?

Dla każdego dnia pytamy, o ile dana informacja zmienia stratę prognozy VaR i ES (minus = lepiej). Dzień zaliczamy do burzy tylko na podstawie danych znanych dzień lub tydzień wcześniej, na dwa sposoby: według modelu reżimów i według rynku opcji (DVOL wyższy niż przez 80% wcześniejszej historii)."""),
    CODE("""W, N = pd.DataFrame(MS["spokoj_burza"]["wyniki"]), pd.DataFrame(MS["spokoj_burza"]["liczebnosc"]).set_index(["stan", "okres"])
lab = {"DVOL": "DVOL (ponad HAR)", "HAR + rynek": "cały rynek z DVOL (ponad HAR)", "on-chain": "on-chain (ponad HAR + rynek)", "niezgoda grup": "niezgoda grup (ponad HAR + rynek)", "H8": "H8: wszystko razem (ponad HAR + rynek)"}
how = {"reżim": "Burza według modelu reżimów", "opcje": "Burza według rynku opcji"}
fig, axes = plt.subplots(1, 2, figsize=(11, 3.9), sharey=True, sharex=True)
for ax, (h, title) in zip(axes, how.items()):
    w = W[(W["stan"] == h) & (W["okres"] == "2021–2026")].set_index("informacja").loc[list(lab)[::-1]]
    for col, color, dy, name in (("spokoj", BLUE, 0.14, "spokój"), ("burza", ORANGE, -0.14, "burza")):
        yy = np.arange(len(w)) + dy
        ax.hlines(yy, [z[0] for z in w[col + "_zakres"]], [z[1] for z in w[col + "_zakres"]], color=color, lw=2)
        ax.scatter(w[col], yy, s=55, color=color, edgecolor="#fcfcfb", linewidth=1.2, zorder=3, label=name)
    ax.axvline(0, color=INK2, lw=1, zorder=0); ax.set_yticks(range(len(w))); ax.set_yticklabels([lab[k] for k in w.index]); ax.grid(axis="y", visible=False)
    n = N.loc[(h, "2021–2026")]; ax.set_title(f"{title}\\n{n['dni_burzy']} dni burzy w {n['epizody']} epizodach, {n['dni_spokoju']} dni spokoju", fontsize=10)
    ax.xaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:+.0f}%".replace("-", "−") if v else "0")); ax.set_xlabel("zmiana straty (w lewo: lepiej)")
axes[0].legend(loc="center right", fontsize=9); fig.tight_layout(); plt.show()
a = W[(W["okres"] == "2021–2026")].pivot(index="informacja", columns="stan", values=["spokoj", "burza"]); e = W[(W["stan"] == "reżim") & (W["okres"] == "po ETF-ach")].set_index("informacja")
T = pd.DataFrame({("model reżimów, 2021–2026", "spokój"): a[("spokoj", "reżim")], ("model reżimów, 2021–2026", "burza"): a[("burza", "reżim")], ("rynek opcji, 2021–2026", "spokój"): a[("spokoj", "opcje")], ("rynek opcji, 2021–2026", "burza"): a[("burza", "opcje")],
                  ("model reżimów, po ETF-ach", "spokój"): e["spokoj"], ("model reżimów, po ETF-ach", "burza"): e["burza"]}).loc[list(lab)].rename(index=lab)
T.index.name = None
T.map(lambda v: pl(v, 1, True) + "%")"""),
    MD("""*Kreska to zakres po usunięciu dowolnego jednego epizodu, a nie przedział ufności. Według opcji po ETF-ach były tylko 3 dni burzy, więc tej kolumny nie pokazujemy.*

**Wniosek: średnia rzeczywiście ukrywa różnice, ale burz jest za mało, by coś udowodnić.**

- **H8 na całym okresie pomaga w spokoju, a nie w burzy.** Tak wychodzi przy obu definicjach, ale wynik w burzy jest chwiejny: po usunięciu jednego epizodu potrafi zmienić znak. Po ETF-ach różnica znika, a model pomaga w obu stanach.
- **DVOL nie jest przydatniejszy w spokoju.** Według modelu reżimów daje więcej w burzy, według opcji nie daje w niej nic.
- **Samo on-chain ani sama niezgoda nie poprawiają prognozy w spokoju.** Zysk daje dopiero cały zestaw H8.
- **Ważne, kiedy rozpoznajemy burzę.** Gdy dzień stresu wyznacza DVOL z tego samego dnia (tak liczyliśmy wcześniej, notebook 13), szkoda H8 w stresie to 7,6 pkt. Gdy liczy się tylko to, co było wiadomo dzień wcześniej, zostaje 4,1 pkt. Resztę tworzy 17 dni, które trafiły do stresu dopiero przez tąpnięcie.

To opis bez testów istotności. Nie wchodzi do rejestru i nie zmienia modeli.

**Czy jest „kruchy spokój”, który zapowiada burzę?** Sprawdziliśmy trzy ostrzeżenia: premię opcyjną, ruch starych monet i dźwignię. Reguła „wystarczy jedno” nie działa: kruche są wtedy trzy czwarte spokojnych dni, a burza nie przychodzi po nich wyraźnie częściej. Coś zapowiada tylko **premia opcyjna** (DVOL wyraźnie wyższy od niedawnej zmienności), także na Ethereum. Ten trop wybraliśmy po obejrzeniu wyników, więc wymaga testu na nowych danych. Szczegóły: notebook 03, sekcja 6.

### Dalsza droga

Na Bitcoinie pytania „kiedy sygnał działa” nie da się szybko rozstrzygnąć, bo burz jest za mało. Na wielu monetach jest ich o dwa rzędy wielkości więcej."""),
    CODE("""m = MS["wiele_monet"]
Markdown(f'''| Od {dm(m['od'])} | Bitcoin | {m['monet']} innych monet |
|---|---|---|
| epizody wysokiej zmienności | {m['bitcoin']} | {pl(m['epizody'], 0)} |
| w tym takie, które zaczęły się przy spokojnym Bitcoinie | – | {m['wlasne']} (w {m['tygodni_ze_startem_wlasnego']} różnych tygodniach) |

*Epizod: zmienność z 7 dni wyższa niż przez 80% poprzedniego roku tej monety. Epizody różnych monet często wypadają razem, więc nie są niezależne; dlatego podajemy też liczbę tygodni.*''')"""),
    MD("""### Czy sygnał dużych traderów działa na innych monetach?

W H8 dużą część zysku dają pozycje największych traderów. Sprawdziliśmy to na 132 monetach, jednym testem z zasadami i kodem zamrożonymi przed obliczeniem (`thesis/raport/plan_testu_wielu_monet.md`). Pytanie: czy im bardziej duzi traderzy odbiegają od reszty kont, tym głębsze spadki grożą monecie następnego dnia?"""),
    CODE("""CP = json.load(open("data/processed/risk/coin_panel.json", encoding="utf-8")); G = CP["glowny"]
need = {x["c"]: x["zmiana_pct"] for x in json.load(open("data/processed/risk/coin_panel_power.json", encoding="utf-8"))["wyniki"]}
Markdown(f'''| 2024–2026, średnio {G['monet_dziennie']:.0f} monet dziennie | Wynik | Gdyby sygnał działał (spadki głębsze o ok. 8%) |
|---|---|---|
| zmiana straty prognoz VaR i ES | {pl(G['zmiana_pct'], 3, True)}% | {pl(need[0.1], 3, True)}% |
| o ile głębszy jest VaR 5% przy największej niezgodzie niż przy najmniejszej | {pl(CP['roznica_VaR5_pct'], 1, True)}% | ok. +8% |
| wartość p | {pl(G['p'], 2)} | poniżej 0,05 |
| lepszy od placebo | w {100 * CP['lepszy_od_placebo']:.0f}% z 200 losowań | w co najmniej 95% |

**Werdykt według zamrożonej reguły: hipoteza {CP['werdykt']}.**''')"""),
    MD("""Na innych monetach sygnał nie pomaga, a prognozę minimalnie pogarsza. Brak poprawy widać w każdym roku, zarówno wśród 40 monet o największym obrocie, jak i wśród pozostałych. Test miał 84% szans wykryć efekt tej wielkości, więc to nie jest kwestia za małej liczby danych.

**Co to znaczy dla H8:** wynik z Bitcoina nie jest ogólną prawidłowością rynku kryptowalut. Zgadza się to z Ethereum, gdzie H8 też się nie powtórzyło. Test dotyczył jednak tylko pozycji największych traderów i porównywał monety między sobą. Nie sprawdzał całej H8 z trzema grupami i nie podważa samych liczb dla Bitcoina.

Kolejnych testów tego sygnału na innych monetach nie planujemy. H8 czeka na nowe dane Bitcoina z testu na żywo.

## 9. Wniosek na dziś

> **Modele ryzyka z bogatszą informacją (dane 5-minutowe, rynek opcji) są wyraźnie lepsze od standardu, a nastroje trzech grup uczestników rynku dokładają małą poprawę prognoz ogona — po wejściu spotowych ETF-ów (H8, notebook 05).** Niezgoda między grupami jest miarą ryzyka, nie kierunku ceny (H4, H5). Przed ETF-ami ryzyko zapowiadała euforia tłumu; po nich dochodzi niezgoda, a instytucje silniej prowadzą tłum — ale formalny test tej zmiany jest nieistotny (H6, notebook 09).

**Ważne zastrzeżenie (odporność, notebook 09):** sygnał niezgody niesie jedna miara — pozycje long/short największych traderów Binance (od 2021 r.). Bez niej rozrzut nie zapowiada zmienności, a w H8 zysk maleje z 2,0% do 1,4% (p = 0,03). Większa rola niezgody po ETF-ach utrzymuje się na wspólnej próbie od 2021 r.

**Pozostałe hipotezy:** teksty ponad rynkiem — nie (także na pełnym archiwum Reddita), poza przekornym tonem mediów na świecie (H1, notebook 10) · uwaga zapowiada zmienność, ton nie zmienia reżimów, a tematy wiadomości idą za zmiennością, nie przed nią (H2, notebook 10) · powiązania z rynkami zależą od okresu, nie reżimu; z makro pomaga tylko spread Baa (H7, notebook 08) · krótkie szoki po CPI, FOMC i NFP, silniejsze po jastrzębich niespodziankach i w bessie; CPI wyższe od oczekiwań rynku Kalshi obniża cenę o ok. 0,8% w 15 minut (p = 0,028), a przed publikacją cena nie reaguje; wpisy z Telegrama i Bluesky odzwierciedlają rynek, nie wyprzedzają go (H3, notebook 07). Dostrojenie Chronos-2 na danych BTC nie pokonało modelu liniowego (wynik negatywny, notebook 04).

**LLM jako klasyfikator (notebook 11):** Qwen3-4B lepiej niż Twitter-RoBERTa odczytuje nastawienie autora (StockTwits: AUC 0,80 wobec 0,70), ale przewaga w zgodności z Fear & Greed znika po dacie wiedzy modelu; też nie przewiduje zwrotów — H1 bez zmian. Przecieku nie wykryto na poziomie istotności (data wiedzy modelu 04.2024); model pamięta jednak kierunek całych lat (bessa 2018, 2022). Drugi test, na modelach ChronoBERT uczonych tylko do danego roku, też nie wykrył przecieku w prognozie zwrotu (p = 0,18). Trzeci, na czterech modelach o różnych datach wiedzy, nie rozstrzyga: zgodność z Fear & Greed po dacie wiedzy nie spada istotnie (p = 0,36), ale kontrola metody nie wyszła, bo małe modele nie znają nowszych cen.

**Dłuższa ocena H8 (test od 2021 r., poprawka Romano-Wolfa):** poprawa łącznej straty VaR/ES po ETF-ach ok. 2,0% (p = 0,006 bez poprawki, 0,025 z poprawką Romano-Wolfa na sześć porównań); niezgoda w przejściach reżimów −1,1% (RW p = 0,025) — efekt mały, ale istotny na 5% po poprawce, ograniczony do ery ETF-ów. W dniach stresu (DVOL > p80) ogon zależny od warstw szkodzi (+3,0%).

**H8 pod lupą (notebook 12):** żaden z 500 „fałszywych tłumów” (nastroje przesunięte w czasie) nie dorównał po ETF-ach prawdziwym (p = 0,002), więc zysk daje treść nastrojów, a nie dodatkowe parametry. Efekt nie przenosi się jednak na inne klasy modeli: w GAS, ES-CAViaR i lasach kwantylowych nastroje dają średnio −0,2% (p = 0,12). Zysk dają indeksy trzech grup, nie sam wskaźnik niezgody (sam rozrzut: +0,1%). Usunięcie dowolnej z 17 miar nie odwraca wyniku (od −0,8% do −3,3%), a bez pozycji największych traderów prawdziwe nastroje nadal biją fałszywe (p = 0,012), ale zysk pochodzi z niewielu dni: bez 10 najlepszych z 1076 zostaje −0,2%.

**Odporność H8 (notebook 13):** nastroje pomagają także przy silniejszym modelu bazowym (−1,6% po ETF-ach, p = 0,015) i dla 98–100% możliwych funkcji straty. Osłabiają wynik: pozycje największych traderów z ETH nie powtarzają sygnału z BTC (p = 0,70), a w dniach stresu nastroje szkodzą (+7,6%, prawie wyłącznie przed ETF-ami, głównie upadek FTX). **Najmocniejszy rywal to rynek opcji:** VaR i ES wyczytane z samych cen opcji są po ETF-ach równie dobre jak H8, a nastroje dodają do kształtu uśmiechu zmienności −1,4% (p = 0,024; przed poprawieniem cen 0,058). **Zakres wyniku:** zysk dotyczy prognozy na 1 dzień (−1,9% na wspólnych dniach; dla 7 dni −0,2%, dla 30 dni +2,7%) i modelu typu HAR; w GARCH-MIDAS nastroje nie pomagają. Zostaje natomiast, gdy oba modele same korygują się po przekroczeniach (−2,1%, p = 0,012). **Wszystkie warianty naraz:** 92% z 2592 wyników (216 modeli, 3 daty, 4 miary) to poprawa, ale mediana wynosi −1,2% (p = 0,052, test główny minimalnie nie przechodzi), a nasz model jest lepszy niż 93% wersji. Za rozsądny szacunek efektu uznajemy więc ok. 1,2%, a nie 2,0%. Sentyment postów nic do H8 nie wnosi: zysk pochodzi z pozycji, przepływów i premii.

**H8 na Ethereum (notebook 14): nie powtarza się** (+1,0% po starcie ETF-ów na ETH, p = 0,90). Test nie obala H8 dla BTC, bo z miarami dostępnymi dla ETH efekt znika także na Bitcoinie (+0,5%). Niosą go razem wiek monet z blockchaina i opcje: po ich dodaniu zysk na BTC wraca do −3,2% (p = 0,010; rozkład dodany po wynikach). H8 ograniczamy więc do Bitcoina.

**H8 na Solanie (notebook 17): brak przekonującego potwierdzenia.** Nastroje z Bitcoina mają właściwy znak (−1,2%, p = 0,15) i są lepsze od przesuniętych w czasie (placebo p = 0,015), ale nie wygrywają istotnie z samym rynkiem. Własne nastroje SOL dają po starcie ETF-ów −1,3% (p = 0,04 po poprawce Holma), lecz wynik trzyma się na 5 z 420 dni.

**Co niesie efekt H8 (notebook 16):** najwięcej premia Coinbase i proporcja pozycji wszystkich kont na Binance; warstwa wielorybów jako całość nic, a ton postów lekko szkodzi. Nazwy miar obiecują za dużo: premia po ETF-ach to głównie kurs USDT, a wiek monet nie oznacza „sprzedaży długoterminowych posiadaczy”. Pozycje największych traderów z OKX nie powtarzają sygnału z Binance (0,0%, p = 0,47). Efekt dotyczy tylko spadków, nie wzrostów. **Najważniejsze ograniczenie: efekt zależy od godziny końca doby.** Średnio dla 12 godzin poprawa wynosi 0,7% (p = 0,10), a istotna jest tylko o północy UTC, której używamy w całej pracy. **Drugie ograniczenie: źródło ceny.** Yahoo miało ok. 175 dni z błędną ceną; od 24.12.2026 cała praca używa cen poprawionych i prawdziwych dat raportów CFTC. Na cenach z samej Binance efekt wynosi 1,6% (p = 0,02), ale przed poprawkami ten sam test nie przeszedł (1,1%, p = 0,07). Od miary zmienności wynik nie zależy (−1,7 do −2,1%). Po połączeniu danych z ostrożnym założeniem wyjściowym szansa, że nastroje naprawdę poprawiają prognozę, wynosi ok. 76%, a że o ponad 1% tylko 19%.

**Test na żywo (od 23.12.2026):** przy ok. 160 dniach wykryje efekt historyczny z prawdopodobieństwem 31%, a o połowę mniejszy z 9% (w prerejestracji, na niepoprawionych cenach Yahoo: 28% i 8%). Brak istotności nie obali więc H8; liczy się znak i wielkość efektu.

**H8 w wersji 2 (na żywo od 25.12.2026):** średnia H8 i cen opcji, bez nastrojów w stresie, z osobną prerejestracją i jedną oceną po 31.12.2028. Na historii po ETF-ach −1,7% wobec tej samej średniej bez nastrojów (p = 0,009). To nie jest dowód, bo składniki wybrano po obejrzeniu ich wyników, a wobec wersji 1 poprawa jest nieistotna (−0,4%, p = 0,21).

**Rejestr wszystkich testów:** 97 testów głównych, 21 z p < 0,05. Po poprawce na ich liczbę (Benjamini–Hochberg) zostają 4: CPI podnosi zmienność, jastrzębie dane obniżają cenę, H8 lepsza od EVT-GARCH oraz placebo dla H8. H5 (p = 0,004 po kalibracji, q ≈ 0,061) i główny test H8 (q ≈ 0,065) są tuż za granicą. Trzy główne wyniki (H8, H5, H3) powtórzono osobnym kodem z tym samym rezultatem. Wyniki negatywne: `thesis/raport/wyniki_negatywne.md`.

**Słabości, nad którymi pracujemy**
- sentyment postów pochodzi z gotowego modelu; własny nie okazał się lepszy, a ręcznych etykiet naszych postów jeszcze nie ma,
- wynik H8 zależy od godziny końca doby (notebook 16),
- wynik H8 dotyczy jednego dnia naprzód, zależy od klasy modelu i od niewielu dni z silnymi spadkami (notebook 12),
- efekty poza próbą są małe; wynik po ETF-ach opiera się na ok. 3 latach danych,
- sygnał niezgody w H4 i H5 zależy od jednej miary z jednej giełdy.

**Zrobione od ostatniej wersji:** VaR/ES poza próbą (H8, notebook 05) · filtr botów (06) · makro i niepewność (H7, 08) · test zmiany po ETF-ach i odporność na skład indeksów (H6, 09) · teksty i uwaga (H1, H2, 10) · dostrojenie Chronos-2 (04) · H3: asymetria i wpisy z Telegrama/Bluesky (07) · LLM i test przecieku (11) · dłuższa ocena H8 i prognozy na żywo z łańcuchem hashy · placebo, rada ekspertów, modele z literatury i źródła wyniku H8 (12) · silniejszy model bazowy, inne źródła pozycji, mocniejsze testy, trzy horyzonty, GARCH-MIDAS, samokorygujący się VaR i krzywa 2592 specyfikacji (13) · transfer entropy między grupami (09) · narracje w nagłówkach (10) · ChronoBERT (11) · powtórzenie H8 na Ethereum (14) · modele foundation w VaR, napięcie między grupami, ocena sygnału (15) · co niesie efekt H8 i od czego zależy (16) · zaskoczenia makro z rynku Kalshi (07) · druga lista pomysłów: opcje z poglądem, dźwignia, zakup opcji put, Solana, pułapki modeli godzinowych (17) · rejestr wszystkich testów głównych i tabela wyników negatywnych (`thesis/raport`).

**Własny model sentymentu (notebook 11):** mała sieć douczona na 190 tys. etykiet LLM dobrze go naśladuje (korelacja 0,77), ale nie spełniła kryterium ustalonego przed nauką (Fear & Greed lepiej tylko w 1 z 4 korpusów). Trzecie podejście, z dodatkową nauką na nieopisanych tekstach krypto (DAPT), też go nie spełniło. W warstwie tłumu zostaje Twitter-RoBERTa.

**Dalej:** ręczne etykiety ok. 500 postów do rozstrzygnięcia, który model sentymentu jest lepszy · ocena prognoz na żywo (test główny prerejestrowany 22.12.2026)."""),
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
