"""Buduje notebook 05: H8 - prognozy VaR i ES poza próbą (główna hipoteza pracy).

Wymaga: python -m src.risk.var_es
Uruchomienie z katalogu głównego repo:
    python -m src.risk.build_notebook
"""
import asyncio
import os
import sys

import nbformat as nbf
from nbclient import NotebookClient
from nbconvert import HTMLExporter

NB_PATH = os.path.join("notebooks", "praca_05_ryzyko_var_es.ipynb")
MD, CODE = nbf.v4.new_markdown_cell, nbf.v4.new_code_cell

CELLS = [
    MD("""# H8: czy sentyment i reżimy poprawiają prognozy ryzyka?

**Hipoteza główna pracy (H8):** modele ryzyka uwzględniające nastroje uczestników rynku i reżimy dają lepsze prognozy Value at Risk (VaR) i Expected Shortfall (ES) poza próbą niż modele bez tych informacji.

**VaR** na poziomie α to strata, której dzienny zwrot nie przekroczy z prawdopodobieństwem 1 − α; **ES** to średnia strata w dniach, w których VaR zostanie przekroczony. Główny poziom: **ES 2,5%** — standard regulacyjny (Bazylea, FRTB); pokazujemy też 1% i 5%.

**Schemat:** prognozy kroczące, okno rozszerzające. Na początku każdego miesiąca od 01.2021 modele są szacowane na danych od 02.2018 do dnia poprzedniego i prognozują każdy dzień miesiąca (z informacji do dnia poprzedniego). Trzy okresy oceny: **przed ETF-ami** (01.2021 – 10.01.2024), **po ETF-ach** (od 11.01.2024) i **test 2025–2026** (ten sam co w turnieju modeli, notebook 04).

**Modele**
| grupa | modele | sentyment / reżim |
|---|---|---|
| punkt odniesienia | symulacja historyczna (500 dni) | — |
| GARCH ze zwrotów dziennych | GARCH-t, MS(2)-GARCH-t, **MS(2)-GARCH-t z niezgodą w przejściach** | reżim; reżim + niezgoda |
| zmienność z danych 5-min (filtrowana symulacja historyczna) | HAR, HAR + rynek, **HAR + rynek + warstwy**, Elastic Net i XGBoost na wszystkich zmiennych | warstwy; wszystko |
| ogon zależny od nastrojów | **HAR + rynek + warstwy, ogon zależny od niezgody** (regresja kwantylowa) | warstwy zmieniają skalę i kształt ogona |

**Ocena**
- testy wsteczne VaR: odsetek przekroczeń i test Kupca, niezależność i pokrycie warunkowe (Christoffersen), test DQ (Engle i Manganelli),
- test ES (McNeil i Frey): czy w dniach przekroczenia strata jest średnio równa prognozie ES,
- **łączna strata VaR–ES (FZ0; Fissler i Ziegel, 2016; Patton, Ziegel i Chen, 2019)** — jedyny spójny sposób porównania prognoz ES; porównania testem Diebolda-Mariano i Model Confidence Set.

Kod: `src/risk/var_es.py`, testy: `src/regimes/evaluation.py`."""),
    CODE("""import os
from pathlib import Path
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
import warnings
warnings.filterwarnings("ignore")

root = Path.cwd()
while not (root / "src").exists() and root != root.parent:
    root = root.parent
os.chdir(root)

from src.regimes.evaluation import (diebold_mariano, es_backtest, fz0_loss, model_confidence_set, var_table)

BLUE, ORANGE, AQUA, RED, YELLOW = "#2a78d6", "#eb6834", "#1baf7a", "#c8384a", "#e7b13c"
INK, INK2, GRID, MUTED = "#0b0b0b", "#52514e", "#e1e0d9", "#9b9a93"
plt.rcParams.update({
    "figure.dpi": 110, "figure.facecolor": "#fcfcfb", "axes.facecolor": "#fcfcfb",
    "axes.edgecolor": "#c3c2b7", "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
    "axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 11, "axes.titleweight": "bold",
    "axes.titlelocation": "left", "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "font.size": 9.5, "lines.linewidth": 1.1, "legend.frameon": False, "axes.axisbelow": True,
})
pd.set_option("display.float_format", lambda v: f"{v:,.3f}")
D = pd.read_parquet("data/processed/risk/var_es.parquet")
ETF, TEST = pd.Timestamp("2024-01-11"), pd.Timestamp("2025-01-01")
PERIODS = {"cały okres 2021–2026": lambda d: d,
           "przed ETF (2021 – 01.2024)": lambda d: d[d["date"] < ETF],
           "po ETF (01.2024 – 2026)": lambda d: d[d["date"] >= ETF],
           "test 2025–2026": lambda d: d[d["date"] >= TEST]}
ORDER = ["Symulacja historyczna (500 dni)", "GARCH-t", "MS(2)-GARCH-t", "MS(2)-GARCH-t + rozrzut (TVTP)",
         "HAR", "HAR + rynek", "HAR + rynek + warstwy", "HAR + rynek + warstwy, ogon zależny od niezgody",
         "HAR + rynek + warstwy + Baa", "HAR + rynek + warstwy + Baa, ogon zależny od niezgody",
         "Elastic Net: wszystko", "XGBoost: wszystko"]
ORDER = [m for m in ORDER if m in set(D["model"])]
LEVELS = (0.01, 0.025, 0.05)
REF = "HAR + rynek"
print(f"Prognozy: {D['date'].min():%d.%m.%Y} – {D['date'].max():%d.%m.%Y}, {D['date'].nunique()} dni, {len(ORDER)} modeli")"""),
    MD("""## 1. Jak wyglądają prognozy

VaR 1% z trzech modeli na tle zwrotów dziennych; kropki to dni, w których strata przekroczyła VaR modelu HAR + rynek + warstwy. Dobry model ma przekroczenia rzadkie (ok. 1% dni) i rozproszone w czasie, a nie skupione w kilku epizodach."""),
    CODE("""fig, ax = plt.subplots(figsize=(11, 3.8))
w = D.pivot(index="date", columns="model", values="VaR0.01")
r = D.groupby("date")["r"].first()
ax.bar(r.index, r, color=MUTED, width=1.0, label="zwrot dzienny (%)")
for m, c in [("Symulacja historyczna (500 dni)", INK2), ("GARCH-t", BLUE), ("HAR + rynek + warstwy", RED)]:
    if m in w: ax.plot(w.index, w[m], color=c, lw=0.9, label=f"VaR 1%: {m}")
hits = r[r < w["HAR + rynek + warstwy"]]
ax.scatter(hits.index, hits, color=RED, s=14, zorder=5, label="przekroczenie (HAR + rynek + warstwy)")
ax.axvline(ETF, color=INK2, lw=0.8, ls=":"); ax.axvline(TEST, color=INK2, lw=0.8, ls="--")
ax.set_ylim(max(r.min() * 1.1, -25), r.max() * 1.1); ax.legend(loc="lower left", ncol=2, fontsize=8)
ax.set_title("Zwroty dzienne i jednodniowy VaR 1% (kropkowana: start ETF, przerywana: początek testu 2025)")
ax.xaxis.set_major_locator(mdates.YearLocator()); ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
fig.tight_layout(); plt.show()"""),
    MD("""## 2. Testy wsteczne

Dla każdego modelu i poziomu: odsetek przekroczeń VaR oraz p-wartości testów (p < 0,05 = model odrzucony). **Model przechodzi**, gdy żaden z testów VaR (Kupiec, Christoffersen, DQ) ani test ES go nie odrzuca."""),
    CODE("""def backtests(df, lv):
    rows = []
    for m in ORDER:
        g = df[df["model"] == m].set_index("date")
        if g.empty: continue
        t = var_table(g["r"], g[f"VaR{lv:g}"], lv)
        e = es_backtest(g["r"], g[f"VaR{lv:g}"], g[f"ES{lv:g}"], g["sigma"])
        ok = min(t["p Kupiec"], t["p Christoffersen (CC)"], t["p DQ"], e["p"] if pd.notna(e["p"]) else 1) >= 0.05
        rows.append({"model": m, "przekroczenia (%)": t["przekroczenia (%)"], "p Kupiec": t["p Kupiec"],
                     "p Christoffersen": t["p Christoffersen (CC)"], "p DQ": t["p DQ"], "p test ES": e["p"],
                     "przechodzi": "tak" if ok else "nie"})
    return pd.DataFrame(rows).set_index("model")

for lv in LEVELS:
    print(f"Poziom {lv:.1%}, cały okres 2021–2026"); display(backtests(D, lv))"""),
    CODE("""summary = {}
for pname, f in PERIODS.items():
    summary[pname] = {f"{lv:.1%}": (backtests(f(D), lv)["przechodzi"] == "tak") for lv in LEVELS}
S = pd.concat({p: pd.DataFrame(v) for p, v in summary.items()}, axis=1).reindex(ORDER).replace({True: "✓", False: "✗"})
print("Czy model przechodzi wszystkie testy wsteczne (✓) w danym okresie i na danym poziomie:")
S"""),
    MD("""## 3. Który model prognozuje ryzyko najlepiej?

Średnia łączna strata VaR–ES (FZ0) dla każdego modelu i okresu, jako zmiana względem modelu **HAR + rynek** (najlepszego modelu bez naszych zmiennych; ujemna = lepiej). ★ = model w zbiorze najlepszych modeli (Model Confidence Set, 10%)."""),
    CODE("""def fz_frame(df, lv):
    return pd.DataFrame({m: fz0_loss(g.set_index("date")["r"], g.set_index("date")[f"VaR{lv:g}"], g.set_index("date")[f"ES{lv:g}"], lv)
                         for m, g in df.groupby("model")})[ORDER].dropna()

tabs = {}
for lv in LEVELS:
    cols = {}
    for pname, f in PERIODS.items():
        L = fz_frame(f(D), lv)
        mcs = model_confidence_set(L, alpha=0.10, block=10)
        rel = 100 * (L.mean() / L[REF].mean() - 1)
        cols[pname] = [f"{v:+.1f}%" + (" ★" if mcs.loc[m, "w_zbiorze"] else "") for m, v in rel.items()]
    tabs[lv] = pd.DataFrame(cols, index=ORDER)
for lv in LEVELS:
    print(f"Strata FZ0 względem {REF} — poziom {lv:.1%}"); display(tabs[lv])"""),
    MD("""## 4. Wkład sentymentu i reżimu — porównania parami

Ten sam model z informacją o nastrojach / reżimie i bez niej; test Diebolda-Mariano na stracie FZ0 (zmiana < 0 = z informacją lepiej)."""),
    CODE("""PAIRS = [("HAR + rynek + warstwy", "HAR + rynek", "warstwy ponad rynkiem (skala ryzyka)"),
         ("HAR + rynek + warstwy + Baa", "HAR + rynek + warstwy", "spread Baa ponad warstwami (skala ryzyka)"),
         ("HAR + rynek + warstwy + Baa, ogon zależny od niezgody", "HAR + rynek", "warstwy + Baa: skala + ogon, ponad rynkiem"),
         ("HAR + rynek + warstwy, ogon zależny od niezgody", "HAR + rynek + warstwy", "niezgoda w kształcie ogona"),
         ("HAR + rynek + warstwy, ogon zależny od niezgody", "HAR + rynek", "warstwy: skala + ogon, ponad rynkiem"),
         ("MS(2)-GARCH-t + rozrzut (TVTP)", "MS(2)-GARCH-t", "niezgoda w przejściach reżimów"),
         ("MS(2)-GARCH-t", "GARCH-t", "reżimy ponad GARCH"),
         ("XGBoost: wszystko", "HAR + rynek", "wszystkie zmienne (XGBoost) ponad rynkiem")]
rows = []
for a, b, label in PAIRS:
    if a not in ORDER or b not in ORDER: continue
    for lv in LEVELS:
        for pname, f in PERIODS.items():
            L = fz_frame(f(D), lv)
            r_ = diebold_mariano(L[a], L[b])
            rows.append({"porównanie": label, "poziom": f"{lv:.1%}", "okres": pname,
                         "zmiana FZ0 (%)": 100 * (L[a].mean() / L[b].mean() - 1), "p": r_["p"]})
pairs = pd.DataFrame(rows)
pairs["wynik"] = pairs.apply(lambda x: f"{x['zmiana FZ0 (%)']:+.1f}% (p {x['p']:.3f})", axis=1)
pairs.pivot_table(index=["porównanie", "poziom"], columns="okres", values="wynik", aggfunc="first")[list(PERIODS)]"""),
    CODE("""fig, axes = plt.subplots(1, 2, figsize=(12, 3.6))
for ax, (a, b, title) in zip(axes, [("HAR + rynek + warstwy, ogon zależny od niezgody", "HAR + rynek", "Warstwy (skala + ogon) vs HAR + rynek"),
                                   ("MS(2)-GARCH-t + rozrzut (TVTP)", "MS(2)-GARCH-t", "MS-GARCH z niezgodą vs bez niej")]):
    if a not in ORDER or b not in ORDER: continue
    for lv, c in zip(LEVELS, [RED, ORANGE, BLUE]):
        L = fz_frame(D, lv)
        ax.plot(L.index, (L[a] - L[b]).cumsum(), color=c, label=f"{lv:.1%}")
    ax.axhline(0, color="#c3c2b7", lw=0.8); ax.axvline(ETF, color=INK2, lw=0.8, ls=":"); ax.axvline(TEST, color=INK2, lw=0.8, ls="--")
    ax.set_title(title + ": skumulowana różnica FZ0", fontsize=10); ax.legend(loc="lower left", ncol=3, fontsize=8)
    ax.xaxis.set_major_locator(mdates.YearLocator()); ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
fig.tight_layout(); plt.show()
print("Spadek krzywej = model z informacją o nastrojach / reżimie ma niższą stratę.")"""),
    MD("""### 4a. Odporność: bez pozycji największych traderów

W H4 i H5 efekt niezgody niesie głównie jedna miara — stosunek long/short największych traderów Binance w indeksie wielorybów (dostępny od 01.2021; notebook 09, sekcja 6). Tu ten sam schemat prognoz dla modelu ogona zależnego od niezgody z indeksami pełnymi i z indeksami bez tej miary (`src/risk/robust_layers.py`)."""),
    CODE("""rb = pd.read_csv("data/processed/risk/robust_top_traders.csv")
rb = rb[rb["model"].str.contains("ogon")]
rb.pivot_table(index=["poziom", "okres"], columns="indeksy", values=["zmiana FZ0 vs HAR + rynek (%)", "p DM"]).round(3)"""),
    MD("""## 5. Ryzyko w horyzoncie 7 i 30 dni

W turnieju modeli (notebook 04) nastroje grup poprawiały prognozę zmienności dopiero w horyzoncie tygodni. Sprawdzamy więc też ryzyko **skumulowanego zwrotu w kolejnych 7 i 30 dniach** (w praktyce regulacyjnej standardem jest ryzyko wielodniowe, np. 10-dniowy VaR w Bazylei). Skala ryzyka: prognoza średniej wariancji dziennej z modeli turnieju × liczba dni; kwantyle standaryzowanych zwrotów wielodniowych z próby uczącej.

Prognozy z kolejnych dni mają nakładające się okna, więc porównania liczymy z błędami HAC (opóźnienia = horyzont), a odsetek przekroczeń traktujemy opisowo."""),
    CODE("""DM_ = pd.read_parquet("data/processed/risk/var_es_multi.parquet")
ORDER_M = [m for m in ORDER if m in set(DM_["model"])]
for h in (7, 30):
    d0 = DM_[DM_["h"] == h]
    rows = {}
    for lv in LEVELS:
        for pname, f in PERIODS.items():
            d = f(d0)
            L = pd.DataFrame({m: fz0_loss(g.set_index("date")["r"], g.set_index("date")[f"VaR{lv:g}"], g.set_index("date")[f"ES{lv:g}"], lv)
                              for m, g in d.groupby("model")})[ORDER_M].dropna()
            rows[(f"{lv:.1%}", pname)] = {m: ("" if m == REF else f"{100 * (L[m].mean() / L[REF].mean() - 1):+.1f}% (p {diebold_mariano(L[m], L[REF], lags=h)['p']:.2f})")
                                          for m in ORDER_M}
    print(f"Horyzont {h} dni — strata FZ0 względem {REF} (p: Diebold-Mariano, HAC)")
    display(pd.DataFrame(rows).loc[:, [(f"{lv:.1%}", p) for lv in (0.025,) for p in PERIODS]])
    hits = pd.DataFrame({f"{lv:.1%}": d0.groupby("model").apply(lambda g: 100 * (g["r"] < g[f"VaR{lv:g}"]).mean()) for lv in LEVELS}).reindex(ORDER_M)
    print(f"Horyzont {h} dni — odsetek przekroczeń VaR (%; oczekiwany = poziom)"); display(hits.round(2))"""),
    MD("""## 6. Wartość ekonomiczna

Czy lepsza prognoza ryzyka przekłada się na pieniądze? Dwa zastosowania praktyczne:

**Strategia ze stałym poziomem ryzyka** (volatility targeting; Fleming, Kirby i Ostdiek, 2001; Moreira i Muir, 2017): inwestor ustawia ekspozycję na BTC tak, by prognozowana zmienność portfela wynosiła 40% rocznie (dźwignia maks. 2, koszt 10 pb od zmiany ekspozycji). Najważniejsza miara to **odchylenie od celu ryzyka** (pierwiastek ze średniego kwadratu różnicy między zrealizowaną 30-dniową zmiennością strategii a celem) — to bezpośrednio sprawdza jakość prognozy. Sharpe i obsunięcia zależą także od trendu ceny, którego żaden model nie przewiduje, więc różnice w nich pokazujemy z przedziałami ufności z bootstrapu blokowego.

- **wersja tygodniowa (główna):** w niedzielę prognoza zmienności na 7 dni, pozycja stała przez tydzień — horyzont, w którym nastroje grup poprawiały prognozę (notebook 04),
- **wersja dzienna:** prognoza na 1 dzień, zmiana pozycji tylko gdy docelowa ekspozycja odbiega o ponad 10% od bieżącej (strefa bez transakcji).

**Wymóg kapitałowy w stylu Bazylei** (podejście modeli wewnętrznych): kapitał = max(VaR 10-dniowy, (3 + k) × średni VaR z 60 dni), k rośnie z liczbą przekroczeń VaR 1% w ostatnich 250 dniach (sygnalizacja świetlna). Lepszy model to niższy kapitał bez wchodzenia w strefę czerwoną."""),
    CODE("""from src.risk.economic import (capital_charge, capital_stats, sharpe_diff_ci, strategy_stats, vol_target_returns,
                                weekly_target_returns)
panel_r = np.expm1(pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date")["log_return"]).loc["2021-01-01":]
M7 = pd.read_parquet("data/processed/risk/var_es_multi.parquet").query("h == 7")
W = {m: weekly_target_returns(g, panel_r) for m, g in M7.groupby("model") if m != "HAR + rynek + warstwy, ogon zależny od niezgody"}
W["kup i trzymaj"] = pd.DataFrame({"w": 1.0, "ret": panel_r, "bh": panel_r}).loc[next(iter(W.values())).index.min():]
per = {"cały okres": slice(None), "przed ETF": slice(None, ETF - pd.Timedelta(days=1)), "po ETF": slice(ETF, None), "test 2025–2026": slice(TEST, None)}
tab = {}
for pname, sl in per.items():
    st = pd.DataFrame({m: strategy_stats(x.loc[sl]) for m, x in W.items()}).T
    tab[pname] = st[["odchylenie od celu ryzyka (pp)", "Sharpe", "maks. obsunięcie (%)"]]
T = pd.concat(tab, axis=1)
T.loc["kup i trzymaj", [(p, "odchylenie od celu ryzyka (pp)") for p in per]] = np.nan
print("Strategia tygodniowa z celem ryzyka 40% rocznie:"); display(T.round(2))
rows = []
for m in [m for m in W if m not in ("HAR + rynek", "kup i trzymaj")]:
    d, lo, hi = sharpe_diff_ci(W["HAR + rynek"]["ret"], W[m]["ret"], block=28)
    rows.append({"model": m, "różnica Sharpe'a vs HAR + rynek": d, "90% przedział od": lo, "do": hi})
print("Różnica Sharpe'a względem HAR + rynek (cały okres; przedział z bootstrapu blokowego, bloki 4 tyg.):")
pd.DataFrame(rows).set_index("model").round(3)"""),
    CODE("""fig, ax = plt.subplots(figsize=(11, 3.2))
for m, c in [("Symulacja historyczna (500 dni)", INK2), ("HAR + rynek", BLUE), ("HAR + rynek + warstwy", RED)]:
    x = W[m]["ret"]
    ax.plot(x.index, x.rolling(30).std() * np.sqrt(365) * 100, color=c, lw=0.9, label=m)
ax.axhline(40, color=INK, lw=1.2, ls="--", label="cel: 40%")
ax.axvline(ETF, color=INK2, lw=0.8, ls=":"); ax.axvline(TEST, color=INK2, lw=0.8, ls="--")
ax.set_title("Zrealizowana zmienność strategii tygodniowej (30 dni, % rocznie) — im bliżej 40%, tym lepsza prognoza")
ax.legend(loc="upper right", ncol=4, fontsize=8)
ax.xaxis.set_major_locator(mdates.YearLocator()); ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
fig.tight_layout(); plt.show()"""),
    CODE("""Dd = {m: vol_target_returns(g, band=0.10) for m, g in D.groupby("model") if m != "HAR + rynek + warstwy, ogon zależny od niezgody"}
st = pd.DataFrame({m: strategy_stats(x) for m, x in Dd.items()}).T
st["obrót (razy w roku)"] = [x["w"].diff().abs().mean() * 365 for x in Dd.values()]
print("Strategia dzienna (strefa bez transakcji 10%), cały okres 2021–2026:")
display(st[["odchylenie od celu ryzyka (pp)", "Sharpe", "maks. obsunięcie (%)", "obrót (razy w roku)"]].reindex([m for m in ORDER if m in Dd]).round(2))
cap = pd.DataFrame({m: capital_stats(capital_charge(g)) for m, g in D.groupby("model")}).T.reindex(ORDER)
print("Wymóg kapitałowy (Bazylea, VaR 1% x pierwiastek z 10), cały okres 2021–2026:"); cap.round(2)"""),
    MD("""## 7. Prawdopodobieństwo dużego spadku

Inna miara ryzyka ogona: czy w kolejnych 7 dniach cena spadnie o ponad 10% (w okresie oceny ok. 7,5% dni) albo jutro o ponad 5% (ok. 4,5% dni). Te same prognozy kroczące; modele: częstość historyczna z 500 dni, regresja logistyczna z rynkiem / + warstwy / + uwaga, XGBoost. Miary: Brier i log loss (niżej = lepiej), AUC (0,5 = losowo); p: Diebold-Mariano na log loss względem regresji z rynkiem."""),
    CODE("""from sklearn.metrics import roc_auc_score
C = pd.read_parquet("data/processed/risk/crash.parquet")
BASE = "Logit: HAR + rynek"
for ev, g0 in C.groupby("zdarzenie", sort=False):
    h = 7 if "7 dni" in ev else 1
    res = {}
    for pname, f in PERIODS.items():
        g = f(g0)
        p = g.pivot(index="date", columns="model", values="p").clip(1e-4, 1 - 1e-4)
        y = g.groupby("date")["y"].first()
        ll = pd.DataFrame(-(y.to_numpy()[:, None] * np.log(p) + (1 - y.to_numpy()[:, None]) * np.log(1 - p)), index=p.index, columns=p.columns)
        res[pname] = pd.DataFrame({m: {"AUC": roc_auc_score(y, p[m]), "log loss": ll[m].mean(),
                                      "p vs rynek": np.nan if m == BASE else diebold_mariano(ll[m], ll[BASE], lags=max(h, 5))["p"]}
                                   for m in p}).T
    print(f"{ev} (częstość w okresie oceny: {100 * g0.groupby('date')['y'].first().mean():.1f}%)")
    display(pd.concat(res, axis=1).round(3))"""),
    MD("""## 8. Wnioski

_WNIOSKI_"""),
]


def build(conclusions: str | None = None) -> None:
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    nb = nbf.v4.new_notebook()
    cells = [c.copy() for c in CELLS]
    if conclusions:
        cells[-1] = MD("## 8. Wnioski\n\n" + conclusions)
    nb["cells"] = cells
    nb["metadata"]["kernelspec"] = {"display_name": "Python 3", "language": "python", "name": "python3"}
    NotebookClient(nb, timeout=900, kernel_name="python3", resources={"metadata": {"path": "."}}).execute()
    nbf.write(nb, NB_PATH)
    html, _ = HTMLExporter().from_notebook_node(nb)
    with open(NB_PATH.replace(".ipynb", ".html"), "w", encoding="utf-8") as f:
        f.write(html)
    print(f"Zapisano {NB_PATH} i .html")


if __name__ == "__main__":
    try:
        from src.risk.conclusions import TEXT
    except ImportError:
        TEXT = None
    build(TEXT)
