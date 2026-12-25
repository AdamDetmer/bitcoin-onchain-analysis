"""Buduje notebook 12: placebo "fałszywy tłum", rada ekspertów, samokorygujący się VaR i modele z literatury (H8).

Wymaga: python -m src.risk.placebo, src.risk.council, src.risk.literature, src.risk.tail_control, src.risk.anatomy
Uruchomienie z katalogu głównego repo:
    python -m src.risk.build_council_notebook
"""
import asyncio
import os
import sys

import nbformat as nbf
from nbclient import NotebookClient
from nbconvert import HTMLExporter

NB_PATH = os.path.join("notebooks", "praca_12_placebo_i_rada.ipynb")
MD, CODE = nbf.v4.new_markdown_cell, nbf.v4.new_code_cell

CELLS = [
    MD("""# H8 pod lupą: fałszywy tłum, rada ekspertów i samokorygujący się VaR

Główna ocena H8 (notebook 05) mówi: model, w którym nastroje i niezgoda grup zmieniają kształt ogona, ma po wejściu ETF-ów niższą stratę VaR/ES niż model z samym rynkiem. Ten notebook zadaje pięć trudniejszych pytań:

1. **Czy to na pewno nastroje?** Może wygrałby każdy model z dodatkowymi parametrami. Sprawdzamy to na setkach „fałszywych tłumów” — prawdziwych szeregach nastrojów przesuniętych w czasie.
2. **Czy skorzystałby ktoś, kto nie zna przyszłości?** O tym, że nastroje działają „po ETF-ach”, wiemy dopiero po fakcie. Rada ekspertów uczy się na bieżąco, któremu modelowi ufać.
3. **Czy prognozę można poprawić samokorektą?** Po każdym przekroczeniu VaR staje się ostrożniejszy.
4. **Czy wynik powtarza się w modelach innych autorów** i czy ogon nie mógłby zależeć po prostu od rynku?
5. **Na czym stoi ten wynik** — na których miarach i na których dniach — i czy test na żywo ma szansę go potwierdzić?

**Status:** analiza eksploracyjna, dodana 22–23.12.2026 po głównej ocenie H8. Zasady ustalone przed obejrzeniem wyników i jedna zmiana po ich obejrzeniu są opisane w kodzie: `src/risk/placebo.py`, `src/risk/council.py`, `src/risk/literature.py`, `src/risk/tail_control.py`, `src/risk/anatomy.py`."""),
    CODE("""import json, os
from pathlib import Path
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import warnings
warnings.filterwarnings("ignore")

root = Path.cwd()
while not (root / "src").exists() and root != root.parent:
    root = root.parent
os.chdir(root)

BLUE, ORANGE, AQUA, RED = "#2a78d6", "#eb6834", "#1baf7a", "#c8384a"
INK, INK2, GRID, MUTED = "#0b0b0b", "#52514e", "#e1e0d9", "#c3c2b7"
plt.rcParams.update({"figure.dpi": 110, "figure.facecolor": "#fcfcfb", "axes.facecolor": "#fcfcfb", "axes.edgecolor": MUTED,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.7, "axes.spines.top": False, "axes.spines.right": False,
    "axes.titlesize": 10.5, "axes.titleweight": "bold", "axes.titlelocation": "left", "font.size": 9.5,
    "xtick.color": INK2, "ytick.color": INK2, "axes.labelcolor": INK2, "axes.axisbelow": True})
R = "data/processed/risk"
ETF = pd.Timestamp("2024-01-11")
pl = pd.read_parquet(f"{R}/placebo.parquet")
C = json.load(open(f"{R}/council.json", encoding="utf-8"))
real, fake = pl.iloc[0], pl.iloc[1:]
pval = lambda c: (1 + (fake[c] <= real[c]).sum()) / (1 + len(fake))
print(f"Fałszywych tłumów: {len(fake)}; rozruch rady: {C['warmup']} dni")"""),
    MD("""## 1. Fałszywy tłum

Cztery szeregi (tłum, wieloryby, instytucje, rozrzut) przesuwamy razem o tę samą losową liczbę dni (co najmniej 90). Zachowują wahania, trwałość i związki między sobą, a tracą tylko zgodność z datami. Dla każdego przesunięcia uczymy modele od nowa co miesiąc od 2021 r. Jeśli prawdziwy wynik leży głęboko w lewym ogonie rozkładu, zysk daje treść nastrojów, a nie sama konstrukcja modelu."""),
    CODE("""LAB = {"ogon": "ogon zależny od niezgody vs HAR + rynek", "skala": "warstwy tylko w skali vs HAR + rynek", "rada": "rada z tłumem vs rada z kopiami"}
PER = {"cały": "2021–2026", "przed": "przed ETF", "po": "po ETF", "test": "test 2025–2026"}
rows = [{"porównanie": l, "okres": pn, "prawdziwe (%)": real[f"{k}_{p}"], "placebo: mediana (%)": fake[f"{k}_{p}"].median(),
         "placebo: 5% najlepszych poniżej (%)": fake[f"{k}_{p}"].quantile(.05), "p placebo": pval(f"{k}_{p}")}
        for k, l in LAB.items() for p, pn in PER.items()]
pd.DataFrame(rows).set_index(["porównanie", "okres"]).round(3)"""),
    CODE("""fig, axes = plt.subplots(1, 2, figsize=(11, 3.9))
for ax, c, title in [(axes[0], "ogon_po", "Model ogona vs HAR + rynek, po ETF-ach"), (axes[1], "rada_po", "Rada z tłumem vs rada z kopiami, po ETF-ach")]:
    ax.hist(fake[c], bins=35, color=MUTED, edgecolor="#fcfcfb", linewidth=1)
    ax.axvline(real[c], color=BLUE, lw=2); ax.axvline(0, color=INK2, lw=0.8, ls=":")
    top = ax.get_ylim()[1]; ax.set_ylim(0, top * 1.18)
    ax.annotate(f"prawdziwe nastroje {real[c]:+.2f}%\\np = {pval(c):.3f}".replace(".", ","), (real[c], top * 1.15), xytext=(5, 0), textcoords="offset points", va="top", color=INK, fontsize=9)
    ax.set_title(title); ax.set_xlabel("zmiana łącznej straty VaR–ES (%), w lewo = lepiej"); ax.set_ylabel("liczba fałszywych tłumów"); ax.grid(axis="x", visible=False)
fig.tight_layout(); plt.show()"""),
    MD("""## 2. Rada ekspertów

Rada codziennie miesza prognozy kilku modeli. Waga modelu rośnie, gdy ostatnio miał niską stratę; na dzień *t* rada zna tylko straty do *t−1*. Porównujemy trzy rady:
- **bez tłumu** — symulacja historyczna, GARCH-t, MS(2)-GARCH-t, HAR, HAR + rynek,
- **z tłumem** — te same i trzy modele z nastrojami grup,
- **z kopiami** — te same i trzy *kopie bez nastrojów* odpowiadające modelom z tłumem.

**Uwaga metodyczna.** Testem głównym miała być rada z tłumem przeciw radzie bez tłumu. Po obejrzeniu wyniku uznaliśmy to porównanie za nieuczciwe: dołożone modele to odmiany najlepszej rodziny (HAR + rynek), więc zysk dają także zwykłe kopie. Uczciwą miarą wartości nastrojów jest dopiero **rada z tłumem przeciw radzie z kopiami**. Pokazujemy wszystkie trzy wyniki."""),
    CODE("""T = pd.DataFrame(C["tests"])
sel = [("Rada z tłumem", "Rada bez tłumu"), ("Rada z kopiami", "Rada bez tłumu"), ("Rada z tłumem", "Rada z kopiami"), ("Rada z tłumem", "HAR + rynek"),
       ("Rada z tłumem", "HAR + rynek + warstwy, ogon zależny od niezgody")]
t = pd.concat([T[(T["model"] == a) & (T["odniesienie"] == b)] for a, b in sel])
t["wynik"] = [f"{z:+.2f}% (p {p:.3f})" for z, p in zip(t["zmiana_pct"], t["p"])]
t.pivot_table(index=["model", "odniesienie"], columns="okres", values="wynik", aggfunc="first", sort=False)[list(PER.values())]"""),
    CODE("""W = pd.read_parquet(f"{R}/council_weights.parquet").set_index("date").iloc[C["warmup"]:]
TAIL, REF = "HAR + rynek + warstwy, ogon zależny od niezgody", "HAR + rynek"
PRIOR = {TAIL: 1 / 6, REF: 0.1, "Symulacja historyczna (500 dni)": 0.1}
fig, ax = plt.subplots(figsize=(11, 3.8))
for m, c, l in [(TAIL, BLUE, "ogon zależny od niezgody"), (REF, ORANGE, "HAR + rynek"), ("Symulacja historyczna (500 dni)", INK2, "symulacja historyczna")]:
    ax.plot(W.index, (W[m] / PRIOR[m]).rolling(30, min_periods=1).mean(), color=c, lw=2, label=l)
ax.axhline(1, color=MUTED, lw=1); ax.axvline(ETF, color=INK2, lw=0.8, ls=":")
ax.text(ETF, ax.get_ylim()[1], " start ETF-ów", va="top", color=INK2, fontsize=8.5)
ax.set_title("Komu ufa rada: waga modelu względem wagi startowej (1 = bez zmian; średnia 30 dni)"); ax.set_ylabel("krotność wagi startowej")
ax.legend(loc="upper left", frameon=False, ncol=3, fontsize=9); ax.set_ylim(0, ax.get_ylim()[1] * 1.12)
fig.tight_layout(); plt.show()"""),
    MD("""## 3. Samokorygujący się VaR

VaR i ES mnożymy przez współczynnik, który rośnie po każdym przekroczeniu i powoli maleje w spokoju (śledzenie kwantyla; Gibbs i Candès, 2021). Cel: tyle przekroczeń, ile obiecuje poziom VaR. W tabeli: odsetek przekroczeń (w nawiasie p testu Kupca; p < 0,05 = poziom nietrafiony)."""),
    CODE("""K = pd.DataFrame(C["coverage"]); K = K[~K["model"].str.contains("γ")]
K["wynik"] = [f"{x:.2f}% ({p:.2f})" for x, p in zip(K["przekroczenia_pct"], K["p_kupiec"])]
base = [REF, TAIL, "Rada z tłumem"]
k = K[K["model"].isin(base + [b + " + samokorekta" for b in base]) & K["okres"].isin(["2021–2026", "po ETF"])]
display(k.pivot(index="model", columns=["okres", "poziom"], values="wynik"))
s = T[T["model"].str.contains("samokorekta") & (T["model"].str.split(" + samokorekta", regex=False).str[0] == T["odniesienie"])].copy()
s["wynik"] = [f"{z:+.2f}% (p {p:.2f})" for z, p in zip(s["zmiana_pct"], s["p"])]
print("Zmiana łącznej straty po dodaniu samokorekty (dodatnia = gorzej); γ - szybkość korekty, bez oznaczenia 0,05:")
s[s["model"].str.startswith(tuple(base))].pivot(index="model", columns="okres", values="wynik")[["2021–2026", "po ETF"]]"""),
    CODE("""D = pd.read_parquet(f"{R}/council.parquet"); D["hit"] = D["r"] <= D["VaR0.05"]
fig, ax = plt.subplots(figsize=(11, 3.6))
for m, c, l in [(TAIL, ORANGE, "bez samokorekty"), (TAIL + " + samokorekta", BLUE, "z samokorektą")]:
    ax.plot(D[D["model"] == m].set_index("date")["hit"].rolling(250).mean() * 100, color=c, lw=2, label=l)
ax.axhline(5, color=INK2, lw=0.8, ls="--"); ax.axvline(ETF, color=INK2, lw=0.8, ls=":")
ax.set_title("Model ogona: odsetek przekroczeń VaR 5% w ostatnich 250 dniach (cel: 5%)"); ax.set_ylabel("%"); ax.legend(frameon=False, loc="upper right")
ax.set_ylim(0, None); fig.tight_layout(); plt.show()"""),
    MD("""## 4. Modele innych autorów i ogon zależny od rynku

Cztery klasy modeli z literatury, każda bez nastrojów i z nastrojami czterech warstw: GAS-1F (Patton, Ziegel i Chen, 2019), ES-CAViaR (Taylor, 2019), las kwantylowy (za Buse, Görgen i Schienle) i ten sam las na zwrotach standaryzowanych prognozą HAR + rynek. Test główny, ustalony z góry: średnia czterech modeli z nastrojami przeciw średniej bez nastrojów, po ETF-ach.

Drugie porównanie to kontrola dla naszego modelu: ogon zależny od czterech zmiennych rynkowych zamiast nastrojów (albo od obu zestawów)."""),
    CODE("""LT = pd.DataFrame(json.load(open(f"{R}/literature.json", encoding="utf-8"))["tests"])
TC = pd.DataFrame(json.load(open(f"{R}/tail_control.json", encoding="utf-8"))["tests"])
l = LT[LT["model"] == LT["odniesienie"] + " + nastroje"].copy()
l["wynik"] = [f"{z:+.2f}% (p {p:.3f})" for z, p in zip(l["zmiana_pct"], l["p_rw"].fillna(l["p_jednostronne"]))]
print("Co dają nastroje w modelach z literatury (p jednostronne; dla czterech par z korektą Romano-Wolfa):")
display(l.pivot_table(index="odniesienie", columns="okres", values="wynik", aggfunc="first", sort=False)[list(PER.values())])
c = TC.copy(); c["wynik"] = [f"{z:+.2f}% (p {p:.3f})" for z, p in zip(c["zmiana_pct"], c["p_jednostronne"])]
print("Kontrola ogona (p jednostronne, bez korekty):")
c.pivot_table(index=["model", "odniesienie"], columns="okres", values="wynik", aggfunc="first", sort=False)[list(PER.values())]"""),
    CODE("""a = l[l["okres"] == "po ETF"][["odniesienie", "zmiana_pct", "t"]].copy(); a["odniesienie"] = a["odniesienie"].replace({"Średnia czterech": "Średnia czterech (test główny)"})
b = TC[(TC["okres"] == "po ETF") & (TC["model"] == "ogon: rynek + nastroje") & (TC["odniesienie"] == "ogon: rynek")][["zmiana_pct", "t"]].assign(odniesienie="Nasz model, ogon z rynku")
g = pd.concat([b, a])[::-1].reset_index(drop=True); se = (g["zmiana_pct"] / g["t"]).abs()
fig, ax = plt.subplots(figsize=(9, 3.4))
ax.errorbar(g["zmiana_pct"], g.index, xerr=1.96 * se, fmt="o", ms=8, color=BLUE, ecolor=BLUE, elinewidth=2)
for i, z in enumerate(g["zmiana_pct"]):
    ax.annotate(f"{z:+.2f}%".replace(".", ","), (z, i), xytext=(0, 9), textcoords="offset points", ha="center", color=INK, fontsize=9)
ax.axvline(0, color=INK2, lw=0.8, ls=":"); ax.set_yticks(g.index, g["odniesienie"]); ax.set_ylim(-0.5, len(g) - 0.3); ax.grid(axis="y", visible=False)
ax.set_title("Zmiana straty VaR–ES po dodaniu nastrojów, po ETF-ach (95% przedział)"); ax.set_xlabel("%, w lewo = nastroje pomagają")
fig.tight_layout(); plt.show()"""),
    MD("""## 5. Na czym stoi wynik

**Miara po mierze.** Usuwamy po jednej z 17 miar, budujemy indeksy od nowa i powtarzamy całą procedurę. Zasada ustalona z góry: wynik jest „zależny od jednej miary”, jeśli jej brak zabiera co najmniej połowę zysku."""),
    CODE("""A = json.load(open(f"{R}/anatomy.json", encoding="utf-8"))
V = pd.DataFrame(A["variants"]); po = V[V["okres"] == "po ETF"].set_index("wariant")
full = po.loc["pełny model", "zmiana_pct"]
NAMES = {"fng_value": "Fear & Greed", "all_acc_ls": "long/short wszystkich kont (Binance)", "margin_long_share": "longi na Bitfinex", "funding_8h_mean": "funding Deribit",
    "binance_funding_8h": "funding Binance", "kimchi_premium_pct": "premia koreańska", "snt_social": "sentyment postów", "ex_netflow_btc": "przepływy na giełdy",
    "cdd": "ruch starych monet (CDD)", "lth_spent_share": "wydatki długoterminowych", "top_pos_ls": "pozycje największych traderów", "coinbase_premium_pct": "premia Coinbase",
    "cot_assetmgr_net_pct": "CME: zarządzający aktywami", "gbtc_premium_pct": "premia GBTC", "etf_flow_total_musd": "przepływy ETF", "skew_25d": "skośność opcji", "pc_ratio_log": "put/call"}
g = po[po["warstwa"] != ""].sort_values("zmiana_pct", ascending=False)
g.index = [NAMES[i.replace("bez: ", "")] for i in g.index]
COL = {"tlum": BLUE, "wieloryby": ORANGE, "instytucje": AQUA}
fig, ax = plt.subplots(figsize=(9.5, 5.2))
y = np.arange(len(g))[::-1]
for w, l in [("tlum", "tłum"), ("wieloryby", "wieloryby"), ("instytucje", "instytucje")]:
    m = (g["warstwa"] == w).to_numpy(); ax.scatter(g["zmiana_pct"][m], y[m], s=62, color=COL[w], label=l, zorder=3)
for v, i in zip(g["zmiana_pct"], y): ax.annotate(f"{v:+.1f}".replace(".", ","), (v, i), xytext=(9, 0), textcoords="offset points", va="center", fontsize=8.5, color=INK)
ax.axvline(0, color=INK2, lw=0.8, ls=":"); ax.axvline(full, color=INK2, lw=1); ax.axvline(full / 2, color=RED, lw=1, ls="--")
ax.set_yticks(y, g.index); ax.set_ylim(-0.7, len(g) + 0.9); ax.grid(axis="y", visible=False)
ax.text(full, len(g) + 0.1, "pełny model ", ha="right", color=INK2, fontsize=8.5); ax.text(full / 2, len(g) + 0.1, " połowa zysku", color=RED, fontsize=8.5)
ax.set_title("Zysk modelu po usunięciu jednej miary, po ETF-ach"); ax.set_xlabel("zmiana łącznej straty VaR–ES vs HAR + rynek (%), w lewo = lepiej"); ax.legend(frameon=False, loc="lower right")
fig.tight_layout(); plt.show()"""),
    MD("""**Nastroje czy niezgoda?** Model dostaje trzy indeksy grup i rozrzut między nimi. Sprawdzamy, co zostaje po usunięciu każdego z nich, a na końcu: tylko rozrzut i tylko trzy indeksy. Pod tabelą placebo dla wariantu bez pozycji największych traderów (te same 500 przesunięć co w sekcji 1)."""),
    CODE("""k = V[V["wariant"].str.startswith(("pełny", "bez indeksu", "tylko")) | (V["wariant"] == "bez: top_pos_ls")].copy()
k["wynik"] = [f"{z:+.2f}% (p {p:.3f})" for z, p in zip(k["zmiana_pct"], k["p_jednostronne"])]
display(k.pivot_table(index="wariant", columns="okres", values="wynik", aggfunc="first", sort=False)[["po ETF", "2021–2026", "przed ETF", "test 2025–2026"]])
pd.DataFrame(A["placebo_bez_top"]).T.rename(columns={"prawdziwe": "bez top traderów: prawdziwe (%)", "mediana": "placebo: mediana (%)", "p": "p placebo"}).round(3)"""),
    MD("""**Które dni?** Lewy wykres: skumulowany zysk po ETF-ach w półroczach. Prawy: co zostaje z zysku po usunięciu *k* najlepszych dni oraz po usunięciu *k* najlepszych i *k* najgorszych (uczciwsze: samo usuwanie najlepszych zawsze psuje wynik)."""),
    CODE("""K5 = A["concentration"]
fig, axes = plt.subplots(1, 2, figsize=(11, 3.7))
h = pd.DataFrame(K5["polrocza"]).T
axes[0].bar(range(len(h)), h["zmiana_pct"], width=0.55, color=BLUE)
for i, v in enumerate(h["zmiana_pct"]): axes[0].annotate(f"{v:+.1f}".replace(".", ","), (i, v), xytext=(0, -11), textcoords="offset points", ha="center", fontsize=9, color=INK)
axes[0].set_xticks(range(len(h)), h.index); axes[0].set_ylim(h["zmiana_pct"].min() * 1.2, 0.3); axes[0].axhline(0, color=INK2, lw=0.8); axes[0].grid(axis="x", visible=False)
axes[0].set_title("Zmiana straty w półroczach (%, w dół = lepiej)")
for key, c, l in [("bez_k_z_obu_stron", BLUE, "bez k najlepszych i k najgorszych"), ("bez_k_najlepszych", ORANGE, "bez k najlepszych")]:
    d = {0: K5["zmiana_pct"], **{int(a): b for a, b in K5[key].items()}}
    axes[1].plot(list(d), list(d.values()), color=c, lw=2, marker="o", ms=6, label=l)
axes[1].axhline(0, color=INK2, lw=0.8, ls=":"); axes[1].set_title(f"Zysk po usunięciu dni (z {K5['n']})"); axes[1].set_xlabel("k"); axes[1].set_ylabel("%"); axes[1].legend(frameon=False)
fig.tight_layout(); plt.show()
print(f"Dni z niższą stratą: {100 * K5['udzial_dni_lepszych']:.0f}%. Z zysku {K5['zmiana_pct']:+.2f}% na {K5['n_przekroczen']} dni przekroczeń VaR 5% przypada {K5['wklad_dni_przekroczen']:+.2f} pkt.")"""),
    MD("""**Czy test na żywo to rozstrzygnie?** Losujemy z historii okna o długości testu i sprawdzamy, jak często jednostronny test z prerejestracji wykryłby efekt. Historyczny efekt jest raczej zawyżony, bo model wybieraliśmy na tych samych danych, więc ostrożny scenariusz to połowa. Plan zakłada ok. 160 dni."""),
    CODE("""M = pd.DataFrame(A["power"])
fig, ax = plt.subplots(figsize=(9, 3.6))
for e, c in [("historyczny", BLUE), ("połowa historycznego", ORANGE), ("brak efektu", INK2)]:
    m = M[M["efekt"] == e]; ax.plot(m["dni"], 100 * m["moc"], color=c, lw=2, marker="o", ms=6, label={"historyczny": "efekt jak w historii (−2,0%)", "połowa historycznego": "połowa efektu", "brak efektu": "brak efektu (fałszywy alarm)"}[e])
ax.axvline(160, color=INK2, lw=0.8, ls=":"); ax.text(160, 98, " plan: 160 dni", color=INK2, fontsize=8.5, va="top"); ax.axhline(80, color=MUTED, lw=1, ls="--")
ax.set_ylim(0, 116); ax.set_yticks(range(0, 101, 20)); ax.set_title("Szansa, że test na żywo wykryje efekt (%)"); ax.set_xlabel("liczba dni testu"); ax.legend(frameon=False, loc="upper left", ncol=3)
fig.tight_layout(); plt.show()
M.pivot(index="dni", columns="efekt", values="znak_ujemny").mul(100).round(0).rename_axis(columns="szansa, że sam znak będzie zgodny z H8 (%)")"""),
    MD("""## 6. Wnioski

_WNIOSKI_"""),
]


def build(conclusions: str | None = None) -> None:
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    nb = nbf.v4.new_notebook()
    cells = [c.copy() for c in CELLS]
    if conclusions:
        cells[-1] = MD(cells[-1]["source"].split("\n")[0] + "\n\n" + conclusions)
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
        from src.risk.council_conclusions import TEXT
    except ImportError:
        TEXT = None
    build(TEXT)
