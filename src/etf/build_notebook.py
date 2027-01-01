"""Buduje notebook 09: H6 - czy wejście spotowych ETF-ów zmieniło rolę tłumu, wielorybów i instytucji.

Wymaga: python -m src.etf.analysis
Uruchomienie z katalogu głównego repo:
    python -m src.etf.build_notebook
"""
import asyncio
import os
import sys

import nbformat as nbf
from nbclient import NotebookClient
from nbconvert import HTMLExporter

NB_PATH = os.path.join("notebooks", "praca_09_zmiana_po_etf.ipynb")
MD, CODE = nbf.v4.new_markdown_cell, nbf.v4.new_code_cell

CELLS = [
    MD("""# H6: czy spotowe ETF-y zmieniły rolę uczestników rynku?

**Hipoteza H6:** wejście spotowych ETF-ów na BTC (11.01.2024) zmieniło rolę tłumu, wielorybów i instytucji w kształtowaniu ryzyka.

W notebookach 02–05 ten sam wzór pojawiał się wielokrotnie: niezgoda grup jest istotna po ETF-ach, a przed nimi nie (H4, H5, prognozy ryzyka H8). Tu sprawdzamy to formalnie, na specyfikacji z H4 (notebook 02):

$$y_{t+1:t+h} = \\alpha + \\beta' L_t + \\gamma' C_t + \\varepsilon_t,$$

gdzie $y$ to log średniej zmienności zrealizowanej w kolejnych $h$ dniach, $L_t$ — poziomy indeksów tłumu, wielorybów, instytucji i rozrzut między nimi (standaryzowane), $C_t$ — kontrole HAR (zmienność z dnia, tygodnia, miesiąca) i zwrot z 30 dni. Błędy standardowe HAC (Newey-West).

1. **Test Chowa z interakcjami:** wszystkie współczynniki mogą się zmienić 11.01.2024; czy zmieniły się współczynniki grup?
2. **Załamanie w nieznanym momencie** (sup-Wald, Andrews 1993): czy największa zmiana przypada na ETF-y, czy na inny moment?
3. **Współczynniki kroczące:** jak rola grup zmieniała się w czasie.
4. **Przepływ informacji między grupami:** kto kogo wyprzedza (spillover Diebolda-Yilmaza, przyczynowość Grangera) przed i po ETF-ach.
5. **Reżimy:** czy wpływ rozrzutu na przejścia między reżimami zmienił się po ETF-ach.
6. **Odporność na skład indeksów.**

Kod: `src/etf/analysis.py`."""),
    CODE("""import json, os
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
OUT = "data/processed/etf"
ETF = pd.Timestamp("2024-01-11")
info = json.load(open(f"{OUT}/info.json", encoding="utf-8"))
COLORS = {"tlum": ORANGE, "wieloryby": BLUE, "instytucje": AQUA, "div_rozrzut": RED}
NAMES = {"tlum": "Tłum", "wieloryby": "Wieloryby", "instytucje": "Instytucje", "div_rozrzut": "Rozrzut trzech grup"}
print(f"Próba (h = 30): {info['h30']['n']} dni, w tym {info['h30']['n_po']} po wejściu ETF-ów")"""),
    MD("""## 1. Test Chowa: zmiana w dniu wejścia ETF-ów

Model z pełną zmianą wszystkich współczynników (także stałej i kontroli) 11.01.2024. Tabela pokazuje współczynniki grup przed i po ETF-ach, zmianę i jej istotność; pod tabelą — łączny test Walda dla zmiany czterech współczynników grup oraz dla zmiany całego modelu."""),
    CODE("""for h in (30, 7):
    t = pd.read_csv(f"{OUT}/chow_h{h}.csv").set_index("zmienna")
    i = info[f"h{h}"]
    print(f"Zmienność w kolejnych {h} dniach")
    display(t.style.format(precision=3))
    print(f"  łącznie 4 zmienne grup: Wald = {i['wald_grupy']:.2f}, p = {i['p_grupy']:.3f};  cały model: Wald = {i['wald_wszystko']:.2f}, p = {i['p_wszystko']:.3f}\\n")"""),
    MD("""**Jak czytać:** „beta” to zmiana log zmienności przy wzroście zmiennej o jedno odchylenie standardowe; „t zmiany” i „p zmiany” mówią, czy współczynnik po ETF-ach różni się od tego sprzed ETF-ów."""),
    MD("""## 2. Kiedy nastąpiła zmiana? Test sup-Wald

Dla każdej możliwej daty załamania (co tydzień, w środkowych 70% próby) liczymy statystykę Walda dla zmiany czterech współczynników grup. Maksimum tej statystyki ma niestandardowy rozkład (Andrews, 1993) — wartości krytyczne liczymy symulacją jego granicy (4-wymiarowy most Browna, 20 tys. powtórzeń). Jeżeli H6 jest prawdziwa w tej postaci, krzywa powinna mieć szczyt w okolicy 01.2024."""),
    CODE("""fig, axes = plt.subplots(2, 1, figsize=(11, 5.6), sharex=True)
for ax, h in zip(axes, (30, 7)):
    s = pd.read_parquet(f"{OUT}/supwald_h{h}.parquet")["wald"]
    i = info[f"h{h}"]
    ax.plot(s.index, s, color=INK, lw=1.1)
    ax.axhline(i["kryt_5"], color=RED, ls="--", lw=0.9, label=f"wartość krytyczna 5% ({i['kryt_5']:.1f})")
    ax.axhline(i["kryt_10"], color=YELLOW, ls="--", lw=0.9, label=f"10% ({i['kryt_10']:.1f})")
    ax.axvline(ETF, color=AQUA, lw=1.2, label="spotowe ETF-y")
    ax.set_title(f"Zmienność w kolejnych {h} dniach: statystyka Walda dla daty załamania")
    ax.legend(loc="upper right", ncol=3, fontsize=8)
axes[-1].xaxis.set_major_locator(mdates.YearLocator()); axes[-1].xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
fig.tight_layout(); plt.show()
pd.DataFrame({f"{h} dni": {"sup-Wald": info[f"h{h}"]["sup_wald"], "data maksimum": info[f"h{h}"]["data_max"], "p (sup-Wald)": info[f"h{h}"]["p_sup"],
                            "Wald w dniu ETF": info[f"h{h}"]["wald_etf"], "udział dat o niższym Waldzie niż ETF": info[f"h{h}"]["ranga_etf"]} for h in (30, 7)})"""),
    MD("""## 3. Współczynniki kroczące

Ta sama regresja (h = 30) w oknie 2 lat przesuwanym co 2 tygodnie; zmienne standaryzowane w każdym oknie. Pasmo: ±1,96 błędu standardowego HAC. Data na osi to koniec okna — punkt po prawej od linii ETF zawiera coraz więcej dni po ETF-ach."""),
    CODE("""r = pd.read_parquet(f"{OUT}/rolling_coefs.parquet")
fig, axes = plt.subplots(2, 2, figsize=(11, 5.6), sharex=True)
for ax, c in zip(axes.flat, COLORS):
    b, se = r[f"b_{c}"], r[f"se_{c}"]
    ax.fill_between(r.index, b - 1.96 * se, b + 1.96 * se, color=COLORS[c], alpha=0.18, lw=0)
    ax.plot(r.index, b, color=COLORS[c], lw=1.3)
    ax.axhline(0, color="#c3c2b7", lw=0.8); ax.axvline(ETF, color=INK2, lw=0.8, ls="--")
    ax.set_title(NAMES[c])
for ax in axes[-1]:
    ax.xaxis.set_major_locator(mdates.YearLocator()); ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
fig.suptitle("Wpływ na zmienność w kolejnych 30 dniach (okno 2 lata, koniec okna na osi)", x=0.01, ha="left", fontsize=11, fontweight="bold")
fig.tight_layout(); plt.show()"""),
    MD("""## 4. Przepływ informacji między grupami

Model VAR(2) dla dziennych indeksów trzech grup i log zmienności, osobno przed ETF-ami i po nich. **Spillover** (Diebold i Yilmaz, 2012): jaka część wariancji błędu prognozy na 10 dni jednej zmiennej pochodzi z szoków innych zmiennych. „Przekazuje innym” > „odbiera od innych” (netto dodatnie) oznacza zmienną, która prowadzi pozostałe. **Przyczynowość Grangera**: czy przeszłość jednej zmiennej poprawia prognozę innej (test F)."""),
    CODE("""sp = pd.read_csv(f"{OUT}/spillover_groups.csv")
print(f"Całkowity spillover: przed ETF {sp[sp.okres == 'przed ETF']['całkowity'].iloc[0]:.1f}%, po ETF {sp[sp.okres == 'po ETF']['całkowity'].iloc[0]:.1f}%")
display(sp.drop(columns="całkowity").set_index(["okres", "zmienna"]).unstack(0).round(1))
fig, ax = plt.subplots(figsize=(8, 3.2))
w = sp.pivot(index="zmienna", columns="okres", values="netto").loc[["tłum", "wieloryby", "instytucje", "zmienność"]]
x = np.arange(len(w))
ax.bar(x - 0.2, w["przed ETF"], 0.4, color=MUTED, label="przed ETF")
ax.bar(x + 0.2, w["po ETF"], 0.4, color=AQUA, label="po ETF")
ax.axhline(0, color=INK2, lw=0.8); ax.set_xticks(x); ax.set_xticklabels(w.index)
ax.set_title("Spillover netto (pp): dodatni = przekazuje innym więcej, niż od nich odbiera"); ax.legend()
fig.tight_layout(); plt.show()"""),
    CODE("""roll = pd.read_parquet(f"{OUT}/spillover_groups_rolling.parquet")
fig, ax = plt.subplots(figsize=(11, 3.2))
for k, c in [("tłum", ORANGE), ("wieloryby", BLUE), ("instytucje", AQUA), ("zmienność", INK2)]:
    ax.plot(roll.index, roll[f"netto {k}"], color=c, label=k, lw=1.1)
ax.axhline(0, color="#c3c2b7", lw=0.8); ax.axvline(ETF, color=INK2, lw=0.8, ls="--")
ax.set_title("Spillover netto w oknie 365 dni (pp)"); ax.legend(ncol=4, loc="upper left")
ax.xaxis.set_major_locator(mdates.YearLocator()); ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
fig.tight_layout(); plt.show()
g = pd.read_csv(f"{OUT}/granger_groups.csv")
g.pivot_table(index=["przyczyna", "skutek"], columns="okres", values="p")[["przed ETF", "po ETF"]].style.format(precision=3) \\
 .map(lambda v: "font-weight: bold" if v < 0.05 else "")"""),
    MD("""**Transfer entropy** (Schreiber, 2000) mierzy to samo bez założenia liniowości: ile milibitów o jutrzejszej zmianie Y daje dzisiejsza zmiana X ponad dzisiejsze Y. Wartości po odjęciu obciążenia; gwiazdka = istotne na 5% po korekcie Holma. **Test główny, zapisany przed uruchomieniem:** czy przepływ instytucje → tłum wzrósł po ETF-ach."""),
    CODE("""te = json.load(open("data/processed/etf_transfer_entropy.json", encoding="utf-8")); E = pd.DataFrame(te["te"])
nm = {"tlum": "tłum", "wieloryby": "wieloryby", "instytucje": "instytucje", "ret": "zwrot", "drv": "zmienność"}
from matplotlib.colors import LinearSegmentedColormap
seq = LinearSegmentedColormap.from_list("b", ["#ffffff", "#8db6ea", "#1f5fae"])
fig, axes = plt.subplots(1, 2, figsize=(11, 3.7), sharey=True)
for ax, per in zip(axes, ["przed ETF", "po ETF"]):
    e = E[E.okres == per]; M = e.pivot(index="od", columns="do", values="te_mbit").loc[list(nm), list(nm)]; H = e.pivot(index="od", columns="do", values="p_holm").loc[list(nm), list(nm)]
    ax.imshow(M.clip(lower=0).fillna(0), cmap=seq, vmin=0, vmax=30, aspect="auto"); ax.grid(False)
    for i in range(5):
        for j in range(5):
            if i != j: ax.text(j, i, f"{M.iloc[i, j]:.0f}".replace("-0", "0").replace("-", "−") + ("*" if H.iloc[i, j] < 0.05 else ""), ha="center", va="center", fontsize=9.5, color="white" if M.iloc[i, j] > 20 else INK)
    ax.set_xticks(range(5), nm.values()); ax.set_yticks(range(5), nm.values()); ax.set_title(f"{per}: przepływ (milibity)"); ax.set_xlabel("do")
axes[0].set_ylabel("od"); fig.tight_layout(); plt.show()
C = pd.DataFrame(te["zmiana"]); C["od"], C["do"] = C["od"].map(nm), C["do"].map(nm)
C.rename(columns={"zmiana_mbit": "zmiana po ETF (milibity)", "p_wzrost": "p (wzrost)"}).round(3)"""),
    MD("""**Trzecia metoda, CCM** (Convergent Cross Mapping; Sugihara i in., 2012), pochodzi z badań nad układami ze sprzężeniem zwrotnym. Pyta, czy ze śladu w jednym szeregu da się odtworzyć drugi. Wynik uznajemy, gdy jest rzadki w losowych szeregach o tej samej dynamice (p < 0,05 po poprawce Holma na wszystkie 30 testów) i rośnie z ilością danych o ponad 0,05. Rynek nie spełnia założeń tej metody w pełni, więc traktujemy ją pomocniczo. Kod: `src/divergence/ccm_test.py`."""),
    CODE("""cc = json.load(open("data/processed/divergence/ccm_test.json", encoding="utf-8")); K = pd.DataFrame(cc["results"]); K = K[K["okres"] != "2018–2026"]
nw = {"tlum": "tłum", "wieloryby": "wieloryby", "instytucje": "instytucje", "div_rozrzut": "niezgoda grup", "div_tlum_instytucje": "tłum minus instytucje"}
K["wynik"] = [f"{a:.2f} (p {b:.2f}){' *' if c else ''}" for a, b, c in zip(K["rho_Lmax"], K["p_holm"], K["ccm_istotne"])]; K["kierunek"] = K["kierunek"].map({"warstwa -> vol": "nastroje → zmienność", "vol -> warstwa": "zmienność → nastroje"}); K["wskaźnik"] = K["warstwa"].map(nw)
K.pivot_table(index="wskaźnik", columns=["okres", "kierunek"], values="wynik", aggfunc="first", sort=False)"""),
    MD("""## 5. Reżimy: czy rozrzut inaczej steruje przejściami po ETF-ach?

MS(2)-GARCH-t z prawdopodobieństwami przejść zależnymi od rozrzutu (jak w notebooku 03), wskaźnika okresu po ETF-ach i ich iloczynu. Test LR: czy iloczyn (zmiana wpływu rozrzutu po ETF-ach) poprawia model ponad sam rozrzut i wskaźnik okresu."""),
    CODE("""tv = info.get("tvtp")
if tv:
    print(f"LR = {tv['LR']:.2f}, df = {tv['df']}, p = {tv['p']:.4f}")
    display(pd.DataFrame(tv["coef"]).style.format(precision=3))
else:
    print("Brak wyniku TVTP - uruchom python -m src.etf.analysis bez --skip-tvtp")"""),
    MD("""## 6. Odporność na skład indeksów

Skład indeksów zmienia się w czasie, bo źródła mają różną historię. Sprawdzamy dwie rzeczy:
- **indeks o stałym składzie** — tylko miary dostępne przez cały okres od 02.2018 (Fear & Greed, longi na Bitfinexie, kimchi premium; przepływy na giełdy, CDD, udział starych monet; premia Coinbase, CME, skośność i put/call opcji),
- **wpływ każdej miary dochodzącej w trakcie próby**: pełny indeks bez niej i stały skład z nią.

Liczby to statystyki t rozrzutu w regresji zmienności na 30 dni (kontrole HAR), bez i z kontrolą poziomów trzech indeksów. Ostatnie kolumny („2021 – przed ETF”) to okres przed ETF-ami, w którym wszystkie miary są już dostępne — porównanie z „po ETF” nie zależy od dochodzenia źródeł."""),
    CODE("""comp = pd.read_csv(f"{OUT}/composition.csv").set_index("wariant")
comp.columns = pd.MultiIndex.from_tuples([tuple(c.split(": ")) for c in comp.columns])
comp.style.format("{:.2f}").map(lambda v: "font-weight: bold; color: #c8384a" if abs(v) >= 1.96 else "")"""),
    CODE("""for h in (30, 7):
    t = pd.read_csv(f"{OUT}/chow_fixed_h{h}.csv").set_index("zmienna")
    i = info[f"h{h}_staly_sklad"]
    print(f"Stały skład, zmienność w kolejnych {h} dniach: łącznie 4 zmienne grup Wald = {i['wald_grupy']:.2f}, p = {i['p_grupy']:.3f}")
    display(t[["beta przed", "t przed", "beta po", "t po", "p zmiany"]].style.format(precision=3))"""),
    MD("""## 7. Wnioski

_WNIOSKI_"""),
]


def build(conclusions: str | None = None) -> None:
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    nb = nbf.v4.new_notebook()
    cells = [c.copy() for c in CELLS]
    if conclusions:
        cells[-1] = MD("## 7. Wnioski\n\n" + conclusions)
    nb["cells"] = cells
    nb["metadata"]["kernelspec"] = {"display_name": "Python 3", "language": "python", "name": "python3"}
    NotebookClient(nb, timeout=600, kernel_name="python3", resources={"metadata": {"path": "."}}).execute()
    nbf.write(nb, NB_PATH)
    html, _ = HTMLExporter().from_notebook_node(nb)
    with open(NB_PATH.replace(".ipynb", ".html"), "w", encoding="utf-8") as f:
        f.write(html)
    print(f"Zapisano {NB_PATH} i .html")


if __name__ == "__main__":
    try:
        from src.etf.conclusions import TEXT
    except ImportError:
        TEXT = None
    build(TEXT)
