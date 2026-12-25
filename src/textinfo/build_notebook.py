"""Buduje notebook 10: H1 i H2 - teksty i uwaga a rynek.

Wymaga: python -m src.textinfo.analysis
Uruchomienie z katalogu głównego repo:
    python -m src.textinfo.build_notebook
"""
import asyncio
import os
import sys

import nbformat as nbf
from nbclient import NotebookClient
from nbconvert import HTMLExporter

NB_PATH = os.path.join("notebooks", "praca_10_teksty_uwaga.ipynb")
MD, CODE = nbf.v4.new_markdown_cell, nbf.v4.new_code_cell

CELLS = [
    MD("""# H1 i H2: czy teksty i uwaga mówią coś, czego nie mówi rynek?

**H1:** sentyment z tekstów niesie informację, której nie ma w miarach rynkowych ani w indeksie Fear & Greed.
**H2:** uwaga (*ile* się mówi o BTC) przewiduje zmienność, a ton (*jak* się mówi) — kierunek reżimu.

**Teksty (ton):** posty — tweety, Reddit, Bluesky (Twitter-RoBERTa, po odfiltrowaniu botów, notebook 06), newsy krypto (CryptoVision), Hacker News, ton artykułów na świecie (GDELT).
**Uwaga:** odsłony artykułu „Bitcoin” w Wikipedii, Google Trends, liczba artykułów w GDELT, udział artykułów o BTC w The Guardian i w newsach krypto.

**Kontrole rynkowe** (wszystkie regresje predykcyjne): zmienność zrealizowana z dnia, tygodnia i miesiąca (HAR), zwrot z 30 dni, zmienność implikowana (DVOL) i Fear & Greed. Zmienne tekstowe i uwagi to średnie 7-dniowe, standaryzowane (beta = efekt wzrostu o jedno odchylenie standardowe); błędy HAC.

Kod: `src/textinfo/analysis.py`."""),
    CODE("""import os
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
BLUE, ORANGE, AQUA, RED, YELLOW = "#2a78d6", "#eb6834", "#1baf7a", "#c8384a", "#e7b13c"
INK, INK2, GRID, MUTED = "#0b0b0b", "#52514e", "#e1e0d9", "#9b9a93"
plt.rcParams.update({
    "figure.dpi": 110, "figure.facecolor": "#fcfcfb", "axes.facecolor": "#fcfcfb",
    "axes.edgecolor": "#c3c2b7", "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
    "axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 11, "axes.titleweight": "bold",
    "axes.titlelocation": "left", "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "font.size": 9.5, "legend.frameon": False, "axes.axisbelow": True,
})
pd.set_option("display.float_format", lambda v: f"{v:,.2f}")
OUT = "data/processed/textinfo"
bold = lambda v: "font-weight: bold; color: #c8384a" if isinstance(v, float) and abs(v) >= 1.96 else ""
print("Pokrycie danych (udział dni w roku):")
pd.read_csv(f"{OUT}/coverage.csv", index_col=0).rename(columns={
    "snt_social": "posty", "snt_cryptovision": "newsy krypto", "snt_hackernews": "Hacker News", "gkg1_tone": "GDELT ton",
    "wiki": "Wikipedia", "gtrends": "Google", "gdelt_att": "GDELT liczba", "guardian": "Guardian", "news_share": "newsy udział"})"""),
    MD("""**Uwaga o danych:** sentyment postów obejmuje pełne archiwum Reddita (od 22.12.2026), tweety kończą się w marcu 2023 r., a newsy krypto w sierpniu 2025 r.

## 1. H1: ile w tekstach jest echa rynku?

Regresja tonu tekstów na Fear & Greed, zwrotach z 7 i 30 dni i zmienności z miesiąca. Wysokie R² oznacza, że tekst głównie powtarza to, co już widać w cenach i w Fear & Greed."""),
    CODE("""pd.read_csv(f"{OUT}/echo.csv").set_index("tekst").style.format(precision=2).map(bold, subset=["t: F&G", "t: zwrot 7 dni", "t: zwrot 30 dni", "t: zmienność"])"""),
    MD("""## 2. H1: czy ton tekstów przewiduje coś ponad rynkiem?

Statystyki t dla tonu w regresji przyszłego zwrotu (%) i log zmienności zrealizowanej, z pełnym zestawem kontroli. Druga tabela — te same regresje bez Fear & Greed w kontrolach: różnica pokazuje, ile informacji tekstów pokrywa się z Fear & Greed."""),
    CODE("""t = pd.read_csv(f"{OUT}/tone_pred.csv")
order = ["zwrot 1 d.", "zwrot 7 d.", "zwrot 30 d.", "zmienność 7 d.", "zmienność 30 d."]
print("Z kontrolą Fear & Greed:")
display(t.pivot(index="zmienna", columns="cel", values="t")[order].style.format(precision=2).map(bold))
print("Bez Fear & Greed w kontrolach:")
display(t.pivot(index="zmienna", columns="cel", values="t bez F&G")[order].style.format(precision=2).map(bold))"""),
    MD("""### Czy teksty wyprzedzają Fear & Greed?

Fear & Greed częściowo powstaje z mediów społecznościowych. Regresja zmiany indeksu w kolejnych 7 dniach na dzisiejszym tonie tekstów (kontrola: bieżący poziom indeksu, zwroty, zmienność)."""),
    CODE("""pd.read_csv(f"{OUT}/lead_fng.csv").set_index("tekst").style.format(precision=2).map(bold, subset=["t"])"""),
    MD("""## 3. H2: uwaga a przyszła zmienność

Miary uwagi standaryzowane względem poprzednich 365 dni (uwaga ma silne trendy wzrostowe). Te same kontrole co wyżej."""),
    CODE("""a = pd.read_csv(f"{OUT}/att_pred.csv")
tt = a.pivot(index="zmienna", columns="cel", values="t")[["zmienność 7 d.", "zmienność 30 d.", "zwrot 7 d.", "zwrot 30 d."]]
display(tt.style.format(precision=2).map(bold))
fig, ax = plt.subplots(figsize=(8, 3.2))
v = tt["zmienność 7 d."].sort_values()
ax.barh(v.index, v, color=[RED if abs(x) >= 1.96 else MUTED for x in v])
ax.axvline(1.96, color=INK2, ls="--", lw=0.8); ax.axvline(-1.96, color=INK2, ls="--", lw=0.8)
ax.set_title("Uwaga → zmienność w kolejnych 7 dniach (statystyka t, ponad kontrolami rynkowymi)")
fig.tight_layout(); plt.show()"""),
    MD("""## 4. H2: ton a przejścia między reżimami

Dane tygodniowe; reżim z tygodniowego modelu Markowa (notebook 03; prawdopodobieństwa wygładzone na całej próbie — opis zależności, nie prognoza). Logit: czy ton lub uwaga w tygodniu *t* zmieniają szansę wejścia w burzę (wśród tygodni spokojnych) albo wyjścia z niej (wśród burzliwych) w tygodniu *t+1*; kontrola: zmienność z tygodnia i Fear & Greed."""),
    CODE("""rg = pd.read_csv(f"{OUT}/regimes.csv")
rg.pivot_table(index=["rodzaj", "zmienna"], columns="przejście", values=["beta", "t"]).round(2)"""),
    MD("""## 5. H2: czy ważne jest, O CZYM się pisze?

Narracje: 117 tys. nagłówków Crypto News (2018 – VIII 2025) pogrupowanych w 40 tematów według znaczenia (kroki jak w BERTopic: wektory zdań, grupowanie, słowa kluczowe). **Test główny, zapisany przed uruchomieniem:** czy udziały tematów poprawiają prognozę zmienności na 7 dni ponad HAR + rynek, poza próbą. Tematy dla każdego roku testu ustalone tylko na wcześniejszych nagłówkach. Kod: `src/text/narratives.py`."""),
    CODE("""import json
NR = json.load(open("data/processed/nlp/narratives.json", encoding="utf-8")); t = pd.DataFrame(NR["tests"])
t["wynik"] = [f"{z:+.1f}% (p {p:.2f})" for z, p in zip(t["zmiana_mse_pct"], t["p_jednostronne"])]
print("Zmiana błędu prognozy zmienności po dodaniu narracji (ujemna = lepiej):")
display(t.pivot(index="h", columns="okres", values="wynik").loc[[7, 1, 30]].rename_axis("dni naprzód"))
N = pd.DataFrame(NR["tematy"]); k = N.reindex(N["po_t"].abs().sort_values(ascending=False).index).head(8).iloc[::-1]; k = pd.concat([N.sort_values("przed_p").head(4).iloc[::-1], k]).drop_duplicates("temat")
fig, ax = plt.subplots(figsize=(10.5, 4.6)); y = np.arange(len(k))
ax.barh(y + 0.19, k["przed_t"], 0.34, color=BLUE, label="temat → zmienność w kolejnych 7 dniach (ponad HAR + rynek)"); ax.barh(y - 0.19, k["po_t"], 0.34, color=ORANGE, label="zmienność rośnie → udział tematu w tym samym tygodniu")
ax.axvline(0, color=INK2, lw=0.8); [ax.axvline(v, color=INK2, ls="--", lw=0.8) for v in (-1.96, 1.96)]; ax.set_yticks(y, [", ".join(w.split(", ")[:4]) for w in k["temat"]]); ax.grid(axis="y", visible=False)
ax.set_title("Tematy o najsilniejszych związkach ze zmiennością (statystyka t)"); ax.legend(loc="lower center", bbox_to_anchor=(0.4, -0.3), ncol=1); fig.tight_layout(); plt.show()"""),
    MD("""## 6. Tłum, który ryzykuje własne pieniądze (Polymarket)

Posty nic nie kosztują, a zakłady tak. Na Polymarkecie od 09.2025 codziennie działa ok. 11 kontraktów „BTC powyżej X w południe czasu nowojorskiego”; cena kontraktu to prawdopodobieństwo według graczy. Porównujemy ją z 00:00 UTC (16–17 godzin przed rozliczeniem) z prawdopodobieństwem z modelu zmienności HAR + rynek, który zna dane do tej samej chwili. **Test główny, zapisany przed uruchomieniem:** wynik Briera (średni kwadrat błędu prawdopodobieństwa) graczy przeciw modelowi. Kod: `src/market/polymarket.py`, `src/risk/polymarket_test.py`."""),
    CODE("""PM = json.load(open("data/processed/risk/polymarket.json", encoding="utf-8"))
print(f"{PM['od']} – {PM['do']}: {PM['dni']} dni, {PM['kontrakty']} kontraktów")
t = pd.DataFrame(PM["tests"]); t["wynik"] = [f"{z:+.1f}% (p {p:.3f})" for z, p in zip(t["zmiana_pct"], t["p"])]
t["porównanie"] = (t["a"] + " vs " + t["b"]).str.replace("polymarket", "gracze")
print("Zmiana straty (ujemna = pierwszy lepszy; p dwustronne):")
display(t.pivot_table(index="porównanie", columns="miara", values="wynik", aggfunc="first", sort=False))
K, G = pd.read_parquet("data/processed/risk/polymarket.parquet"), pd.DataFrame(PM["ogony"])
fig, ax = plt.subplots(1, 2, figsize=(11, 4)); b = np.linspace(0, 1, 11)
for c, col, l in [("polymarket", ORANGE, "gracze"), ("model", BLUE, "model HAR + rynek")]:
    g = K.groupby(pd.cut(K[c], b, include_lowest=True), observed=True).agg(x=(c, "mean"), y=("wynik", "mean")); ax[0].plot(100 * g["x"], 100 * g["y"], "o-", color=col, lw=2, ms=6, label=l)
ax[0].plot([0, 100], [0, 100], color=INK2, lw=0.8, ls="--"); ax[0].set_xlabel("podane prawdopodobieństwo (%)"); ax[0].set_ylabel("jak często się sprawdziło (%)"); ax[0].set_title("Kalibracja (linia przerywana = ideał)"); ax[0].legend()
x = np.arange(len(G))
for i, (c, col, l) in enumerate([("polymarket_pct", ORANGE, "gracze"), ("model_pct", BLUE, "model"), ("zdarzylo_sie_pct", MUTED, "zdarzyło się")]):
    ax[1].bar(x + 0.27 * (i - 1), G[c], 0.25, color=col, label=l)
    for a, v in zip(x, G[c]): ax[1].annotate(f"{v:.1f}".replace(".", ","), (a + 0.27 * (i - 1), v), xytext=(0, 3), textcoords="offset points", ha="center", color=INK)
ax[1].set_xticks(x, G["ogon"]); ax[1].grid(axis="x", visible=False); ax[1].set_ylim(0, 7.6); ax[1].set_ylabel("%"); ax[1].set_title("Mało prawdopodobne ruchy (w modelu 0,5–10%)"); ax[1].legend(ncol=3, loc="upper center")
fig.tight_layout(); plt.show()"""),
    MD("""## 7. H2: uwaga na X (2024–2026) i kolejność uwagi

Mierzymy, jaką część wzmianek o wszystkich tickerach na X zajmuje $BTC. **Reguły ustalone z góry:** (1) ten udział zapowiada zmienność w kolejnych 7 dniach ponad kontrolami rynkowymi; (2) odsłony Wikipedii wyprzedzają wzmianki na X. Kierunek odwrotny i pozostałe wiersze są pomocnicze."""),
    CODE("""XA = json.load(open(f"{OUT}/x_attention.json", encoding="utf-8")); v = pd.DataFrame(XA["zmiennosc"]); k = pd.DataFrame(XA["kolejnosc"]); print(f"Dane z X: {XA['od']} – {XA['do']}")
nz = {"x": "udział $BTC na X", "wiki": "Wikipedia", "gtrends": "Google Trends"}
v["miara"] = v["miara"].replace({"wiki (te same dni)": "Wikipedia (te same dni)", "gtrends (te same dni)": "Google Trends (te same dni)"})
display(v.rename(columns={"h": "horyzont (dni)", "beta": "współczynnik"}).set_index("miara")[["horyzont (dni)", "współczynnik", "t", "p", "n"]].round(3))
k = k[(k["z"] != "gtrends") & (k["do"] != "gtrends")]   # Google Trends jest wygładzone między tygodniami, więc nie nadaje się do pytania o kolejność dni
pd.DataFrame({"kto pierwszy?": [f"{nz[a]} → {nz[b]}" for a, b in zip(k["z"], k["do"])], "p (5 dni wstecz)": ["< 0,001" if q < 0.001 else f"{q:.2f}".replace(".", ",") for q in k["p"]], "dni": k["n"]}).set_index("kto pierwszy?")"""),
    MD("""## 8. H1 i H2: tłum krypto-natywny (Farcaster)

Farcaster to serwis społecznościowy używany głównie przez osoby związane z krypto. Wpisów o bitcoinie jest dość dopiero od wiosny 2024 r., a zbiór kończy się w 10.2025, więc próba jest krótka i cała po wejściu ETF-ów. **Dwa testy główne zapisane przed policzeniem tonu:** (1) ton wpisów zapowiada zwrot w kolejnych 7 dniach; (2) liczba wpisów zapowiada zmienność w kolejnych 7 dniach. Kontrole jak wyżej, korekta Holma na dwa testy. Dla porównania te same regresje dla naszych postów na tych samych dniach. Kod: `src/text/farcaster.py`, `src/textinfo/farcaster_test.py`."""),
    CODE("""FC = json.load(open(f"{OUT}/farcaster.json", encoding="utf-8")); t = pd.DataFrame(FC["tests"])
print(f"{FC['od']} – {FC['do']}, {FC['wpisy']:,} wpisów".replace(",", " ")); print("korelacje tonu Farcastera (Spearman):", {{"fc_wpisy": "liczba wpisów", "snt_social": "nasze posty", "fng": "Fear & Greed"}[k]: round(v, 2) for k, v in FC["korelacje_tonu"].items()})
t["test"] = t["test"].replace("", "pomocniczy")
display(t.rename(columns={"h": "horyzont (dni)", "beta": "współczynnik", "p_holm": "p (Holm)"}).set_index(["miara", "cel", "horyzont (dni)"])[["test", "współczynnik", "t", "p", "p (Holm)", "n"]].round(3).fillna(""))"""),
    MD("""## 9. Czy posty pisze już sztuczna inteligencja?

Gdyby wiele postów powstawało w ChatGPT, warstwa tłumu mierzyłaby coraz mniej ludzi. Detektor (Fast-DetectGPT z modelem Qwen3-4B) ustawiliśmy na postach sprzed ChatGPT tak, by fałszywie podejrzewał 1% z nich. **Test główny, zapisany przed uruchomieniem:** udział podejrzanych od 2024 r. jest wyższy niż 1%. Próba: 10,1 tys. postów z Reddita od 60 słów. Kod: `src/text/ai_share.py`."""),
    CODE("""AI = json.load(open("data/processed/nlp/ai_share.json", encoding="utf-8")); u = pd.DataFrame(AI["udzialy"]); m = u.iloc[-1]; u = u.iloc[:-1]
fig, ax = plt.subplots(figsize=(9, 3.6)); x = np.arange(len(u)); lo, hi = np.array(u["ci95"].tolist()).T
ax.errorbar(x, u["udzial_pct"], yerr=[u["udzial_pct"] - lo, hi - u["udzial_pct"]], fmt="o", color=BLUE, ms=8, lw=2, capsize=4)
ax.axhline(1, color=INK2, lw=0.9, ls="--"); ax.annotate("poziom fałszywych alarmów (1%)", (len(u) - 0.55, 1), xytext=(0, -12), textcoords="offset points", ha="right", color=INK2)
for a, v in zip(x, u["udzial_pct"]): ax.annotate(f"{v:.1f}%".replace(".", ","), (a, v), xytext=(8, 4), textcoords="offset points", color=INK)
ax.set_xticks(x, [f"{a[5:]}.{a[:4]} –\\n{b[5:]}.{b[:4]}" for a, b in zip(u["od"], u["do"])]); ax.set_xlim(-0.5, len(u) - 0.5); ax.set_ylim(0, None); ax.grid(axis="x", visible=False); ax.set_ylabel("% postów")
ax.set_title("Posty podejrzane o tekst z modelu językowego (kreski = 95% przedział)"); fig.tight_layout(); plt.show()
print(f"Od 2024 r. razem: {m['udzial_pct']:.2f}% (p = {m['p_ponad_1pct']:.2f}); związek udziału z jakością tonu: rho {AI['jakosc']['rho']:.2f}, p {AI['jakosc']['p_dwustronne']:.2f}".replace(".", ","))"""),
    MD("""## 10. Wnioski

_WNIOSKI_"""),
]


def build(conclusions: str | None = None) -> None:
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    nb = nbf.v4.new_notebook()
    cells = [c.copy() for c in CELLS]
    if conclusions:
        cells[-1] = MD("## 10. Wnioski\n\n" + conclusions)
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
        from src.textinfo.conclusions import TEXT
    except ImportError:
        TEXT = None
    build(TEXT)
