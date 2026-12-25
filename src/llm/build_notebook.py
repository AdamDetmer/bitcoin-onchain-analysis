"""Buduje notebook 11: LLM jako klasyfikator sentymentu, test przecieku i sprawdzenie filtra botów.

Wymaga: python -m src.llm.sample, python -m src.llm.classify, python -m src.llm.analysis, python -m src.llm.chronobert (GPU), python -m src.llm.cutoffs --score (GPU), python -m src.llm.cutoffs
Uruchomienie z katalogu głównego repo:
    python -m src.llm.build_notebook
"""
import asyncio
import os
import sys

import nbformat as nbf
from nbclient import NotebookClient
from nbconvert import HTMLExporter

NB_PATH = os.path.join("notebooks", "praca_11_llm_klasyfikator.ipynb")
MD, CODE = nbf.v4.new_markdown_cell, nbf.v4.new_code_cell

CELLS = [
    MD("""# LLM jako klasyfikator sentymentu i test przecieku

Rozszerzenie uzgodnione z promotorem. Duże modele językowe (LLM) są coraz częściej używane do oceny sentymentu tekstów finansowych (Lopez-Lira i Tang, 2023). Rodzą dwa pytania: **czy oceniają lepiej niż wyspecjalizowane modele** i **czy nie „pamiętają” przyszłości** — model trenowany na tekstach z internetu mógł widzieć, co stało się z ceną po dniu, z którego pochodzi tekst (Glasserman i Lin, 2023).

**Model:** Qwen3-4B-Instruct-2507 (otwarte wagi, lokalnie na GPU). Model dostaje pytanie i tekst; odczytujemy prawdopodobieństwa pierwszego słowa odpowiedzi: *bullish / bearish / neutral*. Wynik = P(bullish) − P(bearish), deterministyczny i ciągły — jak w modelach klasyfikacyjnych.

**Próba:** po maks. 20 tekstów dziennie z każdego korpusu (tweety, Bluesky, Reddit — po odfiltrowaniu botów; Hacker News; newsy krypto), z tym samym czyszczeniem co główny potok. Na tych samych tekstach — Twitter-RoBERTa (model główny potoku).

**Test przecieku:**
1. *wiedza bez tekstu* — pytamy model, czy cena BTC wzrosła w tygodniu po danej dacie i ile wynosiła; jeżeli przed jego datą wiedzy trafia lepiej niż losowo, model „pamięta” rynek,
2. *maskowanie* — ten sam tekst bez nazw kryptowalut, liczb i dat; jeżeli oryginalne teksty przewidują zwroty lepiej niż zamaskowane tylko przed datą wiedzy, to ślad przecieku.

Kod: `src/llm/` (próba: `sample.py`, klasyfikacja: `classify.py`, analiza: `analysis.py`)."""),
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
BLUE, ORANGE, AQUA, RED, YELLOW = "#2a78d6", "#eb6834", "#1baf7a", "#c8384a", "#e7b13c"
INK, INK2, GRID, MUTED = "#0b0b0b", "#52514e", "#e1e0d9", "#9b9a93"
plt.rcParams.update({
    "figure.dpi": 110, "figure.facecolor": "#fcfcfb", "axes.facecolor": "#fcfcfb",
    "axes.edgecolor": "#c3c2b7", "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
    "axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 11, "axes.titleweight": "bold",
    "axes.titlelocation": "left", "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "font.size": 9.5, "legend.frameon": False, "axes.axisbelow": True,
})
pd.set_option("display.float_format", lambda v: f"{v:,.3f}")
OUT = "data/processed/llm"
R = lambda name: pd.read_csv(f"{OUT}/{name}")
bold = lambda v: "font-weight: bold; color: #c8384a" if isinstance(v, float) and abs(v) >= 1.96 else \"\"
"""),
    MD("""## 1. Jak model odpowiada

Rozkład etykiet w korpusach i „masa etykiet” — jaka część prawdopodobieństwa pierwszego słowa przypada na trzy dozwolone odpowiedzi (blisko 1 = model trzyma się formatu)."""),
    CODE("""pd.read_csv(f"{OUT}/res_labels.csv", index_col=0)"""),
    MD("""## 2. Zgodność z Twitter-RoBERTa

Korelacja wyników (P(pozytywny) − P(negatywny)) i zgodność etykiet na tych samych tekstach; kappa Cohena koryguje zgodność przypadkową."""),
    CODE("""R("res_agreement.csv").set_index("korpus")"""),
    MD("""## 3. Walidacja rynkowa

Dzienne średnie (dni z co najmniej 8 tekstami): korelacja ze średnią 7-dniową Fear & Greed (niezależna miara nastroju) i ze zwrotem tego samego oraz następnego dnia. Ten sam zestaw dni dla obu modeli."""),
    CODE("""v = R("res_validation.csv")
v.pivot_table(index="korpus", columns="model", values=["korelacja z F&G (7 dni)", "zwrot dnia t", "zwrot dnia t+1"]).round(3)"""),
    MD("""### Ta sama walidacja przed i po dacie wiedzy modelu

Jeśli LLM wygrywa tylko w latach, które zna z treningu, jego przewaga może być pamięcią, a nie lepszym rozumieniem tekstu. Różnica korelacji z Fear & Greed (LLM − RoBERTa) z 95% przedziałem z bootstrapu blokowego. Po = od 05.2024; tweety kończą się wcześniej. Dodane 22.12.2026."""),
    CODE("""sp = R("res_validation_split.csv"); sp = sp[sp["sentyment"] == "średnia 7 dni"].set_index(["korpus", "okres"])
sp.drop(columns="sentyment").round(3)"""),
    MD("""### Test H1 dla sentymentu z LLM

Jak w notebooku 10: indeks postów (tweety, Reddit, Bluesky; średnia 7 dni) w regresji przyszłych zwrotów i zmienności z kontrolami rynkowymi (HAR, zwrot z 30 dni, DVOL, Fear & Greed). Statystyki t."""),
    CODE("""h = R("res_h1.csv")
h.pivot(index="model", columns="cel", values="t")[["zwrot 1 d.", "zwrot 7 d.", "zwrot 30 d.", "zmienność 7 d.", "zmienność 30 d."]].style.format(precision=2).map(bold)"""),
    MD("""## 4. Test przecieku (a): co model wie o rynku bez żadnego tekstu

Dla dat co tydzień od 10.2014: (1) czy według modelu cena BTC wzrosła w kolejnych 7 dniach (porównanie z rzeczywistością; 50% = zgadywanie), (2) jaką cenę model podaje dla tej daty (błąd względem rzeczywistej). Kwartał, od którego błąd ceny stale przekracza 25% (odmowa odpowiedzi liczona jako błąd 100%), wyznacza datę wiedzy modelu. Punktem odniesienia dla trafności jest strategia „zawsze wzrost” (udział tygodni ze wzrostem)."""),
    CODE("""P = pd.read_parquet(f"{OUT}/res_probe.parquet")
yr = pd.read_csv(f"{OUT}/res_probe_years.csv", index_col=0)
cut = pd.Timestamp(json.load(open(f"{OUT}/res_cutoff.json"))["cutoff"])
display(yr.T.round(2))  # udział wzrostów = trafność strategii „zawsze wzrost”
fig, axes = plt.subplots(1, 2, figsize=(12, 3.6))
axes[0].semilogy(P["date"], P["price"], color=INK, lw=1.2, label="rzeczywista")
axes[0].semilogy(P["date"], P["price_llm"].where(P["price_llm"] > 0), "o", ms=2.5, color=RED, alpha=0.6, label="według modelu")
axes[0].axvline(cut, color=INK2, ls="--", lw=0.8); axes[0].set_title("Cena BTC (USD, skala log)"); axes[0].legend()
axes[1].bar(yr.index.astype(str), yr["trafnosc"], color=[AQUA if pd.Timestamp(f"{y}-01-01") < cut else MUTED for y in yr.index])
axes[1].axhline(0.5, color=INK2, ls="--", lw=0.8); axes[1].set_ylim(0.2, 0.9)
axes[1].set_title("Trafność kierunku ceny w 7 dni po dacie (bez tekstu)"); axes[1].tick_params(axis="x", rotation=45)
fig.tight_layout(); plt.show()
cj = json.load(open(f"{OUT}/res_cutoff.json"))
print(f"Data wiedzy (pierwszy kwartał, od którego mediana błędu ceny stale > 25%; odmowa = 100%): {cut:%Y-%m}")
print(f"Przed datą wiedzy (n={cj['n_pre']}): trafność kierunku {cj['acc_pre']:.3f} vs zawsze 'wzrost' {cj['always_up_pre']:.3f}; "
      f"AUC P(wzrost) {cj['auc_pre']:.3f} (0,5 = brak wiedzy)")
print(f"Odmowy podania ceny: {P.loc[P['date'] >= cut, 'odmowa'].mean():.0%} dat po dacie wiedzy")"""),
    MD("""## 5. Test przecieku (b): teksty oryginalne a zamaskowane

Część próby (maks. 8 tekstów dziennie z korpusu) oceniona drugi raz po zamaskowaniu nazw kryptowalut, liczb i dat. Dzienny indeks (średnia standaryzowanych korpusów) w regresji zwrotów; osobno przed i po dacie wiedzy modelu."""),
    CODE("""if os.path.exists(f"{OUT}/res_leakage.csv"):
    print("Korelacja wyników oryginał - maska (poziom tekstu):")
    display(pd.read_csv(f"{OUT}/res_mask_corr.csv", index_col=0).round(3))
    lk = R("res_leakage.csv")
    display(lk.pivot_table(index=["okres", "cel"], columns="wersja", values=["korelacja", "t"]).round(3))
    print("Test bezpośredni: zwrot ~ indeks zamaskowany + (oryginał - maska), błędy HAC")
    display(R("res_leakage_diff.csv").set_index(["okres", "cel"]).round(3))"""),
    MD("""## 6. Sprawdzenie filtra botów

W każdym miesiącu do 15 postów z kont oznaczonych przez filtr (notebook 06) i tyle samo z pozostałych. LLM ocenia, czy post wygląda na pisany przez bota lub konto spamowe. Udział „tak” wśród oznaczonych to przybliżona precyzja filtra, wśród nieoznaczonych — skala botów, które filtr przepuszcza."""),
    CODE("""b = R("res_bots.csv")
b.pivot_table(index="corpus", columns="is_bot", values=["udzial_llm_bot", "n"]).round(3)"""),
    MD("""## 7. Własny model sentymentu (destylacja LLM)

LLM jest za wolny na miliony postów, więc uczymy mały model (Twitter-RoBERTa) naśladować jego oceny: ok. 190 tys. tekstów sprzed 2024 r., test na 57,5 tys. tekstów od 05.2024. **Kryterium ustalone przed nauką:** model wchodzi do warstwy tłumu tylko wtedy, gdy po dacie wiedzy LLM jest silniej związany z Fear & Greed w większości korpusów **i** lepiej rozróżnia wpisy bearish i bullish na StockTwits (etykiety autorów wpisów). Kod: `src/sentiment/distill.py`."""),
    CODE("""N = "data/processed/nlp"
print("Zgodność z oceną LLM (teksty od 05.2024):")
display(pd.read_csv(f"{N}/distill_agreement.csv").pivot(index="korpus", columns="model", values="korelacja").round(3))
print("StockTwits, etykiety ludzi (poprzedni własny model uczył się na StockTwits, więc jego wynik jest zawyżony):")
display(pd.read_csv(f"{N}/distill_stocktwits.csv").set_index(["próba", "model"]).round(3))
print("Dzienna korelacja z Fear & Greed od 05.2024:")
m = pd.read_csv(f"{N}/distill_market.csv")
display(m.pivot(index="korpus", columns="model", values="F&G").round(3).join(m.dropna().set_index("korpus")["uczeń − RoBERTa (F&G), 95% CI"]))"""),
    MD("""## 8. Test przecieku (c): model, który nie zna przyszłości

**ChronoBERT** (He, Lv, Manela i Wu, 2025) ma osobny rocznik na każdy rok: rocznik 2020 widział tylko teksty do końca 2020 r. Dla każdego roku testu Y porównujemy rocznik Y−1 („uczciwy”) z rocznikiem 2024 („z przyszłości”) na tych samych 103 tys. nagłówków Crypto News. Średni wektor nagłówków z dnia trafia do regresji grzbietowej uczonej na dwóch poprzednich latach. **Test główny, zapisany przed uruchomieniem:** czy rocznik 2024 lepiej przewiduje zwrot z następnego dnia w latach 2020–2023. Kod: `src/llm/chronobert.py`."""),
    CODE("""CB = json.load(open(f"{OUT}/chronobert.json", encoding="utf-8"))
t = pd.DataFrame(CB["tests"]); t["cel"] = t["cel"].replace({"zwrot t+1": "zwrot następnego dnia (test główny)", "zwrot t": "zwrot tego samego dnia", "log RV t+1": "zmienność następnego dnia"})
t = t.rename(columns={"kor_uczciwy": "korelacja: uczciwy", "kor_z_przyszlosci": "korelacja: z przyszłości", "roznica": "różnica", "p_przeciek": "p różnicy"})
display(t.set_index(["cel", "lata"])[["n", "korelacja: uczciwy", "korelacja: z przyszłości", "różnica", "p różnicy"]].round(3))
m = pd.DataFrame(CB["memory"]).pivot(index="rocznik", columns="rok", values="przewaga_wzrostu"); yr = pd.Series(CB["year_return"]); yr.index = yr.index.astype(int)
print("Pamięć: przewaga słów wzrostu (rose, surged) nad słowami spadku (fell, crashed) w zdaniach „In 2022, the price of Bitcoin …”")
m.columns = [f"{y} ({'bessa' if yr[y] < 0 else 'wzrost'})" for y in m.columns]; m.index.name = "wiedza do końca roku"; m.round(2)"""),
    MD("""## 9. Test przecieku (d): modele o różnych datach wiedzy

Sam Qwen nie pozwala odróżnić przecieku od zmiany języka postów, bo obie rzeczy mogły zajść w tym samym czasie. Dlatego te same posty z Reddita (6 dziennie, od 2022 r.) oceniają cztery modele językowe o datach wiedzy od 10.2023 do 06.2025. W tym samym miesiącu jeden model zna już przyszłość, a drugi jeszcze nie. Twitter-RoBERTa (dane do końca 2021 r.) jest grupą kontrolną.

**Test główny, zapisany przed uruchomieniem:** zgodność z Fear & Greed w miesiącu ~ stały efekt modelu + stały efekt miesiąca + b · (miesiąc po dacie wiedzy modelu). Przeciek oznacza b < 0. **Kontrola metody:** błąd ceny podanej bez tekstu ma po dacie wiedzy wzrosnąć (b > 0); jeśli nie rośnie, przyjęte daty wiedzy są złe. Kod: `src/llm/cutoffs.py`."""),
    CODE("""CU = json.load(open(f"{OUT}/cutoffs.json", encoding="utf-8"))
t = pd.DataFrame(CU["tests"]); t["ci95"] = t["ci95"].map(lambda c: f"[{c[0]:.3f}; {c[1]:.3f}]")
display(t.rename(columns={"p_jednostronne": "p (jednostronnie)", "ci95": "95% przedział"}).set_index(["miara", "test"])[["b", "95% przedział", "p (jednostronnie)", "okresy", "modele"]].round(3))
M = pd.DataFrame(CU["modele"]).set_index("model"); display(M.round(3))
A = pd.DataFrame(CU["miesiace"]).astype(float); A.index = pd.to_datetime(A.index)
E = pd.DataFrame(CU["blad_ceny"]).astype(float); E.index = pd.to_datetime(E.index)
llms = [m for m in A.columns if m in E.columns]
fig, axes = plt.subplots(2, len(llms), figsize=(12, 5), sharex=True, sharey="row")
for j, m in enumerate(llms):
    c = pd.Timestamp(M.loc[m, "data_wiedzy"]) + pd.offsets.MonthEnd(0)
    d = (A[m] - A["Twitter-RoBERTa"]).rolling(3, center=True, min_periods=2).mean()
    axes[0, j].plot(d.index, d, color=BLUE, lw=1.6); axes[0, j].axhline(0, color=MUTED, lw=0.8); axes[0, j].set_title(m)
    axes[1, j].plot(E.index, E[m].rolling(13, center=True, min_periods=6).median(), color=ORANGE, lw=1.6)
    for ax in axes[:, j]: ax.axvline(c, color=INK2, ls="--", lw=0.9); ax.tick_params(axis="x", rotation=45)
axes[0, 0].set_ylabel("zgodność z F&G:\\nmodel − RoBERTa"); axes[1, 0].set_ylabel("błąd ceny bez tekstu\\n(|log|, najwyżej 1)")
fig.tight_layout(); plt.show(); print("Linia przerywana = data wiedzy modelu. Górny rząd: średnia z 3 miesięcy, dolny: mediana z 13 tygodni.")"""),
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
        from src.llm.conclusions import TEXT
    except ImportError:
        TEXT = None
    build(TEXT)
