"""Buduje notebook 04: turniej modeli prognozujących zmienność (nauka do 2024, test 2025 - dziś).

Wymaga: python -m src.forecast.run
Uruchomienie z katalogu głównego repo:
    python -m src.forecast.build_notebook
"""
import asyncio
import os
import sys

import nbformat as nbf
from nbclient import NotebookClient
from nbconvert import HTMLExporter

NB_PATH = os.path.join("notebooks", "praca_04_turniej_modeli.ipynb")
MD, CODE = nbf.v4.new_markdown_cell, nbf.v4.new_code_cell

CELLS = [
    MD("""# Turniej modeli: prognozy zmienności Bitcoina na nieznanych danych

**Pytanie:** czy zmienne opisujące tłum, wieloryby i instytucje (oraz uwagę mediów) poprawiają prognozy ryzyka **na danych, których model nie widział** — w porównaniu ze standardowymi modelami zmienności?

**Schemat**
- nauka: 02.2018 – 12.2024 (rok 2024 to zbiór walidacyjny do strojenia XGBoost), **test: 01.2025 – dziś** — dane testowe nie są używane do żadnej decyzji,
- przy nauce usuwamy dni, których okno celu sięga w okres testu (inaczej przy horyzoncie 30 dni model „widziałby” styczeń 2025),
- **scenariusz A (stały):** model uczony raz i prognozujący cały okres testowy; **scenariusz B (kroczący):** model uczony ponownie co miesiąc na wszystkich danych dostępnych do tego dnia.

**Cel:** średnia wariancja dzienna w kolejnych 1, 7 i 30 dniach, mierzona zmiennością zrealizowaną z 5-minutowych zwrotów (Binance). Główna miara błędu: **QLIKE** (Patton, 2011) — odporna na szum w zmienności zrealizowanej, karze zaniżanie ryzyka mocniej niż zawyżanie.

**Modele:** naiwny (bieżąca zmienność) · **HAR** (Corsi, 2009 — standard w prognozie zmienności; u nas z dniem tygodnia prognozowanego dnia, bo zmienność BTC ma silny efekt weekendowy) · HAR z grupami zmiennych (OLS) · Elastic Net i XGBoost na wszystkich zmiennych · XGBoost bez naszych warstw · **LSTM** (sieć rekurencyjna, okno 30 dni, średnia z 5 sieci) · **Chronos-2** (model typu foundation, bez uczenia na naszych danych; sama historia zmienności albo z kowariantami rynku i warstw) · **Chronos-2 dostrojony** na historii BTC (sekcja 3a) · **TimesFM 3.0** (nowszy model Google, bez uczenia; jego dane treningowe kończą się w XI 2023) · GARCH-t · MS(2)-GARCH-t · MS(2)-GARCH-t z rozrzutem w przejściach (notebook 03).

Kod LSTM i Chronos-2: `src/forecast/deep.py`, dostrojenie Chronos-2: `src/forecast/finetune.py`, TimesFM 3.0: `src/forecast/foundation.py`.

Kod: `src/forecast/` (zmienne: `features.py`, modele: `models.py`, przebieg: `run.py`)."""),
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

from src.forecast.features import build
from src.regimes.evaluation import clark_west, diebold_mariano, model_confidence_set, qlike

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
OUT = "data/processed/forecast"
meta = json.load(open(f"{OUT}/meta.json"))
P = pd.read_parquet(f"{OUT}/preds.parquet")
if os.path.exists(f"{OUT}/preds_deep.parquet"):          # LSTM i Chronos-2 (src/forecast/deep.py)
    P = pd.concat([P, pd.read_parquet(f"{OUT}/preds_deep.parquet")], ignore_index=True)
P["v"] = np.exp(P["y"])
P["qlike"] = qlike(P["v"], P["pred_var"])
P["se_log"] = (P["y"] - P["pred_log"]) ** 2
ORDER = ["Naiwny", "HAR", "HAR + rynek", "HAR + warstwy", "HAR + rynek + warstwy", "HAR + rynek + warstwy + Baa", "HAR + rynek + uwaga",
         "Elastic Net: wszystko", "XGBoost: HAR + rynek", "XGBoost: wszystko",
         "LSTM: HAR + rynek", "LSTM: wszystko", "Chronos-2: sama zmienność", "Chronos-2: + rynek i warstwy",
         "Chronos-2 dostrojony: sama zmienność", "Chronos-2 dostrojony: + rynek i warstwy",
         "TimesFM 3.0: sama zmienność", "TimesFM 3.0: + rynek i warstwy",
         "GARCH-t", "MS(2)-GARCH-t", "MS(2)-GARCH-t + rozrzut (TVTP)"]
SCHEMES = {"A": "A: uczony raz", "B": "B: uczony co miesiąc"}
print(f"Nauka do {meta['train_end']}, test {meta['test_start']} – {meta['test_end']}; policzono {meta['policzono']}")"""),
    MD("""## 1. Zmienne i okres testowy"""),
    CODE("""X, groups, T = build()
names = {"har": "HAR (zmienność z dnia, tygodnia, miesiąca)", "rynek": "Rynek (zmienność implikowana, VIX, zwroty, skoki, S&P 500, dolar)",
         "warstwy": "Warstwy: tłum, wieloryby, instytucje, rozbieżność i ich składowe", "uwaga": "Uwaga i ton (Wikipedia, Google, media, sentyment), niepewność",
         "makro": "Makro: spread kredytowy Baa (wynik H7, notebook 08)"}
display(pd.DataFrame({"grupa": [names[g] for g in groups], "liczba zmiennych": [len(v) for v in groups.values()]}).style.hide(axis="index"))
fig, ax = plt.subplots(figsize=(11, 3))
s = np.sqrt(365 * np.exp(T["y30"])); ax.plot(s.index, s, color=INK, lw=0.9)
ax.axvspan(pd.Timestamp("2024-01-01"), pd.Timestamp(meta["train_end"]), color=YELLOW, alpha=0.18, lw=0, label="walidacja (2024)")
ax.axvspan(pd.Timestamp(meta["test_start"]), s.index.max(), color=RED, alpha=0.12, lw=0, label="test (2025 – dziś)")
ax.set_title("Cel: zmienność zrealizowana w kolejnych 30 dniach (% rocznie)"); ax.legend(loc="upper right", ncol=2)
ax.xaxis.set_major_locator(mdates.YearLocator()); ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
fig.tight_layout(); plt.show()"""),
    MD("""## 2. Wyniki na okresie testowym

Dla każdego horyzontu: średni QLIKE, zmiana względem HAR (ujemna = lepiej), R² poza próbą dla logarytmu wariancji względem HAR, test Diebolda-Mariano względem HAR i **Model Confidence Set** (Hansen, Lunde i Nason, 2011): ★ = model w zbiorze modeli nierozróżnialnych statystycznie od najlepszego (poziom 10%)."""),
    CODE("""def results(scheme, h):
    d = P[(P["scheme"] == scheme) & (P["h"] == h)]
    ql = d.pivot(index="date", columns="model", values="qlike")
    se = d.pivot(index="date", columns="model", values="se_log")
    models = [m for m in ORDER if m in ql]
    ql, se = ql[models].dropna(), se[models].dropna()
    mcs = model_confidence_set(ql, alpha=0.10, block=max(h, 10))
    rows = []
    for m in models:
        row = {"model": m, "QLIKE": ql[m].mean(), "vs HAR (%)": 100 * (ql[m].mean() / ql["HAR"].mean() - 1),
               "R² vs HAR": 1 - se[m].mean() / se["HAR"].mean()}
        row["p DM vs HAR"] = np.nan if m == "HAR" else diebold_mariano(ql[m], ql["HAR"], lags=max(h, 5))["p"]
        row["MCS"] = "★" if mcs.loc[m, "w_zbiorze"] else ""
        row["p MCS"] = mcs.loc[m, "p_MCS"]
        rows.append(row)
    return pd.DataFrame(rows).set_index("model")

RES = {(s, h): results(s, h) for s in SCHEMES for h in (1, 7, 30)}
for h in (1, 7, 30):
    t = pd.concat({SCHEMES[s]: RES[(s, h)] for s in SCHEMES}, axis=1)
    print(f"Horyzont {h} d. ({len(P[(P.h == h) & (P.scheme == 'A') & (P.model == 'HAR')])} prognoz)")
    display(t.style.format(precision=3, na_rep="").format("{:+.1f}", subset=[(SCHEMES[s], "vs HAR (%)") for s in SCHEMES]))"""),
    CODE("""fig, axes = plt.subplots(1, 2, figsize=(12, 6.2), sharey=True)
for ax, s in zip(axes, SCHEMES):
    M = pd.DataFrame({h: RES[(s, h)]["vs HAR (%)"] for h in (1, 7, 30)}).reindex(ORDER)
    star = pd.DataFrame({h: RES[(s, h)]["MCS"] for h in (1, 7, 30)}).reindex(ORDER).fillna("")
    im = ax.imshow(M.to_numpy(), cmap="RdYlGn_r", vmin=-35, vmax=35, aspect="auto")
    for i in range(M.shape[0]):
        for j in range(M.shape[1]):
            v = M.iat[i, j]
            if pd.notna(v): ax.text(j, i, f"{v:+.0f}%{' ★' if star.iat[i, j] else ''}", ha="center", va="center", fontsize=8.5)
            else: ax.text(j, i, "—", ha="center", va="center", fontsize=8, color=MUTED)
    ax.set_xticks(range(3)); ax.set_xticklabels(["1 dzień", "7 dni", "30 dni"]); ax.set_yticks(range(len(ORDER))); ax.set_yticklabels(ORDER)
    ax.set_title(SCHEMES[s]); ax.grid(False)
fig.suptitle("Zmiana błędu QLIKE względem HAR (zielone = lepiej; ★ = w zbiorze najlepszych modeli, MCS 10%)", x=0.01, ha="left", fontsize=11, fontweight="bold")
fig.tight_layout(); plt.show()"""),
    MD("""## 3. Czy nasze zmienne pomagają?

Porównania parami: ten sam model z daną grupą zmiennych i bez niej.
- **Diebold-Mariano** na QLIKE (p dwustronne),
- **Clark-West** (2007) na błędzie kwadratowym log wariancji (p jednostronne, H1: grupa poprawia prognozę). To właściwy test dla modeli zagnieżdżonych: pod hipotezą zerową dodatkowe parametry dużego modelu dokładają szum z estymacji, przez co Diebold-Mariano jest zbyt ostrożny."""),
    CODE("""PAIRS = [("HAR + rynek + warstwy", "HAR + rynek", "warstwy ponad rynkiem (OLS)"),
         ("HAR + rynek + warstwy + Baa", "HAR + rynek + warstwy", "spread Baa ponad warstwami (OLS)"),
         ("HAR + warstwy", "HAR", "warstwy ponad HAR (OLS)"),
         ("HAR + rynek + uwaga", "HAR + rynek", "uwaga ponad rynkiem (OLS)"),
         ("XGBoost: wszystko", "XGBoost: HAR + rynek", "warstwy + uwaga w XGBoost"),
         ("MS(2)-GARCH-t + rozrzut (TVTP)", "MS(2)-GARCH-t", "rozrzut w przejściach MS-GARCH"),
         ("Chronos-2 dostrojony: sama zmienność", "Chronos-2: sama zmienność", "dostrojenie Chronos-2 (sama zmienność)"),
         ("Chronos-2 dostrojony: + rynek i warstwy", "Chronos-2: + rynek i warstwy", "dostrojenie Chronos-2 (z rynkiem i warstwami)"),
         ("Chronos-2 dostrojony: + rynek i warstwy", "HAR + rynek + warstwy", "Chronos-2 dostrojony vs model liniowy"),
         ("TimesFM 3.0: + rynek i warstwy", "Chronos-2: + rynek i warstwy", "TimesFM 3.0 vs Chronos-2 (z rynkiem i warstwami)"),
         ("TimesFM 3.0: + rynek i warstwy", "HAR + rynek + warstwy", "TimesFM 3.0 vs model liniowy")]
rows = []
for a, b, label in PAIRS:
    for s in SCHEMES:
        for h in (1, 7, 30):
            d = P[(P["scheme"] == s) & (P["h"] == h)].pivot(index="date", columns="model", values="qlike")
            if a not in d or b not in d: continue
            r = diebold_mariano(d[a], d[b], lags=max(h, 5))
            dd = P[(P["scheme"] == s) & (P["h"] == h)]
            pl_ = dd.pivot(index="date", columns="model", values="pred_log")
            yy = dd.groupby("date")["y"].first()
            c = clark_west(yy, pl_[b], pl_[a], lags=max(h, 5))
            rows.append({"porównanie": label, "scenariusz": SCHEMES[s], "h": h,
                         "zmiana QLIKE (%)": 100 * (d[a].mean() / d[b].mean() - 1), "p DM": r["p"], "p Clark-West": c["p"]})
pairs = pd.DataFrame(rows)
pairs.pivot_table(index=["porównanie", "scenariusz"], columns="h", values=["zmiana QLIKE (%)", "p DM", "p Clark-West"]).round(3)"""),
    MD("""### Czy Chronos-2 naprawdę korzysta z treści dodatkowych zmiennych?

Chronos-2 bez uczenia poprawia się po dodaniu zmiennych rynku i warstw. Mogłoby to być złudzenie, więc podstawiliśmy w ich miejsce szeregi bez właściwej informacji: 20 zestawów losowych i 20 zestawów prawdziwych zmiennych przesuniętych w czasie. Reguła i zdania na każdy wynik powstały przed uruchomieniem (`src/forecast/chronos_placebo.py`, `thesis/raport/interpretacja_chronos.md`)."""),
    CODE("""import json
CH = json.load(open(f"{OUT}/chronos_placebo.json", encoding="utf-8"))["horyzonty"]
f = lambda v: f"{v:+.1f}%".replace(".", ",").replace("-", "−")
pd.DataFrame([{"horyzont": f"{h} d", "prawdziwe zmienne": f(r["prawdziwe"]), "losowe: mediana (najlepszy zestaw)": f"{f(r['losowe']['mediana'])} ({f(r['losowe']['min'])})",
               "przesunięte: mediana (najlepszy zestaw)": f"{f(r['przesunięte']['mediana'])} ({f(r['przesunięte']['min'])})", "prawdziwe, gdy model zna dzień tygodnia": f(r["z_dniem_tygodnia"]), "odczyt": r["odczyt"]} for h, r in CH.items()]).set_index("horyzont")"""),
    MD("""*Zmiana błędu QLIKE względem Chronos-2 na samej zmienności; minus oznacza poprawę.*

**Przy 1 i 7 dniach poprawa wynika z treści zmiennych.** Prawdziwe dane są lepsze od wszystkich 40 zestawów placebo. Przy 7 dniach przewaga jest jednak mała, a gdy model zna dzień tygodnia, prawie znika. Przy 30 dniach dodatkowe zmienne nie zmniejszają błędu."""),
    MD("""## 3a. Dostrojenie modelu typu foundation (Chronos-2)

Chronos-2 bez uczenia (zero-shot) przegrywał z modelem liniowym. Tu dostrajamy jego wagi na historii log wariancji BTC (strata kwantylowa, prognoza na 30 dni). Dzień tygodnia (sobota, niedziela) wchodzi jako kowariant znany z góry; w wariancie z rynkiem i warstwami model dostaje też ich przeszłe wartości.

**Wybór ustawień bez zaglądania w test:** dostrojenie na danych do 12.2023 dla siatki {LoRA (Hu i in., 2021) — uczone tylko małe macierze dopisane do warstw uwagi, pełne dostrojenie wszystkich wag} × liczba kroków; ocena średnim QLIKE (1, 7, 30 dni) na prognozach z każdego dnia 2024 r. Wiersz „zero-shot” to ten sam model bez uczenia, z tymi samymi wejściami (także z dniem tygodnia) — różnica względem niego to czysty efekt dostrojenia. Najlepsze ustawienia trafiają do scenariuszy A (dostrojenie raz na danych do 12.2024) i B (ponownie co miesiąc).

W porównaniach parami z sekcji 3 dla par Chronos-2 dostrojony vs zero-shot / model liniowy właściwy jest Diebold-Mariano (modele nie są zagnieżdżone)."""),
    CODE("""sel_path = f"{OUT}/finetune_selection.csv"
if os.path.exists(sel_path):
    sel = pd.read_csv(sel_path)
    sel["ustawienie"] = np.where(sel["kroki"] == 0, "zero-shot", sel["tryb"] + ", lr " + sel["lr"].map(lambda v: f"{v:g}") + ", " + sel["kroki"].astype(str) + " kroków")
    zs = sel[sel["kroki"] == 0].set_index("wariant")["qlike_sr"]
    sel["vs zero-shot (%)"] = 100 * (sel["qlike_sr"] / sel["wariant"].map(zs) - 1)
    t = sel.set_index(["wariant", "ustawienie"])[["qlike_1", "qlike_7", "qlike_30", "qlike_sr", "vs zero-shot (%)", "sekundy"]]
    t.columns = ["QLIKE 1 d.", "QLIKE 7 d.", "QLIKE 30 d.", "QLIKE średni", "vs zero-shot (%)", "czas (s)"]
    display(t.style.format(precision=4).format("{:+.1f}", subset=["vs zero-shot (%)"]).format("{:.0f}", subset=["czas (s)"]))
    print("Wybrane ustawienia:", json.load(open(f"{OUT}/finetune_best.json", encoding="utf-8")))
else:
    print("Brak wyników dostrajania - uruchom: python -m src.forecast.finetune --select --final")"""),
    MD("""## 4. Wyniki w czasie

Skumulowana różnica QLIKE względem HAR (scenariusz B): spadek = model zyskuje nad HAR. Pokazuje, *kiedy* modele zyskują — czy przewaga jest równomierna, czy pochodzi z kilku epizodów."""),
    CODE("""SHOW = {"HAR + rynek": BLUE, "HAR + rynek + warstwy": RED, "Elastic Net: wszystko": AQUA, "XGBoost: wszystko": YELLOW, "GARCH-t": INK2}
fig, axes = plt.subplots(3, 1, figsize=(11, 8), sharex=True)
for ax, h in zip(axes, (1, 7, 30)):
    d = P[(P["scheme"] == "B") & (P["h"] == h)].pivot(index="date", columns="model", values="qlike")
    for m, c in SHOW.items():
        if m in d: ax.plot(d.index, (d[m] - d["HAR"]).cumsum(), color=c, label=m, lw=1.0 if m != "GARCH-t" else 0.8, ls="-" if m != "GARCH-t" else "--")
    ax.axhline(0, color="#c3c2b7", lw=0.8); ax.set_title(f"Horyzont {h} d.: skumulowana różnica QLIKE względem HAR")
axes[0].legend(loc="lower left", ncol=5, fontsize=8)
axes[-1].xaxis.set_major_locator(mdates.MonthLocator(interval=3)); axes[-1].xaxis.set_major_formatter(mdates.DateFormatter("%m.%Y"))
fig.tight_layout(); plt.show()"""),
    CODE("""h = 30
d = P[(P["scheme"] == "B") & (P["h"] == h)].pivot(index="date", columns="model", values="pred_var")
act = P[(P["scheme"] == "B") & (P["h"] == h) & (P["model"] == "HAR")].set_index("date")["v"]
ann = lambda x: np.sqrt(365 * x)
fig, ax = plt.subplots(figsize=(11, 3.4))
ax.plot(act.index, ann(act), color=INK, lw=1.4, label="zrealizowana")
for m, c in [("HAR", MUTED), ("HAR + rynek", BLUE), ("HAR + rynek + warstwy", RED)]:
    ax.plot(d.index, ann(d[m]), color=c, label=m, lw=1.0)
ax.set_title("Zmienność w kolejnych 30 dniach (% rocznie): realizacja i prognozy (data = dzień prognozy)")
ax.legend(loc="upper right", ncol=4, fontsize=8)
ax.xaxis.set_major_locator(mdates.MonthLocator(interval=3)); ax.xaxis.set_major_formatter(mdates.DateFormatter("%m.%Y"))
fig.tight_layout(); plt.show()"""),
    MD("""## 5. Co pracuje w modelach

**XGBoost (scenariusz A):** średni wkład |SHAP| każdej grupy zmiennych na okresie testowym — ile prognoza „przesuwa się” średnio z powodu danej grupy. **OLS HAR + rynek + warstwy (scenariusz A):** współczynniki dla zmiennych standaryzowanych."""),
    CODE("""gof = {c: g for g, cols in groups.items() for c in cols}
rows = {}
for h in (1, 7, 30):
    sh = pd.read_parquet(f"{OUT}/shap_{h}.parquet").abs().mean()
    rows[f"{h} d."] = sh.groupby(sh.index.map(gof)).sum()
G = pd.DataFrame(rows); G = 100 * G / G.sum()
fig, axes = plt.subplots(1, 2, figsize=(12, 3.8), gridspec_kw={"width_ratios": [1, 1.4]})
G = G.reindex(["har", "rynek", "warstwy", "uwaga", "makro"]).dropna(how="all")
G.T.plot.barh(stacked=True, ax=axes[0], color=[INK2, BLUE, RED, YELLOW, AQUA][:len(G)], width=0.6)
axes[0].set_title("XGBoost: udział grup w |SHAP| (%)"); axes[0].legend(loc="lower right", fontsize=8, ncol=2); axes[0].invert_yaxis()
sh = pd.read_parquet(f"{OUT}/shap_30.parquet").abs().mean().sort_values().tail(12)
axes[1].barh(sh.index, sh, color=[{"har": INK2, "rynek": BLUE, "warstwy": RED, "uwaga": YELLOW, "makro": AQUA}[gof[c]] for c in sh.index])
axes[1].set_title("XGBoost, horyzont 30 d.: 12 najważniejszych zmiennych (średni |SHAP|)")
fig.tight_layout(); plt.show()
co = pd.concat({f"{h} d.": pd.read_parquet(f"{OUT}/coef_HAR_plus_rynek_plus_warstwy_{h}.parquet")["coef"] for h in (1, 7, 30)}, axis=1)
print("OLS HAR + rynek + warstwy — współczynniki (zmienne standaryzowane, cel = log wariancji):")
co.loc[["tlum", "wieloryby", "instytucje", "div_rozrzut", "har_d", "har_w", "har_m", "iv_dvol", "vix"]].round(3)"""),
    MD("""## 6. Cel kontrolny: kierunek ceny

Te same zmienne, cel: czy zwrot w kolejnych 7 dniach będzie dodatni (scenariusz A). AUC = 0,5 oznacza zgadywanie."""),
    CODE("""pd.read_csv(f"{OUT}/direction.csv").set_index("model").round(3)"""),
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
    NotebookClient(nb, timeout=900, kernel_name="python3", resources={"metadata": {"path": "."}}).execute()
    nbf.write(nb, NB_PATH)
    html, _ = HTMLExporter().from_notebook_node(nb)
    with open(NB_PATH.replace(".ipynb", ".html"), "w", encoding="utf-8") as f:
        f.write(html)
    print(f"Zapisano {NB_PATH} i .html")


if __name__ == "__main__":
    try:
        from src.forecast.conclusions import TEXT
    except ImportError:
        TEXT = None
    build(TEXT)
