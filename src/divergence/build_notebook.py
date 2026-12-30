"""Buduje i uruchamia notebook 02: indeks rozbieżności tłum - wieloryby - instytucje (H4).

Uruchomienie z katalogu głównego repo:
    python -m src.divergence.build_notebook
Wynik: notebooks/praca_02_indeks_rozbieznosci.ipynb (z wynikami) i .html
"""
import asyncio
import os
import sys

import nbformat as nbf
from nbclient import NotebookClient
from nbconvert import HTMLExporter

NB_PATH = os.path.join("notebooks", "praca_02_indeks_rozbieznosci.ipynb")

MD, CODE = nbf.v4.new_markdown_cell, nbf.v4.new_code_cell

CELLS = [
    MD("""# Tłum, wieloryby i instytucje — indeks rozbieżności (H4)

**Praca magisterska:** *Tłum, wieloryby i instytucje: wielowarstwowa analiza wpływu sentymentu i zachowań uczestników rynku na reżimy i ryzyko Bitcoina*

**Hipoteza H4:** rozbieżność nastawienia między inwestorami detalicznymi („tłumem”), dużymi posiadaczami („wielorybami”) i instytucjami wyprzedza zmiany reżimu i wzrost ryzyka.

Intuicja pochodzi z hipotezy rynków adaptacyjnych (Lo, 2004): rynek jest tak efektywny, jak pozwala na to skład i zachowanie jego uczestników. Gdy tłum jest euforyczny, a lepiej poinformowani gracze wychodzą z rynku albo się zabezpieczają, cena jest podtrzymywana przez najmniej stabilną grupę — taki stan powinien poprzedzać wzrost zmienności i obsunięcia.

Notebook:
1. buduje dzienny indeks nastawienia każdej z trzech grup z danych panelu,
2. pokazuje indeksy na tle historii rynku i znanych epizodów,
3. liczy miary rozbieżności,
4. sprawdza wstępnie H4: czy rozbieżność dziś mówi coś o zmienności, zwrotach i obsunięciach w kolejnych 30 dniach.

Kod indeksu: `src/divergence/index.py` (używany też w dalszych modelach reżimów)."""),
    CODE("""import os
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

from src.divergence.index import LAYERS, build_index, future_targets, layer_components

BLUE, ORANGE, AQUA, RED = "#2a78d6", "#eb6834", "#1baf7a", "#c8384a"
INK, INK2, GRID = "#0b0b0b", "#52514e", "#e1e0d9"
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

panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
idx = build_index(panel).set_index("date")
targets = future_targets(panel, horizon=30).set_index("date")
data = idx.join(targets).join(panel.set_index("date")[["price"]])
START = "2018-02-01"     # od startu Fear & Greed: wszystkie trzy warstwy dostępne
data = data.loc[START:]
print(f"Panel do {panel['date'].max():%Y-%m-%d}; okres analizy: {data.index.min():%Y-%m-%d} – {data.index.max():%Y-%m-%d}, {len(data)} dni")"""),
    MD("""## 1. Konstrukcja indeksu

Każda miara jest ustawiona tak, żeby **wartość dodatnia oznaczała optymizm, kupowanie lub pozycje długie**, a ujemna — strach, sprzedawanie lub zabezpieczanie się. Na przykład napływ BTC na giełdy (zamiar sprzedaży) wchodzi do indeksu wielorybów ze znakiem minus, a drogie opcje put (popyt na ochronę przed spadkami) — do indeksu instytucji ze znakiem minus.

Kroki dla każdej miary:
1. wygładzenie średnią z ostatnich 7 dni (przepływy: suma 7 dni),
2. **z-score względem poprzednich 365 dni** — bez dnia bieżącego, więc bez zaglądania w przyszłość; dzięki temu miary o różnych jednostkach są porównywalne, a wolne trendy (np. rosnący udział longów na Bitfinexie) nie dominują,
3. indeks grupy = średnia dostępnych z-score'ów (min. 2 miary).

Skład warstw zmienia się w czasie, bo źródła mają różną historię — liczba miar jest pokazana na wykresie poniżej."""),
    CODE("""rows = []
for layer, items in LAYERS.items():
    for col, sign, how, desc in items:
        s = panel.set_index("date")[col].dropna()
        rows.append({"warstwa": NAMES[layer], "miara": desc, "kolumna": col, "znak": "+" if sign > 0 else "−",
                     "od": f"{s.index.min():%Y-%m}", "do": f"{s.index.max():%Y-%m}"})
pd.DataFrame(rows).style.hide(axis="index")"""),
    CODE("""fig, ax = plt.subplots(figsize=(11, 2.6))
for layer in LAYERS:
    ax.step(idx.index, idx[f"n_{layer}"], where="post", color=COLORS[layer], label=NAMES[layer])
ax.axvline(pd.Timestamp(START), color=INK2, lw=0.8, ls="--")
ax.set_title("Liczba miar w indeksie każdej grupy")
ax.legend(loc="upper left", ncol=3)
fig.tight_layout(); plt.show()"""),
    MD("""## 2. Indeksy trzech grup na tle rynku

Szare pasy to znane epizody: szczyt bańki 2017, szczyt z kwietnia 2021 (debiut Coinbase na giełdzie), szczyt z listopada 2021, upadek LUNA (05.2022) i FTX (11.2022), start spotowych ETF-ów (01.2024), szczyt przed halvingiem (03.2024)."""),
    CODE("""EPISODES = [("2017-12-10", "2017-12-25"), ("2021-04-07", "2021-04-21"), ("2021-11-03", "2021-11-17"),
            ("2022-05-07", "2022-05-15"), ("2022-11-06", "2022-11-14"), ("2024-01-08", "2024-01-15"),
            ("2024-03-08", "2024-03-18")]

def shade(ax):
    for a, b in EPISODES:
        if pd.Timestamp(b) >= data.index.min():
            ax.axvspan(pd.Timestamp(a), pd.Timestamp(b), color="#d9d8d0", alpha=0.7, lw=0)

fig, axes = plt.subplots(4, 1, figsize=(11, 9), sharex=True, gridspec_kw={"height_ratios": [1.2, 1, 1, 1]})
axes[0].plot(data.index, data["price"], color=INK); axes[0].set_yscale("log")
axes[0].set_title("Cena BTC (USD, skala log.)"); shade(axes[0])
for ax, layer in zip(axes[1:], LAYERS):
    s = data[layer].rolling(14, min_periods=7).mean()
    ax.plot(data.index, s, color=COLORS[layer])
    ax.fill_between(data.index, 0, s, where=s > 0, color=COLORS[layer], alpha=0.15, lw=0)
    ax.axhline(0, color="#c3c2b7", lw=0.8)
    ax.set_title(f"{NAMES[layer]}: nastawienie (średnia z-score, wygładzone 14 dni)")
    shade(ax)
axes[-1].xaxis.set_major_locator(mdates.YearLocator()); axes[-1].xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
fig.tight_layout(); plt.show()"""),
    CODE("""print("Korelacje indeksów (dzienne):")
display(data[list(LAYERS)].corr().rename(index=NAMES, columns=NAMES))
pre, post = data.loc[:"2024-01-10"], data.loc["2024-01-11":]
print("Przed ETF-ami (do 10.01.2024) i po nich:")
display(pd.concat({"przed ETF": pre[list(LAYERS)].corr().stack(), "po ETF": post[list(LAYERS)].corr().stack()}, axis=1)
        .loc[[("tlum", "wieloryby"), ("tlum", "instytucje"), ("wieloryby", "instytucje")]])"""),
    MD("""## 3. Miary rozbieżności

- **tłum − wieloryby**: dodatnia, gdy tłum jest bardziej optymistyczny niż wieloryby,
- **tłum − instytucje**: dodatnia, gdy tłum jest bardziej optymistyczny niż instytucje,
- **rozrzut**: odchylenie standardowe trzech indeksów — ogólna niezgoda aktorów, bez względu na kierunek."""),
    CODE("""DIVS = {"div_tlum_wieloryby": "Tłum − wieloryby", "div_tlum_instytucje": "Tłum − instytucje",
        "div_rozrzut": "Rozrzut trzech grup"}
fig, axes = plt.subplots(3, 1, figsize=(11, 7), sharex=True)
for ax, (col, title) in zip(axes, DIVS.items()):
    s = data[col].rolling(14, min_periods=7).mean()
    ax.plot(data.index, s, color=RED if col != "div_rozrzut" else INK2)
    ax.axhline(0 if col != "div_rozrzut" else s.median(), color="#c3c2b7", lw=0.8)
    ax.set_title(title + " (wygładzone 14 dni)"); shade(ax)
axes[-1].xaxis.set_major_locator(mdates.YearLocator()); axes[-1].xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
fig.tight_layout(); plt.show()"""),
    CODE("""# epizody największej rozbieżności tłum - wieloryby (najwyższe wartości, co najmniej 60 dni odstępu)
s = data["div_tlum_wieloryby"].rolling(14, min_periods=7).mean().dropna()
top = []
for d, v in s.sort_values(ascending=False).items():
    if all(abs((d - t).days) > 60 for t, _ in top):
        top.append((d, v))
    if len(top) == 8:
        break
tab = pd.DataFrame([{
    "dzień": f"{d:%Y-%m-%d}", "tłum − wieloryby": v,
    "tłum": data.loc[d, "tlum"], "wieloryby": data.loc[d, "wieloryby"], "instytucje": data.loc[d, "instytucje"],
    "zwrot 30 dni (%)": 100 * (np.exp(data.loc[d, "ret_fwd30"]) - 1),
    "maks. obsunięcie 30 dni (%)": 100 * (np.exp(data.loc[d, "mdd_fwd30"]) - 1),
} for d, v in top])
tab.style.hide(axis="index").format(precision=2)"""),
    MD("""## 4. Wstępny test H4

**Pytanie:** czy rozbieżność w dniu *t* mówi coś o tym, co stanie się w dniach *t+1 … t+30*?

Zmienne objaśniane (z przyszłości):
- **zmienność**: log średniej zmienności zrealizowanej w kolejnych 30 dniach,
- **zwrot**: logarytmiczny zwrot w kolejnych 30 dniach,
- **maksymalne obsunięcie**: najniższa cena w kolejnych 30 dniach względem dzisiejszej (log, ≤ 0).

### 4.1. Kwintyle

Dni dzielimy na pięć równych grup według poziomu rozbieżności i porównujemy, co działo się dalej."""),
    CODE("""def quintiles(col):
    q = pd.qcut(data[col], 5, labels=["Q1 (najniższa)", "Q2", "Q3", "Q4", "Q5 (najwyższa)"])
    g = data.groupby(q, observed=True)
    return pd.DataFrame({
        "dni": g.size(),
        "zmienność 30 dni (% rocznie)": g["rv_fwd30"].apply(lambda x: 100 * np.sqrt(365) * np.exp(x).mean()),
        "zwrot 30 dni (%)": g["ret_fwd30"].mean() * 100,
        "maks. obsunięcie 30 dni (%)": g["mdd_fwd30"].mean() * 100,
        "P(obsunięcie > 20%)": g["mdd_fwd30"].apply(lambda x: (x < np.log(0.8)).mean()),
    })

for col, title in DIVS.items():
    print(title); display(quintiles(col))"""),
    MD("""### 4.2. Regresje predykcyjne z kontrolą bieżącej zmienności

Sama korelacja może być złudna: rozbieżność bywa wysoka, gdy rynek już jest niespokojny, a zmienność jest silnie trwała. Dlatego w regresji kontrolujemy bieżącą zmienność w trzech horyzontach (dzień, tydzień, miesiąc — jak w modelu HAR) i zwrot z ostatnich 30 dni:

$$y_{t+1:t+30} = \\alpha + \\beta\\, D_t + \\gamma_1 RV^{d}_t + \\gamma_2 RV^{w}_t + \\gamma_3 RV^{m}_t + \\delta\\, r_{t-29:t} + \\varepsilon_t$$

Okna 30-dniowe nakładają się, więc błędy standardowe liczymy metodą Neweya-Westa (HAC, 30 opóźnień). Wszystkie miary rozbieżności są standaryzowane — $\\beta$ to efekt wzrostu rozbieżności o jedno odchylenie standardowe."""),
    CODE("""CONTROLS = ["rv_d", "rv_w", "rv_m", "ret_past30"]
TARGETS = {"rv_fwd30": "zmienność", "ret_fwd30": "zwrot", "mdd_fwd30": "obsunięcie"}

def predictive(df, target, col, lags=30):
    d = df[[target, col] + CONTROLS].dropna()
    x = d[[col] + CONTROLS].copy()
    x[col] = (x[col] - x[col].mean()) / x[col].std()
    full = OLS(d[target], add_constant(x)).fit(cov_type="HAC", cov_kwds={"maxlags": lags})
    base = OLS(d[target], add_constant(x[CONTROLS])).fit()
    return {"beta": full.params[col], "t": full.tvalues[col], "p": full.pvalues[col],
            "ΔR²": full.rsquared - base.rsquared, "n": int(full.nobs)}

def table(df):
    rows = []
    for col, title in {**DIVS, **{k: NAMES[k] for k in LAYERS}}.items():
        for target, tname in TARGETS.items():
            rows.append({"zmienna": title, "cel": tname, **predictive(df, target, col)})
    return pd.DataFrame(rows).pivot(index="zmienna", columns="cel", values=["beta", "t"]).round(3)

res = table(data)
res"""),
    MD("""### 4.3. Odporność: inne horyzonty i podokresy

Ten sam test dla horyzontów 7 i 90 dni oraz osobno dla okresu przed spotowymi ETF-ami i po nich (w podokresach — tylko zmienność, główny cel H4)."""),
    CODE("""rows = []
for h in [7, 30, 90]:
    t = future_targets(panel, horizon=h).set_index("date")
    t = t.rename(columns={f"rv_fwd{h}": "rv_fwd30", f"ret_fwd{h}": "ret_fwd30", f"mdd_fwd{h}": "mdd_fwd30"})
    d = idx.join(t).loc[START:]
    for col, title in DIVS.items():
        r = predictive(d, "rv_fwd30", col, lags=max(h, 7))
        rows.append({"horyzont (dni)": h, "miara": title, "beta (zmienność)": r["beta"], "t": r["t"]})
display(pd.DataFrame(rows).pivot(index="miara", columns="horyzont (dni)", values=["beta (zmienność)", "t"]).round(3))

rows = []
for name, d in {"2018–01.2024 (przed ETF)": data.loc[:"2024-01-10"], "01.2024–dziś (po ETF)": data.loc["2024-01-11":]}.items():
    for col, title in DIVS.items():
        r = predictive(d, "rv_fwd30", col)
        rows.append({"okres": name, "miara": title, "beta": r["beta"], "t": r["t"], "n": r["n"]})
pd.DataFrame(rows).pivot(index="miara", columns="okres", values=["beta", "t"]).round(3)"""),
    MD("""### 4.4. Czy rozbieżność wnosi coś ponad nastrój samych grup?

Sam indeks tłumu również przewiduje zmienność (tab. w 4.2). Różnica „tłum − X” może więc działać tylko dlatego, że zawiera nastrój tłumu. Sprawdzamy to, dodając do regresji poziomy wszystkich trzech indeksów jednocześnie: jeżeli miara rozbieżności nadal jest istotna, niesie informację o **niezgodzie** aktorów, a nie tylko o nastroju jednej grupy."""),
    CODE("""def joint(df, extra):
    xs = CONTROLS + ["tlum", "wieloryby", "instytucje"] + extra
    d = df[["rv_fwd30"] + xs].dropna()
    x = d[xs].copy()
    for c in xs:
        if c not in CONTROLS:
            x[c] = (x[c] - x[c].mean()) / x[c].std()
    r = OLS(d["rv_fwd30"], add_constant(x)).fit(cov_type="HAC", cov_kwds={"maxlags": 30})
    names = {**NAMES, **DIVS}
    return pd.DataFrame({"beta": r.params, "t": r.tvalues}).loc[[c for c in xs if c not in CONTROLS]] \\
             .rename(index=names).assign(R2=r.rsquared)

for name, d in {"cały okres": data, "przed ETF (do 10.01.2024)": data.loc[:"2024-01-10"],
                "po ETF (od 11.01.2024)": data.loc["2024-01-11":]}.items():
    print(name); display(joint(d, ["div_rozrzut"]))"""),
    MD("""### 4.5. W jakich latach i w jakiej skali czasu widać związek ze zmiennością?

Zwykła korelacja zakłada jeden związek dla całego okresu. Koherencja falkowa liczy go osobno dla każdego dnia (oś pozioma) i każdej długości cyklu (oś pionowa). **Im ciemniej, tym silniejszy związek. Ciemna linia otacza miejsca, w których jest on silniejszy niż w 95% par przypadkowych szeregów o tej samej autokorelacji.** Czysty przypadek zaznaczyłby więc ok. 5% mapy. Szare rogi pomijamy, bo brakuje tam danych z obu stron.

To opis poza listą testów głównych; reguły zapisano przed uruchomieniem. Kod: `src/divergence/wavelets.py`."""),
    CODE("""import json
from matplotlib.colors import LinearSegmentedColormap
Z = np.load("data/processed/divergence/wavelets.npz"); WV = pd.DataFrame(json.load(open("data/processed/divergence/wavelets.json", encoding="utf-8"))["wyniki"]); per = np.log2(Z["okresy"])
CM = LinearSegmentedColormap.from_list("kohe", ["#f4f7fb", "#a9c9ef", "#2a78d6", "#0d3a73"]); CM.set_bad("#e3e2dc")
fig, axs = plt.subplots(2, 1, figsize=(11, 6.6), sharex=True)
for ax, k, ttl in zip(axs, ("div_rozrzut", "tlum"), ("Niezgoda grup a zmienność", "Nastrój tłumu a zmienność")):
    d, inside = pd.DatetimeIndex(Z[f"{k}_daty"]), Z[f"{k}_inside"]
    im = ax.pcolormesh(d, per, np.where(inside, Z[f"{k}_C"], np.nan), cmap=CM, vmin=0, vmax=1, shading="nearest", rasterized=True)
    ax.contour(d, per, Z[f"{k}_strong"].astype(float), levels=[0.5], colors=INK, linewidths=1)
    ax.axvline(pd.Timestamp("2024-01-11"), color=INK, lw=1, ls="--"); ax.set_yticks(range(2, 9), [str(2 ** i) for i in range(2, 9)]); ax.set_ylabel("długość cyklu (dni)"); ax.set_title(ttl); ax.grid(False)
axs[0].text(pd.Timestamp("2024-01-25"), 7.75, "start ETF-ów", color=INK, fontsize=9, va="top"); axs[1].xaxis.set_major_locator(mdates.YearLocator()); axs[1].xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
fig.colorbar(im, ax=axs, label="koherencja (0 = brak związku, 1 = pełny)", fraction=0.025, pad=0.015); plt.show()
print("Jaka część mapy to silny związek (%); z przypadku ok. 5:")
WV.pivot_table(index=["miara", "okres"], columns="pasmo", values="silny_zwiazek_pct", sort=False).round(0).astype(int)"""),
    MD("""**Jak czytać:** nastrój tłumu wyraźnie łączy się ze zmiennością w cyklach od dwóch tygodni do dwóch miesięcy (14% mapy przed ETF-ami i 20% po nich, wobec 5% z przypadku). Związek jest odwrotny: gdy tłum się boi, zmienność jest wysoka. **Niezgoda grup nie ma takiego stałego rytmu:** silny związek zajmuje od 3 do 12% mapy, czyli niewiele więcej niż przypadek, i nie rośnie po ETF-ach. Niezgoda nie jest więc prostym odbiciem bieżącej zmienności, ale mapa nie wzmacnia też H4."""),
    MD("""## 5. Wnioski

_WNIOSKI_"""),
]


def build(conclusions: str | None = None) -> None:
    if sys.platform == "win32":     # zmq na Windows potrzebuje pętli selector (z domyślną kernel potrafi się zawiesić)
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    nb = nbf.v4.new_notebook()
    cells = [c.copy() for c in CELLS]
    if conclusions:
        cells[-1] = MD("## 5. Wnioski\n\n" + conclusions)
    nb["cells"] = cells
    nb["metadata"]["kernelspec"] = {"display_name": "Python 3", "language": "python", "name": "python3"}
    NotebookClient(nb, timeout=300, kernel_name="python3", resources={"metadata": {"path": "."}}).execute()
    nbf.write(nb, NB_PATH)
    html, _ = HTMLExporter().from_notebook_node(nb)
    with open(NB_PATH.replace(".ipynb", ".html"), "w", encoding="utf-8") as f:
        f.write(html)
    print(f"Zapisano {NB_PATH} i .html")


if __name__ == "__main__":
    from src.divergence.conclusions import TEXT
    build(TEXT)
