"""Buduje i uruchamia notebook 03: reżimy rynku Bitcoina i przejścia zależne od rozbieżności (H5).

Wymaga wyników z: python -m src.regimes.run
Uruchomienie z katalogu głównego repo:
    python -m src.regimes.build_notebook
Wynik: notebooks/praca_03_rezimy.ipynb (z wynikami) i .html
"""
import asyncio
import os
import sys

import nbformat as nbf
from nbclient import NotebookClient
from nbconvert import HTMLExporter

NB_PATH = os.path.join("notebooks", "praca_03_rezimy.ipynb")

MD, CODE = nbf.v4.new_markdown_cell, nbf.v4.new_code_cell

CELLS = [
    MD("""# Reżimy rynku Bitcoina i rola rozbieżności uczestników (H5)

**Praca magisterska:** *Tłum, wieloryby i instytucje: wielowarstwowa analiza wpływu sentymentu i zachowań uczestników rynku na reżimy i ryzyko Bitcoina*

**Hipoteza H5:** nastroje i rozbieżność grup uczestników rynku zmieniają prawdopodobieństwo przejścia między reżimami — wysoka niezgoda tłumu, wielorybów i instytucji zwiększa szansę wejścia w reżim burzliwy.

Notebook:
1. wyznacza reżimy na trzy sposoby:
   - **dzienne MS-GARCH** — punkt odniesienia z literatury (Ardia, Bluteau, Rüede, 2019) i model ryzyka do H8,
   - **tygodniowe reżimy zmienności** — model Markowa na logarytmie zmienności tygodniowej (trwałe okresy spokoju i burzy),
   - **HMM** na parze (zwrot, zmienność) — opisowo,
2. pokazuje, jak nastroje trzech grup i ich rozrzut (indeks z notebooka 02) zachowują się wokół zmian reżimu,
3. testuje H5 w modelach z **prawdopodobieństwami przejść zależnymi od zmiennych** (TVTP; Diebold, Lee i Weinbach, 1994; Filardo, 1994),
4. sprawdza, czy modele z rozrzutem lepiej prognozują poza próbą (gęstość, wariancja, VaR).

Kod: `src/regimes/markov.py` (własny silnik: MS ze stałą wariancją, MS-GARCH w wersji Haasa, Mittnika i Paolelli (2004), TVTP), estymacja: `src/regimes/run.py`."""),
    CODE("""import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from scipy import stats
import warnings
warnings.filterwarnings("ignore")

root = Path.cwd()
while not (root / "src").exists() and root != root.parent:
    root = root.parent
os.chdir(root)

from src.divergence.index import build_index
from src.regimes.run import OUT, START_H5, weekly_frame

BLUE, ORANGE, AQUA, RED = "#2a78d6", "#eb6834", "#1baf7a", "#c8384a"
INK, INK2, GRID = "#0b0b0b", "#52514e", "#e1e0d9"
COLORS = {"tlum": ORANGE, "wieloryby": BLUE, "instytucje": AQUA, "div_rozrzut": INK}
NAMES = {"tlum": "Tłum", "wieloryby": "Wieloryby", "instytucje": "Instytucje", "div_rozrzut": "Rozrzut trzech grup",
         "div_tlum_wieloryby": "Tłum − wieloryby", "div_tlum_instytucje": "Tłum − instytucje",
         "div_wieloryby_instytucje": "Wieloryby − instytucje"}
plt.rcParams.update({
    "figure.dpi": 110, "figure.facecolor": "#fcfcfb", "axes.facecolor": "#fcfcfb",
    "axes.edgecolor": "#c3c2b7", "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
    "axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 11, "axes.titleweight": "bold",
    "axes.titlelocation": "left", "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "font.size": 9.5, "lines.linewidth": 1.1, "legend.frameon": False, "axes.axisbelow": True,
})
pd.set_option("display.float_format", lambda v: f"{v:,.3f}")

EPISODES = [("2017-12-10", "2017-12-25"), ("2020-03-09", "2020-03-16"), ("2021-04-07", "2021-04-21"),
            ("2021-11-03", "2021-11-17"), ("2022-05-07", "2022-05-15"), ("2022-11-06", "2022-11-14"),
            ("2024-01-08", "2024-01-15"), ("2024-03-08", "2024-03-18")]

def shade(ax, start=None):
    for a, b in EPISODES:
        if start is None or pd.Timestamp(b) >= pd.Timestamp(start):
            ax.axvspan(pd.Timestamp(a), pd.Timestamp(b), color="#d9d8d0", alpha=0.7, lw=0)

def years(ax):
    ax.xaxis.set_major_locator(mdates.YearLocator()); ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))

panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
price = panel.set_index("date")["price"]
idx = build_index(panel).set_index("date")
W = weekly_frame(100 * panel.set_index("date")["log_return"], idx)
meta = json.load(open(f"{OUT}/meta.json")); dmeta = json.load(open(f"{OUT}/daily_meta.json"))
daily = pd.read_parquet(f"{OUT}/daily_regimes.parquet")
weekly = pd.read_parquet(f"{OUT}/weekly_regimes.parquet")
hmm = pd.read_parquet(f"{OUT}/hmm_states.parquet")
print(f"Panel do {meta['panel_do']}, modele policzone {meta['policzono']}; dni: {len(daily)}, tygodnie: {len(weekly)}")"""),
    MD("""## 1. Dzienne MS-GARCH — punkt odniesienia

Ardia, Bluteau i Rüede (2019) pokazali, że zmienność Bitcoina lepiej opisują modele GARCH z przełączaniem reżimów niż modele z jednym reżimem. Powtarzamy to porównanie na dłuższej próbie (od 09.2014): GARCH i GJR (asymetryczna reakcja na spadki), rozkład normalny i t-Studenta, 1–3 reżimy. Kryterium wyboru: BIC (niższy = lepszy)."""),
    CODE("""comp = pd.read_csv(f"{OUT}/daily_comparison.csv")
comp["ΔBIC vs najlepszy"] = comp["BIC"] - comp["BIC"].min()
display(comp[["model", "k", "loglik", "n_params", "AIC", "BIC", "ΔBIC vs najlepszy"]].style.hide(axis="index").format(precision=1))
best = dmeta["best_ms"]
print(f"Najlepszy model z przełączaniem: {best}; najlepszy z jednym reżimem: {dmeta['best_single']}")
prm = pd.read_csv(f"{OUT}/daily_params_{best}.csv", index_col=0).drop(columns="model")
prm.insert(0, "zmienność typowa (% rocznie)", prm.pop("typical_sd") * np.sqrt(365))
prm.index = [f"reżim {i}" for i in prm.index]
prm"""),
    MD("""Typowa zmienność w reżimie to średnia wariancji warunkowej ważona prawdopodobieństwem bycia w tym reżimie. Trwałość = α + γ/2 + β; *duration* — oczekiwana długość pobytu w reżimie (dni)."""),
    CODE("""pcols = sorted(c for c in daily if c.startswith("p_r"))
fig, axes = plt.subplots(3, 1, figsize=(11, 8), sharex=True, gridspec_kw={"height_ratios": [1.2, 1, 1]})
axes[0].plot(price.loc[daily.index.min():], color=INK); axes[0].set_yscale("log"); axes[0].set_title("Cena BTC (USD, skala log.)")
p_hi = daily[pcols[-1]].rolling(7, min_periods=1).mean()
axes[1].fill_between(daily.index, 0, p_hi, color=RED, alpha=0.5, lw=0)
axes[1].set_title(f"{best}: prawdopodobieństwo reżimu o najwyższej zmienności (wygładzone, średnia 7 dni)"); axes[1].set_ylim(0, 1)
axes[2].plot(daily.index, daily["sd_ms"] * np.sqrt(365), color=RED, label=best, lw=0.8)
axes[2].plot(daily.index, daily["sd_single"] * np.sqrt(365), color=BLUE, label=dmeta["best_single"], lw=0.8, alpha=0.8)
axes[2].set_title("Prognoza zmienności na następny dzień (% rocznie)"); axes[2].legend(loc="upper right"); axes[2].set_ylim(0, 250)
for ax in axes: shade(ax)
years(axes[-1]); fig.tight_layout(); plt.show()"""),
    MD("""**Wstępny sprawdzian ryzyka (do H8).** Jednodniowy VaR 1% z obu modeli: odsetek dni, w których strata przekroczyła VaR, powinien wynosić 1%. Test Kupca sprawdza, czy różnica jest istotna. To ocena *w próbie* — pełna ocena poza próbą (prognozy kroczące) w części o ryzyku."""),
    CODE("""def kupiec(hits, p=0.01):
    n, x = len(hits), int(hits.sum())
    ph = x / n
    lr = -2 * ((n - x) * np.log(1 - p) + x * np.log(p) - (n - x) * np.log(1 - ph) - x * np.log(ph))
    return x, ph, stats.chi2.sf(lr, 1)

rows = []
for col, name in [("var1_ms", best), ("var1_single", dmeta["best_single"])]:
    for per, d in {"cała próba": daily, "do 10.01.2024": daily.loc[:"2024-01-10"], "od 11.01.2024": daily.loc["2024-01-11":]}.items():
        x, ph, p = kupiec(d["ret"] < d[col])
        rows.append({"model": name, "okres": per, "przekroczenia": x, "odsetek (%)": 100 * ph, "p Kupiec": p})
pd.DataFrame(rows).pivot(index="okres", columns="model", values=["odsetek (%)", "p Kupiec"]).round(3)"""),
    MD("""## 2. Tygodniowe reżimy zmienności

W dziennym MS-GARCH zmienność w każdym reżimie i tak się zmienia (równanie GARCH), więc reżimy opisują raczej *rodzaj* dynamiki niż okresy spokoju i burzy. Dla H5 potrzebujemy reżimów w potocznym sensie: **długich okresów niskiej i wysokiej zmienności**. Używamy klasycznego modelu Markowa (Hamilton, 1989) na logarytmie zmienności tygodniowej (odchylenie dziennych zwrotów w tygodniu, w skali rocznej):

$$\\log \\sigma^{tyg}_t = \\mu_{S_t} + \\varepsilon_t, \\quad \\varepsilon_t \\sim N(0, \\sigma^2_{S_t}), \\quad S_t \\in \\{\\text{spokojny}, \\text{burzliwy}\\}$$"""),
    CODE("""wc = pd.read_csv(f"{OUT}/weekly_comparison.csv")
display(wc[["model", "k", "loglik", "n_params", "AIC", "BIC"]].style.hide(axis="index").format(precision=1))
wp = pd.read_csv(f"{OUT}/weekly_params_MS2.csv", index_col=0).drop(columns="model")
wp.insert(0, "zmienność w reżimie (% rocznie)", np.exp(wp["mu"]))
wp.index = ["spokojny", "burzliwy"]
wp.rename(columns={"duration": "duration (tyg.)"})"""),
    CODE("""P_TURB = weekly["k2_r1"]
fig, axes = plt.subplots(3, 1, figsize=(11, 8), sharex=True, gridspec_kw={"height_ratios": [1.2, 1, 1]})
axes[0].plot(price.loc[weekly.index.min():], color=INK); axes[0].set_yscale("log")
axes[0].set_title("Cena BTC; czerwone tło: reżim burzliwy (P > 0,5)")
for ax in axes[:1]:
    turb = P_TURB > 0.5
    for d0, on in turb.items():
        if on: ax.axvspan(d0 - pd.Timedelta(days=6), d0, color=RED, alpha=0.12, lw=0)
axes[1].plot(weekly.index, np.exp(weekly["lvol"]), color=INK2, lw=0.8)
axes[1].set_title("Zmienność tygodniowa (% rocznie)")
axes[2].fill_between(weekly.index, 0, P_TURB, color=RED, alpha=0.5, lw=0, step="pre")
axes[2].set_title("MS(2): prawdopodobieństwo reżimu burzliwego (wygładzone)"); axes[2].set_ylim(0, 1)
for ax in axes: shade(ax)
years(axes[-1]); fig.tight_layout(); plt.show()"""),
    MD("""**HMM (opisowo).** Ukryty model Markowa na parze (zwrot tygodniowy, log zmienności) pozwala sprawdzić, czy oprócz poziomu zmienności reżimy różnią się kierunkiem ceny. Stany są uporządkowane według zmienności."""),
    CODE("""hc = pd.read_csv(f"{OUT}/hmm_comparison.csv")
display(hc.style.hide(axis="index").format(precision=1))
kbest = int(hc.loc[hc["BIC"].idxmin(), "k"])
hp = pd.read_csv(f"{OUT}/hmm_params_{kbest}.csv", index_col=0)
hp.columns = ["średni zwrot tyg. (%)", "zmienność (% rocznie)", "odch. zwrotu tyg. (%)", "duration (tyg.)"]
display(hp)
st = hmm[[c for c in hmm if c.startswith(f"k{kbest}_")]]
fig, ax = plt.subplots(figsize=(11, 2.8))
ax.stackplot(st.index, st.T.values, colors=[AQUA, "#e7b13c", RED][:kbest] if kbest <= 3 else None, alpha=0.75,
             labels=[f"stan {i} ({hp.iloc[i, 1]:.0f}%)" for i in range(kbest)], step="pre")
ax.set_ylim(0, 1); ax.set_title(f"HMM({kbest}): prawdopodobieństwa stanów"); ax.legend(loc="upper left", ncol=kbest, fontsize=8)
years(ax); fig.tight_layout(); plt.show()
agree = pd.concat([P_TURB.rename("MS(2) tyg.: P(burzliwy)"),
                   st.iloc[:, -1].rename(f"HMM({kbest}): P(stan najbardziej zmienny)"),
                   daily[pcols[-1]].resample("W-SUN").mean().rename(f"{best}: P(najwyższy), śr. tyg.")], axis=1).dropna()
print("Zgodność definicji reżimu (korelacje):"); agree.corr()"""),
    MD("""## 3. Nastroje grup wokół zmian reżimu

Zanim przejdziemy do testu, opis: jak wyglądały indeksy trzech grup i ich rozrzut w tygodniach **przed i po wejściu w reżim burzliwy**? Za wejście uznajemy tydzień, w którym prawdopodobieństwo reżimu burzliwego przekracza 0,5 po co najmniej 4 tygodniach spokoju. Wartości są standaryzowane na próbie od 02.2018, pasy to ± 2 błędy standardowe średniej."""),
    CODE("""wk = idx[["tlum", "wieloryby", "instytucje", "div_rozrzut"]].resample("W-SUN").mean().loc[START_H5:]
wk = (wk - wk.mean()) / wk.std()
turb = (P_TURB > 0.5).astype(int)
calm_before = turb.shift(1).rolling(4).sum() == 0
entries = turb.index[(turb == 1) & calm_before & (turb.index >= pd.Timestamp(START_H5) + pd.Timedelta(weeks=12))]
print(f"Wejścia w reżim burzliwy od 2018: {len(entries)}:", ", ".join(f"{d:%Y-%m-%d}" for d in entries))
LAGS = range(-12, 9)
fig, axes = plt.subplots(1, 4, figsize=(12, 3), sharey=True)
for ax, col in zip(axes, wk.columns):
    m = pd.DataFrame({e: [wk[col].get(e + pd.Timedelta(weeks=l), np.nan) for l in LAGS] for e in entries}, index=list(LAGS))
    mu, se = m.mean(axis=1), m.std(axis=1) / np.sqrt(m.notna().sum(axis=1))
    ax.plot(m.index, mu, color=COLORS[col]); ax.fill_between(m.index, mu - 2 * se, mu + 2 * se, color=COLORS[col], alpha=0.15, lw=0)
    ax.axvline(0, color=INK2, lw=0.8, ls="--"); ax.axhline(0, color="#c3c2b7", lw=0.8)
    ax.set_title(NAMES[col], fontsize=10); ax.set_xlabel("tygodnie od wejścia w reżim burzliwy")
fig.tight_layout(); plt.show()"""),
    CODE("""d = wk.join((P_TURB > 0.5).rename("burzliwy")).dropna()
tab = d.groupby("burzliwy")[list(wk.columns)].mean().rename(index={False: "spokojny", True: "burzliwy"}, columns=NAMES)
tab["tygodnie"] = d.groupby("burzliwy").size().values
print("Średnie (standaryzowane) wartości indeksów w reżimach, 02.2018 – dziś:"); tab"""),
    MD("""## 4. Test H5: przejścia zależne od nastrojów i rozbieżności

W modelu z prawdopodobieństwami przejść zależnymi od zmiennej (TVTP) szansa pozostania w reżimie zależy od wartości zmiennej $z$ w poprzednim okresie:

$$P(S_t = i \\mid S_{t-1} = i,\\, z_{t-1}) = \\frac{1}{1 + \\exp\\big(-(a_i + b_i\\, z_{t-1})\\big)}$$

- $b_{spokojny} < 0$: wyższe $z$ **skraca spokój** (częstsze wejście w reżim burzliwy),
- $b_{burzliwy} > 0$: wyższe $z$ **przedłuża burzę**.

$z$ jest standaryzowane ($b$ = efekt wzrostu o 1 odchylenie standardowe). Test ilorazu wiarygodności (LR) porównuje model TVTP z modelem o stałych przejściach (albo z przejściami zależnymi tylko od zmiennych kontrolnych). Modele są zagnieżdżone, więc estymujemy je z krzyżowym inicjowaniem — LR nie wynika z trafienia gorszego optimum w jednym z nich.

Dwie wersje: **dzienna** (MS(2)-GARCH-t — model wybrany przez BIC w sekcji 1, $z$ z dnia poprzedniego) i **tygodniowa** (reżimy zmienności, $z$ = średnia z poprzedniego tygodnia). Próba od 02.2018 — od kiedy dostępne są wszystkie trzy warstwy."""),
    CODE("""tests = pd.read_csv(f"{OUT}/tvtp_tests.csv")
coefs = pd.read_csv(f"{OUT}/tvtp_coefs.csv")
single = tests[tests["kontrole"].str.startswith("brak")].copy()
single["zmienna"] = single["zmienna"].map(NAMES)
print("Każda zmienna osobno vs przejścia stałe (LR, df = 2):")
single.pivot(index="zmienna", columns="model", values=["LR", "p"]).round(4)"""),
    CODE("""def coef_table(var, ctrl_prefix="brak"):
    c = coefs[(coefs["test_zmienna"] == var) & coefs["kontrole"].str.startswith(ctrl_prefix)]
    c = c[c["zmienna"] != "stała"].copy()
    c["zmienna"] = c["zmienna"].map(lambda v: NAMES.get(v, v))
    return c.set_index(["model", "reżim (pozostanie w)", "zmienna"])[["coef", "se", "t", "p"]]

print("Rozrzut trzech grup — współczynniki przejść:")
coef_table("div_rozrzut")"""),
    MD("""**Kontrole.** Rozrzut indeksów może rosnąć po prostu dlatego, że rynek jest już niespokojny (wszystkie z-score'y się wtedy oddalają od zera). Dlatego sprawdzamy, czy rozrzut zmienia przejścia **ponad** bieżącą zmiennością (dziennie: zmienność dziennych zwrotów z ostatnich 7 dni; tygodniowo: zmienność poprzedniego tygodnia), zwrotem oraz ponad poziomami trzech indeksów."""),
    CODE("""ctrl = tests[(tests["zmienna"] == "div_rozrzut")].copy()
ctrl["kontrole"] = ctrl["kontrole"].replace({"tlum + wieloryby + instytucje": "poziomy trzech indeksów"})
ctrl.pivot(index="kontrole", columns="model", values=["LR", "p"]).round(4)"""),
    CODE("""for prefix in ["vol7 + ret_past30", "lvol_lag + ret_lag"]:
    t = coef_table("div_rozrzut", prefix)
    if len(t): display(t)"""),
    MD("""**Co to znaczy w prawdopodobieństwach.** Z oszacowań modelu bez kontroli liczymy szansę wyjścia ze spokoju i oczekiwaną długość reżimów przy różnych poziomach rozrzutu (w odchyleniach standardowych od średniej). Kolumnę dla reżimu liczymy tylko wtedy, gdy współczynnik rozrzutu w tym reżimie jest choćby na granicy istotności (|t| ≥ 1,65) — inaczej ekstrapolacja nieprecyzyjnego współczynnika daje liczby bez znaczenia (np. „burza na 20 lat”)."""),
    CODE("""def implied(model):
    c = coefs[(coefs["model"] == model) & (coefs["test_zmienna"] == "div_rozrzut") & coefs["kontrole"].str.startswith("brak")]
    g = lambda reg, var, f="coef": c[(c["reżim (pozostanie w)"] == reg) & (c["zmienna"] == var)][f].iloc[0]
    rows = []
    for zval in [-1, 0, 1, 2]:
        row = {"rozrzut (odch. std.)": zval}
        for reg, label in [("spokojny", "spokój"), ("burzliwy", "burza")]:
            b = g(reg, "div_rozrzut") if abs(g(reg, "div_rozrzut", "t")) >= 1.65 else np.nan
            p_stay = 1 / (1 + np.exp(-(g(reg, "stała") + b * zval)))
            if reg == "spokojny":
                row["P(spokojny → burzliwy) w okresie"] = 1 - p_stay
            row[f"oczekiwany {label} (okresy)"] = 1 / (1 - p_stay)
        rows.append(row)
    return pd.DataFrame(rows).set_index("rozrzut (odch. std.)")

for m in tests["model"].unique():
    t = implied(m)
    print(m + (" — okres = dzień" if m.startswith("dzienne") else " — okres = tydzień"))
    if t.isna().all().all():         # żaden współczynnik nie przeszedł progu
        print("  żaden współczynnik rozrzutu nie jest osobno istotny (|t| < 1,65) - efekt widać tylko łącznie, w teście LR")
    else:
        display(t)"""),
    CODE("""fig, axes = plt.subplots(2, 1, figsize=(11, 5.5), sharex=True)
for ax, name, col in [(axes[0], "daily", "r1"), (axes[1], "weekly", "r1")]:
    pr = pd.read_parquet(f"{OUT}/tvtp_probs_{name}.parquet")
    s = pr[f"tvtp_{col}"]; s0 = pr[f"stale_{col}"]
    if name == "daily":
        s, s0 = s.rolling(7, min_periods=1).mean(), s0.rolling(7, min_periods=1).mean()
    ax.plot(s0.index, s0, color=INK2, lw=0.8, label="przejścia stałe")
    ax.plot(s.index, s, color=RED, lw=0.9, label="przejścia zależne od rozrzutu")
    ax.set_ylim(0, 1); shade(ax, START_H5); ax.legend(loc="upper right", ncol=2)
    ax.set_title(("Dziennie MS(2)-GARCH-t (średnia 7 dni)" if name == "daily" else "Tygodniowo MS(2) zmienności") + ": P(reżim burzliwy)")
years(axes[-1]); fig.tight_layout(); plt.show()"""),
    MD("""## 5. Ocena poza próbą

Test LR mówi, czy rozrzut poprawia dopasowanie **w próbie**. Mocniejszy sprawdzian: czy model z rozrzutem **lepiej prognozuje** dane, których nie widział.

**Schemat (prognozy kroczące, okno rozszerzające).** Od 01.2021 modele są szacowane ponownie co kwartał (dziennie) albo co 4 tygodnie (tygodniowo), zawsze na danych od 02.2018 do dnia poprzedzającego. Między estymacjami parametry są stałe, a prognoza na dzień *t* korzysta tylko z informacji do *t−1*. Zmienne sterujące przejściami są standaryzowane statystykami z próby uczącej. Kod: `src/regimes/oos.py`, testy: `src/regimes/evaluation.py`.

**Modele:** GARCH-t (jeden reżim), MS(2) ze stałymi przejściami oraz trzy wersje TVTP — z rozrzutem, z samą bieżącą zmiennością (kontrola: czy rozrzut nie jest tylko jej zamiennikiem) i z oboma.

**Miary:**
- **log score** — logarytm gęstości prognozy w zrealizowanym zwrocie (wyżej = lepiej); porównanie testem Diebolda-Mariano (DM < 0 → model lepszy od modelu odniesienia),
- **QLIKE** — strata prognozy wariancji względem zmienności zrealizowanej z danych śróddziennych (niżej = lepiej),
- **VaR 1% i 5%** — odsetek przekroczeń i testy: Kupca (czy odsetek = poziom), Christoffersena (czy przekroczenia nie przychodzą seriami), DQ Engle'a i Manganellego (czy są nieprzewidywalne); strata kwantylowa porównana testem DM."""),
    CODE("""from src.regimes.evaluation import diebold_mariano, qlike, tick_loss, var_table

od = pd.read_parquet(f"{OUT}/oos_daily.parquet").set_index("date")
ow = pd.read_parquet(f"{OUT}/oos_weekly.parquet").set_index("date")
REF = "MS(2) stałe"
ORDER = ["GARCH-t", "MS(2) stałe", "TVTP: rozrzut", "TVTP: zmienność", "TVTP: zmienność + rozrzut"]
ETF = pd.Timestamp("2024-01-11")
print(f"Prognozy dzienne: {od.index.min():%Y-%m-%d} – {od.index.max():%Y-%m-%d}, {od.index.nunique()} dni, "
      f"{od['refit'].nunique()} estymacji; tygodniowe: {ow.index.nunique()} tygodni, {ow['refit'].nunique()} estymacji")

def by_model(df, col):
    return df.pivot_table(index=df.index, columns="model", values=col)

def daily_table(df):
    ls, var, lrv = by_model(df, "logscore"), by_model(df, "var"), df.groupby(level=0)["lrv"].first()
    rv2 = np.exp(2 * lrv)
    ql = var.apply(lambda h: qlike(rv2, h))
    rows = []
    for m in [m for m in ORDER if m in ls]:
        row = {"model": m, "log score (średni)": ls[m].mean()}
        if m != REF:
            dm = diebold_mariano(-ls[m], -ls[REF]); row.update({"DM log score": dm["DM"], "p": dm["p"]})
        row["QLIKE"] = ql[m].mean()
        if m != REF:
            dm = diebold_mariano(ql[m], ql[REF]); row.update({"DM QLIKE": dm["DM"], "p QLIKE": dm["p"]})
        rows.append(row)
    return pd.DataFrame(rows).set_index("model")

for name, df in {"cały okres 2021–2026": od, "przed ETF (2021 – 10.01.2024)": od[od.index < ETF],
                 "po ETF (od 11.01.2024)": od[od.index >= ETF]}.items():
    print(f"{name}; model odniesienia w testach DM: {REF}"); display(daily_table(df))"""),
    CODE("""rows = []
for lv in (0.01, 0.05):
    var_m = by_model(od, f"VaR{lv:g}"); ret = od.groupby(level=0)["r"].first()
    tl = var_m.apply(lambda v: tick_loss(ret, v, lv))
    for m in [m for m in ORDER if m in var_m]:
        row = {"poziom": f"{lv:.0%}", "model": m, **var_table(ret, var_m[m], lv)}
        if m != REF:
            dm = diebold_mariano(tl[m], tl[REF]); row.update({"DM strata kwantylowa": dm["DM"], "p DM": dm["p"]})
        rows.append(row)
print("VaR poza próbą (zwroty dzienne w %, cały okres 2021–2026):")
pd.DataFrame(rows).drop(columns="n").set_index(["poziom", "model"])"""),
    CODE("""fig, axes = plt.subplots(2, 1, figsize=(11, 5.5))
for ax, df, title in [(axes[0], od, "Dziennie: skumulowana różnica log score względem MS(2) ze stałymi przejściami"),
                      (axes[1], ow, "Tygodniowo: skumulowana różnica log score względem MS(2) ze stałymi przejściami")]:
    ls = by_model(df, "logscore")
    for m, c in [("TVTP: rozrzut", RED), ("TVTP: zmienność", BLUE), ("TVTP: zmienność + rozrzut", AQUA)]:
        if m in ls: ax.plot(ls.index, (ls[m] - ls[REF]).cumsum(), color=c, label=m)
    if "GARCH-t" in ls: ax.plot(ls.index, (ls["GARCH-t"] - ls[REF]).cumsum(), color=INK2, lw=0.8, ls="--", label="GARCH-t")
    ax.axhline(0, color="#c3c2b7", lw=0.8); ax.axvline(ETF, color=INK2, lw=0.8, ls=":")
    ax.set_title(title); ax.legend(loc="lower left", ncol=4, fontsize=8); shade(ax, "2021-01-01"); years(ax)
fig.tight_layout(); plt.show()"""),
    MD("""**Tygodniowo.** Oprócz log score sprawdzamy, jak dobrze prognozowane z tygodniowym wyprzedzeniem prawdopodobieństwo reżimu burzliwego trafia w reżim wyznaczony ex post (wygładzone prawdopodobieństwo z modelu na całej próbie > 0,5). To przybliżenie „prawdy” — reżim jest nieobserwowalny — więc traktujemy je pomocniczo (AUC: 0,5 = losowo, 1 = idealnie; Brier: niżej = lepiej)."""),
    CODE("""from sklearn.metrics import roc_auc_score
truth = (weekly["k2_r1"] > 0.5).astype(int)
ls = by_model(ow, "logscore"); pt = by_model(ow, "p_r1").join(truth.rename("truth"), how="inner")
rows = []
for m in [m for m in ORDER if m in ls]:
    row = {"model": m, "log score (średni)": ls[m].mean()}
    if m != REF:
        dm = diebold_mariano(-ls[m], -ls[REF]); row.update({"DM log score": dm["DM"], "p": dm["p"]})
    row.update({"AUC reżimu burzliwego": roc_auc_score(pt["truth"], pt[m]), "Brier": ((pt[m] - pt["truth"]) ** 2).mean()})
    rows.append(row)
pd.DataFrame(rows).set_index("model")"""),
    MD("""## 6. Prawdziwy i kruchy spokój

Spokój może być różny. Sprawdzamy, czy spokojne dni z sygnałami ostrzegawczymi częściej kończą się burzą. Trzy ostrzeżenia, każde liczone tylko z danych znanych tego dnia:

- **premia opcyjna:** DVOL wyższy od zmienności z 30 dni o ponad 8 pkt (ostrzej: 12),
- **stare monety:** ich ruch większy niż przez 75% ostatniego roku (ostrzej: 80%),
- **dźwignia:** otwarte pozycje w stosunku do BTC na giełdach wyższe niż przez 70% ostatniego roku (ostrzej: 75%).

Burzę określamy na dwa sposoby: modelem tygodniowym z sekcji 2, szacowanym krocząco, albo zmiennością z 7 dni wyższą niż przez 80% ostatniego roku. Zasady zapisano przed obliczeniem (`src/summary/fragile_calm.py`). **To opis bez testów istotności, poza rejestrem 97 testów.**"""),
    CODE("""FC = json.load(open("data/processed/summary/fragile_calm.json", encoding="utf-8"))
FD = pd.read_parquet("data/processed/summary/fragile_calm_days.parquet").set_index("date").loc["2021":]
pl = lambda v, n=1, s=False: f"{v:{'+' if s else ''},.{n}f}".replace(",", " ").replace(".", ",").replace("-", "−")
STATE = [("spokój bez ostrzeżeń", "#dcdbd3"), ("spokój, 1 ostrzeżenie", "#f3c3aa"), ("spokój, 2 lub 3 ostrzeżenia", ORANGE), ("burza", "#8f1f2e")]
fig, ax = plt.subplots(3, 1, figsize=(11, 6.4), sharex=True, height_ratios=[1.5, 1.5, 0.7])
ax[0].plot(FD.index, FD["cena"] / 1000, color=INK); ax[0].set_yscale("log"); ax[0].set_yticks([20, 40, 80, 120]); ax[0].set_yticklabels(["20", "40", "80", "120"]); ax[0].minorticks_off(); ax[0].set_title("Cena BTC, tys. USD (skala log)")
ax[1].plot(FD.index, FD["rv7"], color=BLUE, lw=0.9, label="zmienność z 7 dni"); ax[1].plot(FD.index, FD["dvol"], color=INK, lw=1.2, label="DVOL"); ax[1].set_ylim(0, 200); ax[1].set_title("Zmienność, % rocznie"); ax[1].legend(loc="upper right", ncol=2)
for i, storm in enumerate(("reżim", "zmienność")):
    w = FD["ostrzeżenia_łagodne"]; st = pd.Series(np.select([FD[f"burza_{storm}"] == 1, w >= 2, w == 1, w == 0], [3, 2, 1, 0], -1), FD.index)
    for k, (_, c) in enumerate(STATE):
        ax[2].bar(FD.index[st == k], 0.84, width=1.05, bottom=1 - i + 0.08, color=c, align="edge", lw=0)
ax[2].set_yticks([1.5, 0.5]); ax[2].set_yticklabels(["burza według\\nmodelu", "burza według\\nzmienności"]); ax[2].grid(False); ax[2].set_ylim(0, 2)
ax[2].legend(handles=[plt.Rectangle((0, 0), 1, 1, color=c, label=n) for n, c in STATE], loc="upper center", bbox_to_anchor=(0.5, -0.3), ncol=4)
for a in ax: a.axvline(pd.Timestamp("2024-01-11"), color=INK2, lw=0.9, ls=":")
ax[0].text(pd.Timestamp("2024-01-20"), 17, "start ETF-ów", fontsize=8.5, color=INK2); years(ax[2]); fig.tight_layout(); plt.show()"""),
    MD("""**Jak czytać.** Dolne paski pokazują stan każdego dnia według obu definicji burzy. Jasny pomarańczowy zajmuje większość spokojnych dni: przy regule „wystarczy jedno ostrzeżenie” kruche są trzy czwarte spokojnych dni."""),
    CODE("""T = pd.DataFrame(FC["przejscia"]); how = {"reżim": "według modelu", "zmienność": "według zmienności"}
q = T[(T["okres"] == "2021–2026") & (T["progi"] == "łagodne") & T["ostrzezen"].isin([1, 2])]
rows = [{"burza": how[r.burza], "kruchy spokój": "co najmniej 1 ostrzeżenie" if r.ostrzezen == 1 else "co najmniej 2 (dodane po fakcie)", "burza w ciągu": f"{r.dni} dni", "bez ostrzeżeń": pl(r.proc_prawdziwy) + "%", "kruchy": pl(r.proc_kruchy) + "%",
         "różnica przy tym samym ryzyku": pl(r.roznica_po_kontroli, 1, True) + " pkt", "zakres bez 1 kwartału": f"{pl(r.zakres[0], 1, True)} do {pl(r.zakres[1], 1, True)}", "dni kruchych": r.n_kruchy} for r in q.sort_values(["ostrzezen", "burza", "dni"]).itertuples()]
pd.DataFrame(rows).set_index(["kruchy spokój", "burza", "burza w ciągu"])"""),
    MD("""**Jedno ostrzeżenie nie wystarcza.** Według reguły zapisanej z góry wynik to **„brak wzorca”** (2 z 8 porównań). W ciągu 7 i 14 dni burza przychodzi po kruchym spokoju tylko trochę częściej niż po prawdziwym albo tak samo często.

Dwa ostrzeżenia naraz wyglądają lepiej, ale ten wariant wybraliśmy po obejrzeniu wyników. Poniżej sprawdzamy, które ostrzeżenie za to odpowiada."""),
    CODE("""S1 = pd.DataFrame(FC["osobno"]); lab = {"premia": "premia opcyjna", "monety": "stare monety", "dźwignia": "dźwignia"}
fig, axes = plt.subplots(1, 2, figsize=(11, 3), sharey=True, sharex=True)
for a, (storm, name) in zip(axes, how.items()):
    for per, c, dy in (("przed ETF-ami", BLUE, 0.13), ("po ETF-ach", ORANGE, -0.13)):
        v = S1[(S1["burza"] == storm) & (S1["okres"] == per)].set_index("ostrzezenie").loc[list(lab)[::-1], "roznica_po_kontroli"]
        a.hlines(np.arange(3) + dy, 0, v, color=c, lw=2); a.scatter(v, np.arange(3) + dy, color=c, s=55, edgecolor="#fcfcfb", linewidth=1.2, zorder=3, label=per)
    a.axvline(0, color=INK2, lw=1); a.set_yticks(range(3)); a.set_yticklabels(list(lab.values())[::-1]); a.grid(axis="y", visible=False); a.set_ylim(-0.5, 2.5)
    a.set_title(f"Burza {name}"); a.set_xlabel("o ile pkt proc. częściej burza w ciągu 14 dni"); a.xaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:+.0f}".replace("-", "−") if v else "0"))
axes[1].legend(loc="lower right"); fig.tight_layout(); plt.show()"""),
    MD("""**Sygnał daje premia opcyjna.** Jako jedyna jest dodatnia przed ETF-ami i po nich, przy obu definicjach burzy. Dźwignia po ETF-ach nic nie wnosi. (Otwarte pozycje od 4.03.2024 mają w danych błąd opisany w karcie danych; na poprawionych wnioski są te same.)

DVOL reaguje na wstrząs od razu, a nasze miary burzy z opóźnieniem. Premia mogłaby więc tylko wcześniej zauważać burzę, która już trwa. Dlatego liczymy też burze, które zaczęły się **dopiero po 8–21 dniach**, po co najmniej tygodniu dalszego spokoju. To samo sprawdzamy na Ethereum z jego własnym DVOL, według reguły zapisanej przed obejrzeniem danych."""),
    CODE("""L = pd.DataFrame(FC["burza_po_8_21_dniach"]); L = L[L["ostrzezenie"] == "premia"]; E = FC["ethereum"]
row = lambda n, per, r: {"rynek i definicja burzy": n, "okres": per, "bez premii": pl(r["proc_bez"]) + "%", "z premią": pl(r["proc_z"]) + "%", "różnica przy tym samym ryzyku": pl(r["roznica_po_kontroli"], 1, True) + " pkt", "zakres bez 1 kwartału": f"{pl(r['zakres'][0], 1, True)} do {pl(r['zakres'][1], 1, True)}"}
PER = ("2021–2026", "przed ETF-ami", "po ETF-ach")
rows = [row(f"Bitcoin, {how[r['burza']]}", r["okres"], r) for r in L.to_dict("records")]
rows += [row(n, per, E[f"{k}, {per}"]) for k, n in (("burza", "Ethereum, według zmienności"), ("burza przy spokojnym BTC", "Ethereum, gdy Bitcoin był spokojny")) for per in PER]
pd.DataFrame(rows).set_index(["rynek i definicja burzy", "okres"])"""),
    MD("""**Premia zapowiada burzę także z wyprzedzeniem, a na Ethereum wynik się powtarza.** To jednak słabsze potwierdzenie, niż wygląda: premie obu monet idą prawie równo (korelacja 0,91). Dla burz, które zaczęły się na Ethereum przy spokojnym Bitcoinie, różnica jest mała.

### Czy modele ryzyka tracą w kruchym spokoju?"""),
    CODE("""rows = []
for r in FC["straty"]:
    if r["progi"] == "łagodne":
        for s in ("prawdziwy spokój", "kruchy spokój", "burza"):
            rows.append({"burza": how[r["burza_def"]], "okres": r["okres"], "stan": s, "dni": r[s]["dni"], "H8": pl(r[s]["H8"], 1, True) + "%", "DVOL": pl(r[s]["DVOL"], 1, True) + "%", "przekroczenia VaR 5%": pl(r[s]["przekroczenia_VaR5_pct"]) + "%"})
pd.DataFrame(rows).set_index(["burza", "okres", "stan"])"""),
    MD("""*H8 i DVOL: zmiana straty prognozy VaR i ES, minus oznacza poprawę. Kruchy spokój: co najmniej 1 ostrzeżenie. Przekroczenia VaR 5% powinny wynosić ok. 5%.*

**H8 pomaga w prawdziwym spokoju bardziej niż w kruchym, ale tylko na całym okresie.** Po ETF-ach różnica zmienia znak zależnie od progów i pojedynczych kwartałów. Według reguły zapisanej z góry **nie da się tego rozstrzygnąć**. DVOL pomaga w obu rodzajach spokoju. Uwaga na prawdziwy spokój: VaR 5% jest tam przekraczany najczęściej, więc brak ostrzeżeń nie oznacza braku ryzyka.

### Premia opcyjna z bliska

Dwa pytania opisowe: czy po ETF-ach premia się zmieniła i czy H8 traci, gdy opcje są drogie (premia powyżej 8 pkt)."""),
    CODE("""PB = FC["premia_z_bliska"]; R = pd.DataFrame(PB["rozklad"]).set_index("okres"); B = pd.DataFrame(PB["burza_wg_premii"])
fig, axes = plt.subplots(1, 2, figsize=(11, 3.4)); a = axes[0]; yr = [k for k in R.index if k.isdigit()]
a.bar(yr, R.loc[yr, "proc_powyzej_8"], width=0.55, color=BLUE)
for j, k in enumerate(yr): a.text(j, R.loc[k, "proc_powyzej_8"] + 1, pl(R.loc[k, "proc_powyzej_8"], 0) + "%", ha="center", fontsize=9, color=INK2)
a.set_title("Dni z premią powyżej 8 pkt, % dni w roku"); a.grid(axis="x", visible=False); a.set_ylim(0, 62)
a, lv = axes[1], ["poniżej 0", "0–8", "powyżej 8"]
for per, c, dx in (("przed ETF-ami", BLUE, -0.19), ("po ETF-ach", ORANGE, 0.19)):
    v = B[B["okres"] == per].set_index("premia_pkt").loc[lv, "proc_burza"]
    a.bar(np.arange(3) + dx, v, width=0.35, color=c, label=per)
    for x, z in enumerate(v): a.text(x + dx, z + 1, pl(z, 0) + "%", ha="center", fontsize=9, color=INK2)
a.set_xticks(range(3)); a.set_xticklabels(lv); a.set_xlabel("premia, pkt"); a.set_title("Spokojne dni, po których przyszła burza (8–21 dni)"); a.grid(axis="x", visible=False); a.set_ylim(0, 62); a.legend(loc="upper left")
fig.tight_layout(); plt.show()"""),
    MD("""**Po ETF-ach wysoka premia zdarza się rzadziej, ale częściej poprzedza burzę.** Działa dopiero powyżej 8 pkt: przy mniejszej premii burze są tak samo częste jak przy ujemnej. Wysokich premii po ETF-ach było jednak niewiele, więc ta częstość opiera się na kilku burzach."""),
    CODE("""rows = [{"dni": r["dni"], "okres": r["okres"], "H8: drogie opcje": pl(r["H8_premia"], 1, True) + "%", "H8: pozostałe dni": pl(r["H8_bez"], 1, True) + "%", "różnica H8": pl(r["H8_roznica"], 1, True) + " pkt", "zakres bez 1 kwartału": f"{pl(r['H8_zakres'][0], 1, True)} do {pl(r['H8_zakres'][1], 1, True)}", "różnica DVOL": pl(r["DVOL_roznica"], 1, True) + " pkt", "dni z premią": r["n_premia"]} for r in PB["H8"]["wyniki"]]
pd.DataFrame(rows).set_index(["dni", "okres"])"""),
    CODE("""C = PB["H8"]["chwiejnosc"]; PP = ("2021–2026", "po ETF-ach"); z = lambda v: "za mało dni" if v is None or pd.isna(v) else pl(v, 1, True) + " pkt"
rows = [{"sprawdzenie": w["wariant"]} | {p: z(w[f"różnica, {p}"]) for p in PP} for w in C["warianty"]]
rows += [{"sprawdzenie": n} | {p: z(C[f"{k}, {p}"]) for p in PP} for k, n in (("przy podobnym ryzyku", "próg 8 pkt, dni o podobnym ryzyku burzy"), ("bez 10 dni", "próg 8 pkt, bez 10 dni o największym wpływie"))]
pd.DataFrame(rows).set_index("sprawdzenie").rename_axis("różnica H8: drogie opcje minus pozostałe dni")"""),
    MD("""*Plus: H8 wypada gorzej, gdy opcje są drogie. Druga tabela powstała po obejrzeniu pierwszej.*

**H8 traci przewagę, gdy opcje są drogie, ale to słaby trop.** Odczyt zapisany z góry jest spełniony: różnica jest dodatnia przed ETF-ami i po nich, także bez dowolnego kwartału. Po ETF-ach prawie cały zysk H8 pochodzi z dni bez wysokiej premii. Druga tabela osłabia ten wynik: znika on po usunięciu 10 dni o największym wpływie, a po ETF-ach odwraca się przy progu 12 pkt.

**Nowych danych szybko nie wystarczy.** W symulacji z kawałków historii Bitcoina test „premia a burza” wykrywa efekt tej wielkości w 51% przypadków dopiero po 6 latach. Dla straty H8 po 5 latach jest to 42%."""),
    MD("""## 7. Wnioski

_WNIOSKI_"""),
]


def build(conclusions: str | None = None) -> None:
    if sys.platform == "win32":     # zmq na Windows potrzebuje pętli selector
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
        from src.regimes.conclusions import TEXT
    except ImportError:
        TEXT = None
    build(TEXT)
