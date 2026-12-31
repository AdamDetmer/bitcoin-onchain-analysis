"""Buduje notebook 08: H7 - powiązania BTC z rynkami tradycyjnymi, niepewnością i zdarzeniami makro.

Wymaga: python -m src.macro.run (oraz wyników src.regimes.run - reżimy tygodniowe)
Uruchomienie z katalogu głównego repo:
    python -m src.macro.build_notebook
"""
import asyncio
import os
import sys

import nbformat as nbf
from nbclient import NotebookClient
from nbconvert import HTMLExporter

NB_PATH = os.path.join("notebooks", "praca_08_makro_niepewnosc.ipynb")
MD, CODE = nbf.v4.new_markdown_cell, nbf.v4.new_code_cell

CELLS = [
    MD("""# H7: Bitcoin a rynki tradycyjne, niepewność i zdarzenia makro

**Hipoteza H7:** powiązania BTC z rynkami tradycyjnymi zależą od reżimu. Zgodnie z ustaleniem z promotorem sprawdzamy szerzej, czy i jak BTC jest związany z **S&P 500, Nasdaq, VIX, MOVE, dolarem, złotem, ropą, rentownościami, akcjami COIN i MSTR**, z **indeksami niepewności** (EPU, GPR, UCRY, ICEA, TEU) i z **publikacjami danych makro** — oraz czy te informacje poprawiają prognozy ryzyka (H8).

**Synchronizacja cen.** Dzienna cena BTC w panelu to zamknięcie o 00:00 UTC, a giełdy w USA zamykają się o 16:00 czasu nowojorskiego. Korelacja zwrotów z różnych godzin jest zaniżona, dlatego cenę BTC bierzemy z 5-minutowych świec Binance **dokładnie o 16:00 ET** w dni sesji (od 08.2017) i liczymy zwroty z sesji na sesję. Zwroty tygodniowe służą jako test odporności.

**Reżimy** pochodzą z tygodniowego modelu Markowa na zmienności (notebook 03): spokojny i burzliwy. Prawdopodobieństwa są wygładzone na całej próbie, więc służą do opisu zależności, nie do prognoz.

Kod: `src/macro/` (dane: `data.py`, przepływ szoków: `spillover.py`, obliczenia: `run.py`). Śróddzienne reakcje na publikacje (5-minutowe świece) — osobny notebook o zdarzeniach (H3)."""),
    CODE("""import os
from pathlib import Path
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from statsmodels.regression.linear_model import OLS
from statsmodels.tools.tools import add_constant
import warnings
warnings.filterwarnings("ignore")

root = Path.cwd()
while not (root / "src").exists() and root != root.parent:
    root = root.parent
os.chdir(root)

from src.macro.data import daily_frame, weekly_frame, regime_by_day, uncertainty_frame
from src.macro.spillover import gfevd, spillover_table

BLUE, ORANGE, AQUA, RED, YELLOW, PURPLE = "#2a78d6", "#eb6834", "#1baf7a", "#c8384a", "#e7b13c", "#7d5ba6"
INK, INK2, GRID, MUTED = "#0b0b0b", "#52514e", "#e1e0d9", "#9b9a93"
plt.rcParams.update({
    "figure.dpi": 110, "figure.facecolor": "#fcfcfb", "axes.facecolor": "#fcfcfb",
    "axes.edgecolor": "#c3c2b7", "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
    "axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 11, "axes.titleweight": "bold",
    "axes.titlelocation": "left", "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "font.size": 9.5, "lines.linewidth": 1.1, "legend.frameon": False, "axes.axisbelow": True,
})
pd.set_option("display.float_format", lambda v: f"{v:,.3f}")
OUT = "data/processed/macro"
ETF = pd.Timestamp("2024-01-11")
D = daily_frame()
REG = regime_by_day(D.index)
OTHERS = [c for c in D if c != "BTC"]
def years(ax):
    ax.xaxis.set_major_locator(mdates.YearLocator()); ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
print(f"Dni sesji: {len(D)} ({D.index.min():%d.%m.%Y} – {D.index.max():%d.%m.%Y}); tygodnie burzliwe: {100 * REG.mean():.0f}% dni")"""),
    MD("""## 1. Korelacje BTC z innymi rynkami

Korelacje dziennych (zsynchronizowanych) zwrotów w podokresach i w reżimach."""),
    CODE("""def corr_with_btc(df):
    return df[OTHERS].corrwith(df["BTC"])
tab = pd.DataFrame({
    "cały okres": corr_with_btc(D),
    "2018–2019": corr_with_btc(D.loc["2018":"2019"]),
    "2020–2021": corr_with_btc(D.loc["2020":"2021"]),
    "2022 – 01.2024": corr_with_btc(D.loc["2022":ETF - pd.Timedelta(days=1)]),
    "po ETF": corr_with_btc(D.loc[ETF:]),
    "reżim spokojny": corr_with_btc(D[REG == 0]),
    "reżim burzliwy": corr_with_btc(D[REG == 1]),
    "tygodniowo": corr_with_btc(weekly_frame(D)),
})
tab.round(2)"""),
    CODE("""fig, axes = plt.subplots(2, 1, figsize=(11, 6.5), sharex=True)
for ax, group in zip(axes, [[("S&P 500", BLUE), ("złoto", YELLOW), ("dolar (DXY)", AQUA), ("VIX", RED)],
                            [("MSTR", PURPLE), ("COIN", ORANGE), ("Nasdaq", INK2)]]):
    for name, c in group:
        ax.plot(D.index, D["BTC"].rolling(90, min_periods=60).corr(D[name]), color=c, label=name)
    ax.axhline(0, color="#c3c2b7", lw=0.8); ax.axvline(ETF, color=INK2, lw=0.8, ls=":")
    ax.legend(loc="upper left", ncol=4, fontsize=8)
    wk = pd.read_parquet("data/processed/regimes/weekly_regimes.parquet")["k2_r1"]
    for d0, on in (wk.loc["2017-08":] > 0.5).items():
        if on: ax.axvspan(d0 - pd.Timedelta(days=6), d0, color=RED, alpha=0.06, lw=0)
axes[0].set_title("Krocząca korelacja z BTC (90 sesji); tło = reżim burzliwy, kropkowana = start ETF")
axes[1].set_title("Krocząca korelacja z BTC (90 sesji): spółki kryptowalutowe i Nasdaq")
years(axes[1]); fig.tight_layout(); plt.show()"""),
    MD("""**Jak czytać:** linia to korelacja zwrotów BTC z danym rynkiem w ostatnich 90 sesjach. Do 2019 r. BTC był praktycznie niezależny od akcji. W marcu 2020 r. (krach pandemiczny) korelacja z S&P 500 i Nasdaq skacze, w 2022 r. sięga ok. 0,65, w 2023 r. spada prawie do zera, a od połowy 2024 r., po wejściu ETF-ów, stabilizuje się na ok. 0,5. Korelacja z VIX jest ujemna — BTC zachowuje się jak aktywo ryzykowne. Ze złotem przez większość okresu związek jest słaby; wyjątek to koniec 2026 r., gdy korelacja rośnie do ok. 0,5. Spółki kryptowalutowe (MSTR, COIN) są z BTC związane najsilniej (0,7–0,9).

### Czy w krachach Bitcoin spada razem z giełdą?

Zwykła korelacja miesza dni spokojne ze skrajnymi. Dlatego liczymy, jak często BTC miał dzień z najgorszych 10% swoich dni wtedy, gdy S&P 500 miał dzień z najgorszych 10% swoich. Gdyby rynki były niezależne, byłoby to 10%. Kreska to 90-procentowy przedział (losowanie bloków po 10 sesji). Znacznik × pokazuje, ile dałaby sama zwykła korelacja (rozkład normalny). To opis bez testu istotności (`src/macro/tail_dependence.py`)."""),
    CODE("""import json
TD = json.load(open(f"{OUT}/tail_dependence.json", encoding="utf-8")); g = pd.DataFrame(TD["ogony"]).query("q == 0.1")
fig, axs = plt.subplots(1, 2, figsize=(11, 3.6), sharey=True)
for ax, (rynek, w) in zip(axs, g.groupby("rynek", sort=False)):
    for d, (ogon, c) in zip((-0.13, 0.13), (("dolny", RED), ("górny", BLUE))):
        t = w[w["ogon"] == ogon]; x = np.arange(len(t)) + d
        ax.errorbar(x, 100 * t["udzial"], yerr=[100 * (t["udzial"] - t["od"]), 100 * (t["do"] - t["udzial"])], fmt="o", ms=8, color=c, elinewidth=2, label="oba w dół" if ogon == "dolny" else "oba w górę")
        ax.scatter(x, 100 * t["przy_rozkladzie_normalnym"], marker="x", s=45, color=INK, zorder=4, label="z samej korelacji" if ogon == "górny" else None)
    ax.axhline(10, color=INK2, lw=0.9, ls=":"); ax.set_xticks(range(3), ["2017–2019", "2020 – 10.01.2024", "po ETF-ach"]); ax.set_xlim(-0.5, 2.5); ax.set_ylim(0, 50); ax.grid(axis="x", visible=False); ax.set_title(f"BTC i {rynek}")
axs[0].set_ylabel("wspólne skrajne dni (%)"); axs[0].legend(loc="upper left", fontsize=8.5); axs[1].text(2.48, 8.6, "brak związku", fontsize=8.5, color=INK2, ha="right", va="top"); fig.tight_layout(); plt.show()
W = pd.DataFrame(TD["najgorsze_10"]).set_index(["rynek", "okres"])[["sredni_spadek_rynku_pct", "sredni_zwrot_btc_pct", "btc_tez_spadl"]]; W.columns = ["średni zwrot rynku (%)", "średni zwrot BTC (%)", "BTC też spadł (z 10)"]
print("10 najgorszych sesji rynku w każdym okresie:"); W.round(1)"""),
    MD("""**Jak czytać:** wspólnych skrajnych spadków BTC i S&P 500 jest z okresu na okres coraz więcej: 17%, potem 25%, a po ETF-ach 35%. Większość tego wzrostu tłumaczy sama wyższa korelacja (znacznik ×). Po ETF-ach zostaje nadwyżka ok. 6 pkt proc. (przedział 2–17), czyli w krachach związek może być nieco mocniejszy niż zwykle. To wskazówka, a nie dowód, bo sprawdzamy tu 24 przekroje naraz. W 10 najgorszych sesjach giełdy po ETF-ach BTC spadł 9 razy, średnio o 5,8%.

## 2. Czy związek z akcjami zależy od reżimu? (test H7)

Regresja dziennego zwrotu BTC na zwrocie S&P 500 z interakcjami: reżim burzliwy, okres od 2020 r. i okres po ETF-ach. Interakcje okresów są potrzebne, bo reżimy burzliwe były częstsze w latach 2018–2022, gdy korelacja była ogólnie niższa — bez nich efekt reżimu mieszałby się z upływem czasu. Błędy standardowe HAC (Newey-West)."""),
    CODE("""def beta_reg(df, reg, freq_lags=5):
    x = pd.DataFrame({"S&P 500": df["S&P 500"]})
    x["× burzliwy"] = df["S&P 500"] * reg
    x["burzliwy"] = reg
    post20 = (df.index >= "2020-01-01").astype(float)
    postetf = (df.index >= ETF).astype(float)
    x["× od 2020"] = df["S&P 500"] * post20
    x["× po ETF"] = df["S&P 500"] * postetf
    d = pd.concat([df["BTC"], x], axis=1).dropna()
    r = OLS(d["BTC"], add_constant(d.drop(columns="BTC"))).fit(cov_type="HAC", cov_kwds={"maxlags": freq_lags})
    return pd.DataFrame({"beta": r.params, "t": r.tvalues, "p": r.pvalues}).drop(index="const")
print("Dziennie (zsynchronizowane zwroty):"); display(beta_reg(D, REG))
W = weekly_frame(D)
regw = REG.resample("W-FRI").mean().round().reindex(W.index)
print("Tygodniowo:"); display(beta_reg(W, regw, freq_lags=4))"""),
    MD("""## 3. Przepływ szoków między rynkami (Diebold i Yilmaz, 2012)

Model VAR(2) na dziennych zwrotach i uogólniona dekompozycja wariancji błędu prognozy na 10 dni: jaka część niepewności prognozy każdego rynku pochodzi z szoków na innych rynkach. „Do” = ile rynek przyjmuje od innych, „od” = ile przekazuje innym, „netto” = od − do (dodatnie = rynek nadaje szoki)."""),
    CODE("""NET = ["BTC", "S&P 500", "złoto", "dolar (DXY)", "rentowność 10Y", "ropa WTI", "VIX"]
rows = {}
for name, d in {"cały okres": D, "przed ETF": D.loc[:ETF - pd.Timedelta(days=1)], "po ETF": D.loc[ETF:]}.items():
    t = spillover_table(gfevd(d[NET].dropna(), lags=2, horizon=10))
    rows[name] = pd.DataFrame({"do (przyjmuje)": t["do"], "od (nadaje)": t["od"], "netto": t["netto"]})
    print(f"{name}: całkowity indeks przepływu szoków = {t['total']:.1f}%")
pd.concat(rows, axis=1).round(1)"""),
    CODE("""SR = pd.read_parquet(f"{OUT}/spillover_returns.parquet")
SV = pd.read_parquet(f"{OUT}/spillover_iv.parquet")
fig, axes = plt.subplots(2, 1, figsize=(11, 6), sharex=True)
axes[0].plot(SR.index, SR["całkowity"], color=INK, label="całkowity (wszystkie rynki)")
axes[0].plot(SR.index, SR["do BTC"], color=BLUE, label="do BTC (BTC przyjmuje)")
axes[0].plot(SR.index, SR["od BTC"], color=ORANGE, label="od BTC (BTC nadaje)")
axes[0].set_title("Sieć zwrotów: kroczący indeks przepływu szoków (okno 250 sesji, %)"); axes[0].legend(loc="upper left", ncol=3, fontsize=8)
axes[1].plot(SV.index, SV["całkowity"], color=INK, label="całkowity")
axes[1].plot(SV.index, SV["do BTC (DVOL)"], color=BLUE, label="do DVOL BTC")
axes[1].plot(SV.index, SV["od BTC (DVOL)"], color=ORANGE, label="od DVOL BTC")
axes[1].set_title("Sieć zmienności implikowanej (DVOL BTC, VIX, MOVE): kroczący indeks (%)"); axes[1].legend(loc="upper left", ncol=3, fontsize=8)
for ax in axes: ax.axvline(ETF, color=INK2, lw=0.8, ls=":")
years(axes[1]); fig.tight_layout(); plt.show()
print("Średnio w reżimach (sieć zwrotów):")
regw2 = REG.reindex(SR.index)
display(SR.groupby(regw2.map({0.0: "spokojny", 1.0: "burzliwy"})).mean().round(1))"""),
    MD("""## 4. Niepewność a przyszła zmienność BTC

Czy podwyższona niepewność dziś zapowiada wyższą zmienność BTC w kolejnych 7 i 30 dniach — ponad bieżącą zmiennością (kontrola jak w modelu HAR) i ponad niezgodą trzech grup (notebook 02)? Miary niepewności są standaryzowane względem poprzednich 365 dni (bez zaglądania w przyszłość); błędy HAC."""),
    CODE("""from src.divergence.index import build_index, future_targets
panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
U = uncertainty_frame(panel)
idx = build_index(panel).set_index("date")
CTRL = ["rv_d", "rv_w", "rv_m", "ret_past30"]
rows = []
for h in (7, 30):
    t = future_targets(panel, horizon=h).set_index("date")
    base = t.join(idx["div_rozrzut"]).loc["2018-02-01":]
    for u in U.columns:
        d = base.join(U[u]).dropna(subset=[f"rv_fwd{h}", u] + CTRL)
        for with_div in (False, True):
            cols = [u] + CTRL + (["div_rozrzut"] if with_div else [])
            dd = d.dropna(subset=cols)
            X = dd[cols].copy(); X[u] = (X[u] - X[u].mean()) / X[u].std()
            if with_div: X["div_rozrzut"] = (X["div_rozrzut"] - X["div_rozrzut"].mean()) / X["div_rozrzut"].std()
            r = OLS(dd[f"rv_fwd{h}"], add_constant(X)).fit(cov_type="HAC", cov_kwds={"maxlags": h})
            rows.append({"miara": u, "horyzont": f"{h} d.", "kontrola rozrzutu": "tak" if with_div else "nie",
                         "beta": r.params[u], "t": r.tvalues[u], "od": f"{dd.index.min():%Y-%m}", "do": f"{dd.index.max():%Y-%m}"})
R = pd.DataFrame(rows)
R.pivot_table(index="miara", columns=["horyzont", "kontrola rozrzutu"], values="t").round(2)"""),
    MD("""**Jak czytać:** liczby to statystyki t dla miary niepewności w regresji przyszłej zmienności BTC (|t| > 2 ≈ istotne). „Kontrola rozrzutu” = czy miara działa także ponad niezgodą trzech grup uczestników rynku.

## 5. Niepewność a przejścia między reżimami

Jak w H5 (notebook 03): dzienny MS(2)-GARCH-t, w którym szansa pozostania w reżimie zależy od zmiennej z dnia poprzedniego; test ilorazu wiarygodności wobec przejść stałych. Ostatni wiersz: czy niezgoda grup zmienia przejścia także ponad globalnym strachem (VIX)."""),
    CODE("""pd.read_csv(f"{OUT}/tvtp_uncertainty.csv").set_index(["zmienna", "kontrole"]).round(3)"""),
    MD("""## 6. Dni publikacji danych makro (ujęcie dzienne)

Średnia zmienność zrealizowana BTC i bezwzględny zwrot w dni publikacji CPI, NFP, PKB, PCE i decyzji FOMC wobec pozostałych dni roboczych (regresja z kontrolą dnia tygodnia, błędy HAC). Reakcje w minutach po publikacji — notebook o zdarzeniach (H3)."""),
    CODE("""p = panel.set_index("date")
fomc = pd.read_parquet("data/raw/text/fomc_statements.parquet").loc[lambda d: ~d["unscheduled"], "date"]          # planowe decyzje
cal = pd.DataFrame({"CPI": p["release_cpi"], "NFP": p["release_nfp"], "PKB": p["release_gdp"], "PCE": p["release_pce"]}).fillna(0)
cal["FOMC"] = p.index.isin(pd.to_datetime(fomc).dt.normalize()).astype(float)
y = pd.DataFrame({"log RV": np.log(p["rv"]), "|zwrot| (%)": 100 * p["log_return"].abs()})
d = y.join(cal).loc["2018-02-01":]
d = d[d.index.dayofweek < 5].dropna()
dow = pd.get_dummies(d.index.dayofweek, prefix="dzien", drop_first=True).set_index(d.index).astype(float)
rows = []
for target in y.columns:
    X = add_constant(pd.concat([d[cal.columns], dow], axis=1))
    r = OLS(d[target], X).fit(cov_type="HAC", cov_kwds={"maxlags": 5})
    for c in cal.columns:
        rows.append({"cel": target, "publikacja": c, "dni": int(d[c].sum()), "efekt": r.params[c], "t": r.tvalues[c]})
out = pd.DataFrame(rows)
out["efekt"] = np.where(out["cel"] == "log RV", 100 * (np.exp(out["efekt"]) - 1), out["efekt"])
print("Efekt: dla log RV — zmiana zmienności w % względem zwykłego dnia; dla |zwrot| — w punktach procentowych.")
out.pivot_table(index="publikacja", columns="cel", values=["efekt", "t"]).round(2)"""),
    MD("""## 7. Czy makro poprawia prognozę ryzyka? (związek z H8)

Model liniowy z turnieju (HAR + rynek + warstwy) z dodatkową grupą zmiennych makro i bez niej; uczenie raz do 12.2024 (A) i co miesiąc (B), test 2025–2026, test Clarka-Westa (dla modeli zagnieżdżonych). Grupa makro: MOVE, EPU, GPR, spread Baa, krzywa 10Y-2Y, zwrot złota z 30 dni, krocząca korelacja BTC z S&P 500 i przepływ szoków do BTC. Osobno wariant z samym spreadem Baa."""),
    CODE("""H = pd.read_csv(f"{OUT}/h8_macro.csv")
H["wynik"] = H.apply(lambda x: f"{x['zmiana QLIKE (%)']:+.1f}% (CW p {x['p Clark-West']:.3f})", axis=1)
display(H.pivot_table(index=["wariant", "scenariusz"], columns="h", values="wynik", aggfunc="first"))
co = pd.read_csv(f"{OUT}/h8_macro_coef.csv", index_col=0)["coef"]
print("Współczynniki zmiennych makro w modelu z pełną grupą (uczenie do 12.2024, h = 30, zmienne standaryzowane):")
co[[c for c in co.index if c.startswith("mk_")]].round(3)"""),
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
        from src.macro.conclusions import TEXT
    except ImportError:
        TEXT = None
    build(TEXT)
