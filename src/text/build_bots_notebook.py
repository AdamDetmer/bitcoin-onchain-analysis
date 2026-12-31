"""Buduje notebook 06: filtr botów w korpusach postów i jego wpływ na sentyment.

Wymaga: python -m src.text.bots oraz python -m src.sentiment.nlp score/combined (z --bot-filter i bez)
Uruchomienie z katalogu głównego repo:
    python -m src.text.build_bots_notebook
"""
import asyncio
import os
import sys

import nbformat as nbf
from nbclient import NotebookClient
from nbconvert import HTMLExporter

NB_PATH = os.path.join("notebooks", "praca_06_filtr_botow.ipynb")
MD, CODE = nbf.v4.new_markdown_cell, nbf.v4.new_code_cell

CELLS = [
    MD("""# Filtr botów w korpusach postów

**Po co.** Sentyment „tłumu” liczymy z postów na Twitterze, Bluesky i Reddicie. Część z nich publikują automaty: notowania cen co kilka minut, agregatory newsów, spam kopiuj-wklej. Takie posty nie wyrażają nastroju ludzi, a jeśli jest ich dużo, indeks sentymentu mierzy w dużej części ruchy ceny opisane przez boty. Literatura wskazuje, że w krypto-Twitterze udział botów jest wyjątkowo wysoki (np. Kraaijeveld i De Smedt, 2020; Nizzoli i in., 2020).

**Jak.** Nie mamy etykiet „bot / człowiek”, więc stosujemy jawne reguły na poziomie konta (`src/text/bots.py`):

| reguła | opis |
|---|---|
| nazwa | nazwa kończy się na „bot” / zawiera „_bot” albo konto techniczne (AutoModerator i in.); bez „robot” |
| wolumen | w jakimś dniu min. 50 postów (Reddit: 20) albo średnio min. 20 na aktywny dzień przy min. 50 postach |
| szablon | min. połowa postów to powtórzenia własnego szablonu (ten sam tekst po zamianie liczb i adresów) |
| notowania | min. 60% postów to notowania cen i min. 30% to szablon |
| kanał notowań | min. 300 postów, w tym min. 45% z notowaniami cen |
| linki | min. 300 postów, w tym min. 90% z linkiem (agregatory) |
| całodobowo | min. 100 postów prawie równo we wszystkich godzinach doby, min. 5 dziennie |
| regularność | min. 50 odstępów między postami o bardzo małej zmienności (publikacja „co X minut”) |

Dodatkowo odrzucamy pojedyncze posty z **kampanii**: ten sam szablon w danym miesiącu od min. 5 różnych kont i min. 10 razy (bez retweetów). Sentyment liczymy ponownie tylko z pozostałych postów — filtr działa **przed** losowaniem 3000 tekstów dziennie, więc boty nie zajmują miejsca w próbie.

Przy okazji naprawiony został błąd w danych Bluesky: 28% postów nie miało daty (zły format przy wczytywaniu), więc nie trafiały do sentymentu. Daty odzyskaliśmy z identyfikatora posta (TID koduje czas utworzenia; zgodność z zapisaną datą: mediana 0,09 s)."""),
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
pd.set_option("display.max_colwidth", 120)
B = "data/processed/bots"
SNT = "data/raw/sentiment/zamrozone_praca"                    # ton postów w wersji, na której liczono pracę (do 21.12.2026)
SNT = SNT if Path(SNT).exists() else "data/raw/sentiment"
NAMES = {"tweets": "Tweety (2012–2019, 2021–2023)", "bluesky": "Bluesky (2023–2026)", "reddit": "Reddit"}
COL = {"tweets": BLUE, "bluesky": AQUA, "reddit": ORANGE}"""),
    MD("""## 1. Skala zjawiska"""),
    CODE("""S = pd.read_csv(f"{B}/summary.csv").set_index("korpus")
S.index = S.index.map(NAMES)
S["boty (% kont)"] = 100 * S["boty"] / S["konta"]
S[["konta", "boty", "boty (% kont)", "posty botów (%)"] + [c for c in S if c.startswith("reguła")]].fillna(0).round(2)"""),
    CODE("""fig, ax = plt.subplots(figsize=(11, 3.2))
for c in ["tweets", "bluesky", "reddit"]:
    m = pd.read_parquet(f"{B}/{c}_monthly.parquet")
    m = m[m["posts"] >= 200]
    m = m.reindex(pd.date_range(m.index.min(), m.index.max(), freq="MS"))     # luki bez linii
    ax.plot(m.index, 100 * m["bot_share"], color=COL[c], label=NAMES[c])
ax.set_ylabel("% postów od botów"); ax.set_ylim(0, 100); ax.legend(loc="upper left", ncol=3)
ax.set_title("Udział postów publikowanych przez konta uznane za boty (miesięcznie, miesiące z min. 200 postów)")
ax.xaxis.set_major_locator(mdates.YearLocator()); ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
fig.tight_layout(); plt.show()"""),
    MD("""**Jak czytać:** wysokość linii to odsetek postów danego miesiąca, które pochodzą od kont uznanych za boty (bez kampanii, które odrzucamy dodatkowo). Na Twitterze w latach 2012–2016 boty publikują ok. 95% postów — zbiór zbierano po hashtagu #bitcoin, który zalewały automatyczne notowania; w latach 2017–2019 udział waha się między ok. 30 a 95% (zmienny skład zbioru), a w 2021–2023 wynosi 25–50%. Na Bluesky udział botów rośnie od kilku procent w 2023 r. do ok. 70% w latach 2025–2026 — platforma „zarasta” automatami, co bez filtra zmieniałoby skład indeksu w czasie. Na Reddicie boty są marginalne (moderacja i zasady subredditów).

## 2. Przykładowe konta

Najaktywniejsze konta uznane za boty i najaktywniejsze konta uznane za ludzi — do ręcznej kontroli reguł. Przypadki graniczne (np. półautomatyczne serwisy z newsami prowadzone przez ludzi) sprawdzimy później etykietami z modelu LLM."""),
    CODE("""for c in ["tweets", "bluesky", "reddit"]:
    A = pd.read_parquet(f"{B}/{c}_accounts.parquet")
    cols = ["account", "n", "max_daily", "share_template", "share_price", "share_url", "reasons"]
    print(f"{NAMES[c]} — najaktywniejsze boty")
    display(A[A["is_bot"]].sort_values("n", ascending=False)[cols].head(8).round(2).style.hide(axis="index"))
    print(f"{NAMES[c]} — najaktywniejsze konta uznane za ludzi")
    display(A[~A["is_bot"]].sort_values("n", ascending=False)[cols[:-1]].head(6).round(2).style.hide(axis="index"))"""),
    MD("""## 3. Sentyment z botami i bez nich

Dzienny sentyment (Twitter-RoBERTa: średnia z p(pozytywny) − p(negatywny)) liczony z wszystkich postów i tylko z postów ludzi."""),
    CODE("""ALL = pd.read_parquet(f"{SNT}/nlp_twitter_daily.parquet").set_index("date")
HUM = pd.read_parquet(f"{SNT}/nlp_twitter_nobots_daily.parquet").set_index("date")
fig, axes = plt.subplots(3, 1, figsize=(11, 7))
rows = []
for ax, c in zip(axes, ["tweets", "bluesky", "reddit"]):
    a, h = ALL.get(f"snt_{c}"), HUM.get(f"snt_{c}")
    if a is None or h is None: continue
    na, nh = ALL[f"snt_n_{c}"], HUM[f"snt_n_{c}"]
    a, h = a.where(na >= 20), h.where(nh >= 20)
    both = pd.concat([a.rename("a"), h.rename("h")], axis=1).dropna()
    rows.append({"korpus": NAMES[c], "dni": len(both), "korelacja dzienna": both.corr().iloc[0, 1],
                 "średni sentyment: wszystkie": both["a"].mean(), "średni sentyment: ludzie": both["h"].mean(),
                 "teksty dziennie: wszystkie": na.mean(), "teksty dziennie: ludzie": nh.mean()})
    ax.plot(a.index, a.rolling(30, min_periods=10).mean(), color=MUTED, label="wszystkie posty")
    ax.plot(h.index, h.rolling(30, min_periods=10).mean(), color=COL[c], label="tylko ludzie")
    ax.axhline(0, color="#c3c2b7", lw=0.8); ax.set_title(f"{NAMES[c]}: sentyment (średnia z 30 dni)"); ax.legend(loc="upper left", ncol=2, fontsize=8)
fig.tight_layout(); plt.show()
pd.DataFrame(rows).set_index("korpus")"""),
    MD("""## 4. Który sentyment lepiej mierzy nastrój rynku?

Ten sam sprawdzian co przy wyborze modelu językowego: korelacja z indeksem Fear & Greed (średnia z 7 dni), ze zwrotem tego samego dnia i ze zwrotem następnego dnia — liczona **na tych samych dniach** dla obu wersji (dni, w których obie mają min. 20 tekstów). Uwaga: Fear & Greed w 15% opiera się na aktywności w mediach społecznościowych (m.in. Twitterze), więc boty mogą mieć wpływ także na niego."""),
    CODE("""panel = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date")
fng = panel["fng_value"].rolling(7, min_periods=4).mean()
ret = panel["log_return"]
rows = []
for c in ["tweets", "bluesky", "reddit"]:
    sa = ALL[f"snt_{c}"].where(ALL[f"snt_n_{c}"] >= 20)
    sh = HUM[f"snt_{c}"].where(HUM[f"snt_n_{c}"] >= 20)
    J = pd.concat({"a": sa, "a7": sa.rolling(7, min_periods=4).mean(), "h": sh, "h7": sh.rolling(7, min_periods=4).mean(),
                   "fng": fng, "r": ret, "r1": ret.shift(-1)}, axis=1).dropna()       # te same dni w obu wersjach
    for label, k in [("wszystkie posty", "a"), ("tylko ludzie", "h")]:
        rows.append({"korpus": NAMES[c], "wersja": label, "dni": len(J), "korelacja z F&G (7 dni)": J[k + "7"].corr(J["fng"]),
                     "ze zwrotem tego dnia": J[k].corr(J["r"]), "ze zwrotem następnego dnia": J[k].corr(J["r1"])})
pd.DataFrame(rows).set_index(["korpus", "wersja"])"""),
    CODE("""C_ALL = pd.read_parquet(f"{SNT}/nlp_daily.parquet").set_index("date")
C_HUM = pd.read_parquet(f"{SNT}/nlp_daily_nobots.parquet").set_index("date")
d = pd.concat([C_ALL["snt_social"].rename("wszystkie posty"), C_HUM["snt_social"].rename("tylko ludzie"),
               fng.rename("F&G (7 dni)")], axis=1)
dc = d.dropna()
print(f"Te same dni ({len(dc)}): korelacja z F&G — wszystkie posty {dc.corr().iloc[0, 2]:.3f}, tylko ludzie {dc.corr().iloc[1, 2]:.3f}")
print("Wspólny indeks postów snt_social (wchodzi do warstwy tłumu): korelacje")
display(d.corr().round(3))
print("Dni z wartością indeksu:", d[["wszystkie posty", "tylko ludzie"]].notna().sum().to_dict())"""),
    MD("""## 5. Wpływ na modele ryzyka (H8)

Sentyment postów wchodzi do indeksu tłumu, a przez niego do miary niezgody, modeli reżimów, turnieju prognoz i modeli VaR/ES. Cały łańcuch przeliczyliśmy na sentymencie bez botów; poniżej kluczowe wyniki **przed filtrem** (kopia w `data/processed/bots/z_botami/`) i **po filtrze**. Uwaga: obie wersje zawierają też tweety z lat 2021–2023, ocenione przy okazji (częściowo wypełniają lukę w sentymencie postów)."""),
    CODE("""from src.regimes.evaluation import clark_west, diebold_mariano, fz0_loss, qlike
OLD, NEW = "data/processed/bots/z_botami", None
def load(name, old):
    if old:
        return pd.read_parquet(f"{OLD}/{name}") if name.endswith(".parquet") else pd.read_csv(f"{OLD}/{name}")
    base = {"tvtp_tests.csv": "data/processed/regimes", "preds.parquet": "data/processed/forecast", "var_es.parquet": "data/processed/risk"}[name]
    return pd.read_parquet(f"{base}/{name}") if name.endswith(".parquet") else pd.read_csv(f"{base}/{name}")

ETF = pd.Timestamp("2024-01-11")
rows = []
for label, old in [("z botami", True), ("bez botów", False)]:
    T = load("tvtp_tests.csv", old)
    t = T[(T["model"].str.startswith("dzienne")) & (T["zmienna"] == "div_rozrzut") & (T["kontrole"].str.startswith("brak"))].iloc[0]
    P = load("preds.parquet", old)
    P["ql"] = qlike(np.exp(P["y"]), P["pred_var"])
    d = P[(P["scheme"] == "B") & (P["h"] == 30)]
    ql = d.pivot(index="date", columns="model", values="ql"); pl_ = d.pivot(index="date", columns="model", values="pred_log")
    yy = d.groupby("date")["y"].first()
    cw = clark_west(yy, pl_["HAR + rynek"], pl_["HAR + rynek + warstwy"], lags=30)["p"]
    V = load("var_es.parquet", old)
    V = V[V["date"] >= ETF]
    L = {m: fz0_loss(g.set_index("date")["r"], g.set_index("date")["VaR0.05"], g.set_index("date")["ES0.05"], 0.05) for m, g in V.groupby("model")}
    a_, b_ = L["MS(2)-GARCH-t + rozrzut (TVTP)"], L["MS(2)-GARCH-t"]
    c_, d_ = L["HAR + rynek + warstwy, ogon zależny od niezgody"], L["HAR + rynek"]
    rows.append({"wersja": label,
                 "H5: niezgoda w przejściach, p (LR)": t["p"],
                 "turniej 30 dni: warstwy vs rynek, zmiana QLIKE (%)": 100 * (ql["HAR + rynek + warstwy"].mean() / ql["HAR + rynek"].mean() - 1),
                 "turniej 30 dni: p Clark-West": cw,
                 "H8 po ETF, 5%: TVTP vs MS, zmiana FZ0 (%)": 100 * (a_.mean() / b_.mean() - 1),
                 "p (DM)": diebold_mariano(a_, b_)["p"],
                 "H8 po ETF, 5%: ogon z niezgodą vs rynek (%)": 100 * (c_.mean() / d_.mean() - 1),
                 "p (DM) ": diebold_mariano(c_, d_)["p"]})
pd.DataFrame(rows).set_index("wersja").T.round(3)"""),
    MD("""## 6. Wnioski

_WNIOSKI_"""),
]


def build(conclusions: str | None = None) -> None:
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    nb = nbf.v4.new_notebook()
    cells = [c.copy() for c in CELLS]
    if conclusions:
        cells[-1] = MD("## 5. Wnioski\n\n" + conclusions)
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
        from src.text.bots_conclusions import TEXT
    except ImportError:
        TEXT = None
    build(TEXT)
