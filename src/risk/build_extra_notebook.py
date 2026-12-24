"""Buduje notebook 15: H8 w modelach foundation, napięcie między grupami, drugi model oceniający sygnał.

Wymaga: python -m src.risk.foundation_var (--model chronos, --model timesfm, --evaluate), src.regimes.tension, src.risk.meta_label
Uruchomienie z katalogu głównego repo:
    python -m src.risk.build_extra_notebook
"""
import os

import src.risk.build_council_notebook as B
from src.risk.build_eth_notebook import CELLS as ETH

MD, CODE = B.MD, B.CODE
NB_PATH = os.path.join("notebooks", "praca_15_dodatkowe_pomysly.ipynb")

CELLS = [
    MD("""# Trzy dodatkowe pomysły: modele foundation, napięcie między grupami, ocena sygnału

Trzy pytania z listy pomysłów (`pomysly_i_notatki.md`):

1. **Czy H8 działa w zupełnie innej klasie modeli?** Chronos-2 (Amazon) i TimesFM 3.0 (Google) prognozują VaR i ES raz z nastrojami, raz bez nich.
2. **Czy nietypowy układ nastrojów ostrzega przed ryzykiem?** Sieć uczy się typowego układu 17 miar, nie widząc ceny.
3. **Czy nastroje mówią, kiedy zaufać sygnałowi kupna?** Drugi model ocenia prosty sygnał trendu.

**Status:** analizy eksploracyjne. Test główny każdej z nich zapisano w kodzie przed uruchomieniem (24.12.2026): `src/risk/foundation_var.py`, `src/regimes/tension.py`, `src/risk/meta_label.py`."""),
    CODE(ETH[1]["source"].split("ER = json.load")[0] + """fmt = lambda t, p="p_jednostronne", z="zmiana_pct": [f"{a:+.2f}% (p {b:.3f})" for a, b in zip(t[z], t[p])]
""" + "pl_num" + ETH[1]["source"].split("pl_num", 1)[1]),
    MD("""## 1. H8 w modelach foundation

Oba modele wytrenowano na tysiącach cudzych szeregów. Nie uczymy ich na naszych danych: dostają tylko historię (do 1024 dni) i zwracają rozkład zwrotu na jutro. Trzy zestawy wejść: sam zwrot, zwrot z rynkiem oraz to samo z nastrojami czterech indeksów. Dane treningowe TimesFM 3.0 kończą się w XI 2023, więc okresu po ETF-ach nie mógł widzieć.

**Test główny:** średnia obu modeli z nastrojami przeciw średniej bez nastrojów, po 11.01.2024. Ujemna zmiana oznacza lepszą prognozę."""),
    CODE("""FV = json.load(open(f"{R}/foundation_var.json", encoding="utf-8")); T = pd.DataFrame(FV["tests"]); T["wynik"] = fmt(T)
N = ["Średnia obu", "Chronos-2", "TimesFM 3.0"]
g = T[(T["okres"] == "po ETF") & T["model"].isin([f"{n}: nastroje" for n in N]) & T["odniesienie"].isin([f"{n}: rynek" for n in N])].set_index("model").loc[[f"{n}: nastroje" for n in N]]
fig, ax = plt.subplots(figsize=(9.5, 2.7)); forest(ax, g, ["Średnia obu (test główny)", "Chronos-2", "TimesFM 3.0"], "Co dają nastroje w modelach foundation, po ETF-ach (95% przedział)")
ax.set_xlabel("zmiana straty po dodaniu nastrojów (%), w lewo = nastroje pomagają"); fig.tight_layout(); plt.show()
order = list(dict.fromkeys(T["okres"]))
print("Zmiana łącznej straty VaR–ES (p jednostronne):")
display(T.pivot_table(index=["model", "odniesienie"], columns="okres", values="wynik", aggfunc="first", sort=False)[order])
print("Odsetek przekroczeń VaR po ETF-ach (%):")
pd.DataFrame(FV["kalibracja"]).query("okres == 'po ETF'").pivot(index="model", columns="poziom", values="przekroczenia_pct").round(1).rename(columns=lambda c: f"cel {100 * c:g}%")"""),
    MD("""## 2. Napięcie między grupami bez patrzenia na cenę

Autoenkoder (mała sieć) uczy się odtwarzać 17 miar nastrojów. Im gorzej odtwarza dany dzień, tym bardziej nietypowy układ grup. Ceny ani zmienności nie widzi. **Test główny:** czy ogon VaR/ES zależny od tej nietypowości jest lepszy niż HAR + rynek, po ETF-ach."""),
    CODE("""TN = json.load(open("data/processed/regimes/tension.json", encoding="utf-8")); t = pd.DataFrame(TN["tests"]); t["wynik"] = fmt(t)
S = pd.read_parquet("data/processed/regimes/tension.parquet").set_index("date")["nietypowosc"]; m = S.rolling(30).mean()
fig, ax = plt.subplots(figsize=(11, 3.3)); ax.plot(m.index, m, color=BLUE, lw=1.8)
for d, l in [("2022-05-09", "LUNA"), ("2022-11-08", "FTX"), ("2024-01-11", "start ETF-ów")]:
    d = pd.Timestamp(d); ax.axvline(d, color=INK2, lw=0.8, ls=":"); ax.text(d, 3.05, " " + l, color=INK2, fontsize=9, va="top")
ax.set_ylim(None, 3.1); ax.set_title("Nietypowość układu nastrojów (średnia z 30 dni; wyżej = dziwniejszy układ)"); ax.set_ylabel("odchylenia od typowego"); fig.tight_layout(); plt.show()
display(t.pivot_table(index=["model", "odniesienie"], columns="okres", values="wynik", aggfunc="first", sort=False)[list(dict.fromkeys(t["okres"]))])
print("Cztery typowe układy rynku (opis całej próby; indeksy w odchyleniach standardowych):")
u = pd.DataFrame(TN["uklady"]).set_index("uklad"); u.columns = ["% dni", "średnia długość (dni)", "tłum", "wieloryby", "instytucje", "rozrzut", "zmienność jutro (%)", "5% najgorszych (%)", "przekroczenia VaR 5% (%)", "dni z VaR"]; u.round(2)"""),
    MD("""## 3. Kiedy zaufać sygnałowi kupna?

Sygnał bazowy: kupuj, jeśli BTC wzrósł przez ostatnie 30 dni. Drugi model (logit) nie zgaduje kierunku, tylko ocenia, czy sygnał się sprawdzi: czy cena w ciągu 7 dni najpierw dotknie progu zysku, czy progu straty. Od tej oceny zależy wielkość pozycji (0, 25, 50 lub 100%). **Test główny:** czy to lepsze niż ten sam sygnał ze stałą pozycją o takiej samej średniej wielkości, po kosztach."""),
    CODE("""ML = json.load(open(f"{R}/meta_label.json", encoding="utf-8")); t = pd.DataFrame(ML["tests"]); s = pd.DataFrame(ML["strategie"])
t["różnica rocznie (pkt %)"] = [f"{a:+.1f} (p {b:.2f})" for a, b in zip(t["roznica_pct_rocznie"], t["p_jednostronne"])]
display(t.pivot_table(index=["a", "b"], columns="okres", values="różnica rocznie (pkt %)", aggfunc="first", sort=False))
A = pd.DataFrame({(o, k): f"{v['AUC']:.2f} ({v['przedzial'][0]:.2f}–{v['przedzial'][1]:.2f})" for o, d in ML["auc"].items() for k, v in d.items() if k != "roznica"}, index=["AUC (95% przedział)"]); display(A)
print(f"Sygnał sprawdził się w {100 * ML['udzial_trafien']:.0f}% z {ML['dni_z_sygnalem']} dni; AUC 0,5 = zgadywanie")
s[s["okres"] == "2021–2026"].drop(columns="okres").set_index("strategia").rename(columns={"srednia_pozycja": "średnia pozycja", "zwrot_roczny_pct": "zwrot roczny (%)", "sharpe": "Sharpe", "max_obsuniecie_pct": "maks. obsunięcie (%)"}).round(2)"""),
    MD("## 4. Wnioski\n\n_WNIOSKI_"),
]

if __name__ == "__main__":
    from src.risk.extra_conclusions import TEXT
    B.CELLS, B.NB_PATH = CELLS, NB_PATH
    B.build(TEXT)
