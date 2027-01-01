"""Buduje notebook 17: druga lista pomysłów (opcje z poglądem, dźwignia, zakup opcji put, Solana, pułapki oceny, LLM czytający wiadomości).

Wymaga: src.risk.entropy_pooling, put_hedge, leverage, sol_replication --placebo 200, leakage_ablation, src.meta_risk.llm_direction
Uruchomienie z katalogu głównego repo:
    python -m src.risk.build_second_list_notebook
"""
import os

import src.risk.build_council_notebook as B
import src.risk.build_eth_notebook as E

MD, CODE = B.MD, B.CODE
NB_PATH = os.path.join("notebooks", "praca_17_druga_lista.ipynb")

CELLS = [
    MD("""# Druga lista pomysłów

Sześć prób z pliku `pomysly_i_notatki_2.md`, policzonych 24–25.12.2026 (oraz jedna z trzeciej listy, sekcja 8):

1. Czy wiek monet i premia Coinbase poprawiają prognozę ryzyka, którą daje rynek opcji?
2. Czy alarm H8 pomaga zdecydować, kiedy kupić opcję put?
3. Czy dźwignia na rynku mówi o ryzyku coś, czego nie mówi H8?
4. Czy niezgoda grup zmierzona na Bitcoinie ostrzega przed ryzykiem Solany?
5. Skąd biorą się bardzo wysokie wyniki modeli godzinowych?
6. Czy treść wiadomości, przeczytana przez model językowy, mówi, dokąd ruszy cena?

**Status:** zasady i testy główne zapisano w kodzie przed uruchomieniem. Dodatki powstałe po obejrzeniu wyników są tak oznaczone. Ujemna zmiana straty oznacza lepszą prognozę."""),
    CODE(E.CELLS[1]["source"].split("ER = json.load")[0] + """L = lambda f: json.load(open(f"data/processed/{f}.json", encoding="utf-8"))
pl_num = lambda x, k=1: f"{x:+.{k}f}".replace(".", ",").replace("-", "−")
def forest""" + E.CELLS[1]["source"].split("def forest")[1]),
    MD("""## 1. Rynek opcji poprawiony o dane, których opcje nie widzą

Z cen opcji Deribit odczytujemy rozkład jutrzejszego zwrotu. Potem przesuwamy go tak, by zgadzał się z tym, co zapowiadają wiek wydanych monet (CDD) i premia Coinbase (metoda *entropy pooling*: najmniejsza zmiana rozkładu zgodna z poglądem). **Test główny:** pierwszy wiersz, okres po ETF-ach."""),
    CODE("""T = pd.DataFrame(L("risk/entropy_pooling")["tests"]); g = T[(T["okres"] == "po ETF")].reset_index(drop=True)
TAIL = "HAR + rynek + warstwy, ogon zależny od niezgody"; g["nazwa"] = [f"{m} vs {'H8' if o == TAIL else o}" for m, o in zip(g["model"], g["odniesienie"])]
g = g.iloc[[0, 1, 2, 3, 4, 5, 6, 7]]; fig, ax = plt.subplots(figsize=(10, 4.6)); forest(ax, g, [n + (" (test główny)" if i == 0 else "") for i, n in enumerate(g["nazwa"])], "Po wejściu ETF-ów, 1072 dni (95% przedział)"); ax.set_xlabel("zmiana straty względem podanego odniesienia (%), w lewo = lepiej"); fig.tight_layout(); plt.show()
T["wynik"] = [f"{z:+.2f}% (p {p:.3f})" for z, p in zip(T["zmiana_pct"], T["p_jednostronne"])]; T["odniesienie"] = T["odniesienie"].replace(TAIL, "H8")
T.pivot_table(index=["model", "odniesienie"], columns="okres", values="wynik", aggfunc="first", sort=False)"""),
    MD("""## 2. Kiedy kupić opcję put?

Gdy model ostrzega przed dużym ryzykiem, kupujemy opcję put z ceną wykonania 5% poniżej kursu, na trzy dni, i sprzedajemy ją następnego dnia. Porównujemy alarm H8 z alarmem samego rynku, z kupowaniem codziennie i z niekupowaniem wcale. Równoważnik pewności to roczny zwrot po odjęciu kary za ryzyko. **Test główny:** alarm H8 minus alarm HAR + rynek, po ETF-ach, zwykłe koszty."""),
    CODE("""H = L("risk/put_hedge"); P = pd.DataFrame(H["portfele"]); P["alarm"] = P["alarm"].replace(TAIL, "H8")
P = P[P["koszty_x"] == 1].rename(columns={"dni_ochrony_pct": "dni z opcją (%)", "rownowaznik_pct": "równoważnik pewności (% rocznie)", "zwrot_roczny_pct": "zwrot (% rocznie)", "ES5_pct": "średnia z 5% najgorszych dni (%)", "obsuniecie_pct": "największe obsunięcie (%)"})
t = next(x for x in H["tests"] if x["test"] == "główny"); print(f"Test główny: różnica {pl_num(t['roznica'])} pkt % rocznie, 95% przedział od {pl_num(t['ci95'][0])} do {pl_num(t['ci95'][1])}, p = {t['p_jednostronne']:.2f}, {t['n']} dni")
P.set_index(["okres", "alarm"]).drop(columns=["koszty_x", "n"]).round(1)"""),
    MD("""## 3. Dźwignia rynku

Trzy miary: otwarte pozycje podzielone przez bitcoiny na giełdach, otwarte pozycje podzielone przez obrót i koszt dźwigni (funding ponad stopę SOFR). Każdą dokładamy do H8. **Testy główne:** trzy pierwsze wiersze, z poprawką Holma."""),
    CODE("""Z = L("risk/leverage"); g = pd.DataFrame(Z["tests"]); g["t"] = __import__("scipy.stats").stats.norm.ppf(g["p_jednostronne"])
fig, ax = plt.subplots(figsize=(9.5, 3)); forest(ax, g, list(g["wariant"]), "Po wejściu ETF-ów, 1076 dni (95% przedział)"); ax.set_xlabel("zmiana straty vs H8 (%), w lewo = lepiej"); fig.tight_layout(); plt.show()
print(f"Przejścia reżimów (H5): LR = {Z['h5']['LR']:.2f}, p = {Z['h5']['p']:.2f}"); print("Czy miara zapowiada zmienność w kolejnych 7 dniach, ponad zmienność z przeszłości i opcje:")
pd.DataFrame(Z["zmiennosc_7d"]).set_index("miara")[["beta", "t", "p"]].round(3)"""),
    MD("""## 4. Solana

Własnych danych o wieku monet i opcjach SOL nie ma za darmo, a bez nich H8 nie działa nawet na Bitcoinie (notebook 14). Dlatego pytamy przede wszystkim, czy niezgoda zmierzona na **Bitcoinie** ostrzega przed ryzykiem innej monety. **Testy główne (poprawka Holma na dwa):** A — SOL z nastrojami z BTC od 11.01.2024; B — SOL z własnymi nastrojami od wejścia ETF-ów na SOL (28.10.2025)."""),
    CODE("""S = L("risk/sol_replication"); T = pd.DataFrame(S["tests"]); order = list(dict.fromkeys(T["model"]))
g = T[T["okres"] == "od 11.01.2024"].set_index("model").loc[order]; fig, ax = plt.subplots(figsize=(9.5, 3.6)); forest(ax, g, [o + (" (test A)" if o == order[0] else "") for o in order], f"Od 11.01.2024, {int(g['n'].iloc[0])} dni (95% przedział)"); fig.tight_layout(); plt.show()
T["wynik"] = [f"{z:+.2f}% (p {p:.3f})" for z, p in zip(T["zmiana_pct"], T["p_jednostronne"])]
for r in S["tests"]:
    if r["test"]: print(f"Test {r['test']}: {r['model']}, {r['okres']}: {pl_num(r['zmiana_pct'], 2)}%, p = {r['p_jednostronne']:.3f}, po poprawce Holma {r['p_holm']:.3f}, {r['n']} dni")
if "placebo" in S: print(f"Placebo dla testu A: {S['placebo']['n']} przesunięć nastrojów w czasie, mediana {pl_num(S['placebo']['mediana'], 2)}%, p = {S['placebo']['p']:.3f}")
T.pivot_table(index="model", columns="okres", values="wynik", aggfunc="first", sort=False)"""),
    MD("""## 5. Skąd Sharpe 18? Pułapki oceny modeli godzinowych

W repozytorium jest benchmark drugiego zespołu, w którym XGBoost ma Sharpe 18,84 i 96,67% trafień. Ich kodu nie uruchamialiśmy ani nie zmienialiśmy. Uczymy własny prosty model na własnych danych, oceniamy go według zasad widocznych w ich kodzie, a potem poprawiamy te zasady po jednej. Pięć okien po 4180 godzin. **Test główny:** średni zwrot z transakcji po wszystkich poprawkach (wersja 4)."""),
    CODE("""A = L("risk/leakage_ablation"); V = pd.DataFrame(A["wersje"])
names = {0: "0. dane dzienne z tego samego dnia, próg wybrany na teście", 1: "1. dane dzienne opóźnione o dzień", 2: "2. próg wybrany na walidacji", 3: "3. jedna pozycja naraz", 4: "4. symetryczne zlecenie obronne", 5: "5. Sharpe z dziennych zwrotów"}
t = V.groupby("wersja").agg(AUC=("auc", "mean"), transakcje=("n", "mean"), trafienia=("trafienia", "mean"), sharpe=("sharpe", "median"), sharpe_min=("sharpe", "min"), sharpe_max=("sharpe", "max")); t["trafienia"] *= 100
t.index = [names[i] for i in t.index]; display(t.rename(columns={"transakcje": "transakcje (średnio)", "trafienia": "trafienia (%)", "sharpe": "Sharpe (mediana okien)", "sharpe_min": "najmniejszy", "sharpe_max": "największy"}).round(2))
g = A["test_glowny"]; print(f"Test główny: średnia transakcja {pl_num(g['sredni_zwrot_pct'], 2)}%, p = {g['p_jednostronne']:.2f}, {g['n']} transakcji")
D = pd.DataFrame(A["auc"]).set_index("okno"); cols = ["wynik -> dotknie +1,5%", "ten sam wynik -> dotknie -1,5%"]
fig, ax = plt.subplots(figsize=(9.5, 3.8)); x = np.arange(len(D)); k = A["auc_kierunek"]
ax.plot(x, D[cols[0]], "o-", lw=2, ms=8, color=BLUE, label="czy cena dotknie +1,5%"); ax.plot(x, D[cols[1]], "s--", lw=2, ms=7, color=INK2, label="ten sam wynik: czy dotknie −1,5%"); ax.plot(x, k["okna"], "^:", lw=2, ms=8, color=INK, label="sam kierunek (dodane po wynikach)")
ax.axhline(0.5, color=INK2, lw=0.8, ls=":"); ax.set_xticks(x, D.index); ax.set_ylim(0.42, 0.76); ax.set_ylabel("AUC (0,5 = rzut monetą)"); ax.set_title("Model rozpoznaje dni dużych ruchów, ale nie ich kierunek"); ax.legend(loc="upper left", fontsize=9, frameon=False, ncol=3); fig.tight_layout(); plt.show()
z = A["losowe"]; print(f"AUC samego kierunku: {k['srednia']:.3f} [{k['ci'][0]:.3f}; {k['ci'][1]:.3f}]")
print(f"Sygnał bez wartości (wynik modelu przesunięty losowo w czasie), próg wybrany na teście: Sharpe powyżej 2 w {100 * z['udzial_sharpe_ponad_2']:.0f}% prób, 5% najlepszych prób powyżej {z['sharpe_q95']:.0f}")"""),
    MD("""## 6. Czy treść wiadomości mówi, dokąd ruszy cena?

Qwen3-4B ocenia wiadomości z Telegrama i Bluesky: dobra, zła czy obojętna dla ceny bitcoina. Liczymy tylko wiadomości od 05.2024, bo wcześniejsze model może znać z treningu. **Test główny:** czy ocena zapowiada zwrot w 15 minut po wiadomości, po uwzględnieniu ruchu sprzed niej."""),
    CODE("""N = L("events/llm_direction"); T = pd.DataFrame(N["tests"]); cel = {"w0_15m_ret": "0–15 min po", "pre_15m_ret": "15 min przed", "w15m_1h_ret": "15 min – 1 h po", "w1h_4h_ret": "1–4 h po", "ctrl_w0_15m_ret": "0–15 min, tydzień wcześniej"}
fam = {"btc_news": "Bitcoin i krypto", "macro_news": "makro i polityka", "hack": "włamania", "|wynik| > 0,5": "tylko wyraźne oceny", "placebo: 7 dni wcześniej": "placebo"}
T["nazwa"] = [f"{fam.get(z, z)}: {cel[c]}" for z, c in zip(T["zbior"], T["cel"])]; y = np.arange(len(T))[::-1]
fig, ax = plt.subplots(figsize=(9.5, 4.6)); ax.errorbar(T["beta_pct"], y, xerr=1.96 * (T["beta_pct"] / T["t"]).abs(), fmt="o", ms=7, color=BLUE, elinewidth=2); ax.axvline(0, color=INK2, lw=0.8, ls=":"); ax.set_yticks(y, T["nazwa"]); ax.grid(axis="y", visible=False)
ax.set_xlabel("różnica zwrotu między wiadomością dobrą a obojętną (%)"); ax.set_title("Związek oceny LLM ze zwrotem bitcoina (95% przedział)"); fig.tight_layout(); plt.show()
print("Średnie zwroty (%) według oceny:"); display(pd.DataFrame(N["srednie_pct"]).T.rename(columns=cel).assign(liczba=pd.Series(N["liczba"])).round(3)); T[["nazwa", "test", "beta_pct", "t", "p_jednostronne", "n"]].set_index("nazwa").round(4)"""),
    MD("""## 7. Kto podaje wiadomość pierwszy?

Łączymy wpisy różnych źródeł o tej samej wiadomości (podobna treść, najwyżej 6 godzin odstępu) i sprawdzamy, kto był pierwszy. To opis kanałów, nie test hipotezy: redakcje podają wiadomości na Bluesky później niż we własnych serwisach."""),
    CODE("""F = L("events/who_first"); T = pd.DataFrame(F["zrodla"]).query("grup >= 50").sort_values("pierwszy_pct"); y = np.arange(len(T))
fig, ax = plt.subplots(figsize=(9.5, 3.8)); ax.errorbar(T["pierwszy_pct"], y, xerr=[T["pierwszy_pct"] - T["ci_lo"], T["ci_hi"] - T["pierwszy_pct"]], fmt="o", ms=8, color=BLUE, elinewidth=2); ax.axvline(50, color=INK2, lw=0.8, ls=":")
ax.set_yticks(y, [f"{s} ({n})" for s, n in zip(T["zrodlo"], T["grup"])]); ax.grid(axis="y", visible=False); ax.set_xlabel("odsetek wspólnych wiadomości, w których źródło było pierwsze (%)"); ax.set_title(f"{F['wiadomosci']} wiadomości podanych przez co najmniej dwa źródła, od 05.2024"); fig.tight_layout(); plt.show()"""),
    MD("""## 8. Cztery tanie sygnały ostrzegawcze (z trzeciej listy pomysłów)

Do H8 dokładamy cztery sygnały: **rozjazd fundingu** (różnica kosztu dźwigni między Binance a Deribit), **kłopoty górników** (przychody z 30 dni na tle 60 dni), **opłaty w sieci** i **ciszę na Reddicie** (mało piszących osób). **Test główny jest jeden:** wszystkie cztery naraz. Cztery osobne testy zaostrzyłyby poprawkę na liczbę testów w całej pracy. Wiersze z pojedynczymi sygnałami są pomocnicze. Kod: `src/risk/small_signals.py`."""),
    CODE("""Z = L("risk/small_signals"); g = pd.DataFrame(Z["tests"]); g["t"] = __import__("scipy.stats").stats.norm.ppf(g["p_jednostronne"])
fig, ax = plt.subplots(figsize=(9.5, 3.2)); forest(ax, g, [w + (" (test główny)" if t else "") for w, t in zip(g["wariant"], g["test"])], "Po wejściu ETF-ów, 1076 dni (95% przedział)"); ax.set_xlabel("zmiana straty vs H8 (%), w lewo = lepiej"); fig.tight_layout(); plt.show()
print("Czy sygnał zapowiada zmienność w kolejnych 7 dniach, ponad zmienność z przeszłości i opcje:")
pd.DataFrame(Z["zmiennosc_7d"]).set_index("sygnal")[["beta", "t", "p"]].round(3)"""),
    MD("## 9. Wnioski\n\n_WNIOSKI_"),
]

if __name__ == "__main__":
    from src.risk.second_list_conclusions import TEXT
    B.CELLS, B.NB_PATH = CELLS, NB_PATH
    B.build(TEXT)
