"""Buduje notebook 14: powtórzenie H8 na Ethereum i rozkład efektu na miary.

Wymaga: python -m src.market.eth, src.risk.eth_replication --placebo 200, src.risk.eth_decomposition
Uruchomienie z katalogu głównego repo:
    python -m src.risk.build_eth_notebook
"""
import os

import src.risk.build_council_notebook as B

MD, CODE = B.MD, B.CODE
NB_PATH = os.path.join("notebooks", "praca_14_ethereum.ipynb")

TEXT = """**W skrócie:** H8 nie powtarza się na Ethereum. Ten test nie obala jednak H8 dla Bitcoina, bo na tym samym okrojonym zestawie miar efekt znika także na BTC. Dowiedzieliśmy się za to, bez czego nie działa: bez wieku monet na blockchainie i danych z rynku opcji, używanych razem.

1. **Test główny: nie powtarza się.** Po starcie ETF-ów na ETH (23.07.2024) nastroje pogarszają prognozę VaR i ES o 1,0% (p = 0,90 dla poprawy). Zysk nie rośnie też po wejściu ETF-ów (różnica +0,3 pkt, p = 0,58). __PLACEBO__
2. **Kontrola na BTC tłumaczy dlaczego.** Z samymi miarami dostępnymi dla ETH model nie działa również na Bitcoinie (+0,5% po 11.01.2024). Pełny zestaw w tym samym oknie daje −3,3% (p = 0,006). Problemem są więc brakujące miary, a nie tylko inna kryptowaluta.
3. **Efekt niosą wiek monet i opcje razem** (analiza dodana po wynikach). Po dodaniu obu grup zysk na BTC wraca do −3,2% (p = 0,010). Sam wiek monet daje −1,5% (p = 0,10), same opcje −0,3%, premia GBTC nic.
4. **Nastroje z Bitcoina przeniesione na ETH** mają właściwy znak: −1,4% po starcie ETF-ów na ETH (p = 0,11), a wcześniej +1,1%. To za mało na potwierdzenie.

**Co to znaczy dla H8.** Zysk nie pochodzi z „nastrojów” w potocznym sensie. Bez wieku monet i opcji pozostałe miary (dźwignia, funding, premie giełdowe, posty) nie wystarczają. Późniejsze sprawdzenia w notebooku 16 każą jednak czytać ten rozkład ostrożnie: sprawiedliwy podział zysku daje najwięcej premii Coinbase i pozycjom na Binance, a wiek monet liczy się tylko w komplecie z innymi miarami. Nie potwierdziło się też, że niesie go sprzedaż długoterminowych posiadaczy. Miary działają więc razem i zysku nie da się przypisać jednej z nich.

**Ograniczenia.** Uczciwego testu na ETH nie da się zrobić na darmowych danych: ETH działa na kontach, a nie na monetach o znanym wieku, więc CDD nie ma tam prostego odpowiednika. Same opcje ETH (6–7 godzin pobierania) nie wystarczyłyby, bo i na BTC nie wystarczają. Pozycje największych traderów ETH są dopiero od 2023 r. Rozkład na miary powstał po obejrzeniu wyników, więc wymaga potwierdzenia na nowych danych, na przykład w teście na żywo.

**Do pracy:** H8 należy ograniczyć do Bitcoina i wprost napisać, że powtórzenie na ETH się nie udało."""

CELLS = [
    MD("""# H8 na Ethereum: czy efekt powtarza się na drugiej kryptowalucie?

Spotowe ETF-y na BTC ruszyły 11.01.2024, a na ETH dopiero 23.07.2024. To naturalny eksperyment: jeśli nastroje grup pomagają prognozować ryzyko dzięki erze ETF-ów, na ETH powinny zacząć pomagać po 23.07.2024, a nie wcześniej.

**Jak liczymy:** ten sam kod co dla BTC (HAR + rynek, ogon zależny od nastrojów, uczenie co miesiąc), dane ETH. Prognozy od 01.2023. Dla ETH nie ma pięciu miar: CDD, udziału starych monet, skośności i put/call opcji oraz premii GBTC. Dlatego Bitcoin liczymy drugi raz na tym samym, okrojonym zestawie.

**Status:** zasady i test główny zapisano w `src/risk/eth_replication.py` przed uruchomieniem (24.12.2026). Sekcja 2 powstała po obejrzeniu wyników. Ujemna zmiana straty oznacza lepszą prognozę."""),
    CODE(B.CELLS[1]["source"].split("pl = pd.read_parquet")[0] + """ER = json.load(open(f"{R}/eth_replication.json", encoding="utf-8")); DC = pd.DataFrame(json.load(open(f"{R}/eth_decomposition.json", encoding="utf-8")))
pl_num = lambda x, k=1: f"{x:+.{k}f}".replace(".", ",").replace("-", "−")
def forest(ax, g, names, title):
    se = (g["zmiana_pct"] / g["t"]).abs(); y = np.arange(len(g))[::-1]
    ax.errorbar(g["zmiana_pct"], y, xerr=1.96 * se, fmt="o", ms=8, color=BLUE, ecolor=BLUE, elinewidth=2)
    for v, i in zip(g["zmiana_pct"], y): ax.annotate(pl_num(v) + "%", (v, i), xytext=(0, 9), textcoords="offset points", ha="center", fontsize=9, color=INK)
    ax.axvline(0, color=INK2, lw=0.8, ls=":"); ax.set_yticks(y, names); ax.set_ylim(-0.6, len(g) - 0.3); ax.grid(axis="y", visible=False); ax.set_title(title); ax.set_xlabel("zmiana straty vs HAR + rynek (%), w lewo = lepiej")"""),
    MD("""## 1. Wynik

**Test główny:** ETH z własnymi nastrojami po 23.07.2024. Pozostałe wiersze to kontrole w tym samym okresie."""),
    CODE("""T = pd.DataFrame(ER["tests"]); per = "po ETF na ETH (23.07.2024-)"
order = ["ETH", "BTC, ten sam zestaw", "ETH z nastrojami BTC (pełny zestaw)", "BTC, pełny zestaw, to samo okno"]
g = T[T["okres"] == per].set_index("model").loc[order]
fig, ax = plt.subplots(figsize=(9.5, 3.1)); forest(ax, g, ["ETH (test główny)", "BTC, te same miary co ETH", "ETH z nastrojami z BTC", "BTC, pełny zestaw miar"], "Po starcie ETF-ów na ETH, 881 dni (95% przedział)"); fig.tight_layout(); plt.show()
T["wynik"] = [f"{z:+.2f}% (p {p:.3f})" for z, p in zip(T["zmiana_pct"], T["p_jednostronne"])]
display(T[T["model"].isin(order)].pivot(index="model", columns="okres", values="wynik").loc[order, list(dict.fromkeys(T["okres"]))])
print("Różnica w różnicach: zysk po ETF-ach minus zysk przed nimi (ujemna = nastroje zaczęły pomagać)")
d = pd.DataFrame(ER["did"])[["model", "data", "przed_pct", "po_pct", "roznica_pct", "p_jednostronne"]].set_index("model").round(2)
if "placebo" in ER: print(f"Placebo: {ER['placebo']['n']} przesunięć nastrojów ETH, mediana {ER['placebo']['mediana']:+.2f}%, p = {ER['placebo']['p']:.2f}")
d"""),
    MD("""## 2. Które miary niosą efekt na Bitcoinie? (dodane po wynikach)

Do zestawu wspólnego z ETH dokładamy grupy miar, których dla ETH nie ma. Tylko BTC."""),
    CODE("""order = list(dict.fromkeys(DC["zestaw"])); names = {"wspólny z ETH": "tylko miary wspólne z ETH", "pełny": "pełny zestaw"}
g = DC[DC["okres"] == "po ETF na BTC"].set_index("zestaw").loc[order]
fig, ax = plt.subplots(figsize=(9.5, 4.2)); forest(ax, g, [names.get(o, o) for o in order], "BTC po 11.01.2024, 1076 dni (95% przedział)"); fig.tight_layout(); plt.show()
DC["wynik"] = [f"{z:+.2f}% (p {p:.3f})" for z, p in zip(DC["zmiana_pct"], DC["p_jednostronne"])]
DC.pivot(index="zestaw", columns="okres", values="wynik").loc[order]"""),
    MD("## 3. Wnioski\n\n_WNIOSKI_"),
]

if __name__ == "__main__":
    import json
    r = json.load(open(os.path.join("data", "processed", "risk", "eth_replication.json"), encoding="utf-8"))["placebo"]
    B.CELLS, B.NB_PATH = CELLS, NB_PATH
    B.build(TEXT.replace("__PLACEBO__", f"Prawdziwe nastroje nie są lepsze od przesuniętych w czasie (placebo: p = {r['p']:.2f}).".replace("0.", "0,")))
