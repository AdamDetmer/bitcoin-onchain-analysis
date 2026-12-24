"""Buduje notebook 13: odporność H8 (inne źródła pozycji, silniejszy model bazowy, mocniejsze testy).

Wymaga: python -m src.risk.positioning, src.risk.stronger_base, src.risk.eval_tools, src.risk.option_tail,
src.risk.multi_horizon, src.risk.garch_midas, src.risk.conformal, src.risk.spec_curve
Uruchomienie z katalogu głównego repo:
    python -m src.risk.build_robust_notebook
"""
import os

import src.risk.build_council_notebook as B

MD, CODE = B.MD, B.CODE
NB_PATH = os.path.join("notebooks", "praca_13_odpornosc_h8.ipynb")

CELLS = [
    MD("""# H8: co wzmacnia, a co osłabia wynik

Notebook 12 pokazał, że zysk daje treść nastrojów, ale jest mały i pochodzi z niewielu dni. Tu sprawdzamy dziewięć zarzutów, które może postawić recenzent:

1. **„Wszystko stoi na jednej mierze z jednej giełdy.”** Podstawiamy te same pozycje największych traderów z innych rynków.
2. **„Model bazowy jest za słaby.”** Dajemy mu najlepsze miary z danych 5-minutowych, znane z literatury.
3. **„Wybraliście wygodną funkcję straty, datę i test.”** Diagramy Murphy'ego, test fluktuacji, ostrożniejsze p-wartości.
4. **„Ważniejsza jest niezgoda wewnątrz tłumu niż między grupami.”** Mierzymy ją na wpisach z Reddita.
5. **„Rynek opcji już to wszystko wie.”** Wyczytujemy ryzyko następnego dnia z samych cen opcji i sprawdzamy, czy nastroje coś dodają.
6. **„Pokazujecie tylko wygodny horyzont.”** Jeden wspólny test dla prognoz na 1, 7 i 30 dni.
7. **„To działa tylko w jednym modelu zmienności.”** Wstawiamy nastroje do GARCH-MIDAS, modelu z osobnym wolnym składnikiem zmienności.
8. **„Wystarczyłby prosty model, który uczy się na błędach.”** Oba modele dostają automatyczną korektę po każdym przekroczeniu.
9. **„Wybraliście szczęśliwy wariant.”** Liczymy wszystkie rozsądne warianty: 216 modeli, 3 daty podziału i 4 miary straty, razem 2592 wyniki.

**Status:** analiza eksploracyjna z 24.12.2026. Zasady i testy główne zapisano w kodzie przed uruchomieniem: `src/risk/positioning.py`, `src/risk/stronger_base.py`, `src/risk/eval_tools.py`, `src/risk/option_tail.py`, `src/risk/multi_horizon.py`, `src/risk/garch_midas.py`, `src/risk/conformal.py`, `src/risk/spec_curve.py`. Model z prerejestracji testu na żywo się nie zmienia. Ujemna zmiana straty oznacza lepszą prognozę."""),
    CODE(B.CELLS[1]["source"].split("pl = pd.read_parquet")[0] + """load = lambda f: json.load(open(f"{R}/{f}.json", encoding="utf-8"))
PO, SB, ET = load("positioning"), load("stronger_base"), load("eval_tools")
TAIL, REF = "HAR + rynek + warstwy, ogon zależny od niezgody", "HAR + rynek"
pl_num = lambda x, k=1: f"{x:+.{k}f}".replace(".", ",").replace("-", "−")"""),
    MD("""## 1. Pozycje największych traderów z innych rynków

W warstwie wielorybów miejsce miary z kontraktu BTCUSDT zajmuje ta sama miara z ETHUSDT, z COIN-M (dane dopiero od 30.06.2026) albo wszystkie razem. **Zasada z góry:** sygnał się powtarza, jeśli model z zastępczą miarą jest lepszy niż model bez żadnych pozycji."""),
    CODE("""h = pd.DataFrame(PO["h8"]); h = h[h["okres"] == "po ETF"].set_index("wariant")
order = ["BTCUSDT (obecny model)", "wszystkie trzy", "bez pozycji traderów", "COIN-M + ETH (główny)", "tylko ETH"]
g = h.loc[order]; se = (g["zmiana_pct"] / g["t"]).abs(); y = np.arange(len(g))[::-1]
fig, ax = plt.subplots(figsize=(9.5, 3.4))
ax.errorbar(g["zmiana_pct"], y, xerr=1.96 * se, fmt="o", ms=8, color=BLUE, ecolor=BLUE, elinewidth=2)
for v, i in zip(g["zmiana_pct"], y): ax.annotate(pl_num(v) + "%", (v, i), xytext=(0, 9), textcoords="offset points", ha="center", fontsize=9, color=INK)
ax.axvline(0, color=INK2, lw=0.8, ls=":"); ax.set_yticks(y, order); ax.set_ylim(-0.6, len(g) - 0.3); ax.grid(axis="y", visible=False)
ax.set_title("H8 po ETF-ach: strata VaR–ES vs HAR + rynek (95% przedział)"); ax.set_xlabel("%, w lewo = lepiej"); fig.tight_layout(); plt.show()
a = pd.DataFrame(PO["vs_bez"]).set_index("wariant")[["zmiana_pct_vs_bez", "p_jednostronne"]].rename(columns={"zmiana_pct_vs_bez": "zysk ponad model bez pozycji (%)", "p_jednostronne": "p"})
b = pd.DataFrame(PO["h4"]); b = b[b["od"] == "2024-01-11"].set_index("wariant")["t"].rename("H4 po ETF: t rozrzutu")
pd.concat([a, b], axis=1).round(3)"""),
    MD("""## 2. Silniejszy model bazowy i niezgoda wewnątrz tłumu

Model bazowy dostaje pięć zmiennych z danych 5-minutowych (dokładność pomiaru zmienności, udział spadków w zmienności, skoki). **Test główny A:** czy nastroje w ogonie nadal pomagają. **Test główny B:** czy niezgoda między wpisami na Reddicie dodaje coś do modelu H8."""),
    CODE("""T = pd.DataFrame(SB["tests"])
LAB = {("silna, ogon stały", "baza, ogon stały", "FZ0"): "silniejszy model vs HAR + rynek", ("silna, ogon: warstwy", "silna, ogon stały", "FZ0"): "A: nastroje w ogonie silniejszego modelu",
       ("H8, ogon: warstwy", "baza, ogon stały", "FZ0"): "H8 (dla porównania)", ("H8, ogon: warstwy", "silna, ogon stały", "FZ0"): "H8 vs silniejszy model",
       ("H8, ogon: warstwy + niezgoda w tłumie", "H8, ogon: warstwy", "FZ0"): "B: niezgoda w tłumie dodana do H8", ("silna", "baza", "QLIKE"): "silniejszy model: prognoza zmienności (QLIKE)"}
T["porównanie"] = [LAB.get(k) for k in zip(T["model"], T["odniesienie"], T["miara"])]
T["wynik"] = [f"{z:+.2f}% (p {p:.3f})" for z, p in zip(T["zmiana_pct"], T["p_jednostronne"])]
display(T.dropna(subset=["porównanie"]).pivot(index="porównanie", columns="okres", values="wynik").loc[list(LAB.values())[0:1] + ["silniejszy model: prognoza zmienności (QLIKE)"] + list(LAB.values())[1:5], ["po ETF", "2021–2026", "przed ETF", "test 2025–2026"]])
print("Regresja zmienności kolejnych 30 dni, obie miary niezgody naraz (t, HAC):")
q = pd.DataFrame(SB["h4"]); q = q[q["zmienne"].str.contains("\\\\+")]
q["zmienna"] = q["zmienna"].map({"crowd_dis": "niezgoda wewnątrz tłumu", "div_rozrzut": "niezgoda między grupami"})
q.pivot(index="zmienna", columns="okres", values="t").round(2)"""),
    MD("""## 3. Dla jakiej funkcji straty?

Każda uczciwa funkcja straty dla pary VaR–ES jest mieszanką prostych strat z progiem. Jeśli krzywa leży poniżej zera dla wszystkich progów, model H8 jest lepszy bez względu na wybór straty. Pasmo: 95% przedział dla każdego progu osobno."""),
    CODE("""M = pd.DataFrame(ET["murphy"]["po ETF"])
fig, axes = plt.subplots(1, 3, figsize=(11, 3.4))
for ax, (lv, m) in zip(axes, M.groupby("poziom")):
    se = (m["roznica"] / m["t"]).abs().replace(np.inf, np.nan)
    ax.fill_between(m["eta"], 100 * (m["roznica"] - 1.96 * se), 100 * (m["roznica"] + 1.96 * se), color=BLUE, alpha=0.15, lw=0)
    ax.plot(m["eta"], 100 * m["roznica"], color=BLUE, lw=2); ax.axhline(0, color=INK2, lw=0.8, ls=":")
    ax.set_title(f"Poziom {100 * lv:g}%: lepszy dla {100 * (m['roznica'] < 0).mean():.0f}% progów".replace(".", ",")); ax.set_xlabel("próg (zwrot, %)")
axes[0].set_ylabel("różnica straty H8 − HAR + rynek (× 100)"); fig.tight_layout(); plt.show()"""),
    MD("""## 4. Kiedy?

**Test fluktuacji** śledzi przewagę w oknie obejmującym 30% próby i sam szuka najlepszego okresu, więc nie potrzebuje daty podziału. Obok: zysk w dniach stresu (zmienność implikowana powyżej 80. percentyla swojej historii) i w pozostałych."""),
    CODE("""F = ET["fluktuacje"]; s = pd.Series(F["seria"]); s.index = pd.to_datetime(s.index)
fig, axes = plt.subplots(1, 2, figsize=(11, 3.6), gridspec_kw={"width_ratios": [1.7, 1]})
ax = axes[0]; ax.plot(s.index, s, color=BLUE, lw=2); ax.axhline(F["krytyczna_5pct"], color=RED, lw=1, ls="--"); ax.axhline(0, color=INK2, lw=0.8, ls=":"); ax.axvline(ETF, color=INK2, lw=0.8, ls=":")
ax.text(s.index[0], F["krytyczna_5pct"] + 0.08, "próg istotności 5%", color=RED, fontsize=8.5); ax.text(ETF, s.max(), " start ETF-ów", color=INK2, fontsize=8.5, va="top")
ax.set_title(f"Przewaga H8 w oknie {F['okno_dni']} dni (w dół = lepiej; p = {F['p']:.2f})".replace("0.", "0,")); ax.set_xlabel("koniec okna"); ax.set_ylabel("statystyka")
st = pd.DataFrame(ET["stan"]).set_index("okres").loc["2021–2026"]
ax = axes[1]; v = [st["spokoj_pct"], st["stres_pct"]]; ax.bar([0, 1], v, width=0.5, color=[BLUE, RED]); ax.axhline(0, color=INK2, lw=0.8)
for i, z in enumerate(v): ax.annotate(pl_num(z) + "%", (i, z), xytext=(0, 4 if z > 0 else -13), textcoords="offset points", ha="center", fontsize=9, color=INK)
ax.set_xticks([0, 1], [f"pozostałe dni ({2180 - int(st['dni_stresu'])})", f"dni stresu ({int(st['dni_stresu'])})"]); ax.set_ylim(min(v) - 1.5, max(v) + 1.2); ax.grid(axis="x", visible=False)
ax.set_title("Zmiana straty H8, 2021–2026"); fig.tight_layout(); plt.show()
print("Ostrożniejsze p-wartości (fixed-b), p jednostronne:")
display(pd.DataFrame(ET["fixed_b"]).set_index("okres")[["n", "zmiana_pct", "p_zwykle", "p_fixed_b"]].round(3))
print("Dni stresu i pozostałe w każdym okresie (% zmiany straty):")
pd.DataFrame(ET["stan"]).set_index("okres")[["dni_stresu", "stres_pct", "spokoj_pct", "p_roznicy"]].round(3)"""),
    CODE("""from src.risk.placebo import _losses
D = pd.read_parquet(f"{R}/var_es.parquet"); TAIL, REF = "HAR + rynek + warstwy, ogon zależny od niezgody", "HAR + rynek"
Lp = {lv: x[x.index < ETF].dropna() for lv, x in _losses(D[D["model"].isin([TAIL, REF])]).items()}
d = 100 * sum((x[TAIL] - x[REF]) / x[REF].mean() for x in Lp.values()) / 3
ftx = (d.index >= "2022-11-06") & (d.index <= "2022-11-20")
print("Dodane po obejrzeniu wykresu: skok linii w 08.2024 to chwila, gdy z okna wypada upadek FTX (11.2022).")
print(f"Zmiana straty H8 przed ETF-ami: {d.mean():+.2f}%; wkład 6-20.11.2022: {d[ftx].sum() / len(d):+.2f} pkt; bez tych dni: {d[~ftx].mean():+.2f}%")"""),
    MD("""## 5. Czy VaR i ES są dobrze skalibrowane?

Poprzednie testy porównują modele. Ten sprawdza każdy osobno: czy przekroczeń jest tyle, ile obiecuje poziom, i czy ES odpowiada średniej stracie w dniach przekroczeń. Błąd ES ujemny = model zbyt ostrożny; p < 0,05 = kalibracja odrzucona."""),
    CODE("""K = pd.DataFrame(ET["kalibracja"]); K = K[K["okres"] == "po ETF"]
K["wynik"] = [f"{a:.1f}% / {100 * e:+.0f}% (p {p:.3f})" for a, e, p in zip(K["przekroczenia_pct"], K["ES_blad_wzgl"], K["p"])]
print("Po ETF-ach: odsetek przekroczeń / błąd ES (p testu)")
K.pivot_table(index="model", columns="poziom", values="wynik", aggfunc="first", sort=False)"""),
    MD("""## 6. Czy nastroje wiedzą coś, czego nie wie rynek opcji?

Z cen krótkich opcji na Deribit odczytujemy codziennie cały rozkład zwrotu na następny dzień, a z niego VaR i ES (z mnożnikiem dopasowanym na przeszłości). **Test główny:** czy ogon zależny od kształtu uśmiechu zmienności *i* nastrojów jest lepszy niż zależny od samego uśmiechu."""),
    CODE("""OT = pd.DataFrame(load("option_tail")["tests"])
LB = {("opcje skalibrowane", REF): "same opcje vs HAR + rynek", (TAIL, "opcje skalibrowane"): "H8 vs same opcje", ("ogon: opcje + nastroje", "ogon: opcje"): "TEST GŁÓWNY: nastroje ponad opcje w ogonie",
      ("średnia: opcje + H8", "średnia: opcje + HAR + rynek"): "średnia z opcjami: H8 vs HAR + rynek (dodane po wynikach)", ("średnia: opcje + H8", "opcje skalibrowane"): "średnia opcji i H8 vs same opcje (dodane po wynikach)"}
OT["porównanie"] = [LB.get(k) for k in zip(OT["model"], OT["odniesienie"])]
OT = OT.dropna(subset=["porównanie"]); g = OT[OT["okres"] == "po ETF"].set_index("porównanie").loc[list(LB.values())]
se = (g["zmiana_pct"] / g["t"]).abs(); y = np.arange(len(g))[::-1]
fig, ax = plt.subplots(figsize=(10.5, 3.5))
ax.errorbar(g["zmiana_pct"], y, xerr=1.96 * se, fmt="o", ms=8, color=BLUE, ecolor=BLUE, elinewidth=2)
for v, i in zip(g["zmiana_pct"], y): ax.annotate(pl_num(v) + "%", (v, i), xytext=(0, 9), textcoords="offset points", ha="center", fontsize=9, color=INK)
ax.axvline(0, color=INK2, lw=0.8, ls=":"); ax.set_yticks(y, g.index); ax.set_ylim(-0.6, len(g) - 0.3); ax.grid(axis="y", visible=False)
ax.set_title("Zmiana straty VaR–ES po ETF-ach (95% przedział)"); ax.set_xlabel("%, w lewo = pierwszy model lepszy"); fig.tight_layout(); plt.show()
OT["wynik"] = [f"{z:+.2f}% (p {p:.3f})" for z, p in zip(OT["zmiana_pct"], OT["p_jednostronne"])]
OT.pivot(index="porównanie", columns="okres", values="wynik").loc[list(LB.values()), ["po ETF", "2021–2026", "przed ETF", "test 2025–2026"]]"""),
    MD("""## 7. Trzy horyzonty w jednym teście

Zamiast trzech osobnych testów jeden wspólny (Quaedvlieg, 2021). **Test główny:** czy H8 jest lepszy średnio dla 1, 7 i 30 dni po ETF-ach. Test pomocniczy: czy jest lepszy w każdym horyzoncie. P-wartości z bootstrapu blokowego (bloki 60 dni)."""),
    CODE("""MH = load("multi_horizon"); m = pd.DataFrame(MH["tests"]); m = m[m["blok"] == 60].set_index("okres")
fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.3), sharey=True)
for ax, per in zip(axes, ["po ETF", "2021–2026"]):
    v = m.loc[per, ["h1_pct", "h7_pct", "h30_pct"]].astype(float).to_numpy(); q = m.loc[per, ["p_h1", "p_h7", "p_h30"]].astype(float).to_numpy()
    ax.bar(range(3), v, width=0.5, color=BLUE); ax.axhline(0, color=INK2, lw=0.8)
    for i, (z, p) in enumerate(zip(v, q)): ax.annotate(f"{pl_num(z)}%\\n(p {p:.2f})".replace("0.", "0,"), (i, z), xytext=(0, 4 if z > 0 else -25), textcoords="offset points", ha="center", fontsize=8.5, color=INK)
    ax.set_xticks(range(3), ["1 dzień", "7 dni", "30 dni"]); ax.grid(axis="x", visible=False); ax.set_ylim(-4.2, 4.2)
    ax.set_title(f"{per}: średnio {pl_num(m.loc[per, 'srednia_pct'])}%, p = {m.loc[per, 'p_aSPA']:.2f}".replace("0.", "0,"))
axes[0].set_ylabel("zmiana straty H8 vs HAR + rynek (%)"); fig.tight_layout(); plt.show()
z = MH["rozmiar_5pct"]; print(f"Symulacja bez efektu: przy progu 5% test średniej odrzuca fałszywie w {100 * z['aSPA']:.0f}% prób, test każdego horyzontu w {100 * z['uSPA']:.1f}%.")
m[["n", "srednia_pct", "p_aSPA", "p_uSPA"]].round(3)"""),
    MD("""## 8. Inny model zmienności i samokorygujący się VaR

**GARCH-MIDAS** dzieli zmienność na szybką i wolną; nastroje trafiają do wolnej. **Test główny:** czy pomagają. **Korekta conformal** (Gibbs i Candès, 2021): po każdym przekroczeniu VaR robi się ostrożniejszy, po spokojnym okresie mniej. **Test główny:** czy poprawia H8. Pytanie dodatkowe: czy zysk z nastrojów zostaje, gdy oba modele same się korygują."""),
    CODE("""g = pd.DataFrame(load("garch_midas")["tests"]); c = pd.DataFrame(load("conformal")["tests"])
A = " + ACI"
LG = {("GARCH-MIDAS (RV + nastroje)", "GARCH-MIDAS (RV)"): "TEST GŁÓWNY: nastroje w wolnym składniku GARCH-MIDAS", ("GARCH-MIDAS (RV), ogon zależny od nastrojów", "GARCH-MIDAS (RV)"): "nastroje w ogonie GARCH-MIDAS",
      ("GARCH-MIDAS (RV)", REF): "GARCH-MIDAS vs HAR + rynek", ("GARCH-MIDAS (RV)", "GARCH-t"): "GARCH-MIDAS vs zwykły GARCH-t",
      (TAIL + A, TAIL): "TEST GŁÓWNY: H8 z korektą vs H8", (REF + A, REF): "HAR + rynek z korektą vs bez", (TAIL + A, REF + A): "H8 vs HAR + rynek, oba z korektą"}
t = pd.concat([g, c]); t["porównanie"] = [LG.get(k) for k in zip(t["model"], t["odniesienie"])]
t["wynik"] = [f"{z:+.2f}% (p {p:.3f})" for z, p in zip(t["zmiana_pct"], t["p_jednostronne"])]
t.dropna(subset=["porównanie"]).pivot(index="porównanie", columns="okres", values="wynik").loc[list(LG.values()), ["po ETF", "2021–2026", "przed ETF", "test 2025–2026"]]"""),
    CODE("""k = pd.DataFrame(load("conformal")["kalibracja"]); k = k[k["okres"] == "po ETF"]
k["wynik"] = [f"{a:.1f}% / {100 * e:+.0f}% (p {p:.3f})" for a, e, p in zip(k["przekroczenia_pct"], k["ES_blad_wzgl"], k["p"])]
print("Kalibracja po ETF-ach: odsetek przekroczeń / błąd ES (p testu; p < 0,05 = odrzucona). ACI = z korektą")
k.pivot_table(index="model", columns="poziom", values="wynik", aggfunc="first", sort=False)"""),
    MD("""## 9. Wszystkie warianty naraz

**Krzywa specyfikacji** (Simonsohn, Simmons i Nelson, 2020). Zmieniamy sześć decyzji w modelu (posty, pozycje traderów, okno, wygładzenie, rozrzut, miejsce nastrojów) oraz datę podziału i miarę straty. **Test główny:** czy mediana ze wszystkich 2592 wyników jest ujemna bardziej, niż wynikałoby z przypadku (bootstrap bez efektu)."""),
    CODE("""SC = load("spec_curve"); C = pd.DataFrame(SC["krzywa"]); I = pd.DataFrame(SC["wplyw"])
s = C.sort_values("zmiana_pct").reset_index(drop=True); own = C[(C["model"] == 0) & (C["data podziału"] == "11.01.2024") & (C["miara"] == "łącznie")]["zmiana_pct"].iloc[0]
fig, axes = plt.subplots(1, 2, figsize=(11.5, 6), gridspec_kw={"width_ratios": [1, 1.05]})
ax = axes[0]; sig = s["t"] < -1.645
ax.plot(s.index, s["zmiana_pct"], color=BLUE, lw=2.5); ax.eventplot(s.index[sig], lineoffsets=-4.6, linelengths=0.35, linewidths=0.4, colors=INK, alpha=0.35)
ax.text(len(s) * 0.99, -4.22, f"kreski: wyniki istotne na 5% ({100 * sig.mean():.0f}%)", ha="right", va="center", fontsize=8.5, color=INK2)
ax.axhline(0, color=INK2, lw=0.8, ls=":"); ax.axhline(SC["wynik"]["mediana"], color=INK, lw=1); ax.text(len(s) * 0.99, SC["wynik"]["mediana"] - 0.05, f"mediana {pl_num(SC['wynik']['mediana'], 2)}%", ha="right", va="top", fontsize=9, color=INK)
i = int((s["zmiana_pct"] < own).sum()); ax.scatter([i], [own], s=70, facecolor="white", edgecolor=RED, lw=2, zorder=5); ax.annotate("nasz model", (i, own), xytext=(12, -12), textcoords="offset points", fontsize=9, color=RED)
ax.set_title(f"2592 wyniki od najlepszego: {100 * SC['wynik']['odsetek_lepszych']:.0f}% to poprawa"); ax.set_ylabel("zmiana straty vs HAR + rynek (%)"); ax.set_xlabel("wariant")
ax = axes[1]; y, ticks, lab = 0, [], []
for k, g in I.groupby("wybór", sort=False):
    for _, r in g.iterrows():
        ax.plot([r["mediana"]], [y], "o", ms=7, color=BLUE); ax.annotate(pl_num(r["mediana"]), (r["mediana"], y), xytext=(8, 0), textcoords="offset points", va="center", fontsize=8.5, color=INK); ticks.append(y); lab.append(f"{k}: {r['wariant']}"); y -= 1
    y -= 0.6
ax.axvline(0, color=INK2, lw=0.8, ls=":"); ax.set_yticks(ticks, lab, fontsize=8.5); ax.set_xlim(-2, 0.1); ax.set_xticks([-2, -1.5, -1, -0.5, 0], ["−2", "−1,5", "−1", "−0,5", "0"]); ax.set_title("Mediana przy każdym wyborze (%)"); ax.grid(axis="y", visible=False); fig.tight_layout(); plt.show()
p = SC["p"]; print(f"p: mediana {p['mediana']:.3f}, odsetek poprawy {p['odsetek_lepszych']:.3f}, odsetek istotnych {p['odsetek_istotnych']:.3f}. Nasz model: {own:+.2f}%, lepszy niż {100 * (s['zmiana_pct'] > own).mean():.0f}% wariantów")
j = C[(C["data podziału"] == "11.01.2024") & (C["miara"] == "łącznie")]; print(f"Tylko łączna strata od 11.01.2024: {100 * (j['zmiana_pct'] < 0).mean():.0f}% z 216 modeli lepszych, mediana {j['zmiana_pct'].median():+.2f}%, nasz model lepszy niż {100 * (j['zmiana_pct'] > own).mean():.0f}%")"""),
    MD("## 10. Wnioski\n\n_WNIOSKI_"),
]

if __name__ == "__main__":
    from src.risk.robust_conclusions import TEXT
    B.CELLS, B.NB_PATH = CELLS, NB_PATH
    B.build(TEXT)
