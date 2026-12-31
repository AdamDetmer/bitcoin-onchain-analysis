"""Buduje notebook 16: co niesie efekt H8 i od czego zależy (część IV listy pomysłów).

Wymaga wyników: xper, premium_parts, cdd_clean, cdd_bands, swap_placebo --col cdd, measure_checks (także --hours), hours_options, new_measures,
when_wins, engagement, memecoins, gamma_exposure, tail_shape, stress_models, seed_check, model_variants, positioning_okx, src.live.bayes (kolejność: src/reproduce.py)
Uruchomienie z katalogu głównego repo:
    python -m src.risk.build_inside_notebook
"""
import os

import src.risk.build_council_notebook as B
from src.risk.build_eth_notebook import CELLS as ETH

MD, CODE = B.MD, B.CODE
NB_PATH = os.path.join("notebooks", "praca_16_co_niesie_h8.ipynb")

CELLS = [
    MD("""# Co niesie efekt H8 i od czego on zależy

Główny wynik pracy: po starcie ETF-ów (11.01.2024) model z nastrojami i niezgodą grup lepiej prognozuje jednodniowe ryzyko niż sam rynek (strata o 2,0% niższa). Ten notebook sprawdza dwie rzeczy:

1. **Które dane to niosą** i czy naprawdę mierzą to, co mówi ich nazwa („popyt z USA”, „sprzedaż starych monet”).
2. **Od czego wynik zależy**: od godziny, o której kończy się doba, od miary zmienności, od losowości uczenia, od dni stresu.

**Jak czytać liczby.** Strata łączy VaR i ES na poziomach 1%, 2,5% i 5%; niższa = lepsza prognoza ryzyka. Zmianę podajemy w procentach względem modelu odniesienia „HAR + rynek”, więc **minus oznacza poprawę**. Poziome kreski to 95% przedziały.

**Status:** analizy eksploracyjne. Test główny i próg decyzji każdej z nich zapisano w kodzie przed uruchomieniem."""),
    CODE(ETH[1]["source"].split("ER = json.load")[0] + """J = lambda f: json.load(open(f"{R}/{f}.json", encoding="utf-8"))
FULL = -2.0946106
fmt = lambda t, p="p_jednostronne", z="zmiana_pct": [f"{a:+.2f}% (p {b:.3f})" for a, b in zip(t[z], t[p])]
etf = lambda f, k="tests": pd.DataFrame(J(f)[k]).query("okres == 'po ETF'").set_index("wariant")
""" + "pl_num" + ETH[1]["source"].split("pl_num", 1)[1]),
    MD("""## 1. Sprawiedliwy podział zysku między 17 miar

Usuwanie po jednej mierze nie sumuje się do całości, bo miary działają razem. Wartość Shapleya to średni wkład miary po dołożeniu jej w różnych kolejnościach (60 kolejności, model za każdym razem uczony od nowa). Wkłady sumują się dokładnie do zysku całego modelu. Kreska to dwa błędy losowania kolejności, a nie niepewność samych danych."""),
    CODE("""from src.divergence.index import LAYERS
NAZWY = {c: o.split(" (")[0] for v in LAYERS.values() for c, _, _, o in v} | {"snt_social": "Ton postów: tweety, Reddit, Bluesky"}
XP = J("xper"); t = pd.DataFrame(XP["wklady"]).sort_values("wklad_pkt", ascending=False)
KOL = {"tlum": BLUE, "wieloryby": ORANGE, "instytucje": AQUA, "media": "#8a6fd1"}
fig, ax = plt.subplots(figsize=(9.5, 5.6)); y = np.arange(len(t))
ax.barh(y, t["wklad_pkt"], xerr=2 * t["blad"], color=[KOL.get(w, MUTED) for w in t["warstwa"]], height=0.62, error_kw=dict(ecolor=INK2, elinewidth=1))
ax.axvline(0, color=INK2, lw=0.8); ax.set_yticks(y, t["miara"].map(NAZWY)); ax.grid(axis="y", visible=False)
ax.legend(handles=[plt.Rectangle((0, 0), 1, 1, color=KOL.get(w, MUTED)) for w in dict.fromkeys(t["warstwa"][::-1])], labels=[w.replace("tlum", "tłum") for w in dict.fromkeys(t["warstwa"][::-1])], frameon=False, loc="lower right", bbox_to_anchor=(1, 0.55), title="warstwa")
ax.set_xlabel("wkład w zmianę straty (punkty procentowe), w lewo = miara poprawia prognozę"); ax.set_title("Wkład każdej miary w efekt H8, po ETF-ach"); fig.tight_layout(); plt.show()
print(f"Puste warstwy: {XP['puste']:+.2f}%, komplet miar: {XP['komplet']:+.2f}%")
t.groupby("warstwa")["wklad_pkt"].sum().sort_values().round(2).rename("suma wkładów warstwy (pkt %)").to_frame()"""),
    MD("""## 2. Czy te dane mierzą to, co mówi ich nazwa?

Bez wieku przenoszonych monet (CDD) albo bez premii Coinbase pełny model traci najwięcej. Podmieniamy każdą na wersję „oczyszczoną” i pytamy, jaka część jej wkładu zostaje (100% = tyle co oryginał, 0% = tyle co po usunięciu miary). **Próg ustalony z góry: co najmniej 50%.** Linia przerywana to placebo: 95% losowo przesuniętych w czasie szeregów (premii po lewej, CDD po prawej) zostawia mniej niż ta wartość.

Kursy stablecoinów w miejscu premii sprawdzają, czy chodzi o samego Tethera (USDT), czy ogólnie o dolary w krypto. USDC i DAI dodano 31.12.2026 (`src/risk/stablecoin_parts.py`)."""),
    CODE("""SP, SPp, SPu, SC = J("swap_placebo_cdd"), J("swap_placebo_coinbase_premium_pct"), J("swap_placebo_coinbase_premium_pct_usdc"), J("stablecoin_parts")["zachowana_czesc"]; ks = {"premia": J("premium_parts")["zachowana_czesc"], "czyste": J("cdd_clean")["zachowana_czesc"], "wiek": J("cdd_bands")["zachowana_czesc"]}
A = [("Premia bez kursu USDT", ks["premia"]["bez USDT"]), ("Sam kurs USDT", ks["premia"]["sam USDT"]), ("Premia w sesji USA", ks["premia"]["sesja USA"]), ("Premia poza sesją USA", ks["premia"]["poza sesją"]),
     ("Sam kurs USDC", SC["sam USDC"]), ("USDT wobec USDC", SC["USDT wobec USDC"]), ("Sam kurs DAI (78% dni)", SC["sam DAI"])]
Bb = [("CDD bez znanych przetasowań giełd", ks["czyste"]["bez znanych"]), ("CDD bez wszystkich skoków", ks["czyste"]["bez skoków"]), ("CDD bez zwykłych przeniesień", ks["wiek"]["bez przeniesień"]), ("Monety do 155 dni", ks["wiek"]["do 155 dni"]),
     ("Monety 155–365 dni", ks["wiek"]["155-365 dni"]), ("Monety 1–2 lata", ks["wiek"]["1-2 lata"]), ("Monety 2–5 lat", ks["wiek"]["2-5 lat"]), ("Monety ponad 5 lat", ks["wiek"]["5+ lat"])]
fig, axs = plt.subplots(1, 2, figsize=(12.6, 3.9), gridspec_kw={"wspace": 0.95})
for ax, D, ttl, c in ((axs[0], A, "Premia Coinbase", ORANGE), (axs[1], Bb, "Wiek przenoszonych monet (CDD)", BLUE)):
    y = np.arange(len(D))[::-1]; v = [100 * x for _, x in D]; ax.barh(y, v, color=c, height=0.6); ax.set_yticks(y, [n for n, _ in D]); ax.set_xlim(0, 112); ax.grid(axis="y", visible=False)
    for i, x in zip(y, v): ax.text(x + 1.5, i, f"{x:.0f}%", va="center", color=INK, fontsize=9)
    ax.set_title(ttl); ax.set_xlabel("zachowana część wkładu miary (%)")
for ax, D, q in ((axs[0], A, SPp), (axs[1], Bb, SP)): ax.axvline(100 * q["p95"], color=INK, lw=1, ls="--"); ax.text(100 * q["p95"] + 1, len(D) - 0.42, "placebo 95%", fontsize=8, color=INK2)
plt.show()
print(f"Kurs USDC przesunięty w czasie ({SPu['n']} losowań): zostaje zwykle {100 * SPu['mediana']:.0f}%, najwyżej {100 * SPu['max']:.0f}%")
b = pd.concat([etf("premium_parts"), etf("cdd_clean").drop(index="pełny model"), etf("cdd_bands").drop(index=["pełny model", "bez CDD"])]); b["zmiana vs HAR + rynek"] = fmt(b); b[["zmiana vs HAR + rynek"]]"""),
    MD("""### Pozycje największych traderów: czy druga giełda mówi to samo?

Część sygnału niosą pozycje największych traderów na jednym kontrakcie Binance. OKX publikuje tę samą miarę od marca 2024 r. Podstawiamy ją w miejsce Binance i porównujemy z modelem bez pozycji traderów. Bybit podaje tylko proporcje wszystkich kont, więc zastępuje podobną miarę tłumu."""),
    CODE("""OK = J("positioning_okx"); t = pd.DataFrame(OK["tests"]).query("okres == 'dni z OKX'"); t["wynik"] = fmt(t)
print(f"Te same dni dla wszystkich wariantów ({t['n'].iloc[0]} dni, od {OK['od']}):"); display(t.pivot_table(index="wariant", columns="odniesienie", values="wynik", aggfunc="first", sort=False).fillna("–"))
print("Korelacje standaryzowanych miar:"); pd.DataFrame(OK["korelacje_z"]).round(2)"""),
    MD("""**Dlaczego druga giełda mówi co innego?** Poniżej opis bez testów istotności (`src/risk/positioning_audit.py`, pytania zapisane przed uruchomieniem). Z lewej surowe proporcje pozycji długich do krótkich na obu giełdach. Z prawej zysk H8, gdy do modelu trafia wartość z Binance sprzed kilku lub kilkunastu dni."""),
    CODE("""PA = J("positioning_audit"); o = PA["opis"]
b = pd.read_parquet("data/processed/sentiment_panel.parquet", columns=["date", "top_pos_ls"]).set_index("date")["top_pos_ls"].loc[o["od"]:o["do"]]
k = np.exp(pd.read_parquet("data/raw/market/positioning_multi.parquet")["okx_top_pos"].loc[o["od"]:o["do"]])
fig, axs = plt.subplots(1, 2, figsize=(12, 3.9), gridspec_kw={"wspace": 0.22, "width_ratios": [1.35, 1]}); ax = axs[0]
ax.plot(b.index, b, color=BLUE, lw=1.5); ax.plot(k.index, k, color=ORANGE, lw=1.5); ax.axhline(1, color=INK2, lw=0.8, ls=":")
ax.text(b.idxmax(), b.max(), " Binance (20% kont)", color=INK, fontsize=9, va="center"); ax.text(k.index[-1], k.iloc[-60:].min() - 0.05, "OKX (5% kont)", color=INK, fontsize=9, va="top", ha="right")
ax.set_ylim(0.6, b.max() * 1.05); m6 = pd.date_range("2024-07-01", b.index[-1], freq="6MS"); ax.set_xticks(m6, [f"{d:%m.%Y}" for d in m6]); ax.set_title("Pozycje długie do krótkich największych traderów"); ax.set_ylabel("proporcja (1 = tyle samo)")
ax = axs[1]; L = pd.DataFrame(PA["opoznienia"]); z = L[~L["opoznienie_dni"].isin(["bez", -1])]; x = np.arange(len(z)); base0 = L.loc[L["opoznienie_dni"] == "bez", "zmiana_pct_wobec_rynku"].iloc[0]
ax.bar(x, z["zmiana_pct_wobec_rynku"], color=BLUE, width=0.62); ax.axhline(base0, color=INK, lw=1, ls="--"); ax.text(len(z) - 0.45, base0 + 0.03, "bez tej\\nmiary", fontsize=9, color=INK, va="bottom")
for i, v in zip(x, z["zmiana_pct_wobec_rynku"]): ax.text(i, v - 0.05, pl_num(v, 2), ha="center", va="top", fontsize=9, color=INK)
ax.set_xticks(x, z["opoznienie_dni"]); ax.set_xlim(-0.6, len(z) + 0.45); ax.set_ylim(-2.4, 0); ax.grid(axis="x", visible=False); ax.set_xlabel("o ile dni opóźniona jest miara"); ax.set_title("Zmiana straty H8 wobec HAR + rynek (%), po ETF-ach"); plt.show()
t = pd.DataFrame(o["miary"]).set_index("miara")[["mediana_ilorazu", "rozrzut_log", "autokorelacja_30d", "zmiana_a_zwrot_tego_dnia", "poziom_a_zwrot_7_dni_wczesniej"]]
t.columns = ["typowa proporcja", "rozrzut (log)", "podobieństwo po 30 dniach", "zmiana a zwrot tego dnia", "poziom a zwrot z 7 dni"]; display(t.round(2))
print("Korelacja Binance–OKX w kolejnych półroczach:", ", ".join(f"{x['polrocze']}: {pl_num(x['korelacja'], 2)}" for x in o["polrocza"]))"""),
    MD("""**Dziura w danych z 2022 r.** W panelu brakuje tej miary prawie przez cały 2022 r., bo pola w plikach źródłowych Binance były puste. Sprawdzamy, czy to dlatego H8 nie działa przed ETF-ami (`src/risk/positioning_gap.py`; opis, podział dodany po znalezieniu luki)."""),
    CODE("""PG = J("positioning_gap"); t = pd.DataFrame(PG["wyniki"]); print(f"Brak miary: {PG['luka_dni']} dni między {PG['luka_okres'][0]} a {PG['luka_okres'][1]}")
pd.DataFrame({"dni": t["dni"], "liczba dni": t["n"], "w tym z miarą": t["dni_z_miara"], "zmiana straty H8 (%)": t["zmiana_straty_pct"].map(lambda v: pl_num(v, 2)), "przedział 90%": t["ci90"].map(lambda c: f"{pl_num(c[0], 2)} do {pl_num(c[1], 2)}")})"""),
    MD("""**Luka nie tłumaczy słabego wyniku.** Przed ETF-ami H8 przegrywa także w dniach, w których miara była dostępna (+0,96%), a najwyraźniej w 2021 r., przy pełnych danych (+2,34%). Lepszy był dopiero 2023 r. (−1,48%), ale przedział obejmuje zero."""),
    MD("""## 3. O której kończy się doba?

Kryptowaluty handluje się bez przerwy, więc „dzień” jest umowny. W całej pracy doba kończy się o północy UTC, bo tak publikowane są prawie wszystkie dane. Tu przesuwamy koniec doby na 12 godzin i liczymy H8 od nowa, z tym samym zestawem miar opóźnionych tak, by nic nie pochodziło z przyszłości. **Reguła ustalona z góry:** efekt nie zależy od godziny, jeśli średnia ze wszystkich 12 godzin jest istotna."""),
    CODE("""H = J("day_end_hours"); h = pd.DataFrame(H["tests"]).query("okres == 'po ETF'").sort_values("godzina_utc"); se = (h["zmiana_pct"] / h["t"]).abs()
fig, ax = plt.subplots(figsize=(10.5, 3.7)); ax.errorbar(h["godzina_utc"], h["zmiana_pct"], yerr=1.96 * se, fmt="o", ms=8, color=BLUE, elinewidth=2)
ax.axhline(0, color=INK2, lw=0.8, ls=":"); m = H["laczny"]["zmiana_pct"]; ax.axhline(m, color=ORANGE, lw=1.6); ax.text(23.2, m, f"średnia 12 godzin\\n{pl_num(m, 2)}%", color=INK, fontsize=9, va="center")
ax.annotate("północ UTC\\n(ta praca)", (0, H["polnoc"]), xytext=(9, -26), textcoords="offset points", fontsize=9, color=INK); ax.annotate("zamknięcie giełd w USA: 20 lub 21 UTC", (20, 1.45), fontsize=9, color=INK2, ha="center")
ax.set_xticks(range(0, 24, 2)); ax.set_xlim(-1, 27); ax.set_xlabel("godzina końca doby (UTC)"); ax.set_ylabel("zmiana straty (%)"); ax.set_title("Efekt H8 zależnie od tego, kiedy kończy się doba (w dół = lepiej)"); fig.tight_layout(); plt.show()
print(f"Test łączny: {m:+.2f}% (p = {H['laczny']['p_jednostronne']:.3f}); mediana {H['mediana']:+.2f}%; godzin z p < 0,05: {H['godziny_p005']} z {H['godziny']}")
o = pd.DataFrame(J("hours_options")["laczne"]); o["wynik (6 godzin)"] = fmt(o); print("Inne dane w ogonie, średnio dla 6 godzin (pomocniczo):"); o.set_index("ogon")[["wynik (6 godzin)", "p_holm"]].round(3)"""),
    MD("""### Czy północ naprawdę jest wyjątkowa?

Wykres wyżej pokazuje co drugą godzinę, a północ liczy na innym źródle ceny. Tu są wszystkie 24 godziny, każda na cenach z Binance. Sprawdzamy trzy rzeczy: czy efekt jest pojedynczą „igłą” o północy, czy północ różni się od pozostałych godzin bardziej, niż wynikałoby z przypadku, i czy cały efekt powstaje w pierwszych minutach nowej doby. To opis, a reguły zapisano przed uruchomieniem.

Kod: `src/risk/midnight.py`."""),
    CODE("""MN = J("midnight"); g = pd.DataFrame(MN["tests"]).query("rodzaj == 'godzina'"); se = (g["zmiana_pct"] / g["t"]).abs(); B_ = MN["B"]
order = [(x + 12) % 24 for x in range(24)]; g = g.assign(se=se).set_index("x").loc[order]; pos = np.arange(24)
fig, ax = plt.subplots(figsize=(10.5, 3.7)); ax.errorbar(pos, g["zmiana_pct"], yerr=1.96 * g["se"], fmt="o", ms=7, color=BLUE, elinewidth=1.6)
ax.axhline(0, color=INK2, lw=0.8, ls=":"); m = B_["srednia_24"]["srednia_pct"]; ax.axhline(m, color=ORANGE, lw=1.6); ax.text(23.6, m, f"średnia 24 godzin\\n{pl_num(m, 2)}%", color=INK, fontsize=9, va="center")
ax.annotate("północ UTC", (12, g.loc[0, "zmiana_pct"]), xytext=(-8, -4), textcoords="offset points", fontsize=9, color=INK, ha="right")
ax.set_xticks(pos[::2]); ax.set_xticklabels(order[::2]); ax.set_xlim(-0.8, 28); ax.set_xlabel("godzina końca doby (UTC)"); ax.set_ylabel("zmiana straty (%)"); ax.set_title("Efekt H8 dla każdej godziny końca doby, ceny z Binance (w dół = lepiej)"); fig.tight_layout(); plt.show()
p1 = lambda d: f"{pl_num(d['srednia_pct'], 2)}% (p = {d['p_dwustronne']:.3f}, dwustronnie)"
print(f"Średnia ze wszystkich godzin: {p1(B_['srednia_24'])}"); print(f"Północ minus pozostałe godziny: {p1(B_['polnoc_minus_reszta'])}")
c = pd.DataFrame(MN["tests"]).query("rodzaj == 'skrot'").copy(); c["wynik"] = fmt(c); c["prognozowany zwrot"] = c["x"].map({15: "od 00:15 do końca doby", 60: "od 01:00", 120: "od 02:00"}); display(c.set_index("prognozowany zwrot")[["wynik"]])
print(f"10 najlepszych dni daje {100 * MN['D']['udzial_10_dni']:.0f}% całej przewagi o północy; gdy doba kończy się o 2:00, w te same dni przewagi nie ma (średnio {-MN['D']['te_same_dni_polnoc_pct'] / 100:.1f} przeciętnej dziennej straty o północy, {abs(MN['D']['te_same_dni_o_2_pct']) / 100:.1f} o 2:00)")"""),
    MD("""### Krótsze okna: czy nastroje działają w ciągu dnia?

Dzielimy dobę na trzy okna po 8 godzin i prognozujemy ryzyko każdego z nich danymi znanymi o północy. Osobno: zostawiamy dane z północy bez zmian i przesuwamy tylko początek prognozowanych 24 godzin. **Reguła ustalona z góry:** główny test to średnia z trzech okien ośmiogodzinnych."""),
    CODE("""IW = pd.DataFrame(J("intraday_windows")["tests"]); w = IW[IW["okres"] == "po ETF"].copy(); w["wynik"] = fmt(w)
w["rodzaj"] = w["czesc"].map({"A": "okna 8-godzinne", "B": "24 godziny od danej pory, dane z północy"}); w.set_index(["rodzaj", "okno"])[["wynik"]]"""),
    MD("""### Czy wynik zależy od źródła ceny?

Ceny zamknięcia pochodzą z Yahoo, które w pojedyncze dni się myli: 14.12.2021 podaje zmianę −0,3%, a Binance i Coinbase zgodnie +3,45%. Za błąd uznajemy dzień, w którym Yahoo różni się od Binance o ponad 0,5 pkt proc., a obie giełdy zgadzają się co do 0,2 pkt. Od 24.12.2026 cała praca używa cen z poprawionymi zamknięciami (`src/market/corrections.py`). **Reguła ustalona przed testem:** główny wariant to wszystkie zmienne cenowe z Binance. Test dodaliśmy po znalezieniu błędów. Tabela pokazuje drugie podejście; pierwsze, jeszcze przed poprawkami w panelu, dało −1,1% (p = 0,073), czyli wynik niezaliczony."""),
    CODE("""PS = J("price_source"); p = pd.DataFrame(PS["tests"]); bl = pd.Series(PS["bledne_dni"]); g2 = p[p["okres"] == "po ETF"].set_index("wariant")
fig, ax = plt.subplots(1, 2, figsize=(11.5, 3.4), gridspec_kw={"width_ratios": [1, 1.5]}); ax[0].bar(bl.index, bl.values, color=BLUE, width=0.7)
for i, v in enumerate(bl.values): ax[0].text(i, v + 0.8, str(v), ha="center", fontsize=9, color=INK)
ax[0].grid(axis="x", visible=False); ax[0].set_ylabel("liczba dni w roku"); ax[0].set_title("Dni z błędną ceną w Yahoo")
nm = ["cena poprawiona (praca)", "Yahoo z błędami (dawniej)", "zwrot z Coinbase", "Binance (wszystkie zmienne z ceny)"]
forest(ax[1], g2.loc[nm], ["Cena poprawiona (ta praca)", "Yahoo z błędami", "Zwrot z Coinbase", "Wszystko z Binance (test główny)"], "Efekt H8 po ETF-ach zależnie od źródła ceny"); fig.tight_layout(); plt.show()
p["wynik"] = fmt(p); display(p.pivot_table(index="wariant", columns="okres", values="wynik", aggfunc="first", sort=False))
PR = J("price_recheck"); print("H4 i H5 na cenach z błędami i na poprawionych:")
print(f"  H5 (niezgoda a zmiana reżimu): p = {PR['h5']['Yahoo']['p']:.4f} -> {PR['h5']['poprawiona']['p']:.4f}"); print(f"  H4 (niezgoda a zmienność 30 dni): t = {PR['h4']['Yahoo']['t']:.2f} -> {PR['h4']['poprawiona']['t']:.2f}")"""),
    MD("""### Czy model nie znał danych przed ich publikacją?

Dawna wersja panelu zakładała, że raport CFTC wychodzi zawsze w piątek. Po zamknięciu rządu USA (2018/19 i X–XI 2025) i po ataku na firmę ION (2023) raporty wychodziły nawet 47 dni później. Dane z blockchaina i przepływy ETF za dany dzień są z kolei znane dopiero po północy. Prawdziwe daty CFTC są już w całej pracy; tu opóźniamy też pozostałe dane. **Reguła ustalona z góry:** główny jest wariant z wszystkimi prawdziwymi datami."""),
    CODE("""PL = pd.DataFrame(J("publication_lags")["tests"]); PL["wynik"] = fmt(PL); PL.pivot_table(index="wariant", columns="okres", values="wynik", aggfunc="first", sort=False)"""),
    MD("""**Dwie rzeczy znalezione przy kontroli danych (30.12.2026).** Coin Metrics poprawia przepływy na giełdy do ok. 10 dni wstecz, więc ostateczna wartość nie była znana danego dnia. Premii Coinbase brakuje w 46 dniach 2025–2026, bo plik z cenami godzinowymi ma dziury. Reguła ustalona z góry: H8 od tego nie zależy, jeśli p < 0,05 i zostaje co najmniej połowa efektu. Pierwszy wiersz to test główny dla przepływów, ostatni dla premii. Wariant bez przepływów wypada lepiej niż model z pracy, ale to obserwacja po fakcie i modelu nie zmieniamy.

Kod: `src/risk/flow_vintage.py`, `src/risk/premium_gaps.py`."""),
    CODE("""FV = pd.concat([pd.DataFrame(J(f)["tests"]) for f in ("flow_vintage", "premium_gaps")]); FV["wynik"] = fmt(FV)
FV[FV["wariant"] != "praca"].pivot_table(index="wariant", columns="okres", values="wynik", aggfunc="first", sort=False)"""),
    MD("""## 4. Czy wynik zależy od miary zmienności i od losowości uczenia?

Zmienność dzienną da się policzyć na wiele sposobów. Podmieniamy miarę w obu porównywanych modelach. Osobno: modele uczące się losowo (XGBoost, lasy, LSTM) uruchamiamy z 20 ziarnami losowości i sprawdzamy, czy wniosek „dodatkowe dane nie pomagają” zależy od ziarna."""),
    CODE("""g = etf("measure_checks"); nm = ["UTC, 5 min (praca)", "RV: 1 min", "RV: 15 min", "RV: 60 min", "RV: realized kernel", "RV: 60 min, Coinbase", "UTC, dane opóźnione", "Nowy Jork 16:00"]
fig, ax = plt.subplots(figsize=(9.5, 4.4)); forest(ax, g.loc[nm], ["Co 5 min (ta praca)", "Co 1 min", "Co 15 min", "Co 60 min", "Realized kernel", "Co 60 min, cena z Coinbase", "Dane nastrojów opóźnione o dzień", "Doba nowojorska (koniec 16:00)"], "Efekt H8 przy innych miarach zmienności, po ETF-ach"); fig.tight_layout(); plt.show()
SE = pd.DataFrame(J("seeds")["dodane_dane"]); SE["różnica (pkt %)"] = [f"{a:+.1f} ({b:+.1f} do {c:+.1f})" for a, b, c in zip(SE["mediana_pkt"], SE["min"], SE["max"])]
print("Model z dodatkowymi danymi wobec tego samego modelu bez nich, prognoza zmienności; mediana (min do max) z 20 ziaren, plus = dodatkowe dane szkodzą:")
SE.rename(columns={"h": "horyzont (dni)", "ziarna_gorsze": "ziarna, w których szkodzą"}).set_index("porownanie")[["horyzont (dni)", "różnica (pkt %)", "ziarna, w których szkodzą"]]"""),
    MD("""## 5. Czy da się to jeszcze poprawić?

Każdą nową daną dokładamy do modelu H8 i porównujemy z H8 bez niej. Zero oznacza, że nic nie wnosi. Po poprawce na liczbę prób żadna zmiana nie jest istotną poprawą."""),
    CODE("""N = pd.concat([pd.DataFrame(J(f)["tests"]) for f in ("new_measures", "engagement")]).assign(k="p_jednostronne"); q = pd.DataFrame(J("gamma_exposure")["vs_pelny"]); mc = pd.DataFrame(J("memecoins")["tests"])
D = pd.concat([N, q[q["vs"] == "H8"], mc]).sort_values("zmiana_pct", ascending=False); D["wariant"] = D["wariant"].replace({"H8, ton ważony": "Ton Reddita ważony zaangażowaniem", "H8 + gex": "H8 + gamma opcji", "H8 + nowicjusze": "H8 + udział nowicjuszy na Reddicie", "H8 + liczba nowych": "H8 + liczba nowych kont na Reddicie", "H8 + Solana": "H8 + ruch na Solanie (memecoiny)", "H8 + wszystkie": "H8 + wszystkie nowe miary naraz"}); D = D[D["wariant"].str.contains("^H8 [+]|ważony")]
fig, ax = plt.subplots(figsize=(9.5, 0.42 * len(D) + 1.2)); y = np.arange(len(D)); ax.scatter(D["zmiana_pct"], y, s=70, color=BLUE, zorder=3); ax.hlines(y, 0, D["zmiana_pct"], color=BLUE, lw=2)
for a, i in zip(D["zmiana_pct"], y): ax.annotate(pl_num(a, 2) + "%", (a, i), xytext=(9 if a >= 0 else -9, 0), textcoords="offset points", ha="left" if a >= 0 else "right", va="center", fontsize=9)
ax.axvline(0, color=INK2, lw=0.8); ax.set_yticks(y, D["wariant"]); ax.grid(axis="y", visible=False); ax.margins(x=0.18); ax.set_xlabel("zmiana straty vs H8 (%), w prawo = gorzej"); ax.set_title("Nowe dane dołożone do modelu H8, po ETF-ach"); fig.tight_layout(); plt.show()
TS = pd.DataFrame(J("tail_shape")["tests"]); TS["wynik"] = [f"{a:+.2f} (p {b:.3f})" for a, b in zip(TS["zmiana"], TS["p_jednostronne"])]
print("Inne sposoby opisu ogona (zmiana w %, minus = lepiej; ogon-CRPS ocenia cały lewy ogon naraz):"); TS[TS["okres"] == "po ETF"].set_index(["pomysl", "model", "odniesienie", "miara"])[["wynik"]]"""),
    MD("""### Czy z tekstów da się wyczytać więcej niż ton?

Dwie próby na postach z Reddita. (1) LLM ocenił 65 tys. postów pod kątem strachu i tego, czy autor spodziewa się krachu. Te miary zastępują nastroje w modelu ryzyka. (2) Zamiast skali „pozytywny–negatywny” używamy całych wektorów znaczenia postów do prognozy zmienności. Reguły ustalono przed uruchomieniem (`src/llm/emotions.py`, `src/text/post_vectors.py`)."""),
    CODE("""EM = json.load(open("data/processed/llm/emotions.json", encoding="utf-8")); t = pd.DataFrame(EM["tests"]); t["wynik"] = fmt(t); print("Ogon zależny od emocji zamiast nastrojów grup, zmiana straty wobec HAR + rynek:")
display(t.pivot_table(index="wariant", columns="okres", values="wynik", aggfunc="first", sort=False)); PV = pd.DataFrame(json.load(open("data/processed/nlp/post_vectors.json", encoding="utf-8"))["tests"]); PV["wynik"] = fmt(PV)
print("Wektory postów dodane do prognozy zmienności, zmiana błędu:"); PV.rename(columns={"h": "horyzont (dni)"}).pivot_table(index="horyzont (dni)", columns="okres", values="wynik", aggfunc="first", sort=False)"""),
    MD("""## 6. Kiedy H8 szkodzi: epizody stresu

Stres = dni, w których indeks strachu z opcji (DVOL) jest wyższy niż w 80% wcześniejszej historii. Sąsiednie dni stresu nie są niezależne, dlatego losujemy całe epizody, a nie pojedyncze dni."""),
    CODE("""S = J("stress_models"); e = S["epizody"]; L = pd.DataFrame(e["lista"]); T = pd.DataFrame(S["tests"]); T["wynik"] = fmt(T)
fig, ax = plt.subplots(figsize=(9.5, 3.4)); y = np.arange(len(L))[::-1]; ax.barh(y, L["srednia"], color=[ORANGE if v > 0 else BLUE for v in L["srednia"]], height=0.6)
ax.axvline(0, color=INK2, lw=0.8); ax.set_yticks(y, [f"{a} – {b} ({n} dni)" for a, b, n in zip(L["od"], L["do"], L["dni"])]); ax.grid(axis="y", visible=False)
ax.set_xlabel("o ile strata H8 jest wyższa niż HAR + rynek (% średniej straty); w prawo = H8 szkodzi"); ax.set_title("Osiem epizodów stresu 2021–2026"); fig.tight_layout(); plt.show()
print(f"Średnio w stresie {e['zmiana_pkt']:+.1f} pkt, 95% przedział {e['ci95'][0]:.1f} do {e['ci95'][1]:.1f}, p = {e['p_dwustronne']:.3f}")
T.pivot_table(index=["model", "odniesienie"], columns="okres", values="wynik", aggfunc="first", sort=False).fillna("–")"""),
    MD("""### Najgorsze dni: co modele mówiły dzień wcześniej?

Bierzemy 15 największych spadków dziennych od 2021 r. i łączymy sąsiednie dni, co daje 12 epizodów. VaR 1% to spadek, który powinien być przekroczony raz na sto dni. Niezgoda to miejsce w rankingu dni z lat 2021–2026 (50 = dzień typowy, 100 = największa niezgoda). To opis, a nie test: dni wybrano dlatego, że były złe."""),
    CODE("""CR = J("crises"); c = pd.DataFrame(CR["epizody"]); b = lambda v, z: f"{pl_num(v, 1)}" + (" ✗" if z < v else "")
t = pd.DataFrame({"dzień": c["dzien"], "zdarzenie": c["zdarzenie"], "zwrot (%)": [pl_num(v, 1) for v in c["zwrot"]]} | {n: [b(v, z) for v, z in zip(c["VaR1 " + n], c["zwrot"])] for n in ("HAR + rynek", "H8", "GARCH-t", "historia 500 dni")} | {"niezgoda dzień wcześniej": c["dzień przed: div_rozrzut"].round(0).astype(int)})
print("✗ = spadek głębszy niż VaR 1%. Przekroczenia na 12 epizodów:", ", ".join(f"{k} {v}" for k, v in CR["przekroczenia"].items())); t.set_index("dzień")"""),
    MD("""### Wzrosty, uczenie VaR i ES razem, skala DVOL, osobny kurs USDT

Cztery dodatkowe sprawdzenia (reguły w `src/risk/model_variants.py`). „Dni stresu” liczone są tu względem tej samej straty odniesienia co cały okres 2021–2026."""),
    CODE("""MV = pd.DataFrame(J("model_variants")["tests"]); m = MV[MV["okres"].isin(["po ETF", "2021–2026", "dni stresu"])].copy(); m["p"] = m["p_jednostronne"].fillna(m.get("p_dwustronne"))
m["wynik"] = fmt(m, "p"); m.pivot_table(index=["model", "odniesienie"], columns="okres", values="wynik", aggfunc="first", sort=False).fillna("–")"""),
    MD("""### Na czym polega przewaga i czy da się ją przewidzieć?

H8 może wygrać na dwa sposoby: ostrzec mocniej przed dniem dużej straty albo nie straszyć bez potrzeby w zwykły dzień. Każdy dzień trafia do jednego z czterech pól, a wkłady sumują się do całego wyniku. „Duża strata” to zwrot gorszy niż VaR 5% modelu HAR + rynek.

To opis istniejącego wyniku, a nie nowy test, dlatego nie podajemy wartości p. Reguły zapisano przed uruchomieniem w `src/risk/when_wins.py`."""),
    CODE("""WW = J("when_wins"); fig, axes = plt.subplots(1, 2, figsize=(11, 2.9), sharex=True, sharey=True)
lab = ["ostrzega mocniej,\\nduża strata", "ostrzega mocniej,\\nzwykły dzień", "ostrzega słabiej,\\nduża strata", "ostrzega słabiej,\\nzwykły dzień"]
for ax, k in zip(axes, ("przed ETF", "po ETF")):
    M = pd.DataFrame(WW["mechanizm"][k]); y = np.arange(4)[::-1]; ax.barh(y, M["wklad_pkt"], color=[BLUE if v > 0 else ORANGE for v in M["wklad_pkt"]], height=0.6)
    for yy, v, n in zip(y, M["wklad_pkt"], M["dni"]): ax.text(v + (0.08 if v > 0 else -0.08), yy, f"{pl_num(v, 1)} pkt ({n} dni)", va="center", ha="left" if v > 0 else "right", fontsize=8.5, color=INK2)
    ax.axvline(0, color=INK2, lw=0.8); ax.grid(axis="y", visible=False); ax.set_xlim(-4.3, 4.3); ax.set_title(f"{'Po ETF-ach' if k == 'po ETF' else 'Przed ETF-ami'}: razem {pl_num(M['wklad_pkt'].sum(), 1)}%")
axes[0].set_yticks(np.arange(4)[::-1], lab); fig.supxlabel("wkład do przewagi H8 nad HAR + rynek (w prawo = H8 lepsza)", fontsize=9.5); fig.tight_layout(); plt.show()
w = {}
for k in ("przed ETF", "po ETF"):
    M = pd.DataFrame(WW["mechanizm"][k]).set_index(["H8", "dzien"])["dni"]; w[k] = {d: f"{M['ostrzejsza', d]} z {M[:, d].sum()} ({100 * M['ostrzejsza', d] / M[:, d].sum():.0f}%)" for d in ("duża strata", "zwykły")}
display(pd.DataFrame(w).T.rename(columns={"duża strata": "H8 ostrzegała mocniej w dniach dużej straty", "zwykły": "w zwykłe dni"}))
t = pd.concat({k: pd.DataFrame(v).set_index("typ") for k, v in WW["osuwanie_skok"].items()}); pd.DataFrame({"dni": t["dni"], "średni zwrot (%)": t["sredni_zwrot"].round(1), "średnia przewaga H8 (pkt)": t["srednia_przewaga"].round(0)})"""),
    MD("""Druga tabela dzieli dni dużej straty na **osuwanie** (spadek rozłożony na cały dzień) i **skok** (duża część ruchu w jednej świecy 5-minutowej).

Trzecia, poniżej, sprawdza, czy z góry widać, kiedy H8 wygra. Dni dzielimy na trzy równe grupy według tego, co było wiadomo dzień wcześniej. Gdyby któraś zmienna wskazywała dobre dni, różnica między skrajnymi grupami miałaby ten sam znak przed i po ETF-ach."""),
    CODE("""t = pd.DataFrame(WW["tercyle"]); s = lambda v: " / ".join(pl_num(x, 1) for x in v)
display(pd.DataFrame({"przed ETF-ami: niskie / średnie / wysokie": t["przed ETF"].map(s), "po ETF-ach": t["po ETF"].map(s), "powtarza się": t["powtarza_sie"].map({True: "tak", False: "nie"})}).set_index(t["zmienna"].rename("średnia przewaga H8 (pkt) według:")))
d = WW["drzewo"]; print("Drzewo decyzyjne: przewaga w dniach, w których każe użyć H8, minus pozostałe dni (pkt)")
for k, n in (("przed -> po", "uczone przed ETF-ami, sprawdzone po"), ("po -> przed", "uczone po ETF-ach, sprawdzone przed"), ("bloki po ETF", "pięć bloków po ETF-ach")): print(f"  {n}: {pl_num(d[k]['poza'], 1)}" + (f" (na danych, na których się uczyło: {pl_num(d[k]['w_probie'], 1)})" if "w_probie" in d[k] else ""))"""),
    MD("""## 7. Ile powiedzą nam prognozy na żywo?

Łączymy dotychczasowy wynik z ostrożnym założeniem wyjściowym (efekt najpewniej bliski zeru) i pytamy, jakie jest prawdopodobieństwo, że nastroje naprawdę poprawiają prognozę ryzyka. Potem dokładamy trzy możliwe wyniki testu na żywo (do 31.05.2027)."""),
    CODE("""BY = J("bayes"); rows = {}
for k, n in (("12 godzin", "średnia z 12 godzin końca doby"), ("tylko północ", "tylko północ UTC")):
    d = BY[k]; rows[(n, "dziś, po danych historycznych")] = d["po_historii"]; rows |= {(n, x): v for x, v in d["przyklady"].items() if isinstance(v, dict)}
Q = pd.DataFrame(rows).T; pd.DataFrame({"P(H8 poprawia)": [f"{100 * v:.0f}%" for v in Q["p_poprawa"]], "P(poprawia o ponad 1%)": [f"{100 * v:.0f}%" for v in Q["p_poprawa_ponad_1pct"]], "95% przedział efektu": [f"{a:+.1f}% do {b:+.1f}%" for a, b in Q["przedzial_95"]]}, index=pd.MultiIndex.from_tuples(Q.index, names=["dane", "moment"]))"""),
    MD("""## 8. Czy to ma znaczenie dla zwykłego portfela?

Większość inwestorów trzyma w Bitcoinie tylko małą część pieniędzy. Bierzemy portfel akcji S&P 500 i obligacji USA (60:35) z różnym udziałem Bitcoina i liczymy jego ryzyko dwa razy: raz z prognozą ryzyka BTC tylko z rynku, raz z H8. Reszta jest identyczna. To opis, nie test; reguły zapisano przed uruchomieniem. Obligacje są przybliżone z rentowności 10-letniej, a weekendy pominięte. Kod: `src/risk/portfolio_weight.py`."""),
    CODE("""PW = pd.DataFrame(J("portfolio_weight")["wyniki"]); e = PW[PW["okres"] == "po ETF"]; u = [f"{100 * w:.0f}%" for w in e["udzial_btc"]]
fig, axs = plt.subplots(1, 2, figsize=(11.5, 3.6), gridspec_kw={"wspace": 0.3}); x = np.arange(len(e))
axs[0].bar(x, e["roznica_VaR_mediana_proc"], color=BLUE, width=0.6); axs[0].set_title("O ile H8 zmienia VaR portfela (mediana, %)")
axs[1].bar(x, e["zmiana_fz0"], color=ORANGE, width=0.6); axs[1].axhline(0, color=INK2, lw=0.8); axs[1].set_title("Zmiana straty prognozy (w dół = H8 lepsza)")
for ax in axs: ax.set_xticks(x, u); ax.set_xlabel("udział Bitcoina w portfelu"); ax.grid(axis="x", visible=False)
plt.show()
pd.DataFrame({"okres": PW["okres"], "udział BTC": [f"{100 * w:.0f}%" for w in PW["udzial_btc"]], "sesje": PW["sesje"], "typowy VaR 2,5% portfela (%)": PW["VaR_baza_mediana"], "H8 zmienia VaR o (mediana, %)": PW["roznica_VaR_mediana_proc"], "zmiana straty FZ0 (%)": PW["zmiana_fz0_proc"], "przekroczenia: rynek (%)": PW["przekroczenia_baza_proc"], "przekroczenia: H8 (%)": PW["przekroczenia_h8_proc"]}).style.format(precision=2).hide(axis="index")"""),
    MD("## 9. Wnioski\n\n_WNIOSKI_"),
]

if __name__ == "__main__":
    from src.risk.inside_conclusions import TEXT
    B.CELLS, B.NB_PATH = CELLS, NB_PATH
    B.build(TEXT)
