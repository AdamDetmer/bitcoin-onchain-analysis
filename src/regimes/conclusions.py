"""Tekst wniosków notebooka 03 (oddzielnie, bo zależy od wyników - aktualizować po przeliczeniu)."""

TEXT = """**Wynik wstępny dla H5: częściowe potwierdzenie.** Spośród nastrojów trzech grup i miar ich rozbieżności tylko **rozrzut** (ogólna niezgoda tłumu, wielorybów i instytucji) istotnie zmienia prawdopodobieństwa przejść między reżimami — i robi to w przewidywanym kierunku: wysoka niezgoda skraca okresy spokoju.

1. **Bitcoin ma reżimy — wynik Ardii i in. (2019) się powtarza.** Na dziennych zwrotach 09.2014–12.2026 najlepszy według BIC jest dwureżimowy MS(2)-GARCH-t (BIC niższy o ok. 38 od najlepszego modelu z jednym reżimem, GARCH-t). Asymetria (GJR) nic nie wnosi — w BTC spadki nie podnoszą zmienności bardziej niż wzrosty. Reżimy różnią się poziomem zmienności (ok. 64% vs 77% rocznie) i grubością ogonów (ν ≈ 2,3 vs 3,9) i są trwałe (ok. 40 i 80 dni).

2. **Reżimy w sensie „spokój — burza” widać najlepiej w danych tygodniowych.** Model Markowa na zmienności tygodniowej wybiera dwa reżimy: spokojny (ok. 33% rocznie, średnio ok. 19 tygodni) i burzliwy (ok. 70%, ok. 16 tygodni). HMM na parze (zwrot, zmienność) daje trzy poziomy zmienności, ale **bez podziału na hossę i bessę** — reżimy BTC różnią się przede wszystkim ryzykiem, nie kierunkiem ceny (spójne z wnioskiem 5 z notebooka 02). Wszystkie definicje są ze sobą zgodne (korelacje 0,4–0,7).

3. **Burza to okres niezgody, ale w skali tygodni niezgoda jej nie wyprzedza.** W tygodniach reżimu burzliwego rozrzut jest średnio o ok. 0,55 odch. std. wyższy niż w spokojnym, a średnie poziomy nastrojów trzech grup się nie różnią. Wokół wejść w reżim burzliwy (sekcja 3) rozrzut jest jednak płaski przez 12 tygodni przed wejściem i rośnie dopiero w tygodniu wejścia i po nim. Najwyraźniejszy ruch to **gwałtowny spadek indeksu wielorybów dokładnie w tygodniu wejścia** (napływy na giełdy, budzenie się starych monet) — wieloryby reagują razem z rynkiem, a nie przed nim. To tylko 8 wejść od 2018, więc opis, a nie test.

4. **Test H5 (TVTP).** Dziennie rozrzut zmienia przejścia wyraźnie (LR ≈ 13,6, p ≈ 0,001 — wynik przechodzi także poprawkę Bonferroniego na 7 testowanych miar). Wzrost rozrzutu o 1 odch. std. podnosi dzienną szansę wyjścia ze spokoju z ok. 18% do ok. 25%. Efekt **pozostaje** po kontroli bieżącej zmienności i zwrotu (p ≈ 0,03) oraz poziomów nastrojów trzech grup (p ≈ 0,005). Tygodniowo kierunek jest ten sam, a siła mniejsza: sam rozrzut p ≈ 0,05, ponad poziomami grup p ≈ 0,01, ponad bieżącą zmiennością p ≈ 0,08. Poziomy nastrojów pojedynczych grup nie zmieniają przejść istotnie (instytucje — zupełnie, p ≈ 0,75–0,99).

5. **Interpretacja.** Rozrzut działa w **krótkim horyzoncie**: dziennie wyraźnie skraca spokój (wejścia w kilkudniowe wybuchy zmienności), a dla długich, wielotygodniowych okresów burzy jest słabym i niepewnym sygnałem wyprzedzającym. Wynik łączy się z H4 — niezgoda aktorów jest sygnałem *ryzyka*, nie kierunku — i z hipotezą rynków adaptacyjnych: gdy grupy uczestników przestają się zgadzać, rynek szybciej przechodzi w niestabilną dynamikę. Tezy, że niezgoda zapowiada wielomiesięczne zmiany reżimu z wyprzedzeniem, dane na razie nie wspierają.

**Ograniczenia.**
- Na próbie od 02.2018 (od kiedy są wszystkie trzy warstwy) dzienny MS-GARCH wybiera inny kształt reżimów niż na pełnej próbie: spokój i **krótkie wybuchy** zmienności (ok. 2 dni). Dzienny test H5 dotyczy więc wejść w takie wybuchy, a tygodniowy — długich okresów burzy; w tym drugim efekt jest słabszy.
- Wejść w reżim burzliwy jest od 2018 niewiele (8), a błędy współczynników TVTP są duże — o efekcie przesądza test LR, a nie pojedyncze współczynniki.
- Wszystko jest w próbie; brak jeszcze oceny prognoz poza próbą.
- Rozrzut liczony z indeksów, których skład zmienia się w czasie (notebook 02).

**Dalej:**
- prognozy poza próbą: czy model TVTP z rozrzutem lepiej przewiduje wejścia w reżim burzliwy i VaR niż model ze stałymi przejściami (H8),
- osobno okres przed i po ETF-ach (H6),
- wpływ zdarzeń (H3) — czy szoki informacyjne przesuwają rynek między reżimami."""
