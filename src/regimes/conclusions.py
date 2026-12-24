"""Tekst wniosków notebooka 03 (oddzielnie, bo zależy od wyników - aktualizować po przeliczeniu)."""

TEXT = """**Wynik wstępny dla H5: częściowe potwierdzenie.** Spośród nastrojów trzech grup i miar ich rozbieżności tylko **rozrzut** (ogólna niezgoda tłumu, wielorybów i instytucji) istotnie zmienia prawdopodobieństwa przejść między reżimami — i robi to w przewidywanym kierunku: wysoka niezgoda skraca okresy spokoju.

1. **Bitcoin ma reżimy — wynik Ardii i in. (2019) się powtarza.** Na dziennych zwrotach 09.2014–12.2026 najlepszy według BIC jest dwureżimowy MS(2)-GARCH-t (BIC niższy o ok. 38 od najlepszego modelu z jednym reżimem, GARCH-t). Asymetria (GJR) nic nie wnosi — w BTC spadki nie podnoszą zmienności bardziej niż wzrosty. Reżimy różnią się poziomem zmienności (ok. 64% vs 77% rocznie) i grubością ogonów (ν ≈ 2,3 vs 3,9) i są trwałe (ok. 40 i 80 dni).

2. **Reżimy w sensie „spokój — burza” widać najlepiej w danych tygodniowych.** Model Markowa na zmienności tygodniowej wybiera dwa reżimy: spokojny (ok. 33% rocznie, średnio ok. 19 tygodni) i burzliwy (ok. 70%, ok. 16 tygodni). HMM na parze (zwrot, zmienność) daje trzy poziomy zmienności, ale **bez podziału na hossę i bessę** — reżimy BTC różnią się przede wszystkim ryzykiem, nie kierunkiem ceny (spójne z wnioskiem 5 z notebooka 02). Wszystkie definicje są ze sobą zgodne (korelacje 0,4–0,7).

3. **Burza to okres niezgody, ale w skali tygodni niezgoda jej nie wyprzedza.** W tygodniach reżimu burzliwego rozrzut jest średnio o ok. 0,45 odch. std. wyższy niż w spokojnym, a średnie poziomy nastrojów trzech grup się nie różnią. Wokół wejść w reżim burzliwy (sekcja 3) rozrzut jest jednak płaski przez 12 tygodni przed wejściem i rośnie dopiero w tygodniu wejścia i po nim. Najwyraźniejszy ruch to **gwałtowny spadek indeksu wielorybów dokładnie w tygodniu wejścia** (napływy na giełdy, budzenie się starych monet) — wieloryby reagują razem z rynkiem, a nie przed nim. To tylko 8 wejść od 2018, więc opis, a nie test.

4. **Test H5 w próbie (TVTP).** Dziennie rozrzut zmienia przejścia wyraźnie (LR ≈ 11,7, p ≈ 0,003 — wynik przechodzi także poprawkę Bonferroniego na 7 testowanych miar). Wzrost rozrzutu o 1 odch. std. podnosi dzienną szansę wyjścia ze spokoju z ok. 17% do ok. 24%. Efekt **pozostaje** po kontroli bieżącej zmienności (p ≈ 0,003), zmienności i zwrotu (p ≈ 0,007) oraz poziomów nastrojów trzech grup (p ≈ 0,0003). Z pojedynczych grup na granicy istotności jest tylko tłum (p ≈ 0,07); wieloryby i instytucje nie zmieniają przejść (instytucje — zupełnie, p ≈ 1). Tygodniowo kierunek jest ten sam, ale słabszy: sam rozrzut p ≈ 0,03, ponad bieżącą zmiennością p ≈ 0,08, ponad poziomami grup p ≈ 0,06 (przed uzupełnieniem Reddita 0,005).

5. **Poza próbą (prognozy kroczące 2021–2026) efekt jest mały, ale ma ten sam kierunek i rośnie po wejściu ETF-ów.**
   - Dziennie model z rozrzutem ma najlepszy log score ze wszystkich pięciu modeli i zyskuje względem modelu ze stałymi przejściami stopniowo przez cały okres, ale różnica jest nieistotna (DM p ≈ 0,3). Model z samą bieżącą zmiennością zyskiwał do 2023, potem tracił — rozrzut nie jest jej zamiennikiem.
   - Prognoza wariancji (QLIKE): na całym okresie model z rozrzutem jest istotnie lepszy od modelu ze stałymi przejściami (p ≈ 0,01), a **po 11.01.2024 modele z rozrzutem są najlepsze ze wszystkich i przewaga jest wyraźna (błąd niższy o ok. 3,5%, p ≈ 0,003–0,005)**; przed ETF-ami przewaga jest mniejsza i na granicy istotności (p ≈ 0,06). To ten sam wzór co w notebooku 02: po instytucjonalizacji rynku niezgoda aktorów niesie więcej informacji o ryzyku (argument dla H6).
   - VaR 5%: model z rozrzutem ma istotnie niższą stratę kwantylową (p ≈ 0,02; przed uzupełnieniem Reddita p ≈ 0,12) i przekroczenia bez skupisk (test DQ p ≈ 0,98). VaR 1% zawodzi we wszystkich modelach — przekroczenia przychodzą seriami (DQ odrzuca), co przenosimy do H8.
   - Tygodniowo rozrzut nic nie poprawia poza próbą, a modele z bieżącą zmiennością są przeuczone (gorszy log score i trafność reżimu).

6. **Interpretacja.** Rozrzut działa w **krótkim horyzoncie**: skraca spokój (wejścia w kilkudniowe wybuchy zmienności) i poprawia dzienną prognozę ryzyka, szczególnie po wejściu ETF-ów. Dla długich, wielotygodniowych okresów burzy nie jest sygnałem wyprzedzającym. Wynik łączy się z H4 — niezgoda aktorów jest sygnałem *ryzyka*, nie kierunku — i z hipotezą rynków adaptacyjnych: gdy grupy uczestników przestają się zgadzać, rynek szybciej przechodzi w niestabilną dynamikę, a siła tego związku zmienia się wraz ze składem rynku.

7. **Odporność: dużą część sygnału niesie pozycjonowanie dużych traderów.** Bez stosunku long/short największych traderów Binance (miara w indeksie wielorybów, dostępna od 01.2021) rozrzut zmienia przejścia słabiej, ale nadal istotnie na pełnej próbie (LR ≈ 7,0, p ≈ 0,03; przed uzupełnieniem Reddita p ≈ 0,07). Na próbie od 2021 r., gdy ta miara istnieje, bez niej efektu nie ma (p ≈ 0,26 wobec 0,02 z nią). Wynik H5 od 2021 r. dotyczy więc w praktyce niezgody między pozycjami dużych graczy na derywatach a resztą rynku (zob. notebook 09, sekcja 6).

**Ograniczenia.**
- Na próbie od 02.2018 (od kiedy są wszystkie trzy warstwy) dzienny MS-GARCH wybiera inny kształt reżimów niż na pełnej próbie: spokój i **krótkie wybuchy** zmienności (ok. 2 dni). Dzienny test H5 dotyczy więc wejść w takie wybuchy, a tygodniowy — długich okresów burzy; w tym drugim efekt jest słabszy.
- Wejść w reżim burzliwy jest od 2018 niewiele (8), a błędy współczynników TVTP są duże — o efekcie przesądza test LR, a nie pojedyncze współczynniki.
- Okres poza próbą to 6 lat i 24 estymacje; zyski z rozrzutu są małe w log score, a ich istotność zależy od miary i podokresu. Wyników po ETF-ach (ok. 3 lata) nie można jeszcze uogólniać.
- Indeks rozrzutu ma skład zmienny w czasie i zawiera standaryzację z ostatnich 365 dni (notebook 02). Zmienność zrealizowana (cel QLIKE) liczona z 5-minutowych świec Binance — kompletna od 2022 r.

**Dalej:**
- H8: pełna ocena modeli ryzyka (VaR 1% i ES, skośny t, modele z rozrzutem w równaniu wariancji, nie tylko w przejściach),
- H6: formalny test zmiany po ETF-ach (przerwa strukturalna w efekcie rozrzutu),
- H3: wpływ zdarzeń — czy szoki informacyjne przesuwają rynek między reżimami."""
