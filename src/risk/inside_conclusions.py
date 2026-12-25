"""Tekst wniosków notebooka 16 - aktualizować po przeliczeniu."""

TEXT = """**W skrócie:** efekt H8 jest prawdziwy w tym sensie, że nie tworzą go przypadkowe dane ani jedna miara zmienności. Jest jednak węższy, niż wyglądał: dotyczy tylko spadków i prognozy na całą dobę, zależy od godziny jej końca, a niosą go głównie miary pozycji i cen, nie nastroje z tekstów. Wszystkie liczby pochodzą z panelu po poprawkach z 24.12.2026 (błędne ceny z Yahoo, prawdziwe daty raportów CFTC).

**Skąd bierze się zysk**

1. **Najwięcej dają dwie miary:** premia Coinbase (−1,1 pkt proc.) i proporcja pozycji długich do krótkich wszystkich kont na Binance (−0,9). Instytucje dają razem −1,1, tłum −0,9, a wieloryby 0,0, czyli nic. Tłum pomaga przez swoje **pozycje**, nie przez **wpisy**: ton postów lekko pogarsza wynik (+0,1).
2. **Wiek monet (CDD) działa tylko w komplecie.** Usunięty z pełnego modelu kosztuje najwięcej ze wszystkich miar, ale jego średni wkład to tylko −0,2. W warstwie wielorybów równoważy przepływy na giełdy, które same szkodzą (+0,5).
3. **Nazwy miar obiecują za dużo.** Premia Coinbase po ETF-ach to głównie kurs USDT (z samym kursem w miejscu premii model daje −1,9%, prawie tyle co pełny), więc nie można jej nazwać popytem z USA. CDD zachowuje sygnał także bez monet starych, więc nie jest to sprzedaż długoterminowych posiadaczy.
4. **Pozycje największych traderów nie powtarzają się na drugiej giełdzie.** Ta sama miara z OKX nic nie wnosi (0,0%, p = 0,47) i jest ujemnie skorelowana z Binance (−0,3). Część zysku pochodząca z tej miary może więc być cechą jednej giełdy. Bez niej H8 daje po ETF-ach −1,4% (p = 0,03).

**Od czego wynik zależy**

5. **Od godziny końca doby: to najważniejsze ograniczenie.** O północy UTC poprawa wynosi 2,0%, a średnio dla 12 godzin 0,7% (p = 0,10). Znak jest wszędzie ten sam, ale istotność tylko o północy. Północ nie została wybrana pod wynik (tak publikowane są dane), lecz w pracy trzeba podać obie liczby. Północ i pozostałe godziny liczono na cenach z różnych źródeł; na cenach z samej Binance północ daje −1,6%, więc odstaje od reszty nieco mniej.
6. **Trochę od źródła ceny.** Yahoo miało ok. 175 dni z błędną ceną, prawie wszystkie sprzed 2023 r. Od 24.12.2026 cała praca używa cen poprawionych. Efekt wynosi 2,3% na cenach z błędami, 2,0% na poprawionych, 1,8% na zwrotach z Coinbase i 1,6% (p = 0,02), gdy wszystkie dane o cenie pochodzą z Binance. **Uczciwie trzeba dodać, że to drugie podejście:** pierwszy raz ten sam test główny liczyliśmy przed poprawkami i nie przeszedł (−1,1%, p = 0,07). Między podejściami zmieniły się daty raportów CFTC, przeliczona premia koreańska i 18 dni danych o wieku monet, czyli niewiele. Skoro tyle wystarczyło, by przekroczyć próg, wynik na Binance jest kruchy. Wyniki H4 i H5 od źródła ceny nie zależą.
7. **Od długości okna.** Dla okien 8-godzinnych nastroje nie pomagają (+0,6%, p = 0,77). Efekt dotyczy tylko prognozy na całą dobę.
8. **Od kierunku ruchu.** Przy ryzyku wzrostów, ważnym dla pozycji krótkich, nastroje nie pomagają (+0,2%, p = 0,62). Różnica między ogonami jest istotna (p = 0,035).
9. **Od stanu rynku.** W dniach stresu H8 szkodzi (p = 0,003), a tych dni są tylko 124 w ośmiu epizodach. Uczenie VaR i ES razem, z wygaszaniem nastrojów w stresie, usuwa tę szkodę (−1,3% wobec +3,0%), ale na całym okresie nie wygrywa istotnie (−0,7%, p = 0,075).

**Najgorsze dni (opis, nie test).** W 12 największych załamaniach od 2021 r. VaR 1% modeli HAR + rynek i H8 został przebity po 6 razy, GARCH-t 10 razy, a prostej symulacji historycznej 11 razy. Przewagę w kryzysach daje więc rynek opcji i zmienność, a nie nastroje. Niezgoda między grupami była dzień wcześniej wyższa niż zwykle w 11 z 12 przypadków, co pasuje do H4 i H5, ale tych dni nie wybrano losowo i nie jest to dowód.

**Od czego nie zależy**

10. **Od miary zmienności** (pięć innych: −1,7 do −2,1%, p < 0,02), **od opóźnienia danych o dzień** (−1,6%, p = 0,03), **od prawdziwych dat publikacji wszystkich danych** (−2,5%, p = 0,004; raporty CFTC z X–XII 2025 wyszły do 47 dni później, niż zakładał panel) **ani od skali indeksu strachu sprzed 2021 r.**, którą dopasowano na późniejszych danych (bez tego −1,9%, p = 0,01).
11. **Od ziarna losowości.** W prognozie zmienności dodatkowe dane szkodzą XGBoostowi na 7 i 30 dni w każdym z 20 uruchomień (na 1 dzień w 12), LSTM w 57 z 60, a zwykłemu lasowi w 20 z 20.
12. **Od sposobu opisu ogona.** Ocena całego lewego ogona naraz daje ten sam wynik (−0,95%, p = 0,025).

**Czy da się to poprawić?** Emocje odczytane przez LLM z 65 tys. postów (strach, przekonanie o krachu) pogarszają prognozę (+1,3%, p = 0,95), a pełna treść postów nie mówi nic o zmienności (0,0%, p = 0,73). Żadna z kilkunastu nowych miar też nie poprawia H8 istotnie: płynność, bazis CME, gamma opcji, płynność Fed, premia ETF-ów, memecoiny, nowi użytkownicy, osobny kurs USDT ani podaż stablecoinów. Zestaw danych jest wyczerpany i dalsze dokładanie zmiennych zwiększałoby tylko ryzyko trafienia przypadkiem.

**Co z tego dla pracy.** Uczciwe sformułowanie wyniku: po wejściu ETF-ów informacja o pozycjach i cenach uczestników rynku nieco poprawia jednodniową prognozę ryzyka spadku Bitcoina, ale poprawa jest mała (o północy 1,6 do 2,5% zależnie od źródła ceny i dat publikacji, średnio dla różnych godzin ok. 0,7%) i zależy od umownej godziny końca doby. Liczby 2,0% nie należy podawać bez tego zastrzeżenia. Po połączeniu z ostrożnym założeniem wyjściowym szansa na prawdziwą poprawę wynosi ok. 76%, a na poprawę większą niż 1% tylko 19%."""
