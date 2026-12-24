"""Tekst wniosków notebooka 16 - aktualizować po przeliczeniu."""

TEXT = """**W skrócie:** efekt H8 jest prawdziwy w tym sensie, że nie tworzą go przypadkowe dane ani jedna miara zmienności. Jest jednak węższy, niż wyglądał: dotyczy tylko spadków, zależy od godziny końca doby i niosą go głównie miary pozycji i cen, a nie nastroje z tekstów.

**Skąd bierze się zysk**

1. **Najwięcej dają dwie miary:** premia Coinbase (−1,2 pkt proc.) i proporcja pozycji długich do krótkich wszystkich kont na Binance (−0,9). Instytucje dają razem −1,2, tłum −1,0, a wieloryby 0,1, czyli nic. Tłum pomaga przez swoje **pozycje**, nie przez **wpisy**: ton postów lekko pogarsza wynik (+0,1).
2. **Wiek monet (CDD) działa tylko w komplecie.** Usunięty z pełnego modelu kosztuje najwięcej ze wszystkich miar, ale jego średni wkład to tylko −0,1. W warstwie wielorybów równoważy przepływy na giełdy, które same szkodzą (+0,5).
3. **Nazwy miar obiecują za dużo.** Premia Coinbase po ETF-ach to głównie kurs USDT (sam kurs zachowuje 80% wkładu), więc nie można jej nazwać popytem z USA. CDD zachowuje sygnał także bez monet starych, więc nie jest to sprzedaż długoterminowych posiadaczy.
4. **Pozycje największych traderów nie powtarzają się na drugiej giełdzie.** Ta sama miara z OKX nic nie wnosi (0,0%, p = 0,53) i jest ujemnie skorelowana z Binance (−0,3). Część zysku pochodząca z tej miary może więc być cechą jednej giełdy. Bez niej H8 daje po ETF-ach −1,2% (p = 0,07).

**Od czego wynik zależy**

5. **Od godziny końca doby: to najważniejsze ograniczenie.** O północy UTC poprawa wynosi 2,1%, a średnio dla 12 godzin 0,7% (p = 0,13). Znak jest wszędzie ten sam, ale istotność tylko o północy. Północ nie została wybrana pod wynik (tak publikowane są dane), lecz w pracy trzeba podać obie liczby.
6. **Od kierunku ruchu.** Przy ryzyku wzrostów, ważnym dla pozycji krótkich, nastroje nie pomagają (+0,4%, p = 0,68). Różnica między ogonami jest istotna (p = 0,03).
7. **Od stanu rynku.** W dniach stresu H8 szkodzi, a tych dni są tylko 124 w ośmiu epizodach. Uczenie VaR i ES razem, z wygaszaniem nastrojów w stresie, usuwa tę szkodę (−1,4% wobec +2,2%), ale na całym okresie nie wygrywa istotnie (−0,4%, p = 0,15).

**Od czego nie zależy**

8. **Od miary zmienności** (pięć innych: −1,5 do −2,1%, p < 0,03), **od opóźnienia danych o dzień** (−1,9%, p = 0,02) **ani od skali indeksu strachu sprzed 2021 r.**, którą dopasowano na późniejszych danych (bez tego −2,0%, p = 0,01).
9. **Od ziarna losowości.** W prognozie zmienności dodatkowe dane nie pomagają XGBoostowi w 19–20 z 20 uruchomień, a zwykłemu lasowi w 20 z 20.

**Czy da się to poprawić?** Żadna z kilkunastu nowych miar nie poprawia H8 istotnie: płynność, bazis CME, gamma opcji, płynność Fed, premia ETF-ów, memecoiny, nowi użytkownicy, osobny kurs USDT ani podaż stablecoinów. Zestaw danych jest wyczerpany i dalsze dokładanie zmiennych zwiększałoby tylko ryzyko trafienia przypadkiem.

**Co z tego dla pracy.** Uczciwe sformułowanie wyniku: po wejściu ETF-ów informacja o pozycjach i cenach uczestników rynku nieco poprawia jednodniową prognozę ryzyka spadku Bitcoina, a wielkość tej poprawy (0,7 do 2,1%) zależy od umownej godziny końca doby. Po połączeniu z ostrożnym założeniem wyjściowym szansa na prawdziwą poprawę wynosi ok. 73%, a na poprawę większą niż 1% tylko 18%."""
