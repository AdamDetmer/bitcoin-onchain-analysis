"""Tekst wniosków notebooka 13 - aktualizować po przeliczeniu."""

TEXT = """**W skrócie:** wynik H8 po ETF-ach nie zależy od słabego modelu bazowego ani od wyboru funkcji straty. Zależy jednak od jednej miary pozycji traderów, której nie udało się potwierdzić na innym rynku, i odwraca się w dniach stresu. Najmocniejszym rywalem jest rynek opcji: samo ryzyko wyczytane z cen opcji daje po ETF-ach tak samo dobrą prognozę, choć nastroje dokładają coś do kształtu ogona z opcji. Zysk dotyczy tylko prognozy na jeden dzień i modelu zmienności typu HAR. Typowy zysk we wszystkich rozsądnych wariantach to ok. 1,2%, a nie 2,0% jak w naszym modelu.

**Co wzmacnia H8**

1. **Silniejszy model bazowy nie zabiera zysku.** HAR + rynek z miarami jakości, semiwariancją i skokami prognozuje lepiej (strata VaR–ES −0,5% w latach 2021–2026, p = 0,009). Nastroje w ogonie dokładają do niego po ETF-ach kolejne −1,6% (p = 0,015).
2. **Wynik nie zależy od wyboru funkcji straty.** Po ETF-ach model H8 jest lepszy dla 98–100% progów na diagramach Murphy'ego i dla żadnego nie jest istotnie gorszy.
3. **Ostrożniejsze p-wartości go nie obalają.** Z asymptotyką dla małych prób p rośnie z 0,006 do 0,009 po ETF-ach i z 0,024 do 0,033 w teście 2025–2026.
4. **Zysk zostaje, gdy oba modele uczą się na błędach.** Po automatycznej korekcie conformal H8 nadal bije HAR + rynek po ETF-ach (−2,1%, p = 0,012).

**Co osłabia H8**

5. **Pozycje największych traderów nie powtarzają się na innym rynku.** Ta sama miara z ETH nie daje nic ponad model bez pozycji (p = 0,70), a H4 traci z nią istotność (t = 1,4 zamiast 2,2). Kontrakt COIN-M ma te dane dopiero od 30.06.2026, za krótko na test.
6. **W dniach stresu nastroje szkodzą.** W latach 2021–2026 strata rośnie wtedy o 7,6%, a w pozostałych dniach spada o 0,7% (różnica p < 0,001). Prawie wszystkie takie dni (121 ze 124) są sprzed ETF-ów, więc nie wiadomo, jak model zachowa się w następnym kryzysie. Najdroższy był upadek FTX: 6–20.11.2022 odpowiada za 0,7 z 1,2 pkt straty H8 sprzed ETF-ów. Bez tych dwóch tygodni nastroje przed ETF-ami nadal lekko szkodzą (+0,6%; sprawdzone po obejrzeniu wykresu).
7. **Data podziału ma znaczenie.** Test, który sam szuka okresu przewagi, znajduje ją w oknie 02.2025–12.2026, ale nieistotnie (p = 0,19). Podział na ETF-ach musi więc wynikać z teorii, a nie z danych.
8. **Rynek opcji wie prawie tyle samo.** VaR i ES wyczytane z cen opcji biją HAR + rynek po ETF-ach o 2,4% (p = 0,029), a H8 nie jest od nich lepszy (+0,4%, p = 0,66). Test główny, czy nastroje dodają coś do kształtu uśmiechu zmienności, na poprawionych cenach przechodzi: −1,4%, p = 0,024 (przed poprawką p = 0,058, więc wynik jest kruchy, i nie przechodzi korekty na liczbę testów). Porównanie dodane po wynikach: przy uśrednianiu z opcjami H8 jest lepszym partnerem niż HAR + rynek (−1,1%, p = 0,004), ale średnia nie bije istotnie samych opcji (−0,5%, p = 0,23).
9. **Nastroje pomagają tylko na jeden dzień naprzód.** Na dniach wspólnych dla trzech horyzontów strata po ETF-ach spada o 1,9% dla 1 dnia i 0,2% dla 7 dni, a dla 30 dni rośnie o 2,7% (nieistotnie). Wspólny test nie potwierdza przewagi (średnio +0,2%, p = 0,52), choć w symulacji odrzuca on zbyt łatwo (21% zamiast 5%).
10. **W GARCH-MIDAS nastroje nie działają** (−0,2%, p = 0,24), także w samym ogonie (0,0%, p = 0,53). To kolejna klasa modeli po GAS, ES-CAViaR i lasach (notebook 12), w której efektu nie widać. Sam GARCH-MIDAS jest nieco lepszy od GARCH-t (−2,8%, p = 0,06), ale gorszy od HAR + rynek (+3,3%).
11. **Nasz wariant jest jednym z najlepszych, więc −2,0% to raczej wynik zawyżony.** Policzyliśmy 216 wersji modelu, 3 daty podziału i 4 miary straty. Kierunek jest stabilny: 92% z 2592 wyników to poprawa, a mediana wynosi −1,2%. Test główny minimalnie nie przechodzi (p = 0,052; dwa testy pomocnicze: 0,049 i 0,10). Dla łącznej straty po 11.01.2024 nasz model jest lepszy niż 93% z 216 wersji, które średnio dają ok. −1,2%. Za rozsądny szacunek efektu należy uznać ok. 1,2%.
12. **Posty nic nie wnoszą do H8.** Bez sentymentu postów mediana jest taka sama (−1,2%). Zysk pochodzi z zachowań rynkowych (pozycje, przepływy, premie), a nie z tekstów. To zgodne z H1.

**Dodatkowo**

13. **Niezgoda wewnątrz tłumu nie pomaga** w prognozie VaR i ES (+0,4%, nieistotne). Po ETF-ach wiąże się nawet z niższą zmiennością w kolejnym miesiącu (t = −2,3), odwrotnie niż niezgoda między grupami (t = 2,1). To dwie różne rzeczy (korelacja 0,03).
14. **ES z modeli HAR jest zbyt ostrożny**, przy poziomie 1% o ok. 16–21%, i nie przechodzi testu kalibracji. GARCH-t go przechodzi, choć ma wyższą stratę. Liczba przekroczeń VaR jest bliska obiecanej.
15. **Korekta conformal naprawia kalibrację, ale nie obniża straty.** Po ETF-ach oba modele HAR przechodzą z nią test na wszystkich poziomach. Strata H8 się jednak nie zmniejsza (+0,3%, p = 0,66), więc test główny korekty nie przeszedł. Korekta jest rozsądna tam, gdzie liczy się zgodność z deklarowanym poziomem ryzyka.

**Co z tego wynika.** Teza „po wejściu ETF-ów nastroje grup poprawiają prognozę ogona na następny dzień w modelu HAR” jest dobrze podparta na tej próbie. Nie wolno jej rozszerzać na dłuższe horyzonty ani na inne klasy modeli. O tym, że nastroje dodają coś ponad rynek opcji, można pisać tylko ostrożnie: test przeszedł dopiero po poprawieniu cen. Trzeba też napisać trzy zastrzeżenia: ok. 30% zysku znika bez jednej miary z jednej giełdy (nastroje wciąż wtedy biją fałszywe, p = 0,012; notebook 12), model nie był sprawdzony w kryzysie po ETF-ach, a wybór daty podziału opiera się na teorii."""
