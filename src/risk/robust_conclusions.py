"""Tekst wniosków notebooka 13 - aktualizować po przeliczeniu."""

TEXT = """**W skrócie:** wynik H8 po ETF-ach nie zależy od słabego modelu bazowego ani od wyboru funkcji straty. Zależy jednak od jednej miary pozycji traderów, której nie udało się potwierdzić na innym rynku, i odwraca się w dniach stresu. Najmocniejszym rywalem jest rynek opcji: samo ryzyko wyczytane z cen opcji daje po ETF-ach tak samo dobrą prognozę. Zysk dotyczy tylko prognozy na jeden dzień i modelu zmienności typu HAR. Typowy zysk we wszystkich rozsądnych wariantach to ok. 1,2%, a nie 2,1% jak w naszym modelu.

**Co wzmacnia H8**

1. **Silniejszy model bazowy nie zabiera zysku.** HAR + rynek z miarami jakości, semiwariancją i skokami prognozuje lepiej (strata VaR–ES −0,6% w latach 2021–2026, p = 0,004). Nastroje w ogonie dokładają do niego po ETF-ach kolejne −1,7% (p = 0,018).
2. **Wynik nie zależy od wyboru funkcji straty.** Po ETF-ach model H8 jest lepszy dla 92–98% progów na diagramach Murphy'ego i dla żadnego nie jest istotnie gorszy.
3. **Ostrożniejsze p-wartości go nie obalają.** Z asymptotyką dla małych prób p rośnie z 0,011 do 0,016 po ETF-ach i z 0,037 do 0,045 w teście 2025–2026.
4. **Zysk zostaje, gdy oba modele uczą się na błędach.** Po automatycznej korekcie conformal H8 nadal bije HAR + rynek po ETF-ach (−2,1%, p = 0,015).

**Co osłabia H8**

5. **Pozycje największych traderów nie powtarzają się na innym rynku.** Ta sama miara z ETH nie daje nic ponad model bez pozycji (p = 0,66), a H4 traci z nią istotność (t = 1,6 zamiast 2,4). Kontrakt COIN-M ma te dane dopiero od 30.06.2026, za krótko na test.
6. **W dniach stresu nastroje szkodzą.** W latach 2021–2026 strata rośnie wtedy o 7,5%, a w pozostałych dniach spada o 0,9% (różnica p < 0,001). Prawie wszystkie takie dni (121 ze 124) są sprzed ETF-ów, więc nie wiadomo, jak model zachowa się w następnym kryzysie. Najdroższy był upadek FTX: 6–20.11.2022 odpowiada za 0,8 z 1,0 pkt straty H8 sprzed ETF-ów. Bez tych dwóch tygodni nastroje przed ETF-ami ani nie szkodzą, ani nie pomagają (+0,2%; sprawdzone po obejrzeniu wykresu).
7. **Data podziału ma znaczenie.** Test, który sam szuka okresu przewagi, znajduje ją w oknie 02.2025–12.2026, ale nieistotnie (p = 0,21). Podział na ETF-ach musi więc wynikać z teorii, a nie z danych.
8. **Rynek opcji wie prawie tyle samo.** VaR i ES wyczytane z cen opcji biją HAR + rynek po ETF-ach o 2,4% (p = 0,034), a H8 nie jest od nich lepszy (+0,3%, p = 0,61). Test główny, czy nastroje dodają coś do kształtu uśmiechu zmienności, minimalnie nie przechodzi: −1,3%, p = 0,059. Porównanie dodane po wynikach jest korzystniejsze: przy uśrednianiu z opcjami H8 jest lepszym partnerem niż HAR + rynek (−1,2%, p = 0,006), ale średnia nie bije istotnie samych opcji (−0,6%, p = 0,18).
9. **Nastroje pomagają tylko na jeden dzień naprzód.** Po ETF-ach strata spada o 2,2% dla 1 dnia, ale o 0,1% dla 7 dni, a dla 30 dni rośnie o 2,3% (nieistotnie). Wspólny test trzech horyzontów nie potwierdza przewagi (średnio 0,0%, p = 0,49), choć w symulacji odrzuca on zbyt łatwo (19% zamiast 5%).
10. **W GARCH-MIDAS nastroje nie działają** (−0,1%, p = 0,39), także w samym ogonie (−0,4%, p = 0,29). To kolejna klasa modeli po GAS, ES-CAViaR i lasach (notebook 12), w której efektu nie widać. Sam GARCH-MIDAS jest lepszy od GARCH-t (−3,1%, p = 0,044), ale gorszy od HAR + rynek (+3,1%).
11. **Nasz wariant jest jednym z najlepszych, więc −2,1% to raczej wynik zawyżony.** Policzyliśmy 216 wersji modelu, 3 daty podziału i 4 miary straty. Kierunek jest stabilny: 93% z 2592 wyników to poprawa, a mediana wynosi −1,25%. Test główny minimalnie nie przechodzi (p = 0,052). Dla łącznej straty po 11.01.2024 nasz model jest lepszy niż 98% z 216 wersji, które średnio dają ok. −1,2%. Za rozsądny szacunek efektu należy uznać ok. 1,2%.
12. **Posty nic nie wnoszą do H8.** Bez sentymentu postów mediana jest taka sama (−1,3%). Zysk pochodzi z zachowań rynkowych (pozycje, przepływy, premie), a nie z tekstów. To zgodne z H1.

**Dodatkowo**

13. **Niezgoda wewnątrz tłumu nie pomaga** w prognozie VaR i ES (+0,3%, nieistotne). Po ETF-ach wiąże się nawet z niższą zmiennością w kolejnym miesiącu (t = −2,4), odwrotnie niż niezgoda między grupami (t = 2,3). To dwie różne rzeczy (korelacja 0,03).
14. **ES z modeli HAR jest zbyt ostrożny**, przy poziomie 1% o ok. 15–20%, i nie przechodzi testu kalibracji. GARCH-t go przechodzi, choć ma wyższą stratę. Liczba przekroczeń VaR jest bliska obiecanej.
15. **Korekta conformal naprawia kalibrację, ale nie obniża straty.** Po ETF-ach oba modele HAR przechodzą z nią test na wszystkich poziomach. Strata H8 się jednak nie zmniejsza (+0,4%, p = 0,72), więc test główny korekty nie przeszedł. Korekta jest rozsądna tam, gdzie liczy się zgodność z deklarowanym poziomem ryzyka.

**Co z tego wynika.** Teza „po wejściu ETF-ów nastroje grup poprawiają prognozę ogona na następny dzień w modelu HAR” jest dobrze podparta na tej próbie. Nie wolno jej rozszerzać na dłuższe horyzonty ani na inne klasy modeli. Nie można natomiast twierdzić, że nastroje wyraźnie dodają coś ponad rynek opcji: to wynik na granicy istotności. Trzeba też napisać trzy zastrzeżenia: ponad 40% zysku daje jedna miara z jednej giełdy (bez niej nastroje wciąż biją fałszywe, p = 0,028; notebook 12), model nie był sprawdzony w kryzysie po ETF-ach, a wybór daty podziału opiera się na teorii."""
