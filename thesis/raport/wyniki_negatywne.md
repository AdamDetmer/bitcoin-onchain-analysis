# Wyniki negatywne

Pytania z testem ustalonym przed policzeniem, w których wynik nie jest istotny: **54 z 71** testów głównych. Po poprawce na liczbę testów (Benjamini–Hochberg, 5%) istotnych zostaje 5, a po ostrzejszej, ważnej przy dowolnej zależności testów (Benjamini–Yekutieli), 3. Tabelę tworzy `src/summary/negative_results.py` z rejestru testów.

Przy H8 efekt to zmiana straty prognozy VaR/ES; minus oznacza poprawę. „Nieistotny” nie znaczy „zerowy”: testy mają ograniczoną moc, szczególnie po ETF-ach (1075 dni).

## H1

| Pytanie | Efekt | p | Co z tego wynika |
|---|---|---|---|
| Ton postów przewiduje zwrot w 7 dni | −0,60 | 0,11 | Nastroje nie dają przewidywać kierunku ceny; ewentualny związek jest odwrotny i słaby. |

## H2

| Pytanie | Efekt | p | Co z tego wynika |
|---|---|---|---|
| Nastrój tłumu zmienia prawdopodobieństwo przejścia reżimu | – | 0,07 (na granicy) | Sam nastrój nie zapowiada zmiany reżimu; robi to dopiero niezgoda między grupami (H5). |
| Ton postów zapowiada punkt zmiany zmienności | −0,07 | 0,60 | H2 negatywna także przy innej definicji zmiany. |
| Ton mediów zapowiada punkt zmiany zmienności | +0,09 | 0,49 | H2 negatywna także przy innej definicji zmiany. |

## H3

| Pytanie | Efekt | p | Co z tego wynika |
|---|---|---|---|
| Płytszy rynek przed publikacją wzmacnia reakcję | +0,07 | 0,82 | Silniejszej reakcji w bessie nie tłumaczy płynność rynku. |

## H6

| Pytanie | Efekt | p | Co z tego wynika |
|---|---|---|---|
| Związek grup z ryzykiem zmienił się po ETF-ach (30 dni) | – | 0,53 | Brak dowodu na trwałą zmianę w horyzoncie miesiąca. |
| Przepływ informacji instytucje -> tłum wzrósł po ETF-ach | +6,61 mbit | 0,09 (na granicy) | Kierunek zgodny z hipotezą, ale dowód za słaby. |

## H7

| Pytanie | Efekt | p | Co z tego wynika |
|---|---|---|---|
| Niepewność (VIX) zmienia przejścia reżimów | – | 0,49 | Reżimy Bitcoina nie zależą od niepewności na giełdzie. |
| Makro poprawia prognozę zmienności (1 dzień) | +1,72% | 0,06 (na granicy) | Dane makro raczej pogarszają prognozę na jutro. |

## H8

| Pytanie | Efekt | p | Co z tego wynika |
|---|---|---|---|
| Wszystkie 2592 warianty naraz (mediana) | −1,25% | 0,05 (na granicy) | Większość wariantów daje poprawę, ale wszystkie razem są na granicy istotności. |
| Nastroje w modelach z literatury | −0,12% | 0,28 | Zysk nie przenosi się na GAS, ES-CAViaR i lasy kwantylowe. |
| Powtórzenie na Ethereum | +1,02% | 0,90 | Efekt nie powtarza się na drugiej kryptowalucie. |
| Pozycje traderów z ETH i COIN-M vs bez pozycji | +0,19% | 0,65 | Pozycje traderów nic nie wnoszą. |
| Nastroje ponad rynek opcji | −1,30% | 0,06 (na granicy) | Po uwzględnieniu opcji zysk maleje i jest na granicy istotności. |
| Więcej miar z opcji (premia, struktura, butterfly) | +0,16% | 0,62 | Skośność i put/call wystarczają. |
| Niezgoda wewnątrz tłumu | +0,29% | 0,86 | Liczy się niezgoda między grupami, nie między postami. |
| Horyzonty 1, 7 i 30 dni razem | – | 0,50 | Efekt dotyczy tylko jednego dnia. |
| GARCH-MIDAS z nastrojami | −0,10% | 0,39 | Wolno zmienna składowa zmienności nie korzysta z nastrojów. |
| Samokorygujący się VaR (conformal) | +0,43% | 0,72 | Poprawia liczbę przekroczeń, ale nie samą prognozę. |
| Test fluktuacji (stabilność w czasie) | – | 0,21 | Nie da się wskazać okresu, w którym H8 wygrywa ponad wszelką wątpliwość. |
| Nastroje w modelach foundation | +0,03% | 0,53 | Chronos-2 i TimesFM nie korzystają z nastrojów. |
| Napięcie: nietypowy układ grup | +0,05% | 0,60 | Sama nietypowość układu grup nie ostrzega przed ryzykiem. |
| Ogon tylko z wieku monet i opcji | +0,08% | 0,53 | Prostszy model nie zastępuje pełnych warstw. |
| H8 z bezpiecznikiem w stresie vs HAR + rynek, 2021-2026 | −0,66% | 0,18 | Wyłączanie nastrojów w stresie pomaga za mało, by wygrać na całym okresie. |
| Kombinacja H8 i HAR + rynek z uczeniem wag, 2021-2026 | −0,51% | 0,12 | Uczenie wag nie jest lepsze od zwykłej średniej. |
| Przewaga H8 inna w dni robocze niż w weekend | +1,93 pkt % | 0,39 | Efekt nie jest związany z godzinami pracy instytucji. |
| Więcej przekroczeń VaR w dni wygasania opcji | – | 0,29 | Wygasanie opcji nie psuje prognoz. |
| Pozycje największych traderów z OKX w miejsce Binance | +0,03% | 0,53 | Sygnał z Binance nie powtarza się na drugiej giełdzie. |
| Nastroje pomagają także przy ryzyku wzrostów (prawy ogon) | +0,37% | 0,68 | Efekt dotyczy tylko spadków. |
| VaR i ES uczone razem, z wygaszaniem w stresie, 2021-2026 | −0,44% | 0,15 | Szkoda w stresie znika, ale na całym okresie zysk jest za mały. |
| Kurs USDT jako osobny czynnik | −0,04% | 0,46 | Rozdzielenie premii Coinbase i kursu USDT nic nie zmienia. |
| H8 w dobie nowojorskiej (koniec o 16:00) | −0,51% | 0,14 | Ważne ograniczenie: przy innym końcu doby efekt jest cztery razy mniejszy. |
| H8 średnio dla 12 godzin końca doby | −0,70% | 0,13 | Ważne ograniczenie: efekt zależy od godziny, istotny jest tylko o północy UTC. |
| H8 lepsza w całym lewym ogonie (ogon-CRPS) | −0,86% | 0,05 (na granicy) | Kierunek ten sam, wynik tuż za granicą istotności. |
| Samowzbudzające się straty (Hawkes-POT) vs HAR + rynek | −0,39% | 0,28 | Duże straty nie wywołują kolejnych ponad to, co wie prognoza zmienności. |
| Ujemna gamma wyznacza dni przegranej H8 | −2,39 | 0,16 | Pozycje dealerów opcji nie tłumaczą, kiedy H8 zawodzi. |
| H8 + spread Corwina-Schultza | +0,21% | 0,64 | Płynność nic nie wnosi. |
| H8 + spread Abdiego-Ranaldo | +0,18% | 0,78 | Płynność nic nie wnosi. |
| H8 + Amihud | +0,94% | 0,97 | Płynność nic nie wnosi. |
| H8 + bazis CME | +0,12% | 0,81 | Nic nie wnosi do ryzyka (zapowiada za to napływy do ETF-ów). |
| H8 + płynność netto Fed | +0,30% | 0,83 | Nic nie wnosi. |
| H8 + premia ETF-ów | +1,97% | 0,91 | Nic nie wnosi. |
| Ton Reddita ważony zaangażowaniem | +0,34% | 0,94 | Ważenie głosami nie poprawia tonu. |
| Napływ nowicjuszy na Reddicie | −0,28% | 0,29 | Zysk za mały, by go odróżnić od przypadku. |
| H8 + obrót na Solanie (memecoiny) | +0,55% | 0,99 | Aktywność memecoinów nic nie wnosi do ryzyka Bitcoina. |

## H4

| Pytanie | Efekt | p | Co z tego wynika |
|---|---|---|---|
| Niezgoda z pozycjami z OKX wyprzedza zmienność | −0,02 | 0,52 | To samo dla H4: bez pozycji z Binance niezgoda nie wyprzedza zmienności. |

## Tekst

| Pytanie | Efekt | p | Co z tego wynika |
|---|---|---|---|
| Memecoiny odciągają tłum od Bitcoina | +0,55 | 1,00 | Jest odwrotnie: ruch na memecoinach i liczba postów o Bitcoinie rosną razem. |
| Zmienność odczytana z tekstów sprzed 2021 r, (na wzór NVIX) | – | 0,32 | Miara działa tylko w okresie nauki, więc ją odrzucamy. |
| Przeciek przyszłości w modelu językowym (ChronoBERT) | +0,01 | 0,18 | Dobra wiadomość: nie widać, by model językowy znał przyszłość. |
| Tematy narracji przewidują zmienność | – | 0,78 | Tematy postów idą za zmiennością, a nie przed nią. |

## H5

| Pytanie | Efekt | p | Co z tego wynika |
|---|---|---|---|
| Niezgoda skraca spokój w modelu skoków | −0,21 | 0,67 | H5 potwierdza się tylko w modelu MS-GARCH; model skoków ma za mało przejść (5). |

## Zmienność

| Pytanie | Efekt | p | Co z tego wynika |
|---|---|---|---|
| TimesFM 3,0 vs HAR + rynek + warstwy (1 dzień) | +7,88% | 0,21 | Duży model nie jest lepszy od prostej regresji. |

## Kierunek

| Pytanie | Efekt | p | Co z tego wynika |
|---|---|---|---|
| Polymarket vs model (Brier) | −0,79% | 0,16 | Gracze i model trafiają tak samo dobrze. |
| Drugi model oceniający sygnał trendu | −2,38 pkt % rocznie | 0,65 | Nastroje nie mówią, kiedy zaufać sygnałowi kupna. |

## Oceniane progiem, a nie wartością p

| Próba | Warunek ustalony z góry | Wynik |
|---|---|---|
| Dostrojenie Chronos-2 na naszych danych | poprawa ma się utrzymać po 2024 r. | brak trwałej poprawy względem wersji bez dostrajania |
| Własny model sentymentu, podejście 1 (StockTwits) | lepszy na naszych korpusach | StockTwits AUC 0,90 wobec 0,70, ale na własnych korpusach nie lepszy |
| Własny model sentymentu, podejście 2 (uczony od LLM) | lepszy na StockTwits i w większości korpusów | AUC 0,765 wobec 0,701, lecz lepszy tylko w 1 z 4 korpusów; odrzucony |
| Zmienność odczytana z tekstów (na wzór NVIX) | odtwarza zmienność sprzed okresu nauki | korelacja 0,22 przed okresem nauki i −0,44 po nim; miara odrzucona |
