# Wyniki negatywne

Pytania z testem ustalonym przed policzeniem, w których wynik nie jest istotny: **76 z 97** testów głównych. Po poprawce na liczbę testów (Benjamini–Hochberg, 5%) istotnych zostaje 4, a po ostrzejszej, ważnej przy dowolnej zależności testów (Benjamini–Yekutieli), 3. Tabelę tworzy `src/summary/negative_results.py` z rejestru testów.

Przy H8 efekt to zmiana straty prognozy VaR/ES; minus oznacza poprawę. „Nieistotny” nie znaczy „zerowy”, dlatego ostatnia kolumna liczbowa podaje największą poprawę, jakiej dane jeszcze nie wykluczają (jednostronna granica 95%).

W 45 testach efekt to zmiana straty prognozy w procentach. **27 z nich wyklucza poprawę nawet o 1%**, 12 wyklucza poprawę o 2% (tyle daje H8), a 6 niczego nie rozstrzyga, bo danych jest za mało. Granice policzono po obejrzeniu wyników, osobno dla każdego testu (`src/summary/null_strength.py`). Dotyczą sprawdzonego modelu: inna miara albo inny model mogłyby dać więcej.

## H1

| Pytanie | Efekt | p | Największa możliwa poprawa | Co z tego wynika |
|---|---|---|---|---|
| Ton postów przewiduje zwrot w 7 dni | −0,61 | 0,10 | – | Nastroje nie dają przewidywać kierunku ceny; ewentualny związek jest odwrotny i słaby. |
| Ton Farcastera zapowiada zwrot w 7 dni | −0,28 | 0,57 | – | Także tłum krypto-natywny nie zna kierunku ceny. |

## H2

| Pytanie | Efekt | p | Największa możliwa poprawa | Co z tego wynika |
|---|---|---|---|---|
| Nastrój tłumu zmienia prawdopodobieństwo przejścia reżimu | – | 0,06 (na granicy) | – | Sam nastrój nie zapowiada zmiany reżimu; robi to dopiero niezgoda między grupami (H5). |
| Udział $BTC we wzmiankach na X zapowiada zmienność (7 dni) | +0,00 | 0,82 | – | W latach 2024–2026 uwaga na X nie ostrzega przed zmiennością; Wikipedia i Google w tych samych dniach też nie. |
| Wikipedia wyprzedza wzmianki na X | −0,01 | 0,74 | – | Nie widać, by wyszukiwanie wyprzedzało dyskusję; pomocniczo kolejność jest odwrotna. |
| Ton postów zapowiada punkt zmiany zmienności | −0,07 | 0,60 | – | H2 negatywna także przy innej definicji zmiany. |
| Ton mediów zapowiada punkt zmiany zmienności | +0,09 | 0,49 | – | H2 negatywna także przy innej definicji zmiany. |
| Liczba wpisów na Farcasterze zapowiada zmienność (7 dni) | +0,04 | 0,24 | – | Krótka próba po ETF-ach; uwaga na Farcasterze nic nie dodaje do rynku. |

## H3

| Pytanie | Efekt | p | Największa możliwa poprawa | Co z tego wynika |
|---|---|---|---|---|
| Płytszy rynek przed publikacją wzmacnia reakcję | +0,07 | 0,82 | – | Silniejszej reakcji w bessie nie tłumaczy płynność rynku. |
| Treść wiadomości (LLM) zapowiada zwrot w 15 minut | −0,00% | 0,78 | – | Cena rusza się zgodnie z treścią przed wiadomością, a nie po niej. |

## H6

| Pytanie | Efekt | p | Największa możliwa poprawa | Co z tego wynika |
|---|---|---|---|---|
| Związek grup z ryzykiem zmienił się po ETF-ach (30 dni) | – | 0,53 | – | Brak dowodu na trwałą zmianę w horyzoncie miesiąca. |
| Przepływ informacji instytucje -> tłum wzrósł po ETF-ach | +2,68 mbit | 0,32 | – | Kierunek zgodny z hipotezą, ale dowód za słaby. |
| Nastroje lub niezgoda wpływają na zmienność (CCM) | +0,09 | 0,35 | – | Metoda nieliniowa nie znajduje wpływu żadnej z grup ani niezgody na zmienność. |

## H7

| Pytanie | Efekt | p | Największa możliwa poprawa | Co z tego wynika |
|---|---|---|---|---|
| Niepewność (VIX) zmienia przejścia reżimów | – | 0,41 | – | Reżimy Bitcoina nie zależą od niepewności na giełdzie. |
| Makro poprawia prognozę zmienności (1 dzień) | +1,78% | 0,07 (na granicy) | żadna | Dane makro raczej pogarszają prognozę na jutro. |

## H8

| Pytanie | Efekt | p | Największa możliwa poprawa | Co z tego wynika |
|---|---|---|---|---|
| Wszystkie 2592 warianty naraz (mediana) | −1,19% | 0,05 (na granicy) | 2,4% | Większość wariantów daje poprawę, ale wszystkie razem są na granicy istotności. |
| Nastroje w modelach z literatury | −0,23% | 0,12 | 0,5% | Zysk nie przenosi się na GAS, ES-CAViaR i lasy kwantylowe. |
| Nastroje ponad rynek w samym ogonie | −1,69% | 0,05 (na granicy) | 3,4% | Gdy ogon może zależeć od samego rynku, dodatkowy zysk z niezgody jest tuż za granicą istotności. |
| Powtórzenie na Ethereum | +1,02% | 0,90 | 0,3% | Efekt nie powtarza się na drugiej kryptowalucie. |
| Pozycje traderów z ETH i COIN-M vs bez pozycji | +0,20% | 0,70 | 0,4% | Pozycje traderów nic nie wnoszą. |
| Więcej miar z opcji (premia, struktura, butterfly) | +0,19% | 0,61 | 0,9% | Skośność i put/call wystarczają. |
| Niezgoda wewnątrz tłumu | +0,40% | 0,98 | żadna | Liczy się niezgoda między grupami, nie między postami. |
| Horyzonty 1, 7 i 30 dni razem | – | 0,53 | – | Efekt dotyczy tylko jednego dnia. |
| GARCH-MIDAS z nastrojami | −0,20% | 0,24 | 0,7% | Wolno zmienna składowa zmienności nie korzysta z nastrojów. |
| Samokorygujący się VaR (conformal) | +0,34% | 0,66 | 1,0% | Poprawia liczbę przekroczeń, ale nie samą prognozę. |
| Test fluktuacji (stabilność w czasie) | – | 0,19 | – | Nie da się wskazać okresu, w którym H8 wygrywa ponad wszelką wątpliwość. |
| Nastroje w modelach foundation | −0,00% | 0,50 | 0,7% | Chronos-2 i TimesFM nie korzystają z nastrojów. |
| Napięcie: nietypowy układ grup | −0,15% | 0,19 | 0,4% | Sama nietypowość układu grup nie ostrzega przed ryzykiem. |
| Ogon tylko z wieku monet i opcji | −0,14% | 0,45 | 2,0% | Prostszy model nie zastępuje pełnych warstw. |
| H8 z bezpiecznikiem w stresie vs HAR + rynek, 2021-2026 | −0,55% | 0,18 | 1,5% | Wyłączanie nastrojów w stresie pomaga za mało, by wygrać na całym okresie. |
| Kombinacja H8 i HAR + rynek z uczeniem wag, 2021-2026 | −0,55% | 0,07 (na granicy) | 1,1% | Uczenie wag nie jest lepsze od zwykłej średniej. |
| Przewaga H8 inna w dni robocze niż w weekend | +2,00 pkt % | 0,33 | – | Efekt nie jest związany z godzinami pracy instytucji. |
| Więcej przekroczeń VaR w dni wygasania opcji | – | 0,28 | – | Wygasanie opcji nie psuje prognoz. |
| Pozycje największych traderów z OKX w miejsce Binance | −0,03% | 0,47 | 0,6% | Sygnał z Binance nie powtarza się na drugiej giełdzie. |
| Nastroje pomagają także przy ryzyku wzrostów (prawy ogon) | +0,24% | 0,62 | 1,0% | Efekt dotyczy tylko spadków. |
| VaR i ES uczone razem, z wygaszaniem w stresie, 2021-2026 | −0,73% | 0,07 (na granicy) | 1,6% | Szkoda w stresie znika, ale na całym okresie zysk jest za mały. |
| Kurs USDT jako osobny czynnik | −0,37% | 0,17 | 1,0% | Rozdzielenie premii Coinbase i kursu USDT nic nie zmienia. |
| H8 w oknach 8-godzinnych | +0,56% | 0,77 | 0,7% | Nastroje nie pomagają w prognozie na kilka godzin. |
| H8 w dobie nowojorskiej (koniec o 16:00) | −0,61% | 0,11 | 1,4% | Ważne ograniczenie: przy innym końcu doby efekt jest ok. trzy razy mniejszy. |
| H8 średnio dla 12 godzin końca doby | −0,73% | 0,10 (na granicy) | 1,7% | Ważne ograniczenie: efekt zależy od godziny, istotny jest tylko o północy UTC. |
| Samowzbudzające się straty (Hawkes-POT) vs HAR + rynek | −0,37% | 0,32 | 1,6% | Duże straty nie wywołują kolejnych ponad to, co wie prognoza zmienności. |
| Ujemna gamma wyznacza dni przegranej H8 | −2,01 | 0,18 | – | Pozycje dealerów opcji nie tłumaczą, kiedy H8 zawodzi. |
| H8 + spread Corwina-Schultza | +0,28% | 0,69 | 0,7% | Płynność nic nie wnosi. |
| H8 + spread Abdiego-Ranaldo | −0,03% | 0,47 | 0,6% | Płynność nic nie wnosi. |
| H8 + Amihud | +0,70% | 0,93 | poniżej 0,1% | Płynność nic nie wnosi. |
| H8 + bazis CME | +0,12% | 0,81 | 0,1% | Nic nie wnosi do ryzyka (zapowiada za to napływy do ETF-ów). |
| H8 + płynność netto Fed | +0,28% | 0,79 | 0,3% | Nic nie wnosi. |
| H8 + premia ETF-ów | +2,75% | 0,92 | 0,5% | Nic nie wnosi. |
| Ton Reddita ważony zaangażowaniem | +0,19% | 0,85 | 0,1% | Ważenie głosami nie poprawia tonu. |
| Napływ nowicjuszy na Reddicie | −0,32% | 0,25 | 1,1% | Zysk za mały, by go odróżnić od przypadku. |
| H8 + obrót na Solanie (memecoiny) | +0,35% | 0,95 | żadna | Aktywność memecoinów nic nie wnosi do ryzyka Bitcoina. |
| H8 + dźwignia (otwarte pozycje do rezerw giełd) | +0,77% | 0,85 | 0,4% | Dźwignia rynku nie poprawia prognozy ryzyka ponad H8. |
| H8 + otwarte pozycje do obrotu | −0,03% | 0,45 | 0,4% | Druga miara dźwigni też nic nie dodaje. |
| H8 + koszt dźwigni (funding ponad SOFR) | +0,47% | 0,98 | żadna | Koszt dźwigni zapowiada zmienność w skali tygodnia, ale silnie pokrywa się z nastrojem tłumu (korelacja 0,77) i nie poprawia VaR na jutro. |
| Ceny opcji poprawione o CDD i premię Coinbase | −1,44% | 0,06 (na granicy) | 2,9% | Kierunek zgodny z hipotezą, wynik tuż za granicą istotności; warto sprawdzić na nowych danych. |
| Alarm H8 dla zakupu opcji put | +1,19 pkt % rocznie | 0,17 | – | Lepsza prognoza ryzyka nie przekłada się na opłacalne zabezpieczenie: opcje kosztują więcej, niż dają. |
| Nastroje z Bitcoina a ryzyko Solany | −1,15% | 0,15 | 2,9% | Znak właściwy i wynik lepszy niż dla nastrojów przesuniętych w czasie, ale za słaby wobec samego rynku. |
| Strach i przekonanie o krachu z LLM zamiast nastrojów | +1,34% | 0,95 | poniżej 0,1% | Emocje odczytane z postów nie mówią nic o ryzyku; także bardziej szczegółowe pytania do LLM nie ratują tekstów. |
| H8 z karą L1 w ogonie vs zwykła H8 | +0,41% | 0,99 | żadna | Ograniczenie wag osłabia H8 po ETF-ach; pomaga tylko w dniach stresu. |
| H8 na mocniejszej bazie, z karą L1 (wybrana z 8 wariantów), 2021-2026 | −1,09% | 0,07 (na granicy) | 1,9% | Najlepszy wariant dostrojonej H8, ale wybrany po obejrzeniu wyników; po poprawce na 8 wariantów jest tuż za granicą. Kandydat do sprawdzenia na nowych danych. |
| H8 + cztery sygnały naraz (rozjazd fundingu, górnicy, opłaty, cisza) | +4,41% | 0,92 | 0,9% | Dodatkowe sygnały tylko dokładają szumu; żaden osobno też nie pomaga. |

## H4

| Pytanie | Efekt | p | Największa możliwa poprawa | Co z tego wynika |
|---|---|---|---|---|
| Niezgoda z pozycjami z OKX wyprzedza zmienność | −0,02 | 0,39 | – | To samo dla H4: bez pozycji z Binance niezgoda nie wyprzedza zmienności. |

## H5

| Pytanie | Efekt | p | Największa możliwa poprawa | Co z tego wynika |
|---|---|---|---|---|
| Dźwignia steruje przejściami reżimów | +0,36 LR | 0,83 | – | Poziom dźwigni nie zapowiada zmiany reżimu. |
| Niezgoda skraca spokój w modelu skoków | −0,22 | 0,68 | – | H5 potwierdza się tylko w modelu MS-GARCH; model skoków ma za mało przejść (5). |

## Kierunek

| Pytanie | Efekt | p | Największa możliwa poprawa | Co z tego wynika |
|---|---|---|---|---|
| Model godzinowy zarabia po usunięciu błędów oceny | −0,08 % na transakcję | 0,76 | – | Wysoki Sharpe modeli godzinowych można uzyskać samymi błędami oceny; po ich usunięciu zysku nie ma. |
| Polymarket vs model (Brier) | −0,78% | 0,16 | 1,7% | Gracze i model trafiają tak samo dobrze. |
| Drugi model oceniający sygnał trendu | −2,52 pkt % rocznie | 0,66 | – | Nastroje nie mówią, kiedy zaufać sygnałowi kupna. |

## Tekst

| Pytanie | Efekt | p | Największa możliwa poprawa | Co z tego wynika |
|---|---|---|---|---|
| Przeciek w LLM: modele o różnych datach wiedzy | −0,01 | 0,36 | – | Test nie rozstrzyga: kontrola metody nie wyszła, bo małe modele nie znają cen sprzed swojej daty wiedzy. |
| Memecoiny odciągają tłum od Bitcoina | +0,55 | 1,00 | – | Jest odwrotnie: ruch na memecoinach i liczba postów o Bitcoinie rosną razem. |
| Zmienność odczytana z tekstów sprzed 2021 r, (na wzór NVIX) | −0,01 | 0,32 | – | Miara działa tylko w okresie nauki, więc ją odrzucamy. |
| Przeciek przyszłości w modelu językowym (ChronoBERT) | +0,01 | 0,18 | – | Dobra wiadomość: nie widać, by model językowy znał przyszłość. |
| Tematy narracji przewidują zmienność | – | 0,77 | – | Tematy postów idą za zmiennością, a nie przed nią. |
| Wektory postów przewidują zmienność (7 dni) | +0,00% | 0,72 | poniżej 0,1% | W treści postów nie ma informacji o zmienności, którą pominęłaby zwykła skala nastroju. |
| Udział postów pisanych przez AI od 2024 r, ponad 1% | +1,16 % postów | 0,12 | – | Dobra wiadomość: warstwa tłumu to nadal głównie ludzie, o ile detektor radzi sobie z nowszymi modelami. |

## Zmienność

| Pytanie | Efekt | p | Największa możliwa poprawa | Co z tego wynika |
|---|---|---|---|---|
| TimesFM 3,0 vs HAR + rynek + warstwy (1 dzień) | +7,69% | 0,21 | 2,5% | Duży model nie jest lepszy od prostej regresji. |
| Cechy przepływu zleceń poprawiają prognozę zmienności | −0,52% | 0,63 | 2,3% | Średnia wielkość i liczba transakcji nie mówią nic ponad to, co jest już w cenach i obrocie. |

## Oceniane progiem, a nie wartością p

| Próba | Warunek ustalony z góry | Wynik |
|---|---|---|
| Dostrojenie Chronos-2 na naszych danych | poprawa ma się utrzymać po 2024 r. | brak trwałej poprawy względem wersji bez dostrajania |
| Własny model sentymentu, podejście 1 (StockTwits) | lepszy na naszych korpusach | StockTwits AUC 0,90 wobec 0,70, ale na własnych korpusach nie lepszy |
| Własny model sentymentu, podejście 2 (uczony od LLM) | lepszy na StockTwits i w większości korpusów | AUC 0,765 wobec 0,701, lecz lepszy tylko w 1 z 4 korpusów; odrzucony |
| Własny model sentymentu, podejście 3 (nauka na nieopisanych tekstach krypto, DAPT) | lepszy na StockTwits i w większości korpusów | AUC 0,773 wobec 0,701, lecz lepszy tylko w 1 z 4 korpusów; odrzucony |
| Zmienność odczytana z tekstów (na wzór NVIX) | odtwarza zmienność sprzed okresu nauki | korelacja 0,22 przed okresem nauki i −0,44 po nim; miara odrzucona |
