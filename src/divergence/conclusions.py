"""Tekst wniosków notebooka 02 (oddzielnie, bo zależy od wyników - aktualizować po przeliczeniu)."""

TEXT = """**Wynik wstępny dla H4: częściowe potwierdzenie.** Niezgoda grup uczestników rynku zapowiada **ryzyko (zmienność) w horyzoncie tygodni, ale nie kierunek ceny**. Ponad nastrojem samego tłumu niezgoda wnosi informację **tylko po wejściu ETF-ów** — wcześniej ryzyko zapowiadała głównie euforia tłumu (test zmiany: notebook 09).

1. **Trzy grupy zachowują się różnie.** Indeks tłumu jest umiarkowanie skorelowany z indeksem instytucji (ok. 0,50) — oba reagują na ten sam rynek — a indeks wielorybów jest od nich praktycznie niezależny, a z tłumem lekko ujemnie skorelowany (ok. −0,09; po ETF-ach −0,14): wieloryby częściej działają wbrew nastrojowi tłumu. To uzasadnia budowę osobnych warstw zamiast jednego „indeksu sentymentu”.

2. **Niezgoda zapowiada wyższą zmienność.** W najwyższym kwintylu rozrzutu trzech grup średnia zmienność w kolejnych 30 dniach wynosi ok. 65% rocznie wobec 51–57% w pozostałych. W regresjach z kontrolą bieżącej zmienności (jak w modelu HAR) rozrzut jest istotny w horyzoncie 7 dni (t ≈ 2,7) i 30 dni (t ≈ 2,3); w horyzoncie 90 dni efekt znika (t ≈ 1,4). Istotna jest też różnica kierunkowa tłum − wieloryby (t ≈ 3,1–3,2), a tłum − instytucje jest na granicy (t ≈ 1,9–2,0); w horyzoncie 90 dni obie są istotne (t ≈ 2,2–2,4).

3. **Na całym okresie dominuje euforia tłumu.** Sam nastrój tłumu zapowiada zmienność najsilniej (t ≈ 3,8). Gdy do regresji wchodzą poziomy wszystkich trzech indeksów, na całym okresie istotny pozostaje tłum (t ≈ 3,2), a rozrzut nie (t ≈ 1,6, sekcja 4.4) — różnice kierunkowe działają więc w dużej mierze przez nastrój tłumu.

4. **Po wejściu ETF-ów niezgoda zyskuje znaczenie.** Przed 11.01.2024, przy kontroli poziomów trzech indeksów, zmienność zapowiada nastrój tłumu (t ≈ 2,4), a rozrzut nie (t ≈ 0,9); po wejściu ETF-ów rozrzut jest istotny (t ≈ 2,6), a tłum słabnie do granicy istotności (t ≈ 1,7). Formalny test tej zmiany (notebook 09, H6) jest nieistotny.

5. **Kierunek ceny: brak efektu rozbieżności.** Żadna miara rozbieżności nie przewiduje istotnie zwrotu w kolejnych 30 dniach (|t| < 1,9). W najwyższym kwintylu rozbieżności tłum − instytucje obsunięcia o ponad 20% zdarzają się częściej (ok. 27% dni wobec 9–14% w pozostałych kwintylach), a w regresji z kontrolą zmienności różnica jest na granicy istotności (t ≈ −2,1). Silniej głębsze obsunięcia zapowiada sam wysoki nastrój tłumu (t ≈ −3,0), więc i ten efekt idzie głównie przez euforię tłumu. Rozbieżność jest więc miarą ryzyka, nie sygnałem kierunkowym.

6. **Sygnał niezgody niesie pozycjonowanie dużych traderów.** W indeksie o stałym składzie (tylko miary dostępne od 2018 r.) rozrzut nie zapowiada zmienności (t ≈ 0,4); zostaje nastrój tłumu (t ≈ 2,2) i różnica tłum − wieloryby (t ≈ 2,0). Cały efekt rozrzutu pochodzi z jednej miary — stosunku long/short największych traderów Binance w indeksie wielorybów (od 01.2021): bez niej efekt znika, z nią wraca także w indeksie o stałym składzie (notebook 09, sekcja 6). H4 w wersji „niezgoda zapowiada ryzyko” jest więc w praktyce wynikiem o rozbieżności między pozycjami dużych graczy na derywatach a nastrojem reszty rynku.

**Uwaga o danych.** W zmienności zrealizowanej brakuje pojedynczych dni (przerwy techniczne Binance, 5–8 dni w roku do 2021 r.). Wcześniejsza wersja wymagała kompletnego okna 30 dni i przez to traciła ok. 500 dni z lat 2018–2021; teraz średnie liczone są przy co najmniej 80% dni okna. Ta poprawka osłabiła wynik dla rozrzutu ponad poziomami indeksów (wcześniej t ≈ 2,4) i wzmocniła różnice kierunkowe.

**Ograniczenia.** Wyniki pochodzą z regresji w próbie, z nakładającymi się oknami (stąd błędy HAC); skład warstw zmienia się w czasie wraz z dostępnością źródeł; miary wielorybów z blockchainu zawierają wolumen pozorny (Makarov i Schoar, 2021); sentyment postów (tweety, Reddit, Bluesky — gotowy model Twitter-RoBERTa, po odfiltrowaniu botów, notebook 06) jest już w warstwie tłumu — od 22.12 z pełnym archiwum Reddita 2014–2026, bez luk — ale pochodzi z modelu bez dostrojenia do krypto. Zmienność zrealizowana liczona jest z 5-minutowych świec Binance; przejście z danych godzinowych osłabiło wyniki dla różnic kierunkowych i horyzontu 90 dni — wnioski opieramy na rozrzucie.

**Dalej:**
- zastąpić gotowy model sentymentu własnym, dostrojonym do krypto (etap NLP; luka 2020–2023 w postach uzupełniona 22.12),
- ocena poza próbą (zrobione w notebookach 03 i 04),
- użyć rozrzutu jako zmiennej sterującej przejściami w modelu Markov-switching (H5, notebook 03) i jako zmiennej w modelach ryzyka (H8)."""
