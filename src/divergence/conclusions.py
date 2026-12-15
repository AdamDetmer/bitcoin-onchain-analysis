"""Tekst wniosków notebooka 02 (oddzielnie, bo zależy od wyników - aktualizować po przeliczeniu)."""

TEXT = """**Wynik wstępny dla H4: częściowe potwierdzenie.** Ogólna niezgoda grup uczestników rynku zapowiada **ryzyko (zmienność) w horyzoncie tygodni, ale nie kierunek ceny**.

1. **Trzy grupy zachowują się różnie.** Indeks tłumu jest umiarkowanie skorelowany z indeksem instytucji (ok. 0,47) — oba reagują na ten sam rynek — a indeks wielorybów jest od nich praktycznie niezależny, a z tłumem lekko ujemnie skorelowany (ok. −0,13): wieloryby częściej działają wbrew nastrojowi tłumu. To uzasadnia budowę osobnych warstw zamiast jednego „indeksu sentymentu”.

2. **Niezgoda zapowiada wyższą zmienność.** W najwyższym kwintylu rozrzutu trzech grup średnia zmienność w kolejnych 30 dniach wynosi ok. 64% rocznie wobec ok. 48% w najniższym. W regresjach z kontrolą bieżącej zmienności (jak w modelu HAR) rozrzut jest istotny w horyzoncie 7 dni (t ≈ 3,0) i 30 dni (t ≈ 2,6); w horyzoncie 90 dni efekt znika. Różnice kierunkowe (tłum − wieloryby, tłum − instytucje) nie są istotne (t ≈ 0,9–1,3).

3. **Liczy się niezgoda, nie tylko euforia tłumu.** Sam nastrój tłumu też zapowiada zmienność (t ≈ 3,0), ale **rozrzut trzech grup pozostaje istotny ponad poziomami wszystkich indeksów** (t ≈ 2,4, sekcja 4.4): informację niesie sama niezgoda aktorów, a nie nastrój jednej grupy.

4. **Po wejściu ETF-ów rola niezgody rośnie.** Przed 11.01.2024, gdy kontrolujemy poziomy trzech indeksów, ani nastrój tłumu (t ≈ 1,6), ani rozrzut (t ≈ 1,8) nie są osobno istotne; po wejściu ETF-ów rozrzut jest istotny (t ≈ 2,5), a nastrój tłumu nie (t ≈ 1,1). To wstępny argument dla H6: instytucjonalizacja rynku zmieniła to, *kto* napędza ryzyko — wynik do potwierdzenia na dłuższej próbie i w modelach reżimów.

5. **Kierunek ceny: brak efektu.** Żadna miara nie przewiduje istotnie zwrotu ani obsunięcia w kolejnych 30 dniach (|t| < 1,9). W najwyższym kwintylu rozbieżności tłum − instytucje obsunięcia o ponad 20% zdarzają się częściej (ok. 23% dni wobec 10–16% w pozostałych kwintylach), ale w regresji z kontrolą zmienności różnica jest nieistotna (t ≈ −1,1). Rozbieżność jest więc miarą ryzyka, nie sygnałem kierunkowym.

**Ograniczenia.** Wyniki pochodzą z regresji w próbie, z nakładającymi się oknami (stąd błędy HAC); skład warstw zmienia się w czasie wraz z dostępnością źródeł; miary wielorybów z blockchainu zawierają wolumen pozorny (Makarov i Schoar, 2021); sentyment postów (tweety, Reddit, Bluesky — gotowy model Twitter-RoBERTa, po odfiltrowaniu botów, notebook 06) jest już w warstwie tłumu, ale ma lukę w 2020 r. i części 2023 r. i pochodzi z modelu bez dostrojenia do krypto. Zmienność zrealizowana liczona jest z 5-minutowych świec Binance; przejście z danych godzinowych osłabiło wyniki dla różnic kierunkowych i horyzontu 90 dni — wnioski opieramy na rozrzucie.

**Dalej:**
- uzupełnić lukę 2020–2023 w sentymencie postów (zrzuty Reddita) i zastąpić gotowy model własnym, dostrojonym do krypto (etap NLP),
- ocena poza próbą (zrobione w notebookach 03 i 04),
- użyć rozrzutu jako zmiennej sterującej przejściami w modelu Markov-switching (H5, notebook 03) i jako zmiennej w modelach ryzyka (H8)."""
