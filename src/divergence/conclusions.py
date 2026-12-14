"""Tekst wniosków notebooka 02 (oddzielnie, bo zależy od wyników - aktualizować po przeliczeniu)."""

TEXT = """**Wynik wstępny dla H4: częściowe potwierdzenie.** Rozbieżność między grupami uczestników rynku zapowiada **ryzyko (zmienność), ale nie kierunek ceny**.

1. **Trzy grupy zachowują się różnie.** Indeks tłumu jest umiarkowanie skorelowany z indeksem instytucji (ok. 0,45) — oba reagują na ten sam rynek — a indeks wielorybów jest od nich praktycznie niezależny, a z tłumem lekko ujemnie skorelowany (ok. −0,15): wieloryby częściej działają wbrew nastrojowi tłumu. To uzasadnia budowę osobnych warstw zamiast jednego „indeksu sentymentu”.

2. **Rozbieżność zapowiada wyższą zmienność.** W najwyższym kwintylu rozrzutu trzech grup średnia zmienność w kolejnych 30 dniach wynosi ok. 65% rocznie wobec ok. 47% w najniższym. W regresjach z kontrolą bieżącej zmienności (jak w modelu HAR) wszystkie trzy miary rozbieżności są istotne (t od ok. 2,6 do 3,9), w horyzontach 7, 30 i 90 dni.

3. **Liczy się niezgoda, nie tylko euforia tłumu.** Sam nastrój tłumu też zapowiada zmienność, a różnice kierunkowe (tłum − wieloryby, tłum − instytucje) tracą istotność, gdy kontrolujemy poziom tłumu — ich efekt to w dużej mierze euforia tłumu. **Rozrzut trzech grup pozostaje jednak istotny ponad poziomy wszystkich indeksów** (sekcja 4.4): informację niesie sama niezgoda aktorów.

4. **Po wejściu ETF-ów rola niezgody rośnie.** Przed 11.01.2024 zmienność zapowiadał przede wszystkim nastrój tłumu, a rozrzut był na granicy istotności; po wejściu ETF-ów nastrój tłumu przestaje mieć znaczenie, a rozrzut jest istotny i silniejszy. To wstępny argument dla H6: instytucjonalizacja rynku zmieniła to, *kto* napędza ryzyko — wynik do potwierdzenia na dłuższej próbie i w modelach reżimów.

5. **Kierunek ceny: brak efektu.** Żadna miara nie przewiduje istotnie zwrotu w kolejnych 30 dniach. W najwyższym kwintylu rozbieżności tłum − instytucje obsunięcia o ponad 20% zdarzają się nieco częściej (ok. 18% dni wobec 11–15% w pozostałych kwintylach), ale po kontroli zmienności różnica jest nieistotna (t ≈ 1,3). Rozbieżność jest więc miarą ryzyka, nie sygnałem kierunkowym.

**Ograniczenia.** Wyniki pochodzą z regresji w próbie, z nakładającymi się oknami (stąd błędy HAC); skład warstw zmienia się w czasie wraz z dostępnością źródeł; miary wielorybów z blockchainu zawierają wolumen pozorny (Makarov i Schoar, 2021); sentyment postów (tweety, Reddit, Bluesky — gotowy model Twitter-RoBERTa) jest już w warstwie tłumu, ale ma lukę w latach 2020–2023 i pochodzi z modelu bez dostrojenia do krypto.

**Dalej:**
- uzupełnić lukę 2020–2023 w sentymencie postów (zrzuty Reddita) i zastąpić gotowy model własnym, dostrojonym do krypto (etap NLP),
- ocena poza próbą (prognozy kroczące) zamiast regresji w próbie,
- użyć rozrzutu jako zmiennej sterującej przejściami w modelu Markov-switching (H5) i jako zmiennej w modelach ryzyka (H8)."""
