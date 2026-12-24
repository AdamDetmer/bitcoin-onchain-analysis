# Protokół systematycznego przeglądu literatury (SLR)

Praca: *Tłum, wieloryby i instytucje: wielowarstwowa analiza wpływu sentymentu i zachowań uczestników rynku na reżimy i ryzyko Bitcoina*

Wersja 0.1 (03.12.2026). Protokół jest spisywany **przed** wyszukiwaniem i zmieniany tylko z adnotacją w sekcji 10 (dziennik zmian). Dzięki temu przegląd da się powtórzyć.

Standard raportowania: PRISMA 2020 (Page i in., 2021, *BMJ* 372:n71).

---

## 1. Cel i pytania przeglądu

**Pytanie główne.** Jakie dane i metody stosuje się w badaniach nad wpływem sentymentu i zachowań różnych grup uczestników rynku (tłum, duzi posiadacze, instytucje) na dynamikę, reżimy i ryzyko Bitcoina? Jakie są wyniki i luki badawcze?

Przegląd jest podzielony na 7 nurtów (N1–N7). Każdy odpowiada jednej warstwie pracy i ma własne pytanie, zapytanie do baz i pracę startową.

| Nurt | Pytanie przeglądu | Hipotezy pracy | Praca startowa |
|---|---|---|---|
| **N1** Sentyment i uwaga tłumu | Czy sentyment i uwaga z mediów społecznościowych, wyszukiwarek i forów przewidują zwroty, wolumen i zmienność BTC? Jak się je mierzy? | H1, H2 | Kraaijeveld i De Smedt (2020) |
| **N2** Wieloryby i dane on-chain | Jak zachowanie dużych posiadaczy i wskaźniki on-chain (przepływy na giełdy, wiek monet, SOPR, MVRV) wiążą się z ceną i ryzykiem? | H4 | Makarov i Schoar (2021) |
| **N3** Instytucje, derywaty, ETF | Jak wejście instytucji (futures CME, GBTC, spotowe ETF-y) zmieniło dynamikę i efektywność rynku BTC? | H4, H6 | Babalos, Bouri i Gupta (2025) |
| **N4** Reżimy rynkowe | Jakimi modelami identyfikuje się reżimy BTC, ile ich jest i co steruje przejściami między nimi? | H5, H6 | Ardia, Bluteau i Rüede (2019) |
| **N5** Zmienność i ryzyko | Czy sentyment, uwaga i zmienne behawioralne poprawiają prognozy zmienności, VaR i ES? | H8 | Brauneis i Sahiner (2024) |
| **N6** NLP i LLM w finansach | Jakie metody NLP i LLM stosuje się do pomiaru sentymentu finansowego i jak się je waliduje (w tym wyciek wiedzy, look-ahead bias)? | H1 | Glasserman i Lin (2023) |
| **N7** Zdarzenia i regulacje | Jak rynek BTC reaguje na zdarzenia regulacyjne, włamania, upadki i publikacje makro? | H3, H7 | Auer i Claessens (2018) |

Ramy teoretyczne (hipoteza rynków adaptacyjnych – Lo 2004; modele przełączania – Hamilton 1989; sentyment inwestorów – Baker i Wurgler 2006) **nie są** przedmiotem przeglądu systematycznego; opisuje je rozdział 1 pracy.

---

## 2. Źródła

| Źródło | Rola | Dostęp |
|---|---|---|
| **Scopus** | główna baza | sieć/VPN Politechniki Poznańskiej |
| **Web of Science Core Collection** | główna baza | sieć/VPN PP |
| **OpenAlex** | snowballing wstecz (bibliografie) i w przód (prace cytujące) od prac startowych i włączonych | otwarte API, skrypt `src/literature/openalex_snowball.py` |
| SSRN, arXiv, NBER, RePEc | literatura szara (sekcja 4, I4) | otwarte |

Data wyszukiwania zapisywana przy każdym eksporcie (nazwa pliku: `<baza>_<nurt>_<RRRR-MM-DD>.csv`).

---

## 3. Zapytania

Wspólny blok **[KRYPTO]**: `"bitcoin" OR "cryptocurrenc*" OR "crypto-asset*" OR "crypto asset*" OR "digital asset*"`

Zapisy dla Scopus (`TITLE-ABS-KEY(...)`); dla Web of Science to samo w polu `TS=(...)`.

| Nurt | Zapytanie (po `[KRYPTO] AND`) |
|---|---|
| N1 | `("sentiment" OR "investor attention" OR "google trends" OR "google search*" OR "wikipedia" OR "twitter" OR "tweet*" OR "reddit" OR "social media" OR "fear and greed")` |
| N2 | `("on-chain" OR "onchain" OR "blockchain data" OR "whale*" OR "large holder*" OR "exchange flow*" OR "exchange inflow*" OR "SOPR" OR "MVRV" OR "coin days destroyed" OR "address activity" OR "realized cap*")` |
| N3 | `("ETF" OR "exchange-traded fund*" OR "institutional investor*" OR "institutional adoption" OR "futures market*" OR "CME" OR "grayscale" OR "GBTC" OR "Coinbase premium")` |
| N4 | `("regime*" OR "markov switching" OR "markov-switching" OR "hidden markov" OR "structural break*" OR "explosive behavio*")` |
| N5 | `("volatility forecast*" OR "value-at-risk" OR "value at risk" OR "expected shortfall" OR "realized volatility" OR "GARCH" OR "HAR") AND ("sentiment" OR "attention" OR "uncertainty" OR "machine learning")` |
| N6a | `("natural language processing" OR "NLP" OR "text mining" OR "large language model*" OR "LLM*" OR "ChatGPT" OR "GPT-*" OR "FinBERT" OR "BERT" OR "transformer model*")` |
| N6b (bez bloku KRYPTO) | `("large language model*" OR "ChatGPT" OR "GPT") AND ("stock return*" OR "financial sentiment" OR "asset pric*") AND ("look-ahead" OR "lookahead" OR "data leakage" OR "memorization" OR "forecast*")` |
| N7 | `("event study" OR "regulat*" OR "ban" OR "hack*" OR "exchange collapse" OR "announcement*" OR "macroeconomic news" OR "FOMC" OR "monetary policy")` |

**Filtry:** lata 2013–2026; język angielski; typy: artykuł, przegląd, artykuł konferencyjny; dziedziny Scopus: ECON, BUSI, COMP, DECI, MATH, SOCI.

Gdy nurt zwróci ponad 1500 rekordów, zawężamy przez wymóg trafienia w tytule (`TITLE(...)`) dla bloku tematycznego i odnotowujemy to w dzienniku zmian.

---

## 4. Kryteria włączenia i wyłączenia

**Włączamy (wszystkie muszą być spełnione):**
- **I1** Badanie empiryczne lub metodologiczne dotyczące rynku Bitcoina albo kryptowalut z BTC w próbie (dla N6b: rynki finansowe ogólnie).
- **I2** Odpowiada na pytanie co najmniej jednego nurtu N1–N7.
- **I3** Artykuł w recenzowanym czasopiśmie lub na recenzowanej konferencji.
- **I4** Literatura szara (preprint, working paper) tylko gdy: z lat 2024–2026 **albo** co najmniej 50 cytowań w OpenAlex; oznaczana w ekstrakcji jako `szara`.

**Wyłączamy:**
- **E1** Brak wymiaru rynkowego (np. czysto techniczne prace o blockchainie, konsensusie, kryptografii).
- **E2** Brak treści empirycznej lub metodologicznej (komentarze, opinie, prace popularne).
- **E3** Język inny niż angielski.
- **E4** Brak dostępu do pełnego tekstu po próbie przez bibliotekę PP, repozytoria otwarte i kontakt z autorem.
- **E5** Wcześniejsza wersja tej samej pracy (zostawiamy najnowszą, recenzowaną).
- **E6** Czysta prognoza ceny lub sygnałów transakcyjnych bez zmiennych sentymentu, zachowań uczestników, reżimów ani ryzyka (to obszar innej pracy w zespole).

---

## 5. Selekcja

1. **Deduplikacja:** po DOI, potem po znormalizowanym tytule i roku (skrypt).
2. **Selekcja po tytule i abstrakcie:** dwie niezależne oceny – autor pracy oraz model językowy jako drugi oceniający według tych samych kryteriów (I1–I4, E1–E6). Rozbieżności rozstrzyga autor; raportujemy zgodność (kappa Cohena). Decyzja ostateczna zawsze należy do autora.
3. **Selekcja po pełnym tekście:** autor, z podaniem kryterium wyłączenia.
4. **Snowballing:** od prac włączonych w kroku 3 – jedna runda wstecz i w przód (OpenAlex); nowe rekordy przechodzą kroki 1–3.
5. **Diagram PRISMA 2020** z liczbami na każdym etapie (osobno: bazy, snowballing, literatura szara).

**Liczby docelowe (lejek):** ok. 1000+ rekordów → ok. 300 po filtrach formalnych → ok. 50 po tytułach i abstraktach → **ok. 15 prac w szczegółowym przeglądzie** (2–3 na nurt). Dla każdej z nich karta z pięcioma polami: adresowany problem, rozwiązanie, dane, wyniki oceny eksperymentalnej, zalety i wady / czego brakuje (`karty_prac.md`). Pozostałe prace włączone (ok. 50) trafiają do tabel przeglądowych i syntezy.

---

## 6. Ocena jakości

Prosta lista kontrolna, 0–1 pkt za każde pytanie (maks. 6):

1. Czy źródła danych i okres próby są jasno opisane?
2. Czy jest ocena poza próbą (out-of-sample) lub walidacja?
3. Czy są testy odporności (inne okresy, specyfikacje, aktywa)?
4. Czy uwzględniono zmienne kontrolne (np. zmienność, wolumen, rynki tradycyjne)?
5. Czy uniknięto zaglądania w przyszłość (look-ahead), np. przez opóźnienie zmiennych tekstowych?
6. Czy dane lub kod są udostępnione?

Kryterium, które nie ma zastosowania (np. walidacja poza próbą w pracy opisowej), oznaczamy „n/d”; wynik podajemy jako sumę z kryteriów mających zastosowanie (np. 1/4).

Ocena nie wyklucza prac – służy do ważenia wniosków w syntezie.

---

## 7. Ekstrakcja danych

Szablon: `ekstrakcja_szablon.csv`. Pola:

`id`, `autorzy`, `rok`, `zrodlo`, `doi`, `typ` (recenzowana / szara), `wersja_tekstu` (preprint / opublikowana – liczby mogą się różnić), `nurt` (N1–N7, może kilka), `pytanie_badawcze`, `okres_proby`, `czestotliwosc`, `aktywa`, `zrodla_danych_tekst`, `zrodla_danych_onchain`, `zrodla_danych_instytucje`, `zrodla_danych_makro`, `dostep_danych` (otwarte / komercyjne), `metoda_sentymentu`, `model`, `zmienna_objasniana` (zwroty / zmienność / reżim / VaR / inne), `glowny_wynik`, `kierunek_efektu`, `look_ahead`, `ograniczenia`, `zwiazek_z_H` (H1–H8), `implikacje_dla_pracy`, `ocena_jakosci` (np. 4/6), `uwagi`.

Pełne teksty: pobierane z otwartych repozytoriów lub przez bibliotekę PP; repozytoria blokujące pobieranie automatyczne – ręcznie. Pliki PDF trzymamy poza repozytorium (`data/raw/literature/pdf/`, prawa autorskie).

Ekstrakcja służy też drugiemu celowi pracy: **liście danych i zmiennych z literatury**, które uzupełniamy w panelu (kolumny `zrodla_danych_*`).

---

## 8. Synteza

- Synteza narracyjna w podziale na nurty N1–N7 z tabelami porównawczymi (dane, metody, wyniki).
- Mapa nurtów: liczba prac w czasie, najczęstsze źródła danych i metody, sieć współcytowań (OpenAlex).
- Zestawienie wyników sprzecznych (np. czy sentyment poprawia prognozy zmienności – Brauneis i Sahiner 2024: nie liniowo, tak nieliniowo).
- **Luka badawcza:** brak prac łączących jednocześnie trzy grupy aktorów, modele reżimów z przejściami sterowanymi sentymentem (MS-TVTP) i ocenę ryzyka po wejściu ETF-ów – do potwierdzenia wynikami przeglądu.

---

## 9. Prace startowe

1. Kraaijeveld, O., De Smedt, J. (2020). The predictive power of public Twitter sentiment for forecasting cryptocurrency prices. *Journal of International Financial Markets, Institutions and Money*, 65, 101188.
2. Makarov, I., Schoar, A. (2021). Blockchain Analysis of the Bitcoin Market. *NBER Working Paper* 29396.
3. Babalos, V., Bouri, E., Gupta, R. (2025). Does the introduction of US spot Bitcoin ETFs affect spot returns and volatility of major cryptocurrencies? *Quarterly Review of Economics and Finance*, 102.
4. Ardia, D., Bluteau, K., Rüede, M. (2019). Regime changes in Bitcoin GARCH volatility dynamics. *Finance Research Letters*, 29, 266–271.
5. Brauneis, A., Sahiner, M. (2024). Crypto Volatility Forecasting: Mounting a HAR, Sentiment, and Machine Learning Horserace. *Asia-Pacific Financial Markets*.
6. Glasserman, P., Lin, C. (2023). Assessing Look-Ahead Bias in Stock Return Predictions Generated by GPT Sentiment Analysis. *arXiv*:2309.17322.
7. Auer, R., Claessens, S. (2018). Regulating cryptocurrencies: assessing market reactions. *BIS Quarterly Review*, wrzesień, 51–65.

---

## 10. Dziennik zmian protokołu

| Data | Zmiana | Powód |
|---|---|---|
| 2026-12-03 | Wersja 0.1 | – |
| 2026-12-03 | Pilotaż ekstrakcji na 7 pracach (`przeglad_pilotazowy.md`); dodane pola `wersja_tekstu`, `dostep_danych`, `implikacje_dla_pracy`; ocena jakości z wartością „n/d” | wnioski z pilotażu |
