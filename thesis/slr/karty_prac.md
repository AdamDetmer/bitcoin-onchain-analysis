# Przegląd literatury – karty prac

Format zgodny ze schematem z zajęć: lejek selekcji, a dla każdej pracy w szczegółowym przeglądzie karta z pięcioma polami (adresowany problem, rozwiązanie, dane, wyniki oceny eksperymentalnej, zalety i wady / czego brakuje). Szczegółowa ekstrakcja (28 pól): `ekstrakcja.csv`.

## Lejek selekcji

```
 ~1000+  rekordów z baz (Scopus, WoS) + snowballing OpenAlex (obecnie 1609 kandydatów)
   │     filtrowanie: duplikaty, lata 2013–2026, język, typ publikacji, dziedzina
   ▼
  ~300   po filtrach
   │     selekcja po tytułach i abstraktach (kryteria I1–I4, E1–E6)
   ▼
   ~50   do przeczytania w całości
   │     selekcja po pełnym tekście + ocena jakości
   ▼
   ~15   szczegółowy przegląd → karty poniżej (po 2–3 prace na nurt N1–N7)
```

Stan: wybrano 7 prac (po jednej z nurtu) jako pilotaż kart; po przeszukaniu baz lista zostanie uzupełniona do ok. 15.

---

## 1. Liu i Tsyvinski (2021) – *Risks and Returns of Cryptocurrency*, Review of Financial Studies 34(6) · nurt N1

| | |
|---|---|
| **Adresowany problem** | Czy kryptowaluty są wyceniane jak znane klasy aktywów (akcje, waluty, metale), czy rządzą nimi czynniki specyficzne dla rynku krypto? |
| **Rozwiązanie** | Narzędzia wyceny aktywów: modele czynnikowe (CAPM, Fama-French, 155 anomalii), ekspozycje na waluty, metale i makro; regresje predykcyjne i portfele kwintylowe dla momentum i uwagi inwestorów (Google Trends, liczba tweetów, uwaga negatywna = wyszukiwania „Bitcoin hack” / „Bitcoin”). |
| **Dane** | Ceny BTC (2011–2018), XRP (2013–2018), ETH (2015–2018) z CoinDesk; Google Trends; liczba postów na Twitterze; czynniki rynkowe i makro. Częstotliwość dzienna, tygodniowa, miesięczna. |
| **Wyniki oceny eksperymentalnej** | Brak istotnej ekspozycji na czynniki rynków tradycyjnych. Zwroty przewidują momentum i uwaga: +1 odch. std. wyszukiwań „Bitcoin” → +2,3% zwrotu w 2 tygodnie; liczba tweetów → +2,5% w tydzień; uwaga negatywna → −2,75% w tydzień. |
| **Zalety i wady / czego brakuje** | ➕ Szeroki zestaw czynników, klasyczna metodologia, praca bardzo cytowana. ➖ Próba kończy się w 2018, przed wejściem instytucji; tylko ilość uwagi, bez tonu; wyniki w próbie. **Brakuje:** testu, czy efekt uwagi przetrwał instytucjonalizację rynku (u nas H2, 2018–2026). |

## 2. Makarov i Schoar (2021) – *Blockchain Analysis of the Bitcoin Market*, NBER WP 29396 · nurt N2

| | |
|---|---|
| **Adresowany problem** | Kto naprawdę działa w sieci BTC: jaka część wolumenu ma sens ekonomiczny, jak skoncentrowane są wydobycie i własność BTC? |
| **Rozwiązanie** | Baza łącząca adresy BTC z realnymi podmiotami oraz algorytmy grafowe: klastrowanie adresów, odfiltrowanie wolumenu pozornego (łańcuchy przelewów), centralność sieci giełd, lokalizacja górników po giełdach, na które wypłacają nagrody. |
| **Dane** | Pełny blockchain BTC 2009–2020 + etykiety adresów z komercyjnej bazy Crystal Blockchain i źródeł publicznych. |
| **Wyniki oceny eksperymentalnej** | Ok. 90% wolumenu on-chain jest pozorne; od 2015 r. 75% rzeczywistego wolumenu to giełdy; transakcje nielegalne < 3%; 60–80% wydobycia w Chinach (2015–2020, walidacja na wyłączeniu prądu w Xinjiangu); 1000 największych inwestorów ma ok. 3 mln BTC, 10 000 – ok. 5 mln BTC. |
| **Zalety i wady / czego brakuje** | ➕ Najpełniejsza akademicka baza podmiotów on-chain; definiuje, kim są „wieloryby”. ➖ Dane komercyjne, nieodtwarzalne; working paper. **Brakuje:** powiązania zachowań dużych posiadaczy z ceną, reżimami i ryzykiem (u nas H4). Ostrzeżenie dla nas: surowy wolumen on-chain jest mylący – używać wieku monet i SOPR. |

## 3. Babalos, Bouri i Gupta (2025) – *Does the introduction of US spot Bitcoin ETFs affect spot returns and volatility of major cryptocurrencies?*, Quarterly Review of Economics and Finance 102 · nurt N3

| | |
|---|---|
| **Adresowany problem** | Czy dopuszczenie spotowych ETF-ów na BTC w USA (10.01.2024) zmieniło zwroty i zmienność kryptowalut oraz przenoszenie zmienności między rynkami? |
| **Rozwiązanie** | Event study w modelu GJR-GARCH: zmienna zero-jedynkowa zdarzenia w równaniu średniej (skumulowane nadzwyczajne stopy zwrotu, okna ±1 do ±30 dni) i wariancji, zmienność GBTC jako zmienna objaśniająca; spójność falkowa (wavelet coherence) dla przenoszenia zmienności. |
| **Dane** | Dzienne ceny BTC, ETH, XRP, LTC (Bitstamp), futures CME na BTC, GBTC; 18.12.2017–15.03.2024 (1630 obs.), Datastream. |
| **Wyniki oceny eksperymentalnej** | Zmienność BTC i XRP spadła po starcie ETF-ów (hipoteza stabilizacji); zwroty BTC krótko ujemne (−4,4% w oknie ±1), w oknie ±30 dni dodatnie; GBTC trwale ujemne; zmienność GBTC przenosi się głównie na futures CME. |
| **Zalety i wady / czego brakuje** | ➕ Pierwsza praca o spotowych ETF-ach, test na kilku rynkach. ➖ Tylko ok. 2 miesiące po zdarzeniu; GBTC jako przybliżenie wszystkich ETF-ów; brak zmiennych kontrolnych. **Brakuje:** dłuższego okresu i wpływu ETF-ów na strukturę reżimów (u nas H6, prawie 3 lata danych + przepływy ETF i premia GBTC). |

## 4. Ardia, Bluteau i Rüede (2019) – *Regime changes in Bitcoin GARCH volatility dynamics*, Finance Research Letters 29 · nurty N4, N5

| | |
|---|---|
| **Adresowany problem** | Czy zmienność BTC przełącza się między reżimami i czy uwzględnienie reżimów poprawia prognozy ryzyka (VaR)? |
| **Rozwiązanie** | 18 modeli: GARCH i GJR × 3 rozkłady × 1–3 reżimy (Markov-switching GARCH), estymacja bayesowska (MCMC); backtest VaR testami Christoffersena (CC) i Engle'a-Manganellego (DQ). |
| **Dane** | Dzienne ceny BTC 08.2011–03.2018 (2355 obs.), Datastream; prognozy poza próbą 06.2014–03.2018 (1355 dni, okno kroczące 1000 obs.). |
| **Wyniki oceny eksperymentalnej** | Najlepszy w próbie 2-reżimowy GJR ze skośnym t-Studenta: reżim spokojny (26% zmienności rocznej) i burzliwy (202%), oba trwałe (0,94 / 0,93); odwrócony efekt dźwigni. W prognozie VaR modele 1-reżimowe odrzucone, 3-reżimowe najlepsze. |
| **Zalety i wady / czego brakuje** | ➕ Wzorcowa metodologia, otwarty kod (pakiet R MSGARCH), ocena poza próbą. ➖ Tylko zwroty; stałe prawdopodobieństwa przejść; próba do 2018. **Brakuje:** wyjaśnienia, co wywołuje zmianę reżimu (u nas H5: przejścia sterowane sentymentem i rozbieżnością aktorów, model TVTP). |

## 5. Brauneis i Sahiner (2024) – *Crypto Volatility Forecasting: Mounting a HAR, Sentiment, and Machine Learning Horserace*, Asia-Pacific Financial Markets · nurty N5, N1

| | |
|---|---|
| **Adresowany problem** | Czy sentyment z newsów i uczenie maszynowe poprawiają prognozy zmienności kryptowalut względem klasycznego modelu HAR? |
| **Rozwiązanie** | HAR (z sentymentem i bez) kontra LightGBM, XGBoost, LSTM, MLP, CNN-BiLSTM; ocena MAE, RMSE, QLIKE, Model Confidence Set i test Diebolda-Mariano. |
| **Dane** | Zmienność zrealizowana co 6 h z danych 5-min (Coinbase) dla 8 kryptowalut, 12.2021–12.2022 (1461 obs.); sentyment z komercyjnej usługi headlinehunter.ai (newsy, X, Reddit; 6 kanałów: ogólne, wydobycie, regulacje, influencerzy, COVID, dana moneta). |
| **Wyniki oceny eksperymentalnej** | ML zwykle lepszy od HAR, ale **nie dla BTC**; sentyment nie poprawia HAR, poprawia LightGBM/XGBoost/LSTM w 54% przypadków (efekt nieliniowy); istotne głównie liczba newsów i wpisy influencerów. |
| **Zalety i wady / czego brakuje** | ➕ Uczciwe porównanie z silnym benchmarkiem, MCS, kanały tematyczne sentymentu. ➖ Jeden rok (bessa 2022); sentyment z „czarnej skrzynki”, nieodtwarzalny; brak zmiennych kontrolnych. **Brakuje:** otwartego, zwalidowanego sentymentu i dłuższej próby (u nas H1, H8). |

## 6. Glasserman i Lin (2023) – *Assessing Look-Ahead Bias in Stock Return Predictions Generated By GPT Sentiment Analysis*, arXiv:2309.17322 · nurt N6

| | |
|---|---|
| **Adresowany problem** | LLM ocenia sentyment tekstów z okresu, na którym był trenowany – czy „pamięta przyszłość” (look-ahead) i czy wiedza o spółce zaburza ocenę (efekt rozproszenia)? |
| **Rozwiązanie** | Sentyment nagłówków z GPT-3.5 (prompt Lopez-Liry i Tanga), porównanie nagłówków oryginalnych i zanonimizowanych (nazwa spółki → losowy ciąg); strategie long-short; podział na okres w oknie treningu modelu i po nim. |
| **Dane** | Nagłówki o akcjach USA: 129 tys. (wg RavenPack) i 182 tys. (Thomson Reuters); zwroty CRSP; 2015–09.2021 (w oknie treningu) i 10.2021–12.2022 (poza nim). |
| **Wyniki oceny eksperymentalnej** | W oknie treningu nagłówki zanonimizowane dają wyższe zwroty – efekt rozproszenia silniejszy niż look-ahead, zwłaszcza dla dużych spółek; poza oknem różnica w większości nieistotna. |
| **Zalety i wady / czego brakuje** | ➕ Prosta, przenośna procedura kontroli wycieku wiedzy. ➖ Rynek akcji, nie krypto; jeden model; preprint. **Brakuje:** zastosowania do krypto, gdzie pełna anonimizacja jest niemożliwa (tekst o „bitcoinie” identyfikuje aktywo) – u nas test LLM przed i po dacie odcięcia + anonimizacja giełd i osób (H1). |

## 7. Auer i Claessens (2018) – *Regulating cryptocurrencies: assessing market reactions*, BIS Quarterly Review · nurt N7

| | |
|---|---|
| **Adresowany problem** | Czy rynek krypto, uważany za poza zasięgiem państw, reaguje na wiadomości regulacyjne – i na które typy najmocniej? |
| **Rozwiązanie** | Baza wiadomości regulacyjnych klasyfikowanych ręcznie według kategorii (status prawny, AML/CFT, interoperacyjność, ostrzeżenia, CBDC) i kierunku (+1 łagodniej / −1 ostrzej); event study i regresje w oknie [−2, +8] dni; indeks wiadomości regulacyjnych (CRNI). |
| **Dane** | 151 wiadomości z Reutersa (01.2015–06.2018); ceny 7 kryptowalut (śróddzienne i dzienne); liczba transakcji, aktywne adresy, zyskowność wydobycia. |
| **Wyniki oceny eksperymentalnej** | Najsilniej działa status prawny: zakazy i traktowanie jako papier wartościowy → spadki, dedykowane ramy prawne → wzrosty; AML i interoperacyjność → spadki; ogólne ostrzeżenia i CBDC bez efektu; ceny reagują kilka godzin przed publikacją. |
| **Zalety i wady / czego brakuje** | ➕ Przejrzysta klasyfikacja zdarzeń, reakcja mierzona też na danych on-chain. ➖ Jedno źródło wiadomości; próba do 2018; publikacja instytucjonalna. **Brakuje:** zdarzeń z lat 2019–2026 (ETF-y, upadki FTX/LUNA) i innych typów (włamania, makro) – u nas kalendarz 2012–2025 z kierunkiem zdarzeń (H3). |

---

## Bibliografia

- Ardia, D., Bluteau, K., Rüede, M. (2019). Regime changes in Bitcoin GARCH volatility dynamics. *Finance Research Letters*, 29, 266–271. https://doi.org/10.1016/j.frl.2018.08.009
- Auer, R., Claessens, S. (2018). Regulating cryptocurrencies: assessing market reactions. *BIS Quarterly Review*, wrzesień 2018, 51–65.
- Babalos, V., Bouri, E., Gupta, R. (2025). Does the introduction of US spot Bitcoin ETFs affect spot returns and volatility of major cryptocurrencies? *Quarterly Review of Economics and Finance*, 102, 102006. https://doi.org/10.1016/j.qref.2025.102006
- Brauneis, A., Sahiner, M. (2024). Crypto Volatility Forecasting: Mounting a HAR, Sentiment, and Machine Learning Horserace. *Asia-Pacific Financial Markets*. https://doi.org/10.1007/s10690-024-09510-6
- Glasserman, P., Lin, C. (2023). Assessing Look-Ahead Bias in Stock Return Predictions Generated By GPT Sentiment Analysis. *arXiv*:2309.17322.
- Liu, Y., Tsyvinski, A. (2021). Risks and Returns of Cryptocurrency. *Review of Financial Studies*, 34(6), 2689–2727. https://doi.org/10.1093/rfs/hhaa113
- Makarov, I., Schoar, A. (2021). Blockchain Analysis of the Bitcoin Market. *NBER Working Paper* 29396. https://doi.org/10.3386/w29396
