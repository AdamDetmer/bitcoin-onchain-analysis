# Przegląd literatury – pilotaż na 7 pracach

Wersja robocza (03.12.2026). Pilotaż formularza ekstrakcji i oceny jakości z protokołu SLR (`protokol_slr.md`): po jednej pracy z każdego nurtu N1–N7. Pełne dane ekstrakcji: `ekstrakcja.csv`.

**Zmiana względem prac startowych:** w nurcie N1 zamiast Kraaijevelda i De Smedta (2020) analizowano Liu i Tsyvinskiego (2021). Pełny tekst Kraaijevelda jest legalnie dostępny (repozytorium Uniwersytetu w Edynburgu, CC BY-NC-ND), ale serwer blokuje pobieranie automatyczne. Praca zostaje w puli kandydatów i wejdzie do pełnej selekcji.

---

## 1. Zestawienie

| Praca | Nurt | Dane | Okres | Metoda | Główny wynik | Jakość |
|---|---|---|---|---|---|---|
| Liu i Tsyvinski (2021) | N1 | Google Trends, liczba tweetów, czynniki rynkowe | 2011–2018, dzienne i tygodniowe | regresje predykcyjne, portfele kwintylowe | Zwroty krypto napędzają momentum i uwaga, nie czynniki rynków tradycyjnych | 4/6 |
| Makarov i Schoar (2021) | N2 | pełny blockchain + komercyjne etykiety adresów | 2009–2020 | algorytmy grafowe | 90% wolumenu on-chain jest pozorne; własność BTC silnie skoncentrowana | 1/4* |
| Babalos, Bouri i Gupta (2025) | N3 | ceny spot (Bitstamp), CME, GBTC | 2017–03.2024, dzienne | event study w GJR-GARCH, spójność falkowa | Po starcie ETF-ów zmienność BTC spadła (stabilizacja) | 2/6 |
| Ardia, Bluteau i Rüede (2019) | N4, N5 | ceny BTC | 2011–2018, dzienne | MSGARCH (bayesowsko), backtest VaR | Dwa trwałe reżimy zmienności; MSGARCH lepiej prognozuje VaR | 5/6 |
| Brauneis i Sahiner (2024) | N5, N1 | sentyment AI z newsów i mediów społecznościowych, RV z danych 5-min | 2021–2022, 6-godzinne | HAR vs 5 modeli ML, MCS, test DM | Sentyment nie pomaga HAR, pomaga ML (nieliniowo); dla BTC HAR trudny do pobicia | 4/6 |
| Glasserman i Lin (2023) | N6 | nagłówki newsów o akcjach USA | 2015–2022, dzienne | GPT-3.5, anonimizacja, strategie long-short | Wiedza ogólna LLM o spółkach szkodzi bardziej niż look-ahead; anonimizacja pomaga | 4/6 |
| Auer i Claessens (2018) | N7 | 151 wiadomości regulacyjnych (Reuters), ceny, on-chain | 2015–06.2018, śróddzienne i dzienne | event study, regresje ze znakowanymi zdarzeniami | Najsilniej działa status prawny; ogólne ostrzeżenia bez efektu | 2/6 |

\* Praca opisowa: kryteria 2 (walidacja poza próbą) i 5 (look-ahead) nie mają zastosowania.

---

## 2. Omówienie prac

### N1. Sentyment i uwaga tłumu – Liu i Tsyvinski (2021)

Autorzy pytają, czy kryptowaluty zachowują się jak znane klasy aktywów. Na danych dla BTC (2011–2018), XRP i ETH sprawdzają ekspozycję na czynniki rynku akcji (CAPM, modele Famy-Frencha, 155 anomalii), waluty, metale szlachetne i zmienne makroekonomiczne. Żadna z tych ekspozycji nie jest istotna. Zwroty przewidują natomiast czynniki specyficzne dla rynku krypto: momentum oraz uwaga inwestorów. Wzrost wyszukiwań hasła „Bitcoin” w Google o jedno odchylenie standardowe zapowiada o 2,3% wyższy zwrot w ciągu dwóch tygodni, a liczba postów na Twitterze – o 2,5% w ciągu tygodnia. Autorzy budują też miarę *uwagi negatywnej* (stosunek wyszukiwań „Bitcoin hack” do „Bitcoin”), która przewiduje spadki.

**Ograniczenia:** próba kończy się w 2018 roku, przed wejściem instytucji; mierzona jest tylko ilość uwagi, bez tonu; wyniki pochodzą z regresji w próbie.

**Dla naszej pracy:** uwaga z wyszukiwarek to standardowa zmienna w literaturze (mamy Google Trends i Wikipedię). Warto dodać hasło „bitcoin hack” jako miarę uwagi negatywnej oraz sprawdzić, czy efekt uwagi przetrwał po 2018 roku – to naturalny test poza próbą dla H2.

### N2. Wieloryby i on-chain – Makarov i Schoar (2021)

Autorzy łączą adresy BTC z realnymi podmiotami (komercyjna baza Crystal Blockchain i źródła publiczne) i opisują, kto naprawdę działa w sieci. Około 90% wolumenu on-chain okazuje się pozorne – to łańcuchy przelewów i dzielenie płatności dla anonimowości. Od 2015 roku 75% rzeczywistego wolumenu przypada na giełdy i podmioty podobne do giełd, a transakcje nielegalne to mniej niż 3%. Własność jest silnie skoncentrowana: 1000 największych inwestorów indywidualnych posiada ok. 3 mln BTC, a 10 000 największych – ok. 5 mln BTC; pośrednicy (giełdy, portfele) przechowują 5,5 mln BTC.

**Ograniczenia:** etykiety adresów są komercyjne i niepełne; praca opisuje strukturę rynku, ale nie bada związku z ceną ani ryzykiem.

**Dla naszej pracy:** to najlepsze źródło do zdefiniowania „wielorybów” w rozdziale 1. Jednocześnie ostrzega, że surowy wolumen on-chain jest w większości pozorny. Nasza miara „transakcji ≥1000 BTC” z BigQuery zawiera resztę i przelewy wewnętrzne giełd, dlatego w analizie należy opierać się na miarach odporniejszych na ten problem: wieku wydawanych monet, SOPR oraz przepływach na giełdy z etykietami (CoinMetrics).

### N3. Instytucje i ETF – Babalos, Bouri i Gupta (2025)

Praca jako pierwsza bada skutki dopuszczenia spotowych ETF-ów na BTC w USA (10.01.2024). Autorzy stosują event study w modelu GJR-GARCH, ze zmienną zero-jedynkową w równaniu średniej (skumulowane nadzwyczajne stopy zwrotu w oknach od ±1 do ±30 dni) i w równaniu wariancji, a przenoszenie zmienności z GBTC badają spójnością falkową. Zmienność BTC (i XRP) spadła po starcie ETF-ów, co wspiera hipotezę stabilizacji. Reakcja zwrotów BTC była mieszana: krótko ujemna (−4,4% w oknie ±1 dzień), w oknie ±30 dni dodatnia. Zmienność GBTC przenosi się przede wszystkim na kontrakty futures CME.

**Ograniczenia:** po zdarzeniu obserwowano tylko ok. dwa miesiące (do 15.03.2024); GBTC służy jako przybliżenie wszystkich ETF-ów; brak zmiennych kontrolnych.

**Dla naszej pracy:** mamy prawie trzy lata danych po wejściu ETF-ów oraz bogatsze miary instytucji (dzienne przepływy ETF, premia GBTC od 2015, pozycje na CME). Możemy sprawdzić, czy stabilizacja była trwała i czy zmieniła strukturę reżimów (H6). Przegląd literatury w tej pracy dokumentuje też sprzeczne wyniki dla futures z 2017 roku (stabilizacja vs destabilizacja).

### N4. Reżimy – Ardia, Bluteau i Rüede (2019)

Autorzy porównują 18 modeli: GARCH i GJR z trzema rozkładami, od jednego do trzech reżimów (Markov-switching GARCH), estymowanych bayesowsko. W próbie (2011–2018) najlepszy jest dwureżimowy GJR ze skośnym rozkładem t-Studenta. Reżimy odpowiadają niskiej (26% rocznie) i wysokiej (202% rocznie) zmienności i są trwałe (prawdopodobieństwo pozostania 0,94 i 0,93). W obu występuje odwrócony efekt dźwigni: wzrosty ceny podnoszą zmienność bardziej niż spadki. W prognozie VaR poza próbą (1355 dni, okno kroczące) modele jednoreżimowe są odrzucane przez testy Christoffersena i Engle'a-Manganellego, a najlepsze są modele trzyreżimowe.

**Ograniczenia:** model opiera się wyłącznie na zwrotach, a prawdopodobieństwa przejść są stałe – nie wiadomo, co wywołuje zmianę reżimu.

**Dla naszej pracy:** MSGARCH ze stałymi przejściami to naturalny punkt odniesienia. Nasz wkład to przejścia zależne od sentymentu i rozbieżności aktorów (model TVTP, H5) oraz próba obejmująca okres instytucjonalny. Procedurę backtestu VaR można przejąć wprost.

### N5. Zmienność i ryzyko – Brauneis i Sahiner (2024)

Autorzy porównują model HAR z pięcioma metodami uczenia maszynowego (LightGBM, XGBoost, LSTM, MLP, CNN-BiLSTM) w prognozie 6-godzinnej zmienności zrealizowanej ośmiu kryptowalut, z sentymentem z komercyjnej usługi (headlinehunter.ai: newsy, portale krypto, X, Reddit; sześć kanałów tematycznych) i bez niego. Uczenie maszynowe zwykle wygrywa z HAR, ale **nie dla BTC**. Sentyment nie poprawia HAR, natomiast poprawia LightGBM, XGBoost i LSTM w 54% przypadków, co autorzy interpretują jako wpływ nieliniowy. W regresji w próbie istotne są przede wszystkim liczba newsów i wpisy influencerów, a nie sam ton.

**Ograniczenia:** jeden rok danych (bessa 2022); sentyment z „czarnej skrzynki” dostawcy, niemożliwy do odtworzenia; brak zmiennych kontrolnych; większość różnic w teście Diebolda-Mariano nieistotna.

**Dla naszej pracy:** prognozę zmienności BTC trzeba porównywać z silnym HAR, z oceną przez MCS i funkcję straty QLIKE (H8). Sentyment warto dzielić na kanały tematyczne i mierzyć osobno ilość i ton. Otwarty, zwalidowany indeks sentymentu będzie przewagą metodologiczną nad tą pracą. Tabela 1 artykułu zawiera przegląd 19 prac o prognozie zmienności krypto – do snowballingu.

### N6. NLP i LLM – Glasserman i Lin (2023)

Praca dotyczy problemu, który bezpośrednio dotknie naszą ocenę LLM. Model językowy oceniający sentyment newsa z okresu swojego treningu może „pamiętać”, co stało się później (look-ahead), albo kierować się ogólną wiedzą o spółce zamiast treścią tekstu (efekt rozproszenia). Autorzy porównują strategie oparte na ocenach GPT-3.5 dla nagłówków oryginalnych i zanonimizowanych (nazwa spółki zastąpiona losowym ciągiem). W okresie treningu modelu nagłówki zanonimizowane dają **wyższe** zwroty – efekt rozproszenia przeważa nad look-ahead, szczególnie dla dużych spółek. Poza okresem treningu różnica w większości znika.

**Ograniczenia:** rynek akcji, nie krypto; jeden model; preprint.

**Dla naszej pracy:** ocenę LLM należy prowadzić osobno przed i po dacie odcięcia wiedzy modelu, a w tekstach anonimizować nazwy giełd, osób i projektów. Dla samego BTC pełna anonimizacja jest niemożliwa (tekst o „bitcoinie” zawsze identyfikuje aktywo) – to problem warty opisania i własny wkład metodologiczny.

### N7. Zdarzenia i regulacje – Auer i Claessens (2018)

Autorzy klasyfikują 151 wiadomości regulacyjnych z Reutersa (2015–06.2018) według kategorii (status prawny, AML/CFT, interoperacyjność z systemem finansowym, ogólne ostrzeżenia, CBDC) i kierunku (+1 łagodniej, −1 ostrzej), a następnie badają reakcje cen, wolumenu, liczby adresów i zyskowności wydobycia. Najsilniej działają wiadomości o statusie prawnym: zakazy i traktowanie krypto jako papierów wartościowych obniżają ceny, a dedykowane ramy prawne je podnoszą. Ogólne ostrzeżenia nie mają efektu. Ceny reagują kilka godzin przed publikacją, co wskazuje na stopniowy wyciek informacji.

**Ograniczenia:** tylko jedno źródło wiadomości; próba do 2018; publikacja instytucjonalna, nierecenzowana w ścisłym sensie.

**Dla naszej pracy:** kalendarz zdarzeń warto uzupełnić o kierunek (+1/−1) i podkategorie regulacji, okno event study zaczynać przed zdarzeniem (np. [−2, +8] dni), a reakcję mierzyć także na danych on-chain (H3).

---

## 3. Ocena jakości

| Kryterium | Liu | Makarov | Babalos | Ardia | Brauneis | Glasserman | Auer |
|---|---|---|---|---|---|---|---|
| 1. Dane i okres jasno opisane | 1 | 1 | 1 | 1 | 1 | 1 | 1 |
| 2. Ocena poza próbą / walidacja | 0 | n/d | 0 | 1 | 1 | 1 | 0 |
| 3. Testy odporności | 1 | 0 | 1 | 1 | 1 | 1 | 1 |
| 4. Zmienne kontrolne | 1 | 0 | 0 | 0 | 0 | 0 | 0 |
| 5. Unikanie look-ahead | 1 | n/d | 0 | 1 | 1 | 1 | 0 |
| 6. Dane lub kod udostępnione | 0 | 0 | 0 | 1 | 0 | 0 | 0 |
| **Suma** | **4/6** | **1/4** | **2/6** | **5/6** | **4/6** | **4/6** | **2/6** |

Ocena wstępna z pilotażu; przy pełnym czytaniu do weryfikacji (szczególnie kryteria 3 i 4 dla Liu i Tsyvinskiego – oceniano wersję roboczą z 2018 roku).

---

## 4. Synteza

**Dane.** Literatura sięga po te same rodziny danych co my, ale zwykle po jedną naraz: uwagę z wyszukiwarek i mediów (N1), on-chain (N2), produkty instytucjonalne (N3), same ceny (N4) albo sentyment komercyjny (N5). Trzy z siedmiu prac opierają się na danych komercyjnych (Crystal Blockchain, Datastream, headlinehunter.ai), co utrudnia replikację. Nasz panel łączy wszystkie te warstwy z otwartych źródeł.

**Metody.** Dominuje ekonometria szeregów czasowych (GARCH, MSGARCH, HAR, event study). Uczenie maszynowe pojawia się w prognozie zmienności (Brauneis i Sahiner), LLM – w pomiarze sentymentu (Glasserman i Lin). Żadna z prac nie łączy modelu reżimów ze zmiennymi objaśniającymi przejścia.

**Wyniki zgodne:** rynek BTC przełącza się między trwałymi reżimami zmienności (Ardia i in.); uwaga i wiadomości poruszają ceny (Liu i Tsyvinski; Auer i Claessens); wejście instytucji obniżyło zmienność (Babalos i in.).

**Wyniki sprzeczne lub niejednoznaczne:**
- czy sentyment poprawia prognozy zmienności – w modelu liniowym nie, w nieliniowym tak (Brauneis i Sahiner);
- czy derywaty i ETF-y stabilizują rynek – dla futures z 2017 roku literatura jest podzielona (przegląd w Babalos i in.);
- czy wiedza LLM pomaga w ocenie sentymentu – raczej szkodzi (Glasserman i Lin).

**Luki, które adresuje nasza praca:**
1. Brak prac łączących jednocześnie trzy grupy uczestników rynku – tłum, dużych posiadaczy i instytucje (H4).
2. Modele reżimów BTC mają stałe prawdopodobieństwa przejść; brakuje przejść sterowanych sentymentem i zachowaniami aktorów (H5).
3. Okres po wejściu spotowych ETF-ów jest prawie niezbadany (dwa miesiące u Babalos i in.; u nas prawie trzy lata – H6).
4. Wyniki dotyczące uwagi pochodzą głównie sprzed 2018 roku; brak testu, czy przetrwały instytucjonalizację rynku (H2).
5. Sentyment w pracach o zmienności krypto jest komercyjny i niezwalidowany; brak oceny LLM z kontrolą wycieku wiedzy na danych krypto (H1).

---

## 5. Wnioski z pilotażu dla protokołu

1. **Ocena jakości:** dodano wartość „n/d” dla prac opisowych (Makarov i Schoar), w których walidacja poza próbą i look-ahead nie mają zastosowania; wynik raportowany jako suma z kryteriów mających zastosowanie.
2. **Formularz ekstrakcji:** dodano pola `wersja_tekstu` (preprint vs wersja opublikowana – różnice w liczbach), `dostep_danych` (otwarte / komercyjne – ważne dla oceny replikowalności) i `implikacje_dla_pracy`.
3. **Dostęp do pełnych tekstów:** część repozytoriów blokuje pobieranie automatyczne – takie prace pobiera autor ręcznie (do katalogu poza repozytorium; pliki PDF nie są wersjonowane ze względu na prawa autorskie).
4. Czas ekstrakcji: ok. 20–30 minut na pracę przy pełnym czytaniu; przy kilkuset pracach selekcja po abstrakcie musi być restrykcyjna, a pełna ekstrakcja ograniczona do prac włączonych.

---

## Bibliografia

- Ardia, D., Bluteau, K., Rüede, M. (2019). Regime changes in Bitcoin GARCH volatility dynamics. *Finance Research Letters*, 29, 266–271. https://doi.org/10.1016/j.frl.2018.08.009
- Auer, R., Claessens, S. (2018). Regulating cryptocurrencies: assessing market reactions. *BIS Quarterly Review*, wrzesień 2018, 51–65.
- Babalos, V., Bouri, E., Gupta, R. (2025). Does the introduction of US spot Bitcoin ETFs affect spot returns and volatility of major cryptocurrencies? *Quarterly Review of Economics and Finance*, 102, 102006. https://doi.org/10.1016/j.qref.2025.102006
- Brauneis, A., Sahiner, M. (2024). Crypto Volatility Forecasting: Mounting a HAR, Sentiment, and Machine Learning Horserace. *Asia-Pacific Financial Markets*. https://doi.org/10.1007/s10690-024-09510-6
- Glasserman, P., Lin, C. (2023). Assessing Look-Ahead Bias in Stock Return Predictions Generated By GPT Sentiment Analysis. *arXiv*:2309.17322.
- Liu, Y., Tsyvinski, A. (2021). Risks and Returns of Cryptocurrency. *Review of Financial Studies*, 34(6), 2689–2727. https://doi.org/10.1093/rfs/hhaa113
- Makarov, I., Schoar, A. (2021). Blockchain Analysis of the Bitcoin Market. *NBER Working Paper* 29396. https://doi.org/10.3386/w29396
