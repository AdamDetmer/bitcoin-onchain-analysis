# Pomysły na dalszy rozwój i notatki o wiarygodności projektu

Zbiór uwag metodologicznych (pod kątem rzetelności i unikania złudnych wyników) oraz propozycji **nowych, niezależnych modeli**, które można dobudować obok istniejących bez modyfikowania dotychczasowych pipeline'ów.

---

## Część I — Notatki o wiarygodności („prawdomówności”) obecnego kodu

### 1. Kontrast między częścią dzienną a godzinową
- W części dziennej ([src/forecast/conclusions.py](src/forecast/conclusions.py), [src/divergence/conclusions.py](src/divergence/conclusions.py)) wyniki są spójne i konserwatywne: kierunek ceny w horyzoncie dziennym nie jest przewidywalny (`AUC 0.45–0.49`), natomiast **zmienność i ryzyko** są dobrze wyjaśniane przez rynek opcji (`DVOL`) oraz rozbieżność warstw (`div_rozrzut`).
- W części godzinowej ([cross_model_benchmark_report.md](cross_model_benchmark_report.md)) raportowane są bardzo wysokie zyski i Sharpe (np. XGBoost: `Win Rate 96.67%`, zwrot `+47.20%`, `Sharpe 18.84`; BLSTM: `+30.09%`, `Sharpe 6.73`). Zestawienie obu wyników w jednym projekcie wymaga zidentyfikowania źródeł różnic w ewaluacji.

### 2. Konkretne miejsca w `src/hourly/`, które warto zweryfikować
1. **Przeciek czasu `1D → 1H` w [src/hourly/hourly_preprocessing.py](src/hourly/hourly_preprocessing.py#L55-L118):**
   - Dane dzienne (`active_addresses_data.csv`, `lightning_network_data.csv`, `btc_total_supply.csv`) łączone są z danymi godzinowymi przez `date_key = timestamp.dt.normalize()` (ten sam dzień kalendarzowy `D`).
   - Statystyka dzienna za dzień `D` jest w praktyce znana dopiero po zakończeniu dnia `D` (czyli od `00:00` dnia `D+1`), więc o godzinie `03:00` dnia `D` model dostaje wartość z końca dnia. Dodatkowo `bfill()` w linii 118 przenosi przyszłe wartości na początek szeregu.
   - *Rekomendacja:* przesunąć `date_key` danych dziennych o `+1 dzień` (użyć zamkniętego dnia `D-1`) i usunąć `bfill()`.

2. **Dobór progu decyzyjnego $\tau^*$ na zbiorze testowym i nakładające się pozycje w [src/hourly/benchmarks/benchmark_evaluator.py](src/hourly/benchmarks/benchmark_evaluator.py#L117-L148):**
   - Próg `best_tau` wyszukiwany jest bezpośrednio na `y_true` ze zbioru testowego zamiast na zbiorze walidacyjnym (`Val`).
   - W backteście (`np.prod(1 + ret_trades)`) każda kolejna godzina spełniająca warunek `y_prob >= best_tau` traktowana jest jako osobna, w pełni składana transakcja (nakładające się 24-godzinne okna multiplikują pojedynczy ruch ceny).
   - Target `target_touch_up` sprawdza dotknięcie $+1.5\%$ bez kontroli maksymalnego obsunięcia (Stop-Loss) w trakcie trwania 24h; bardziej realistyczny jest symetryczny `target_first_touch` z [src/hourly/train_blstm_first_touch.py](src/hourly/train_blstm_first_touch.py).
   - *Rekomendacja:* wybierać $\tau^*$ na `Val`, blokować nowe wejścia podczas trwania otwartej pozycji (brak nakładania okien) oraz dodać bazowe punkty odniesienia (*Buy & Hold* z okresu testowego i losowe wejścia o tej samej liczbie transakcji $N$).

### 3. Wykorzystanie scrapera X (`src/events/x_scraper.py`)
- W [src/forecast/conclusions.py](src/forecast/conclusions.py#L17) widać, że zmiana źródła postów między uczeniem (tweety) a testem (Bluesky) pogarszała prognozy 30-dniowe.
- Dlatego nowe wpisy z X ([src/events/x_scraper.py](src/events/x_scraper.py), `data/raw/events/x_stream.jsonl`) najlepiej badać w **krótkich oknach śróddziennych** (`5m` Binance + `1H` + `DVOL`): `[-15m, 0]`, `[0, +15m]`, `[+15m, +1h]`, `[+1h, +4h]`.
- Okno `[-15m, 0]` jest kluczowe dla uczciwości: pozwala odróżnić wpisy wywołujące ruch (np. `saylor`, `federalreserve`, `SECGov`) od szybkich agregatorów newsów (`WatcherGuru`, `tier10k`, `DeItaone`), które często opisują ruch ceny sprzed 1–3 minut.
- Warto dodać **klasteryzację duplikatów** w oknie ~10 minut (anty-echo między `WatcherGuru`, `tier10k`, `DeItaone`), żeby jeden news nie liczył się wielokrotnie, a zamiast tego mierzyć liczbę niezależnych źródeł potwierdzających zdarzenie.

---

## Część II — Propozycje nowych, niezależnych modeli (architektury addytywne)

Poniższe modele mogą działać jako **osobne komponenty obok obecnych modeli** (bez ingerencji w istniejące BLSTM / XGBoost / HAR) i wykorzystują unikalne dane już obecne w repozytorium.

### Pomysł 1: `Meta-Gatekeeper` (Meta-Labeling + Dynamiczny Sizing wg Lópeza de Prado)
**Koncepcja:** Zamiast budować kolejny model zgadujący bezpośrednio zwrot ceny, osobny model drugiego rzędu ocenia **jakość i kontekst sygnału** wygenerowanego przez model bazowy.
- **Jak działa:**
  1. Model bazowy (np. czempion `BLSTM`, prosty sygnał momentum albo alert z X) zgłasza kandydata na transakcję w chwili $t$.
  2. Osobny model (`LightGBM` / `CatBoost` / kalibrowana regresja logistyczna) dostaje wyłącznie cechy kontekstowe: reżim zmienności (`MS-GARCH`/`HMM`), rozbieżność warstw (`div_rozrzut`), `skew_25d` z Deribit, `funding`, aktywność wielorybów oraz świeże tagi z `x_stream.jsonl`.
  3. Prognozuje $P(\text{sygnał bazowy osiągnie TP przed SL po prowizji})$, a jego prawdopodobieństwo steruje **wielkością pozycji** (np. $0\%$, $25\%$, $50\%$, $100\%$), zamiast binarnego wejścia.
- **Dlaczego daje dobry i uczciwy wynik:** Trening odbywa się ściśle *out-of-fold* na prognozach bazowych (brak wycieku), a model odfiltrowuje fałszywe sygnały w reżimach niekorzystnych (np. gdy tłum wpada w euforię, a wieloryby zwiększają napływy na giełdy).

### Pomysł 2: `Event-Shock & Decay` (model sterowany zdarzeniami z X + świece `5m`)
**Koncepcja:** Model **nie działa na stałej siatce `1H`/`1D`** — uruchamia się wyłącznie w odpowiedzi na zdarzenia z [src/events/x_scraper.py](src/events/x_scraper.py) (`critical` / `high` po deduplikacji klastrów).
- **Jak działa:**
  - Wejście w chwili publikacji $t_0$:
    - typ aktora i tag zdarzenia (`etf`, `macro_fed`, `regulation`, `whale_flow`, `treasury_buy`, `hack_security`),
    - skorygowany sentyment (np. własny model dostrojony na StockTwits + X),
    - *pre-event drift* z `[-15m, 0]` na świecach `5m` Binance (kontrola, ile rynek zdążył już wycenić przed tweetem),
    - stan płynności i derywatów w $t_0$ (`DVOL`, `funding`, `open_interest`).
  - Wyjście: prognoza **krzywej zaniku szoku** w oknach `+15m`, `+1h`, `+4h` (oczekiwana zmienność zrealizowana, asymetria zwrotu i czas powrotu zmienności do normy).
- **Dlaczego jest ciekawy:** Wykorzystuje realną przewagę webhooków czasu rzeczywistego i rozwiązuje problem „rozmycia” pojedynczych szoków w uśrednionych indeksach dziennych.

### Pomysł 3: `Conformalized Tail-Risk & Uncertainty Band` (prawdomówny model przedziałów ryzyka)
**Koncepcja:** Osobny model prognozujący **skalibrowany rozkład przyszłego zwrotu** $[q_{05}, q_{50}, q_{95}]$ na `4h` i `24h`, zamiast punktowej predykcji ceny.
- **Jak działa:**
  - Architektura: `Quantile Gradient Boosting` (lub lekki MLP z *pinball loss*) na cechach opcyjnych (`DVOL`, `skew_25d`), `rv` z 5-minutowych świec, `div_rozrzut` i tagach z X.
  - Na kroczącym zbiorze kalibracyjnym nakładana jest warstwa **Conformal Prediction (CQR)**, która koryguje szerokość przedziałów tak, aby empiryczne pokrycie w kolejnych oknach wynosiło dokładnie np. 90%.
- **Dlaczego jest prawdomówny i użyteczny:** Jeśli model mówi „90% pewności, że cena pozostanie w przedziale $[-2.1\%, +2.4\%]$”, można to bezpośrednio zmierzyć (*coverage* + *interval width*) i wykorzystać do dynamicznego ustawiania zleceń SL/TP oraz dźwigni bez zgadywania kierunku.

### Pomysł 4: `Cross-Layer Squeeze & Tension Detector` (uczenie bez nadzoru / reżimy napięcia)
**Koncepcja:** Model detekcji **anomalii i napięć strukturalnych** między aktorem detalicznym, wielorybami i instytucjami — bez użycia etykiet cenowych podczas uczenia.
- **Jak działa:**
  - Łączy równolegle: `binance_futures` (open interest, L/S ratio, funding), `deribit` (`skew_25d`, `pc_ratio`), premie (`coinbase_premium`, `kimchi_premium`) oraz przepływy wielorybów (`ex_netflow_btc` + `whale_alert`).
  - Model (np. `Gaussian Mixture` / `HMM` wielowymiarowy / lekki `Autoencoder` z błędem rekonstrukcji) wyodrębnia dyskretne **archetypy stanu rynku** (np. *cicha akumulacja instytucjonalna*, *przelewarowana euforia tłumu — wysokie ryzyko long squeeze*, *kapitulacja / panika*, *szok regulacyjny*) oraz zwraca **indeks nietypowości stanu (anomaly score)**.
- **Dlaczego warto:** Nie ulega *overfittingowi* do historycznych szczytów ceny (bo nie widzi przyszłego `y`), a daje czytelny kontekst dla tradera i raportu pracy magisterskiej.

### Pomysł 5: `Live Shadow Judge` (autonomiczny audytor kalibracji i dryfu na żywo)
**Koncepcja:** Niezależny komponent weryfikacyjny spinający wszystkie modele (obecne i nowe) w trybie **forward-testu czasu rzeczywistego**.
- **Jak działa:**
  1. W każdej pełnej godzinie (oraz przy krytycznych webhookach z X) zapisuje do SQLite niezmienny rekord predykcji *przed faktem*: `timestamp_pred`, `model_id`, `p_hat` / przedział kwantylowy, hash wektora cech oraz aktywne zdarzenia X.
  2. Po zamknięciu horyzontu (`+1h`, `+4h`, `+24h`) pobiera z Binance rzeczywiste świece i automatycznie rozlicza:
     - **krzywą kalibracji i Brier Score** (czy prognozy `70%` sprawdzają się w ~70% przypadków),
     - **wynik netto po realistycznych prowizjach i poślizgu**,
     - **dryf danych (PSI / test KS)** — alarm webhookowy, gdy bieżący rozkład cech (np. wolumen tweetów z X lub `DVOL`) istotnie odbiega od zbioru treningowego.
- **Dlaczego robi największe wrażenie:** Nawet kilka tygodni nieprzerwanego, weryfikowalnego logu *out-of-time* jest najsilniejszym możliwym dowodem rzetelności systemu — całkowicie odpornym na zarzut dopasowania do historii.

---

## Sugerowana kolejność wdrożenia (najwyższy zwrot z czasu)
1. **Najpierw wiarygodność:** poprawka `date_key + 1d` w `hourly_preprocessing.py` + dobór $\tau^*$ na `Val` i brak nakładania pozycji w `benchmark_evaluator.py`.
2. **Szybkie zwycięstwo z nowym scraperem:** klasteryzacja anty-echo na `x_stream.jsonl` + skrypt event study na świecach `5m` (`[-15m, +4h]`).
3. **Pierwszy nowy model:** `Live Shadow Judge` (zbierający od dziś czyste prognozy na żywo) + `Meta-Gatekeeper` lub `Conformalized Tail-Risk`.

---

## Część III — 20 propozycji z przeglądu literatury i repozytoriów (24.12.2026)

Przegląd arXiv, czasopism, GitHuba i źródeł danych pod kątem słabości z `thesis/raport/dziennik_i_plan.md` (sekcja 4). Pominięte to, co już jest w kodzie: MCS, Romano-Wolf, Kupiec, Christoffersen, DQ, FZ0, Clark-West, wartość ekonomiczna i Bazylea (`src/risk/economic.py`), GAS, ES-CAViaR, lasy kwantylowe.

**Uwaga o źródłach:** większość prac czytana tylko w streszczeniach z wyszukiwarki — przed zacytowaniem przeczytać (szczególnie Polymarket, przepływy Coin Metrics, Goel i in.). Pliki Binance sprawdzone ręcznie (zapytania HTTP 24.12) na kilku datach.

**Status (24.12.2026):** zrobione 1, 2, 3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16, 17, 18, 19, 20a, 20c, 20d; wyniki w notebooku 13 i w `thesis/raport/dziennik_i_plan.md`. Sprostowanie do pkt 1: pliki COIN-M są od 07.2021, ale proporcje największych traderów wypełniono dopiero od 30.06.2026. Zostały: 5, 15, 20b.

### A. Dane — słabość „wszystko stoi na top_pos_ls”

1. **top_pos_ls na kontraktach COIN-M (BTCUSD_PERP).** `data.binance.vision/data/futures/cm/daily/metrics/BTCUSD_PERP/` ma pliki `metrics` w tym samym formacie co USDT-M (sprawdzone: 01.2022 i później są, 06.2021 brak — dokładny początek do ustalenia). Inny przekrój traderów (zabezpieczenie w BTC). W `src/market/binance_futures.py` wystarczy zmienić symbol i ścieżkę. Jeśli sygnał się powtórzy, H4, H5 i H8 przestają zależeć od jednego szeregu.
2. **ETH: replikacja i eksperyment naturalny.** Pliki `ETHUSDT` metrics też są (sprawdzone 03.2024). Spotowe ETF-y na ETH od 23.07.2024: jeśli H8 to efekt „ery instytucjonalnej”, powinien pojawić się w ETH po 07.2024 — różnice w różnicach BTC vs ETH. Nie znaleziono pracy, która to robi (luka).
3. **Inne źródła pozycjonowania:** CFTC TFF (fundusze lewarowane vs zarządzający aktywami na CME; mamy `src/market/cftc_cot.py`), [CoinGlass](https://docs.coinglass.com/reference/top-longshort-position-ratio) — top traderzy OKX i Bybit (płatne API; część wartości OKX według dokumentacji błędna, trzeba filtrować).
4. **Przepływy na giełdy bez reszty wracającej do nadawcy** z Coin Metrics Community ([dokumentacja](https://docs.coinmetrics.io/network-data/network-data-overview/exchange/net-flows)) — odpowiedź na słabość nr 10 (zaszumione dane wielorybów). Do sprawdzenia w Coverage Tool, czy metryka jest w darmowym planie.
5. **Polymarket jako „tłum ze skórą w grze”** (eksploracyjnie, aneks). Rynki progowe BTC od 2024 r.; [Portnaya (2026)](https://arxiv.org/html/2606.19517) porównuje je z opcjami. Krótka historia, sygnały manipulacji rozliczeń.

### B. Ocena prognoz — mocniejszy dowód dla H8

6. **Test fluktuacji Giacominiego-Rossiego (2010) i test zależny od stanu** [Odendahla i Rossiego](https://repec.cepr.org/repec/cpr/ceprdp/DP15217.pdf) (próg na DVOL), uzupełniająco [Giacomini i White (2006)](https://econometricsociety.org/publications/econometrica/2006/11/01/tests-conditional-predictive-ability). Pokazuje, *kiedy* pojawia się przewaga, bez arbitralnej daty podziału, i formalnie testuje „model ogona przegrywa w stresie”.
7. **Diagramy Murphy'ego dla VaR/ES** ([Ziegel, Krüger, Jordan i Fasciati](https://arxiv.org/abs/1705.04537)) — czy przewaga 1–2% utrzymuje się dla całej rodziny funkcji straty, a nie tylko FZ0.
8. **DM poprawny w małych próbach (fixed-b / fixed-m)**, [Coroneo i Iacone (2020)](https://eprints.whiterose.ac.uk/155897), pakiet R ForeComp. Dla 125 dni stresu w kilku epizodach i 160 dni testu na żywo.
9. **Łączny test dla horyzontów 1/7/30 dni**: [Quaedvlieg (2021)](https://ideas.repec.org/a/taf/jnlbes/v39y2021i1p40-53.html) z poprawką [Monschanga, Tredego i Wilflinga (2023)](https://www.wiwi.uni-muenster.de/cqe/sites/cqe/files/CQE_Paper/cqe_wp_106_2023.pdf); pakiet R `forecastdom`. Mniej porównań wielokrotnych.
10. **Testy wsteczne samego ES**: regresja ESR Bayera i Dimitriadisa (pakiet R [esback](https://cran.r-project.org/web/packages/esback/index.html)) i test Acerbiego-Szekely'ego — w kodzie brak.

### C. Konkurenci dla modelu H8

11. **VaR z gęstości neutralnej wobec ryzyka (opcje Deribit, Breeden-Litzenberger).** Najmocniejsza wersja pytania „czy tłum dodaje coś ponad rynek opcji”. Por. [DNB WP 2018](https://www.dnb.nl/en/publications/research-publications/working-paper-2018/value-at-risk-prediction-using-option-implied-risk-measures), gęstości z Deribit: [arXiv 2410.15195](https://arxiv.org/html/2410.15195v2).
12. **Silniejszy model bazowy: HARQ, semiwariancje, skoki ze znakiem.** Dla BTC najlepszy przy 1 dniu HARQ-F-J ([Shen, Urquhart i Wang, 2020](https://centaur.reading.ac.uk/87932/1/R%26R_Forecasting%20the%20Volatility%20of%20Bitcoin_complete.pdf)); u nas tylko udział skoków (`src/forecast/features.py`).
13. **GARCH-MIDAS z warstwami w składniku długookresowym** ([Conrad, Custovic i Ghysels, 2018](https://mdpi.com/1911-8074/11/2/23); z uwagą: [Aras i in., 2025](https://ideas.repec.org/a/eee/riibaf/v77y2025ipbs0275531925002582.html)). Łączy dzienną RV z wolnymi warstwami (COT, przepływy ETF). Wersji z sentymentem dla BTC nie znaleziono. Odpowiedź na „efekt H8 nie powtarza się w innych klasach modeli”.
14. **Adaptive Conformal Inference na VaR** ([Fantazzini, ok. 4 tys. kryptowalut](https://mpra.ub.uni-muenchen.de/121214/); Gibbs i Candès, 2021). Formalna wersja „samokorygującego się VaR” z gwarancją pokrycia; sprawdzić pokrywanie się z `src/risk/council.py`.
15. **Nowsze modele foundation bez dostrajania** (TimesFM 2.5, Moirai 2.0, Toto); TimesFM wprost do VaR: [Goel i in.](https://arxiv.org/pdf/2410.11773v5.pdf). Niski priorytet — [Brini (2026)](https://arxiv.org/pdf/2607.05291) potwierdza nasz wynik negatywny.

### D. Tekst i sentyment

16. **Niezgoda wewnątrz tłumu obok niezgody między grupami.** [Cookson i Niessner](https://www.colorado.edu/business/faculty-research/2019/08/15/why-dont-we-agree-evidence-social-network-investors): niezgoda wewnątrz grupy wiąże się z 2,5–4× większym wzrostem wolumenu niż między grupami; Akarsu i Yilmaz (2024) mierzą ją w r/Bitcoin. Prawdopodobieństwa dla postów już mamy → tanie. Broni konstrukcji pracy (czy „między grupami” to właściwa miara).
17. **Modele chronologicznie spójne ChronoBERT / ChronoGPT** ([He, Lv, Manela i Wu, 2025](https://arxiv.org/abs/2502.21206v3); HF `manelalab`; wersja z poleceniami: [arXiv 2510.11677](https://arxiv.org/html/2510.11677v1)). Rocznik modelu widział tylko tekst do danego roku — czystszy test przecieku niż maskowanie (punkt obowiązkowy „LLM i przeciek”).
18. **BERTopic i transfer entropy** (w planie z `src/summary/report.py`, niezrobione). Narracje (ETF, regulacje, upadki) jako znaczniki zdarzeń zamiast 6–9 przejść reżimów (H2). Transfer entropy między warstwami dla H6; [Keskin i Aste (2020)](https://arxiv.org/pdf/1906.05740) — dla BTC przepływ od ceny do sentymentu; podziału tłum/instytucje nikt nie zrobił.

### E. Rzetelność

19. **Analiza wielu specyfikacji (specification curve,** [Simonsohn, Simmons i Nelson, 2020](https://www.nature.com/articles/s41562-020-0912-z)**).** Efekt H8 dla wszystkich rozsądnych wariantów: boty tak/nie, model sentymentu, data podziału, okna, definicja stresu, z top_pos_ls i bez. Przy efekcie 1–2% najuczciwszy obraz wyniku.
20. **Mocniejszy test na żywo:**
    - (a) codzienny hash `ledger.jsonl` zakotwiczony w blockchainie Bitcoina przez [OpenTimestamps](https://petertodd.org/2016/opentimestamps-announcement) — historię gita da się przepisać, kotwicy nie;
    - (b) prerejestracja złożona też na OSF;
    - (c) liczbowa analiza mocy: jaki efekt jest wykrywalny w 160 dni (bootstrap blokowy na historycznych różnicach strat) — w prerejestracji jest tylko „moc mała”;
    - (d) jako opisana poprawka do prerejestracji, analiza dodatkowa: sekwencyjne porównanie prognoz (Choe i Ramdas, „Comparing Sequential Forecasters” — cytowane z pamięci, sprawdzić), pozwalające zaglądać co miesiąc bez zawyżania błędu.

Drobiazg na koniec: model sentymentu na Hugging Face i zamrożenie danych z DOI na Zenodo (+ `CITATION.cff`) — przy zamrożeniu danych (IV 2027).

### Kolejność wdrożenia

Zasady: najpierw to, co traci wartość z każdym dniem (test na żywo), potem to, czego potrzebuje decyzja z promotorem (I 2027), potem nowe zmienne i modele bazowe — **przed** ostatecznym przeliczeniem — a narzędzia oceny i analiza wielu specyfikacji na końcu, gdy wszystkie warianty są już znane. Zadania GPU po jednym.

| Etap | Kiedy | Punkty | Dlaczego w tym miejscu |
|---|---|---|---|
| 0 | od razu (XII 2026) | 20a, 20b, 20c, 20d | Każdy dzień zwłoki to prognozy bez zewnętrznej kotwicy. Analizę mocy i ewentualną poprawkę (sekwencyjną) trzeba zapisać **zanim** zobaczymy wyniki testu na żywo. Koszt: godziny. |
| 1 | I 2027, przed spotkaniem z promotorem | 1, 2 (tylko replikacja pozycjonowania na ETH), 3, 4 | Daje twarde dane do decyzji o warstwie pozycjonowania — największej słabości pracy. COIN-M i ETH to zmiana symbolu w gotowym kodzie. |
| 2 | I–II 2027 | 12, 11, 16 | Silniejszy model bazowy i nowe zmienne muszą wejść przed ostatecznym przeliczeniem H8, inaczej łańcuch trzeba liczyć dwa razy. |
| 3 | II 2027 | 10, 8, 9, 7, 6 | Narzędzia oceny na gotowych prognozach (tanie, CPU). Kolejność: od testów absolutnych (ES) przez poprawne p-wartości do analiz „kiedy i dla jakiej straty”. |
| 4 | II–III 2027 | 13, 14, 17, 18 | Modele i teksty do hipotez pobocznych i obowiązkowego punktu LLM. ChronoBERT i BERTopic na GPU — pojedynczo. |
| 5 | III 2027 | 19 | Na końcu, bo potrzebuje pełnej listy rozwidleń z etapów 1–4. Wynik wchodzi do rozdziału o odporności. |
| 6 | jeśli starczy czasu | 2 (pełne różnice w różnicach), 15, 5 | Duży koszt (ETH: sentyment z r/ethereum) albo mały zysk. |
| — | IV 2027, zamrożenie danych | HF, Zenodo, `CITATION.cff` | Razem z ostatecznym przeliczeniem. |
