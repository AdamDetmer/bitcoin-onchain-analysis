# Pomysły na dalszy rozwój i notatki o wiarygodności projektu

Zbiór uwag metodologicznych (pod kątem rzetelności i unikania złudnych wyników) oraz propozycji **nowych, niezależnych modeli**, które można dobudować obok istniejących bez modyfikowania dotychczasowych pipeline'ów.

---

## Stan realizacji (aktualizacja: 24.12.2026)

✅ zrobione i pomogło lub wyjaśniło coś ważnego · 🟡 zrobione, wynik słaby lub mieszany · ❌ zrobione, wynik negatywny · 🔄 w toku · ⏳ czeka · ⛔ świadomie pominięte

### Część IV: 51 pomysłów (stan na 24.12.2026)

> **Wieczorem 24.12 cała praca została przeliczona na poprawionych cenach i prawdziwych datach raportów CFTC.** Skróty wyników w tabeli są w większości sprzed tej zmiany; poprawione są te wiersze, w których zmienił się wniosek. Aktualne liczby: notebooki i `thesis/raport/rejestr_testow.csv`.

| Nr | Pomysł | Stan | Wynik w skrócie | Gdzie |
|---|---|---|---|---|
| 27 | Konkurenci w teście na żywo | 🔄 | cztery modele i nowe źródło CDD działają w teście; czeka na wypchnięcie repo prognoz przez autora | `src/live/competitors.py`, `src/market/bgeometrics.py` |
| 25 | Test „punktu w czasie” | ✅ | 16 losowych dni: żadna zmienna nie zależy od przyszłości; podłożony przeciek wykrywa | `src/sentiment/point_in_time.py` |
| 20 | Rejestr testów i FDR | ✅ | 97 testów głównych: 21 z p < 0,05, po poprawce BH zostają 4, po ostrzejszej BY 3; H5 (q ok. 0,061 po kalibracji z 26.12) i test główny H8 (q ok. 0,065) są tuż za granicą, placebo H8 przechodzi BH | `src/summary/test_registry.py`, `thesis/raport/rejestr_testow.csv` |
| 4 | Premia Coinbase bez USDT | ✅ | po ETF-ach surowa premia to w praktyce kurs USDT (korelacja 0,99); po oczyszczeniu zostaje 68% jej wkładu i H8 −1,7% (p = 0,02), ale sam kurs USDT daje 80%, więc „popyt z USA” niepotwierdzony | `src/risk/premium_parts.py` |
| 5 | Premia w sesji USA i poza nią | 🟡 | obie wersje tak samo dobre (63% i 62% wkładu), nic nie rozstrzyga | jak wyżej |
| 1 | CDD bez przetasowań | ✅ | sygnał nie jest artefaktem: bez znanych przetasowań 97% wkładu, bez wszystkich skoków 94%, bez zwykłych przeniesień 64% | `src/risk/cdd_clean.py`, `src/risk/cdd_bands.py` |
| 2 | CDD w pasmach wieku | ✅ | **„sprzedaż długoterminowych posiadaczy” niepotwierdzona**: młode monety (do 155 dni) dają 66% wkładu, stare (ponad 2 lata) 77% | `src/market/bigquery_age.py`, `src/risk/cdd_bands.py` |
| 3 | Stare monety na giełdy | ⛔ | rejestr testów zamknięty 1.01.2027; pomysł opisany w [dalsze badania](thesis/raport/dalsze_badania.md) | — |
| 10 | Wartości Shapleya (XPER) | ✅ | najwięcej dają premia Coinbase (−1,2 pkt) i pozycje wszystkich kont na Binance (−0,9); wieloryby razem nic, posty lekko szkodzą; CDD działa tylko w komplecie | `src/risk/xper.py` |
| 7 | Więcej miar z opcji | ❌ | premia za zmienność, struktura terminowa i butterfly nic nie dodają (+0,2%, p = 0,62); **ogon z samego CDD i opcji: +0,1%, czyli brak zysku** | `src/risk/option_parts.py` |
| 44 | Drugi oceniający etykiety | ⏳ | po pierwszych etykietach | — |
| 48 | Przeformułowanie H8 | ⏳ | decyzja z promotorem; uwaga: sam „wiek monet + opcje” nie wystarcza (pkt 7) | — |
| 11 | EVT-GARCH | ✅ | H8 lepsza o 8,1% (p < 0,001); EVT na sigmie HAR + rynek poprawia bazę o 0,5%, H8 vs ta wersja −1,6% (p = 0,058) | `src/risk/stress_models.py` |
| 15 | Bootstrap epizodów stresu | ✅ | tylko 8 epizodów; szkoda w stresie +7,5% (przedział 1,8 do 18,2) potwierdzona | jak wyżej |
| 14 | Bezpiecznik w stresie | 🟡 | poprawia H8 o 0,3% (p = 0,009), ale vs HAR + rynek na całym okresie −0,7% (p = 0,18) | jak wyżej |
| 13 | Kombinacja przełączana | 🟡 | po ETF-ach −1,7% (p = 0,02), cały okres −0,5% (p = 0,12); nie lepsza od średniej pół na pół | jak wyżej |
| 17 | Rozkład CORP | 🟡 | lepsza dyskryminacja (+1,3 pkt) i kalibracja (−1,2 pkt), oba przedziały zawierają zero | jak wyżej |
| 23 | Dni robocze i weekendy | ❌ | przewaga nie jest większa w dni robocze (−1,5% wobec −3,5% w weekend, p = 0,39) | `src/risk/robust_checks.py` |
| 18 | Test trójstrefowy | ✅ | po ETF-ach strefa zielona na wszystkich poziomach, cały okres żółta | jak wyżej |
| 26 | Procykliczność depozytu | 🟡 | H8 jak HAR + rynek (szczyt do dołka 7,2 wobec 6,7); GARCH-t dużo stabilniejszy (2,7) | jak wyżej |
| 9 | Wygasanie opcji | ❌ | przekroczenia VaR nie skupiają się w dni wygasania (8,5% wobec 5,6%, p = 0,29) | jak wyżej |
| 38, 39, 43 | Emocje, przekonania o krachu, temat posta | ❌ | strach i krach w ogonie: +1,3% (p = 0,95); posty tylko o BTC też nie pomagają | `src/llm/emotions.py` |
| 12 | Hawkes-POT | ❌ | duże straty nie wywołują kolejnych ponad prognozę zmienności (−0,4%, p = 0,28) | `src/risk/tail_shape.py` |
| 16 | Cały lewy ogon (CRPS, cenzurowana wiarygodność) | ✅ | ogon-CRPS −1,0% (p = 0,025; przed poprawieniem cen 0,052) | jak wyżej |
| 22 | Doba nowojorska i inne godziny | ✅ | **najważniejsze ograniczenie H8**: średnio dla 12 godzin końca doby −0,7% (p = 0,13), istotne tylko o północy UTC; w dobie nowojorskiej −0,5% (p = 0,14) | `src/risk/measure_checks.py`, notebook 16 |
| 21 | Inne miary zmienności | ✅ | wynik nie zależy od miary: −1,5 do −2,1%, zawsze p < 0,03 | jak wyżej |
| 24 | 20 ziaren losowości | ✅ | wniosek „dodatkowe dane nie pomagają” trzyma się w 12, 20 i 20 z 20 ziaren (XGBoost: 1, 7, 30 dni), 20, 20 i 17 z 20 (LSTM) i 20 z 20 (las) | `src/risk/seed_check.py` |
| 19 | Prior bayesowski | ✅ | szansa, że nastroje poprawiają prognozę: 73%; że o ponad 1%: 18% | `src/live/bayes.py` |
| 6, 29, 31, 35 | Premia ETF-ów, bazis CME, płynność, Fed | ❌ | nic nie poprawia H8 (+0,1 do +2,0%); bazis CME zapowiada za to tygodniowe napływy do ETF-ów (p = 0,015) | `src/risk/new_measures.py` |
| 8 | Gamma opcji | ❌ | ujemna gamma nie wskazuje dni, w których H8 przegrywa (p = 0,16) | `src/risk/gamma_exposure.py` |
| 30 | Premia spółek skarbcowych (MSTR) | ⛔ | rejestr testów zamknięty 1.01.2027; pomysł opisany w [dalsze badania](thesis/raport/dalsze_badania.md) | — |
| 36 | Udział tekstów pisanych przez AI | ✅ | prawie nie widać: od 2024 r. 1,16% podejrzanych postów przy 1% fałszywych alarmów (p = 0,12); najwięcej w 04–12.2023 (2,3%) | `src/text/ai_share.py` |
| 37 | Zaangażowanie i nowicjusze | ❌ | ton ważony głosami +0,3%, udział nowicjuszy −0,3% (nieistotnie) | `src/risk/engagement.py` |
| 40 | Zmienność z tekstów (NVIX) | ❌ | działa tylko w okresie nauki, wstecz korelacja 0,22 | `src/text/text_iv.py` |
| 41 | Wektory tekstu | ❌ | zmienność na 7 dni: 0,0% (p = 0,73); 88% tonu da się odczytać z wektorów | `src/text/post_vectors.py` |
| 42 | DAPT | ❌ | trzecie podejście do własnego modelu sentymentu: StockTwits AUC 0,773 wobec 0,701, ale zgodność z Fear & Greed lepsza tylko w 1 z 4 korpusów; odrzucony | `src/sentiment/dapt.py` |
| 32 | Zaskoczenia makro z rynku Kalshi | ✅ | **CPI wyższe od oczekiwań o 1 odch. std obniża cenę BTC o 0,8% w 15 minut (p = 0,028)**, przed publikacją cena nie reaguje | `src/events/kalshi_test.py`, notebook 07 |
| 33 | Farcaster | ❌ | 1,08 mln ocenionych wpisów, 783 dni; ton nie zapowiada zwrotu (p = 0,57), liczba wpisów nie zapowiada zmienności (p = 0,24) | `src/text/farcaster.py`, `src/textinfo/farcaster_test.py`, notebook 10 |
| 34 | Memecoiny | ❌ | nie odciągają tłumu od Bitcoina: aktywność rośnie razem (+0,55); do H8 nic nie wnoszą | `src/risk/memecoins.py` |
| 45 | Model skoków | ❌ | tylko 5 przejść; H5 niepotwierdzona (p = 0,67) | `src/regimes/side_checks.py` |
| 46 | Punkty zmiany | ❌ | H2 negatywna także przy 86 punktach zmiany (p = 0,60 i 0,49) | jak wyżej |
| 47 | Zmienne w czasie przepływy (TVP-VAR) | ✅ | Bitcoin coraz mocniej przejmuje wstrząsy z rynków: 16% → 31% → 35% | jak wyżej |
| 28 | Hyperliquid | ⛔ | historia tylko w płatnym archiwum | — |
| 49 | Tabela wyników negatywnych | ✅ | składa się sama z rejestru testów | `src/summary/negative_results.py`, `thesis/raport/wyniki_negatywne.md` |
| 50 | Karta danych i karta modelu | ✅ | po angielsku, do Hugging Face i Zenodo | `thesis/raport/karta_danych.md`, `karta_modelu.md` |
| 51 | Odtworzenie jednym poleceniem | 🟡 | etapy i sumy kontrolne gotowe; pełny przebieg od zera nie był jeszcze uruchomiony, kontenera brak | `src/reproduce.py` |

### Część III: 20 pomysłów z literatury

| Nr | Pomysł | Stan | Wynik w skrócie | Gdzie |
|---|---|---|---|---|
| 1 | Pozycje traderów z COIN-M | ❌ | dane największych traderów dopiero od 30.06.2026, nie da się użyć | notebook 13, `src/risk/positioning.py` |
| 2 | Powtórzenie H8 na Ethereum | ❌ | nie powtarza się (+1,0%, p = 0,90); przy okazji wyszło, że efekt na BTC niosą razem wiek monet i opcje | notebook 14 |
| 3 | Inne źródła pozycji (CFTC, CoinGlass) | ❌ | CFTC nic nie dodaje; CoinGlass płatne, odpada | notebook 13 |
| 4 | Przepływy na giełdy z Coin Metrics | ✅ | są w panelu danych jako miara wielorybów | panel danych |
| 5 | Polymarket | 🟡 | gracze tak trafni jak model (−0,8%, p = 0,16); średnia obu lepsza od modelu (−0,7%, p = 0,010, pomocniczo); kierunku nie znają | notebook 10, sekcja 6 |
| 6 | Test fluktuacji i zależny od stanu | 🟡 | p = 0,21; w dniach stresu nastroje szkodzą (+7,5%) | notebook 13 |
| 7 | Diagramy Murphy'ego | ✅ | przewaga H8 dla 92–98% progów | notebook 13 |
| 8 | Test DM dla małych prób | ✅ | p = 0,016, wynik się utrzymuje | notebook 13 |
| 9 | Jeden test dla 1, 7 i 30 dni | ❌ | średnio 0,0% (p = 0,49); H8 działa tylko na 1 dzień | notebook 13 |
| 10 | Osobna ocena ES | ✅ | ES modeli HAR jest zbyt ostrożny | notebook 13 |
| 11 | Ryzyko z cen opcji | 🟡 | same opcje dorównują H8 (−2,4%); nastroje ponad opcje −1,3% (p = 0,059) | notebook 13 |
| 12 | Silniejszy model bazowy | ✅ | baza lepsza o 0,6%, a nastroje nadal dokładają −1,7% (p = 0,018) | notebook 13 |
| 13 | GARCH-MIDAS z nastrojami | ❌ | −0,1% (p = 0,39) | notebook 13 |
| 14 | Samokorygujący się VaR (conformal) | 🟡 | naprawia liczbę przekroczeń, nie obniża straty (+0,4%, p = 0,72) | notebook 13 |
| 15 | Nowsze modele foundation | ❌ | nastroje nie pomagają w Chronos-2 i TimesFM 3.0 (+0,03%, p = 0,53); w prognozie zmienności TimesFM = Chronos-2, oba nie lepsze od modelu liniowego | notebook 15 i 04 |
| 16 | Niezgoda wewnątrz tłumu | ❌ | nie pomaga w VaR/ES (+0,3%) | notebook 13 |
| 17 | ChronoBERT, test przecieku | ✅ | przecieku w prognozie zwrotu nie wykryto (p = 0,18) | notebook 11, sekcja 8 |
| 18 | Narracje i transfer entropy | ❌ | tematy idą za zmiennością (+0,2%, p = 0,78); wzrost przepływu instytucje → tłum nieistotny (p = 0,09) | notebooki 10 i 09 |
| 19 | Krzywa specyfikacji | 🟡 | 93% z 2592 wariantów to poprawa, mediana −1,25%, p = 0,052 | notebook 13 |
| 20a | Kotwica prognoz w Bitcoinie | ✅ | wdrożona w repo prognoz; pierwszy dowód powstanie w nocy 24/25.12 | `src/live/anchor.py` |
| 20b | Prerejestracja na OSF | ⏳ | teksty gotowe do wklejenia; konto i wysłanie po stronie autora | `thesis/raport/osf_do_wklejenia.md` |
| 20c | Moc testu na żywo | ✅ | 28% dla efektu historycznego przy 160 dniach | prerejestracja |
| 20d | Test sekwencyjny | ❌ | moc 5%, odrzucony; zostaje jedna ocena po 31.05.2027 | `src/risk/sequential.py` |
| — | Hugging Face, Zenodo, `CITATION.cff` | ⏳ | przy zamrożeniu danych, IV 2027 | — |

### Część II: pięć nowych modeli

| Nr | Pomysł | Stan | Co jest, a czego brakuje | Gdzie |
|---|---|---|---|---|
| 1 | Meta-Gatekeeper | ❌ | dziennie: drugi model nie umie ocenić sygnału trendu (AUC 0,48); strategia −2,4 pkt % rocznie wobec stałej pozycji (p = 0,65) | notebook 15, `src/risk/meta_label.py` |
| 2 | Event-Shock & Decay | ✅ | reakcje na makro, FOMC, Telegram i Bluesky na świecach 5 min, z kontrolą i asymetrią; X pominięty (płatne API) | notebook 07 |
| 3 | Conformalized Tail-Risk | 🟡 | dziennie: pkt 14 wyżej; godzinowo: pokrycie 89% przy celu 90% | notebook 13, `src/meta_risk/` |
| 4 | Squeeze & Tension Detector | ❌ | dziennie: nietypowość układu grup nie poprawia VaR/ES (+0,05%, p = 0,60), choć bez patrzenia na cenę wskazała upadki LUNA i FTX; godzinowy HMM w `src/meta_risk/` | notebook 15, `src/regimes/tension.py` |
| 5 | Live Shadow Judge | ✅ | zastąpiony mocniejszą wersją: codzienne prognozy w osobnym repo, prerejestracja, kotwica w Bitcoinie; bez alarmu o dryfie danych | `src/live/` |

### Część I: uwagi o wiarygodności

| Uwaga | Stan | Komentarz |
|---|---|---|
| Przeciek dzień → godzina i `bfill()` w `src/hourly` | ⛔ | nadal w kodzie; to część innego zespołu, nie ruszamy. Nasz pakiet `src/meta_risk` przesuwa te dane o 24 h |
| Próg wybierany na teście i nakładające się pozycje w `src/hourly/benchmarks` | ⛔ | jak wyżej; wyników godzinowych nie cytować w pracy jako dowodu |
| Wpisy w krótkich oknach i usuwanie powtórzeń | ✅ | na Telegramie i Bluesky zamiast X: okno przed wpisem, jeden wpis na 60 minut (notebook 07) |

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

**Status:** aktualna tabela jest na początku pliku. Sprostowanie do pkt 1: pliki COIN-M są od 07.2021, ale proporcje największych traderów wypełniono dopiero od 30.06.2026.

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

---

## Część IV — 51 kolejnych pomysłów (24.12.2026, po wynikach części III)

Punkt wyjścia to obecny obraz H8 z części III: realny efekt ok. 1,2%, tylko na 1 dzień i tylko po ETF-ach. Niosą go **wiek monet (CDD) i premia Coinbase**, a do tego rynek opcji. Posty niczego nie zmieniają (krzywa specyfikacji bez postów daje to samo). W stresie warstwy szkodzą. Zamiennika top_pos_ls brak, ETH nie powtarza wyniku. Pomysły celują więc w cztery rzeczy: zrozumieć, co naprawdę niesie efekt; naprawić stres; uszczelnić ocenę; uczciwie ująć wynik w pracy.

**Źródła:** przegląd arXiv, SSRN/RePEc, Hugging Face, dokumentacji dostawców danych (Glassnode, Coin Metrics, Deribit) i tekstów praktyków (Kaiko, CryptoQuant, Keyrock, The Block, CryptoSlate). Jak w części III: większość prac znana tylko ze streszczeń. Teksty praktyków to nie recenzowane badania. „(z pamięci)” oznacza, że pracy nie sprawdzałem teraz w sieci. Sprawdzone w kodzie, że tego jeszcze nie ma (grep 24.12).

Koszt: **S** = do jednego dnia, **M** = kilka dni, **L** = tydzień lub więcej.

### A. Co naprawdę niesie efekt: wiek monet, premia Coinbase, opcje

1. **CDD bez przetasowań wewnątrz podmiotów (M).** Surowy CDD skacze, gdy giełda albo powiernik przenosi stare monety między własnymi portfelami. Glassnode z tego powodu liczy wersję „entity-adjusted” ([dokumentacja CDD](https://docs.glassnode.com/guides-and-tutorials/metric-guides/coin-days-destroyed/cdd-coin-days-destroyed); [Axios](https://www.axios.com/2024/03/18/bitcoin-coinbase-coin-days-destroyed)). Do zrobienia: lista znanych przetasowań (powiernicy ETF-ów, Mt.Gox 2024, sprzedaż przez rządy USA i Niemiec 2024) i heurystyka w BigQuery (konsolidacje: wiele wejść, jedno wyjście, brak reszty). Pytanie kontrolne: czy zysk H8 nie pochodzi z kilku takich dni?
2. **CDD w pasmach wieku (S–M).** Rozbić CDD na 6–12 mies., 1–2 lata, 2–5 lat i 5+ lat (fale HODL), sprawdzić też „binarny CDD” i uśpienie (dormancy). Pytanie: który wiek monet niesie sygnał? ([Glassnode: CYD](https://docs.glassnode.com/guides-and-tutorials/metric-guides/coin-days-destroyed/cyd-coin-years-destroyed)). Interpretacja „długoterminowi posiadacze sprzedają” jest mocniejsza, gdy działa pasmo 2+ lat.
3. **Stare monety wysłane na giełdę (M).** Część CDD trafiająca na adresy giełd (przepływy Coin Metrics już mamy) to bezpośrednia miara zamiaru sprzedaży. Resztę mogą stanowić zmiany portfela albo OTC.
4. **Premia Coinbase bez kursu USDT (S).** Docstring w `src/market/coinbase_premium.py` sam zaznacza, że premia USD/USDT zawiera odchylenie USDT od dolara. Wystarczy odjąć kurs USDT/USD (np. Coinbase lub Kraken). Jeśli część sygnału to stres Tethera, a nie popyt z USA, interpretacja warstwy instytucji się zmienia.
5. **Premia Coinbase w godzinach sesji USA i poza nimi (S).** Dane godzinowe już są. Emitenci ETF-ów kupują w godzinach sesji (kreacja jednostek o 16:00 ET). Jeśli sygnał bierze się z sesji, to popyt instytucji; jeśli z nocy, raczej coś innego.
6. **Premia lub dyskonto spotowych ETF-ów (M).** Cena IBIT i FBTC wobec NAV, na wzór istniejącego `src/market/gbtc_premium.py`. To najbardziej bezpośrednia dzienna miara presji popytu instytucji po 01.2024.
7. **Więcej z danych Deribit, które już mamy (S).** Premia za ryzyko zmienności (IV² minus prognoza RV; Bollerslev, Tauchen i Zhou, 2009, z pamięci), nachylenie struktury terminowej IV i „butterfly” (implikowana kurtoza). W kodzie są tylko DVOL, skew 25d i put/call. Skoro opcje dorównują H8, warto wiedzieć, która część opcji działa.
8. **Ekspozycja gamma dealerów, GEX (M).** U praktyków ujemna gamma oznacza rosnącą zmienność ([Glassnode](https://research.glassnode.com/gamma-exposure/)). Uwaga: pole kierunku transakcji w Deribit nie zgadza się z heurystyką w ok. 32% wolumenu ([Deribit Insights](https://insights.deribit.com/industry/decoding-option-flows-q2-2023/)). Test: czy ujemna gamma wyznacza dni stresu, w których H8 przegrywa?
9. **Wygasanie opcji (S).** Rozliczenie w Deribit w piątki o 08:00 UTC, z dużymi wygasaniami kwartalnymi. Praktycy twierdzą, że cena „przykleja się” do max pain ([CryptoQuant](https://cryptoquant.com/insights/quicktake/6afbb1c6cd57dd300eaac44e-Max-Pain-Held-on-34-of-46-Bitcoin-Expiries-the-Last-Four-Missed-by-6-to-9); [Forklog](https://forklog.com/en/max-pain-how-options-expirations-affect-bitcoins-price/)). Sprawdzić, czy przekroczenia VaR i przewaga H8 skupiają się wokół wygasań.
10. **Wartości Shapleya dla straty: XPER (M)** ([Hué, Hurlin, Pérignon i Saurin](https://arxiv.org/abs/2212.05866v4)). Analiza „bez jednej miary” pokazała, że brak CDD albo premii zabiera ponad połowę zysku, czyli miary działają razem. XPER dzieli spadek straty FZ0 między miary addytywnie i sprawiedliwie, razem z interakcjami. Daje gotową tabelę do pracy.

### B. Stres: tam, gdzie H8 przegrywa

11. **EVT-GARCH (S)** (McNeil i Frey, 2000, z pamięci). Klasyczny model ogona, którego brakuje w `src/risk/var_es.py` (jest HS, GARCH-t, MS-GARCH, FHS). Recenzent może zapytać o niego jako pierwszy.
12. **Hawkes-POT, czyli samowzbudzające się przekroczenia (M).** W kryzysie straty przychodzą seriami. W [arXiv 2202.01043](https://ar5iv.labs.arxiv.org/html/2202.01043) model był trafniejszy od GARCH-EVT przy VaR i ES 5% i niżej (na danych akcyjnych).
13. **Kombinacja przełączana stanem (M):** dynamiczne uśrednianie modeli (Raftery, Kárný i Ettler, 2010, z pamięci). Waga H8 i modelu bazowego zależy od ostatnich strat albo od DVOL. H8 wygrywa w spokoju, a przegrywa w stresie, więc to naturalna konstrukcja.
14. **Ściąganie ogona do bezwarunkowego kwantyla w stresie (S).** Gdy DVOL jest powyżej progu ustalonego z góry, współczynniki ogona idą w stronę zera. Najprostsza poprawka problemu „model ogona przesadza w kryzysie” (słabość 11d w dzienniku).
15. **Bootstrap całych epizodów (S).** 125 dni stresu to kilka epizodów (2021, LUNA, FTX), więc HAC zaniża błąd. Losowanie całych epizodów daje uczciwy przedział.
16. **Ocena lewego ogona rozkładu:** cenzurowana wiarygodność ([Diks, Panchenko i van Dijk, 2011](https://repub.eur.nl/pub/13975/2008-0504.pdf)) i CRPS ważony progiem **(M)**. Porównuje cały lewy ogon, a nie trzy poziomy VaR.
17. **Rozkład straty na kalibrację i dyskryminację: CORP (S–M)** ([Dimitriadis, Gneiting i Jordan](https://pmc.ncbi.nlm.nih.gov/articles/PMC7923594)). Conformal naprawił kalibrację, a straty nie obniżył. CORP formalnie pokaże, czy przewaga H8 to lepsze rozróżnianie dni ryzykownych od spokojnych. To jest właściwy argument za H8.

### C. Ocena i wnioskowanie

18. **Porównawczy test trójstrefowy (S)** ([Fissler, Ziegel i Gneiting](https://arxiv.org/pdf/1608.05498); Nolde i Ziegel, 2017). Wynik H8 w języku regulatora: strefa zielona, żółta albo czerwona względem modelu bazowego. Pasuje do istniejącej części o Bazylei.
19. **Bayesowskie połączenie historii i testu na żywo (M), tylko opisowo.** Rozkład a posteriori efektu ze sceptycznym priorem z historii, aktualizowany po 31.05.2027. Przy mocy 28% to lepszy opis niż samo p. Nie zmienia testu głównego z prerejestracji.
20. **Rejestr wszystkich testów w pracy i FDR na całość (S).** Lista każdego testu (plik CSV dopisywany przez skrypty), korekta Benjaminiego-Hochberga dla całej pracy i informacyjnie próg t > 3 (Harvey, Liu i Zhu, 2016, z pamięci). Odpowiedź na zarzut „ogrodu rozwidlających się ścieżek”.
21. **Wrażliwość na miarę zmienności (S–M).** RV z 1, 5 i 15 minut, realized kernel, cena z Binance, z Coinbase albo z indeksu. Zgodnie z [Liu, Patton i Sheppard (2015)](https://econpapers.repec.org/RePEc:eee:econom:v:187:y:2015:i:1:p:293-311) 5-minutowej RV trudno pobić, ale wynik nie powinien zależeć od tego wyboru.
22. **Godzina końca doby: 00:00 UTC czy 16:00 ET (M).** Po ETF-ach dzień instytucji kończy się z wyceną NAV (CF Benchmarks BRRNY). Godziny 13–22 UTC dają ok. 51% dziennej wariancji ([preprint 2026](https://www.preprints.org/manuscript/202602.0560/v1/download); [CME](https://www.cmegroup.com/articles/2026/aligning-cryptocurrency-derivatives-with-spot-markets-measuring-the-247-trading-opportunity.html)). Efekt „tylko po ETF-ach” może się wzmocnić albo zniknąć przy dobie nowojorskiej.
23. **Przewaga osobno w dni robocze i w weekendy (S).** Weekendowy udział wolumenu spadł z 24% (2018) do 13% po ETF-ach ([Kaiko przez The Block](https://www.theblock.co/news/markets/2024-02-27-bitcoin-weekend-trading-279353)). Jeśli H8 działa przez sygnały instytucji, przewaga powinna być w dni robocze.
24. **Wynik po 20 ziarnach losowania (S)** dla XGBoost, LSTM i lasów. Rozkład zamiast jednej liczby.
25. **Automatyczny test „punktu w czasie” dla panelu (S–M).** Panel budowany z danych uciętych na dzień t i porównany z pełnym panelem dzień po dniu. Wcześniej trzeba było ręcznie łapać dziury Yahoo, archiwum Binance i `bfill`. Test wyłapie każdy przyszły przeciek automatycznie i warto go uruchamiać przed każdym przeliczeniem.
26. **Procykliczność depozytu zabezpieczającego (S).** VaR z H8 użyty jako depozyt giełdy: o ile depozyt rośnie w kryzysie (stosunek szczytu do dołka; Murphy, Vasios i Vause, 2014, z pamięci). Łączy się z kaskadami likwidacji w krypto i uzupełnia wartość ekonomiczną.
27. **Konkurenci w teście na żywo jako analizy dodatkowe (S, pilne).** Historycznie same opcje dorównują H8 (pkt III-11), a silniejsza baza ją poprawia (III-12). Oba modele powinny trafiać do `forecasts.csv` od zaraz, z poprawką do prerejestracji opisaną **przed** obejrzeniem wyników. Test główny się nie zmienia.

### D. Nowe dane o grupach

28. **Hyperliquid, publiczne pozycje wielorybów (M–L).** Giełda kontraktów wieczystych działa na własnym łańcuchu, więc wielkość, dźwignię i cenę likwidacji dużych kont widzi każdy ([CoinPerps](https://www.coinperps.com/hyperliquid-whale-tracker); CryptoQuant o 86 dniach przewagi krótkich pozycji wielorybów BTC: [Crypto Briefing](https://cryptobriefing.com/hyperliquid-bitcoin-whales-net-short-86-days/)). Dane są od 2023 r., czyli dokładnie z okresu po ETF-ach. To jedyny realny kandydat na zamiennik top_pos_ls. Trzeba sprawdzić, czy jest dostępne archiwum historyczne.
29. **Bazis CME i transakcje cash-and-carry (S–M).** Część napływów do ETF-ów to fundusze hedgingowe kupujące ETF i sprzedające kontrakty CME, a nie popyt kierunkowy ([BIS WP 1087](https://www.bis.org/publ/work1087.pdf); [CF Benchmarks](https://www.cfbenchmarks.com/blog/revisiting-the-bitcoin-basis-how-momentum-sentiment-impact-the-structural-drivers-of-basis-activity); [CME](https://www.cmegroup.com/openmarkets/equity-index/2025/Spot-ETFs-Give-Rise-to-Crypto-Basis-Trading.html)). Bazis z ceny kontraktu (Yahoo `BTC=F`) i spotu. Ważne dla interpretacji warstwy instytucji i H6.
30. **Spółki trzymające BTC: premia mNAV (S–M).** Kurs MSTR (już w panelu) wobec wartości jej BTC (liczba monet z raportów 8-K, już w `src/events/influencers.py`). Premia urosła do 3–4× w 2024 r. i spadła poniżej 1 w 06.2026 ([The Block](https://www.theblock.co/news/markets/2026-06-26-strategy-loses-bitcoin-premium-enterprise-mnav-dips-below-1-406438); [Galaxy](https://www.galaxy.com/insights/research/why-are-bitcoin-treasury-companies-trading-at-such-high-premiums-to-nav)). Mierzy nastroje inwestorów giełdowych.
31. **Płynność z dziennych świec (S).** Spread Corwina-Schultza, Abdiego-Ranaldo i miara Amihuda. Dla krypto dwa pierwsze najlepiej oddają zmiany płynności w czasie ([Brauneis i in., 2021](https://ideas.repec.org/a/eee/jbfina/v124y2021ics0378426620303022.html)). Zastrzeżenie: te miary częściowo mierzą samą zmienność ([Fed](https://www.federalreserve.gov/econres/feds/files/2019051pap.pdf)).
32. **Rynki predykcyjne o Fed i CPI jako miara zaskoczenia w H3 (M).** Zaskoczenie = wynik minus prawdopodobieństwo z Kalshi lub Polymarket. Odpowiada na punkt 6 w dzienniku (brak konsensusu). Fed uważa takie rynki za możliwy benchmark oczekiwań ([FEDS 2026-010](https://www.federalreserve.gov/econres/feds/files/2026010pap.pdf)). Kod Polymarket już jest.
33. **Farcaster i Nostr: tłum krypto-natywny (S–M).** Na Hugging Face jest 200 mln wpisów z Farcastera z lat 2021–10.2025 na licencji MIT ([jc4p/farcaster-casts](https://huggingface.co/datasets/jc4p/farcaster-casts/blob/main/README.md)). Nostr to sieć, z której korzystają głównie bitcoinowcy ([arXiv 2402.05709](https://arxiv.org/html/2402.05709v2)). Grupa bliższa rynkowi niż Reddit.
34. **Memecoiny jako termometr spekulacji detalu (M).** Hipoteza: po ETF-ach spekulacyjny tłum przeniósł się z BTC na memecoiny, np. Pump.fun dawał do 71% nowych tokenów na Solanie w IV kw. 2024 ([arXiv 2512.11850](https://arxiv.org/abs/2512.11850v3)). To mogłoby wyjaśnić, czemu posty o BTC nic nie wnoszą. Wolumen z Dune albo DefiLlama.
35. **Płynność netto Fed i globalna M2 (S).** Bilans Fed minus TGA minus reverse repo. W społeczności krypto to bardzo popularny czynnik ([Keyrock](https://keyrock.com/the-liquidity-source-that-leads-bitcoin/); [CryptoSlate](https://cryptoslate.com/insights/us-net-liquidity-dynamics-signal-critical-juncture-for-bitcoins-path-forward/)), ale dowody są tylko branżowe. Dane z FRED z kluczem. Wolna warstwa makro do H7.
36. **Udział tekstów pisanych przez AI (M).** Okres po ETF-ach pokrywa się z okresem po ChatGPT. W niektórych społecznościach Reddita w niektórych miesiącach to do 9% treści ([La Cava i in.](https://arxiv.org/abs/2510.07226)). Detektor (np. Fast-DetectGPT) na próbce po miesiącach i sprawdzenie, czy zmienia się jakość warstwy tłumu.
37. **Nastroje ważone zaangażowaniem i napływ nowicjuszy (S).** Ważenie głosami i liczbą komentarzy oraz udział autorów piszących pierwszy raz. Napływ nowych osób to klasyczny objaw FOMO detalu.

### E. Tekst: inne miary niż „pozytywny/negatywny”

38. **Emocje zamiast tonu (M).** Strach, niepewność i euforia z LLM albo modelu emocji. Ryzyko powinno zależeć od strachu, nie od tonu. Porównania strachu z polaryzacją dla zmienności BTC w przeglądzie nie znalazłem (luka).
39. **Przekonania o krachu (M)** (Goetzmann, Kim i Shiller, z pamięci). LLM ocenia, czy autor spodziewa się dużego spadku w tydzień. Odsetek takich postów to miara wprost dla VaR.
40. **Tekstowy odpowiednik DVOL, metodą NVIX (M)** ([Manela i Moreira, 2017](https://econpapers.repec.org/RePEc:eee:jfinec:v:123:y:2017:i:1:p:137-162)). Regresja słów z nagłówków (Guardian, GDELT) na DVOL po 2021 r., potem przedłużenie wstecz do 2014 r. Pozwala sprawdzić H8 jako „opcje + wiek monet” także przed 2021 r., kiedy opcji jeszcze nie ma.
41. **Wektory tekstu zamiast skali nastroju (M)** (Chen, Kelly i Xiu, „Expected Returns and Large Language Models”, z pamięci). Dzienne średnie wektorów, PCA, ridge. Sprawdza, czy w tekście jest informacja, której jedna oś nastroju nie łapie.
42. **Dalsze pretrenowanie na naszych postach przed douczeniem: DAPT (M, GPU)** (Gururangan i in., 2020, „Don't Stop Pretraining”, z pamięci). 3,5 mln postów z Reddita do pretrenowania, potem destylacja etykiet LLM. Standardowa odpowiedź na dwukrotną porażkę własnego modelu (punkt obowiązkowy).
43. **Nastroje dotyczące BTC, a nie całego rynku (S–M).** W r/CryptoCurrency wiele postów dotyczy innych monet. LLM oznacza, o której monecie jest post, i nastroje liczy się tylko dla BTC.
44. **Drugi oceniający przy ręcznych etykietach (S).** Zgodność kappa między dwiema osobami, a nie tylko z samym sobą. 100 wspólnych postów wystarczy. Reguła sprzed etykietowania się nie zmienia.

### F. Reżimy i przepływ informacji (H2, H5, H6)

45. **Statystyczne modele skoków (M)** ([Shu, Yu i Mulvey](https://arxiv.org/html/2402.05272v3); [Aydinhan i in., 2024](https://link.springer.com/10.1007/s10479-024-06035-z)). Kara za zmianę reżimu daje trwalsze i lepiej interpretowalne reżimy niż HMM, z kontrolą liczby przejść. Druga metoda dla H5 i odpowiedź na zbyt małą liczbę przejść w H2.
46. **Bayesowskie wykrywanie punktów zmiany na bieżąco (S–M)** ([Adams i MacKay, 2007](https://arxiv.org/pdf/0710.3742)). Zdarzenia zmiany zmienności zamiast przejść MS-GARCH: więcej zdarzeń do testu tonu w H2.
47. **TVP-VAR zamiast kroczącego okna w spillover H6, z rozbiciem na dobre i złe semiwariancje (S–M)** (Antonakakis i in., 2020; przykłady dla krypto i nastrojów: [Nottingham](https://nottingham-repository.worktribe.com/OutputFile/40865324), [Financial Innovation](https://jfin-swufe.springeropen.com/articles/10.1186/s40854-024-00636-0)). Bez arbitralnej długości okna.

### G. Ujęcie pracy

48. **Przeformułowanie H8 z promotorem (S, decyzja).** Np.: „informacja z wieku monet i rynku opcji poprawia jednodniowy VaR/ES w erze instytucjonalnej”. Nastroje z postów jako osobny, uczciwy wynik negatywny. Krzywa specyfikacji bez postów daje to samo, więc tytuł („tłum, wieloryby i instytucje”) trzeba zestawić z tym, co faktycznie działa.
49. **Rozdział o wynikach negatywnych (S).** Tabela: hipoteza, test ustalony z góry, wynik. Obejmuje ETH, GARCH-MIDAS, ChronoBERT, narracje, własny model sentymentu, dostrajanie Chronos-2, drugi model oceniający sygnał i napięcie między grupami. Wyników negatywnych jest dużo i są dobrze udokumentowane, to atut pracy.
50. **Karta danych i karta modelu (S)** (Gebru i in., „Datasheets for Datasets”; Mitchell i in., „Model Cards”, z pamięci). Dla korpusów postów i modelu sentymentu przed publikacją na Hugging Face i Zenodo.
51. **Odtworzenie łańcucha jednym poleceniem (S–M).** `Makefile` albo `dvc repro` z sumami kontrolnymi zamrożonych danych, plus kontener z wersjami pakietów. Promotor albo recenzent może przeliczyć wyniki.

### Kolejność wdrożenia (część IV)

Zasady jak w części III: najpierw to, co traci wartość z każdym dniem albo chroni przed błędem przy kolejnych przeliczeniach. Potem to, czego wymaga styczniowa rozmowa z promotorem (czym właściwie jest H8). Następnie stres, uszczelnienie oceny, nowe dane od najtańszych, tekst na GPU (po jednym zadaniu), hipotezy poboczne. Na końcu zamrożenie i tekst pracy.

| Etap | Kiedy | Punkty (w tej kolejności) | Dlaczego tu |
|---|---|---|---|
| 0 | od razu (XII 2026) | 27, 25, 20 | Konkurentów w teście na żywo trzeba dopisać, zanim zobaczymy wyniki. Test punktu w czasie i rejestr testów chronią każde kolejne przeliczenie. Razem ok. 1–2 dni. |
| 1 | I 2027, przed spotkaniem z promotorem | 4, 1, 2, 3, 10, 7, 5, 44 → 48 | Na spotkaniu pada pytanie, czym jest H8 („wiek monet + opcje”). Najpierw sprawdzić, czy ten sygnał to nie artefakt (USDT w premii, przetasowania w CDD), potem rozbić go na części (pasma wieku, XPER, składniki opcji). Pkt 44 przy okazji ręcznych etykiet. Wynik: decyzja 48. |
| 2 | I–II 2027 | 11, 15, 14, 13, 17, 16, 12 | Stres to największa słabość po pozycjonowaniu. Najpierw tani brakujący model (EVT), uczciwy błąd (bootstrap epizodów), proste poprawki (14, 13), potem diagnoza (17, 16) i droższy Hawkes. |
| 3 | II 2027 | 22, 23, 21, 24, 18, 26, 9, 19 | Odporność oceny przed ostatecznym przeliczeniem H8. Godzina doby i weekendy mogą zmienić obraz „po ETF-ach”, więc idą pierwsze. |
| 4 | II–III 2027 | 31, 29, 35, 30, 6, 8, 36, 37 | Nowe dane od najtańszych (ze świec, Yahoo, FRED) do droższych (NAV ETF-ów, GEX, detektor AI). Każda nowa zmienna przechodzi przez tę samą krzywą specyfikacji. |
| 5 | III 2027 | 40, 38, 39, 43, 42, 41 | Tekst. NVIX pierwszy, bo przedłuża test H8 przed 2021 r. Na GPU po jednym zadaniu (42, potem 41). |
| 6 | III 2027, jeśli starczy czasu | 45, 46, 47, 32, 28, 33, 34 | Hipotezy poboczne (H2, H3, H5, H6) i drogie źródła. Hyperliquid wyżej, jeśli archiwum okaże się łatwo dostępne. |
| 7 | IV–VI 2027 | 50, 51, 49 | Przy zamrożeniu danych (IV) i pisaniu tekstu (V–VI). |
