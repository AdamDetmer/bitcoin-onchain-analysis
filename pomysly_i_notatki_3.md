# Część VI — 42 zupełnie nowe pomysły po przeglądzie z 30.12.2026

Plik uzupełnia [pomysly_i_notatki.md](pomysly_i_notatki.md) oraz [pomysly_i_notatki_2.md](pomysly_i_notatki_2.md). Po serii intensywnych wdrożeń (`5d22dbe` — 18 notebooków `praca_00`..`praca_17`, `92` testy główne w `rejestr_testow.csv`, `independent_check.py`, `H8 v2` z prerejestracją do `2028-12-31`, `leakage_ablation.py`, `pytania_recenzenta.md`) **celowo pomijam** wszystko, co już sprawdzono i opisano w [wyniki_negatywne.md](thesis/raport/wyniki_negatywne.md) (`OKX`, `Hawkes-POT`, `GEX`, `basis CME`, `ETH/SOL`, `Farcaster`, `DAPT`, `ChronoBERT`, `Entropy Pooling`, `Put hedge`, `8h` itd.).

Poniższe pomysły celują w **prawdziwe nierozwiązane zagadki**, w **rozwinięcie najsilniejszych wyników** (`H3`, które jako jedyne z hipotetycznych testów kierunkowych bezapelacyjnie przechodzi BH i BY FDR, oraz `H5` i `H8 v2`), a także w **efekt „wow” na obronę i potencjał publikacyjny**.

Skala: **S** = do 1 dnia · **M** = 2–4 dni · **L** = ok. tydzień · **XL** = duży moduł / osobny artykuł.

---

## Stan realizacji (30.12.2026)

✅ zrobione · 🟡 zrobione, wynik słaby lub mieszany · ❌ wynik negatywny · 🔄 zrobione wcześniej w innej postaci · ⏳ czeka · ⛔ świadomie pominięte

| Nr | Stan | Wynik w skrócie | Gdzie |
|---|---|---|---|
| 1 | 🟡 | średnia z 24 godzin −0,6% (p = 0,12); to nie igła o północy, różnica od reszty na granicy przypadku (p = 0,050) | `src/risk/midnight.py`, notebook 16 |
| 2 | ✅ | efekt nie siedzi w pierwszych minutach: bez kwadransa zostaje 95%, bez godziny 80% (dwa niezależne obliczenia) | jak wyżej i `src/risk/orderflow_risk.py` |
| 4 | 🟡 | nie chodzi tylko o Tethera: w miejscu premii Coinbase kurs USDC zachowuje 95% jej wkładu, USDT 93%, USDT wobec USDC 80%, DAI 37%. Przesunięty w czasie USDC najwyżej 51%, więc to nie szum. Jednej przyczyny nie da się wskazać. Opis bez testu. Bez Curve i Aave (pkt 3) | `src/market/stablecoin_rates.py`, `src/risk/stablecoin_parts.py`, `src/risk/swap_placebo.py`, notebook 16, sekcja 2 |
| 5 | ✅ | giełdy mierzą co innego: Binance 20% kont i duże wahania, OKX 5% i prawie stała wartość. Sygnał z Binance jest wolny (opóźniony o 3 dni działa tak samo), więc to nie artefakt jednego dnia, ale niezależnych epizodów jest mało | `src/risk/positioning_audit.py`, notebook 16 |
| 6 | 🟡 | rodzaj spadku nie tłumaczy wyniku: po ETF-ach H8 zyskuje i przy osuwaniu, i przy skoku, a przed nimi w obu traci | `src/risk/when_wins.py`, notebook 16, sekcja 6 |
| 7 | ✅ | po ETF-ach H8 ostrzega mocniej w 36 z 63 dni dużej straty (57%, w zwykłe dni 42%), przed nimi w 24 z 56 (43%, w zwykłe 49%). Z góry nie da się wskazać dni, w których wygra | jak wyżej |
| 8 | ✅ | konferencja Fed rusza BTC mocniej niż komunikat: 0,59% wobec 0,19% w zwykły dzień | `src/meta_risk/fomc_presser.py`, notebook 07 |
| 9 | ❌ | zmiana słów w komunikacie Fed nie wiąże się ze zmiennością (p = 0,44), a zmiana tonu z kierunkiem ceny (p = 0,46). Przy okazji znaleziony i poprawiony błąd dat Fed | `src/meta_risk/fomc_diff_and_reversion.py`, notebook 07, sekcja 10 |
| 10 | ✅ | po ETF-ach pierwszy skok po CPI i NFP w ciągu 5 s w 94% publikacji, ale przełom był w 2022 r. (25% → 79%), a nie z ETF-ami. Szybciej po ETF-ach można powiedzieć tylko o Fed (mało posiedzeń). Opis bez testu | `src/market/btc_1s_events.py`, `src/meta_risk/reaction_speed.py`, notebook 07 |
| 11 | ✅ | przed Fed BTC rośnie średnio o 0,75%, ale tydzień wcześniej też (0,28%): różnica w granicach przypadku. Ostatni kwadrans nie zdradza kierunku. Opis bez testu | `src/meta_risk/scheduled_events.py`, notebook 07 |
| 12 | 🟡 | wygasanie opcji Deribit nie zmienia zmienności (kwartalne: 1,07 raza, 0,96–1,19). Bez EBC, Banku Japonii i wyników spółek, bo brakuje sprawdzonych godzin | jak wyżej |
| 13 | ❌ | Bitcoin nie reaguje na 240 ogłoszeń Binance o nowych monetach (zmienność 1,04 raza), a przy 52 usunięciach wynik jest niepewny (1,38; 0,95–1,64). Usuwane monety spadają jeszcze przed wpisem na Telegramie. Włamania sprawdzone wcześniej. Bez SOL i ETH oraz bez *token unlocks* | `src/meta_risk/binance_announcements.py`, notebook 07, sekcja 12 |
| 14 | ❌ | ani kontynuacji, ani odwrócenia po CPI, NFP i FOMC, przed ETF-ami i po nich | jak wyżej |
| 15 | ✅ | do 2021 r. ruszał BTC tylko Fed; od 2022 r. CPI (7,5 raza, po ETF-ach 3,2) i NFP, po ETF-ach także PPI (2,0). Aukcje obligacji i JOLTS bez wpływu. Inflacja bazowa była już sprawdzona na Kalshi (−0,95%). Opis bez testu | `src/meta_risk/other_releases.py`, notebook 07, sekcja 11 |
| 18, 19, 20, 37 | ❌ | rozjazd fundingu, górnicy, opłaty i cisza na Reddicie sprawdzone jednym wspólnym testem: razem pogarszają H8 o 4,4% (p = 0,92), osobno żaden nie daje istotnej poprawy. Bez Hyperliquid (krótka historia) | `src/risk/small_signals.py`, notebook 17, sekcja 8 |
| 21 | ❌ | średnia wielkość transakcji nie poprawia prognoz (p = 0,63) | `src/risk/orderflow_risk.py` |
| 23 | ✅ | wspólne skrajne spadki BTC i S&P 500: 17% → 25% → 35% po ETF-ach (bez związku 10%). Większość tłumaczy zwykła korelacja, ponad nią zostaje ok. 6 pkt (przedział 2–17). Opis bez testu | `src/macro/tail_dependence.py`, notebook 08 |
| 24 | ✅ | dla portfela akcji i obligacji z 5% Bitcoina H8 nic nie zmienia (VaR o 0,4%, bez poprawy prognozy). Korzyść dopiero od ok. połowy portfela w BTC. Opis bez testu; prostsza metoda niż DCC (symulacja na wspólnych dniach), bez ETH i złota | `src/risk/portfolio_weight.py`, notebook 16, sekcja 8 |
| 25 | 🔄 | CRPS lewego ogona: −1,0% (p = 0,025) | część IV, pkt 16 |
| 26 | 🔄 | sprawdzone jako Hawkes-POT: duże straty nie wywołują kolejnych ponad prognozę zmienności (−0,4%, p = 0,28) | część IV, pkt 12 |
| 27 | ❌ | CCM: żaden z 30 związków nie jest istotny po poprawce na wszystkie testy (najmniejsze p 0,105). Pierwsza wersja nie mogła wykazać niczego (za mało losowań), a druga poprawiała p osobno w każdym okresie; obie rzeczy naprawione | `src/divergence/ccm_test.py`, notebook 09 |
| 28 | ✅ | mapa falkowa: niezgoda grup nie ma stałego rytmu wspólnego ze zmiennością (3–12% mapy, przypadek ok. 5%); nastrój tłumu ma, w cyklach 16–64 dni (14% → 20%). Opis bez testu | `src/divergence/wavelets.py`, notebook 02 |
| 29 | ✅ | rozkład p z 97 testów: 21 istotnych wobec ok. 5 z przypadku, 17 z nich poniżej 0,025; ok. 2/3 pytań bez efektu. Testy są zależne (61 dotyczy H8). Bez wykresu lejkowego: efekty są w różnych jednostkach | notebook 00, sekcja 6 |
| 30 | ✅ | raport stanu testu na żywo: tylko kompletność, świeżość danych i dowody, celowo bez wyników | `python -m src.live.status` |
| 31 | 🔄 | `ots upgrade` działa w codziennym przebiegu (dowód z 28.12 uzupełniony 29.12) | `src/live/anchor.py` |
| 32 | ✅ | 29 porównań danych wejściowych, 28 zgodnych, 1 wyjaśnione; znalezione dwa problemy bez wpływu na H8 | `src/summary/input_check.py` |
| 33 | ✅ | trzecia zakładka „Przetrwaj krach”: data, dźwignia 1–10×, cztery modele ryzyka, los depozytu i ten sam eksperyment od każdego dnia 2021–2026. Bez modelu z cen opcji | `wehikul_czasu.html#krach` |
| 34 | ⏳ | odradzam: losowanie bloków z tych samych kryzysów powtarza te same dni i nie daje nowej wiedzy; epizody stresu są już w notebooku 16 | — |
| 35, 36 | ⏳ | po ręcznych etykietach | — |
| 39, 40 | ⏳ | decyzja autora (SLR, artykuł) | — |
| 41 | ✅ | interaktywna mapa wszystkich testów z filtrem i opisem każdego wyniku; jeden plik lokalny. Publikacja w internecie to decyzja autora | `src/summary/test_map.py`, `thesis/raport/mapa_testow.html` |
| 42 | ✅ | regresja z rynkiem i nastrojami: ok. 1 s procesora i zysk 14–29% nad HAR; dostrojony Chronos-2: ok. 27 min karty i 5–11%. H8: ok. 1 min i najlepszy wynik w ryzyku. Bez GAS, ES-CAViaR i DAPT (brak zapisanych czasów) | `src/summary/compute_cost.py`, notebook 00, sekcja 7 |
| 3, 16, 17, 22, 38 | ⛔ | rejestr testów zamknięty 1.01.2027 na 97 pytaniach; pomysły opisane w [dalsze badania](thesis/raport/dalsze_badania.md) | — |

---

## A. Rozwikłanie trzech największych zagadek H8 (1–7)

1. **Pełna 24-godzinna mapa „zagadki północy UTC” (S–M)**
   - *Zagadka (pyt. 4 recenzenta):* o `00:00 UTC` H8 daje `-2,0%` (`p = 0,006`), a średnio dla 12 godzin końca doby tylko `-0,73%` (`p = 0,10`), dla `16:00 ET` `-0,61%`.
   - *Pomysł:* policzyć H8 dla **wszystkich 24 godzin** końca doby (`00:00`..`23:00 UTC`), a następnie nałożyć na wykres kołowy (clock plot) godziny: zamknięcia świecy dziennej Binance (`00:00 UTC`), rozliczeń fundingu (`00/08/16 UTC`), wygasań Deribit (`08:00 UTC`), otwarcia Londynu/USA i zamknięcia ETF-ów (`21:00 UTC`). Jeśli szczyt jest wąską „igłą” dokładnie na `00:00 UTC` (i znika o `23:00` i `01:00`), to sygnałem może być **mechanizm zamknięcia doby / rebalansowania botów**, a nie wolny nastrój. Jeśli to gładkie pasmo wokół północy (np. `22:00–02:00 UTC`), to działa **płynność sesji azjatyckiej**.

2. **Test „mechanizmu resetu świecy dziennej”: czy `00:00 UTC` żyje w pierwszych 15 minutach nowej doby? (S)**
   - *Pomysł:* z `btc_5m.parquet` wykluczyć pierwsze `15 min` lub `1 h` po `00:00 UTC` z celu `r_{t+1}` i powtórzyć H8. Jeśli przewaga północy siedzi w `00:00–01:00 UTC`, to mamy konkretne wyjaśnienie mikrostrukturalne (artefakt / przepływ o północy), a nie zagadkę.

3. **Rozbicie `sam USDT` na prawdziwy stres dolara w DeFi: Curve 3pool imbalance + stopy pożyczek `USDT`/`USDC` na Aave v3 (M–L)**
   - *Zagadka (pyt. 8 recenzenta):* w `premium_parts.json` sam kurs `USDT/USD` utrzymał `-1,85%` (`p = 0,014`), prawie tyle co pełna premia Coinbase (`-2,0%`).
   - *Pomysł:* zamiast samego kursu spot `USDT/USD` (bardzo zaszumionego przez spread giełdowy), pobrać darmowe dane on-chain z Ethereum: **(a) udział `USDT` w puli Curve 3pool** (klasyczny barometr ucieczki z Tethera — np. przed SVB/USDC depeg 03.2023 i w trakcie FTX), **(b) oprocentowanie pożyczek `USDT` i `USDC` na Aave v3** (realna cena dźwigni dolarowej w krypto!). Sprawdzić, czy to one napędzają lewy ogon po ETF-ach.

4. **Test falsyfikacyjny `USDT` przez inne pary walutowe i stablecoiny: `USDC/USD`, `DAI/USD`, `FDUSD/USD`, `EUR/USDT` (S–M)**
   - *Pomysł:* jeśli w `premium_parts.json` działa stres samego Tethera (a nie ogólna ucieczka do dolara), to `USDC/USD` i `EUR/USDT` nie odtworzą `-1,85%`. Jeśli działa ogólny *dollar funding stress* w ekosystemie krypto, odtworzą go również konkurencyjne stablecoiny.

5. **Dlaczego `Binance top_pos_ls` działa, a `OKX` nie (`p = 0,47`)? Audyt definicji i składu giełd (M)**
   - *Pomysł:* porównać bezpośrednio szeregi czasowe `Binance top_pos_ls`, `Binance top_acc_ls`, `Binance global_ls` oraz `OKX`: autokorelacje, reakcje na gwałtowne spadki (`lead-lag` między Binance a OKX!), rozkład ogonów i to, **ile z sygnału `Binance` znika przy zwykłym przesunięciu o 1 dzień w przód lub w tył**. Czasem definicja „top 20% kont” (wg salda margin vs wielkości pozycji) i udział animatorów rynku sprawiają, że na jednej giełdzie wskaźnik jest kontrariański, a na drugiej podąża za trendem.

6. **Udział „cichego dryfu” vs skoków w przewadze H8: dekompozycja `r = ciągłe + skok` (S–M)**
   - *Pomysł:* z `btc_5m.parquet` podzielić dni przekroczeń VaR na dni *płynnej wyprzedaży* (niska proporcja skoków) i dni *gwałtownego krachu / skoku* (np. >50% wariancji z jednego 5-min słupka). Sprawdzić, czy H8 lepiej ostrzega przed płynnym osuwaniem się rynku, czy przed nagłymi skokami (tłumaczyłoby to też porażkę w dniach stresu!).

7. **Symulacja kontrfaktyczna: „kiedy `H8` zyskuje przewagę?” — regresja różnicy strat `d_t = FZ0(baza) - FZ0(H8)` (S–M)**
   - *Pomysł:* zamiast jednej binarnej maski `DVOL > p80` (124 dni), wytrenować proste drzewo decyzyjne (głębokość 2) lub GAM na `d_t` względem zmiennych znanych w dniu `t` (dzień tygodnia, zmienność z wczoraj, `funding`, sesja USA, odległość od ATH, trend 30-dniowy, *skew*). Bardzo szybko pokaże (eksploracyjnie, wyraźnie oznaczone jako opis!), w jakim konkretnie reżimie rynku `H8` wygrywa, a w jakim przegrywa.

---

## B. H3 na sterydach — nasz najmocniejszy wynik po poprawkach FDR! (8–15)

`H3` (CPI `p < 1e-13`, jastrzębie dane `p = 2e-5`) to **jedna z najmocniejszych, niepodważalnych kart całej pracy**. Warto ją jeszcze mocniej rozwinąć:

8. **Rozdzielenie komunikatu FOMC (`14:00 ET`) od konferencji prasowej Powella (`14:30 ET`) na świecach `1m` / `5m` (M)**
   - *Pomysł:* pobrać 1-minutowe świece Binance (`BTCUSDT-1m`) wokół dni FOMC (73 zdarzenia) i osobno zmierzyć: **(a) `14:00–14:05 ET`** (sam komunikat + *dot plot*), **(b) `14:30–15:15 ET`** (konferencja prasowa — często odwraca pierwszy ruch!). Spory, efektowny wynik do rozdziału H3.

9. **NLP na transkryptach i komunikatach FOMC: miara *Hawkish–Dovish Surprise* (zmiana słownictwa między kolejnymi komunikatami!) (M–L)**
   - *Pomysł:* `data/raw/text/fomc_statements.parquet` już jest na dysku (`126` komunikatów `2012–2026`!). Policzyć *cosinusową odległość / diff słów* między komunikatem $t$ a $t-1$ (nowo dodane vs usunięte frazy, np. *transitory*, *restrictive*, *data-dependent*, *balance sheet*) oraz ocenić zmianę tonu `hawkish-dovish` przez lokalny LLM (po wykluczeniu/zaznaczeniu cutoffu) lub słownik Loughrana-McDonalda/Fed. Sprawdzić, czy **zmiana komunikatu** wyjaśnia ruch BTC w `14:00–14:30 ET` ponad samą zmianę rentowności 2Y!

10. **Mikrostruktura sekundowa (`aggTrades` Binance) w pierwszych `0–180 s` po CPI i FOMC: jak szybko wycenia się BTC względem `ES`/`NQ`/`DXY`? (L)**
    - *Pomysł:* pobrać z `data.binance.vision` pliki `aggTrades` tylko dla samych dni CPI/FOMC (kilkanaście MB zamiast terabajtów) i zbadać **profil odpowiedzi co 1 sekundę**: czy pierwsza reakcja BTC następuje w 200 ms, 2 s czy 15 s? Czy zmieniło się to **przed vs po wejściu ETF-ów** (hipoteza H6 w skali sekundowej — szybsza arbitrażowa reakcja po wejściu HFT i funduszy z Wall Street!)?

11. **Oznaki „przecieku” przed publikacją makro: test anomalii w `[-15m, -1m]` i `[-5m, 0]` na świecach `1m` (M)**
    - *Pomysł:* w literaturze tradycyjnej (Lucca i Moench, 2015 — *Pre-FOMC Announcement Drift*!) akcje USA rosną w 24h **przed** decyzją FOMC. Czy BTC też ma istotny *Pre-FOMC Drift* albo kierunkowy przeciek przed CPI/NFP w erze instytucjonalnej (2024–2026) vs w erze detalicznej (2018–2021)?

12. **Nowe zdarzenia krypto-natywne z dokładnym czasem: wygasania kwartalne Deribit (`08:00 UTC`), rebalansowanie indeksów MSCI/S&P (wpływ na MSTR), aktualizacje sieci i *halving block time* (S–M)**
    - *Pomysł:* uzupełnić H3 o **kalendarz zdarzeń w pełni zapowiedzianych** z dokładną minutą UTC: kwartalne wygasania opcji Deribit (ostatni piątek kwartału `08:00 UTC`), publikacje wyników kwartalnych **Strategy (MSTR)** i **Coinbase (COIN)** po zamknięciu sesji USA (`16:05 ET`), oraz posiedzenia/decyzje **Banku Japonii (BoJ)** i **EBC** (`08:15 ET`).

13. **Reakcja rynku na „nieoczekiwane” *token unlocks*, hacki protokołów i komunikaty o *delistingach* na Binance (M)**
    - *Pomysł:* z istniejącego `telegram_posts.parquet` (`binance_announcements` — 3 mln subskrybentów!) wyciągnąć dokładną sekundę ogłoszeń o listingach/delistingach oraz incydentach bezpieczeństwa (wypływy, wstrzymanie wypłat) i zmierzyć krzywą reakcji BTC (oraz SOL/ETH) w oknach `[0, +5m]`, `[+5m, +30m]`, `[+30m, +4h]`.

14. **Efekt „odwrócenia vs kontynuacji” po szoku CPI/FOMC (*Intraday Momentum vs Mean Reversion*) (S–M)**
    - *Pomysł:* czy gwałtowny ruch BTC w pierwszych 15 minutach po CPI/FOMC (`r_{0..15m}`) ma tendencję do **kontynuacji** czy **odwrócenia** w kolejnych `15m..4h` (`r_{15m..240m}`)? Zbadać osobno w erze przed i po ETF-ach (ważny test efektywności informacyjnej!).

15. **Asymetria reakcji na zaskoczenia inflacyjne: *Core CPI* vs *Headline CPI*, *PCE*, *PPI*, *JOLTS* i aukcje obligacji 10Y/30Y (M)**
    - *Pomysł:* rozszerzyć `macro_calendar.py` o `Core CPI`, `PPI` i `PCE` (wszystkie w ALFRED z dokładnym czasem `08:30 ET`) oraz `10Y/30Y Treasury Auction` (`13:00 ET`, głośne dni słabego popytu na dług USA w 2023–2026) — sprawdzić, co naprawdę rusza BTC najsilniej spoza świętej trójcy `CPI/FOMC/NFP`.

---

## C. Sygnały z infrastruktury krypto, DeFi i rynku opcji (16–22)

16. **Rozkład *Open Interest* opcji Deribit po poziomach *strike* (ściany gamma/OI, odległość spotu od największego OI) (M–L)**
    - *Pomysł:* zamiast estymować kierunek transakcji dealerów (który w Deribit ma ~32% błędu), policzyć sam **niezależny od znaku** profil koncentracji OI w pobliżu ceny spot (np. stosunek OI w ±5% od spotu do całego OI oraz skośność rozkładu OI call vs put). Sprawdzić, czy „ściana” bliskich opcji zwiększa prawdopodobieństwo dużego skoku (H5 / H8).

17. **Różnica zmienności implikowanej `IBIT Options IV` (rynek regulowany USA) vs `Deribit DVOL` (rynek offshore krypto) (M–L)**
    - *Pomysł:* od listopada 2024 r. działają opcje na ETF IBIT na Nasdaq. Porównanie `IV(IBIT) − IV(Deribit)` to odpowiednik „premii Coinbase”, ale **w przestrzeni strachu/zmienności**, a nie ceny! Gdy inwestorzy w USA płacą za opcje put więcej niż rynek krypto na Deribit, może to być najczystszy barometr instytucjonalnego niepokoju.

18. **Struktura terminowa *funding rate*: Binance vs Deribit vs Hyperliquid (dyspersja fundingu między giełdami!) (S–M)**
    - *Pomysł:* zamiast samego poziomu fundingu (który pokrywa się z nastrojem tłumu, `r = 0,77`), zmierzyć **rozrzut / różnicę fundingu między giełdami** (`funding_Binance − funding_Deribit`). Wysoka dyspersja oznacza pęknięcie płynności / brak arbitrażu i często poprzedza dni podwyższonego ryzyka.

19. **Przepływy górników (*Miner Outflow*, *Puell Multiple* i zmiana trudności/mempoolu) jako wolny czynnik podaży w H4/H5 (S–M)**
    - *Pomysł:* mamy już `blockchain_com` (`hash-rate`, `mempool`, `n-transactions`). Sprawdzić *Miner Capitulation* (moment, gdy 30-dniowy przychód górników spada poniżej 60-dniowego + rosną opłaty w mempoolu podczas stresu sieci) — jako sygnał wyczerpania podaży lub przymusowej sprzedaży w kryzysie (np. Chiny 2021, 2022).

20. **Rozmiar kolejki i średnie opłaty transakcyjne (*Mempool Fee Spike* / Ordinals / Runes) jako filtr zaszumienia on-chain (S–M)**
    - *Pomysł:* `quality.py` ostrzega, że od 2023 r. Ordinals/Runes zafałszowały liczbę transakcji. Sprawdzić w `blockchain_com` / `mempool.space`, czy skoki opłat sat/vB oddzielają gorączkę spekulacyjną w sieci od realnego ryzyka rynkowego.

21. **Struktura wolumenu Binance Spot: średnia wielkość pojedynczej transakcji (`volume_usdt / trades`)! (S)**
    - *Pomysł:* mamy już w `btc_5m.parquet` kolumny **`volume_usdt` oraz `trades`** (`979 177` wierszy od 2017 r., zero nowego pobierania!). Średni rozmiar zlecenia `avg_trade_size = volume_usdt / trades` i jego odchylenie od ostatnich 30 dni to prosta, klasyczna miara **udziału dużych graczy (duże zlecenia) vs detalu (drobne zlecenia)** dostępna w pełnej rozdzielczości 5-minutowej!

22. **Nierównowaga kupujących/sprzedających (*Taker Buy Volume Ratio*) ze świec `btc_5m` (S–M)**
    - *Pomysł:* archiwa `data.binance.vision` zawierają kolumnę `taker_buy_quote_volume` (dokładnie ile wolumenu pochodziło z agresywnych zleceń rynkowych kupna vs sprzedaży!). Policzyć dzienny i śróddzienny **Order Flow Imbalance (`OFI`)** oraz dywergencję `OFI vs zwrot ceny` (duże agresywne zakupy przy spadającej cenie = absorpcja przez wielorybów / sprzedających limit).

---

## D. Nowe metody statystyczne, ekonometryczne i ryzyko wielo-aktywowe (23–29)

23. **Kopuły dynamiczne (*Time-Varying Copulas*, np. Clayton/t-Copula) dla zależności ogonowych BTC z `S&P 500`, `Nasdaq`, `ETH` i `Złotem` (L)**
    - *Pomysł:* korelacja liniowa w H7 nie rozróżnia wspólnych wzrostów od wspólnych krachów (*lower tail dependence* $\lambda_L$). Model kopuły Claytona lub Studenta-t pokazuje wprost: **czy w krachu po wejściu ETF-ów BTC spada razem z S&P 500 znacznie częściej niż rośnie razem z nim** — fundamentalne pytanie dla zarządzających portfelem!

24. **Prognoza macierzy kowariancji `BTC–ETH–S&P 500–Gold` (DCC-GARCH / Realized Covariance z `btc_5m`) (L)**
    - *Pomysł:* przejście z jednowymiarowego VaR samego BTC na **VaR portfela wieloaktywowego** (np. klasyczny portfel instytucjonalny `60% S&P 500 / 35% obligacje / 5% BTC`). Pokazuje praktycznie, czy informacja o nastrojach/niezgodzie BTC zmienia ryzyko całego tradycyjnego portfela z alokacją na krypto.

25. **Prognoza pełnego rozkładu gęstości zwrotu za pomocą *Distributional Regression* (`NGBoost` / `Normalizing Flows` 1D / mieszanina Studenta-t) oceniana *CRPS* i *log-score* (L)**
    - *Pomysł:* zamiast porównywać 3 dyskretne poziomy VaR (`1%, 2,5%, 5%`), porównać cały prognozowany rozkład ciągły `f(r_{t+1} | X_t)` z `HAR + rynek` vs `H8` za pomocą **weighted CRPS** (waży szczególnie lewy ogon). Dużo więcej informacji statystycznej na każdej pojedynczej obserwacji w krótkim okresie po ETF-ach!

26. **Analiza przeżycia (*Survival / Hazard Model*, Cox / Discrete-Time Hazard) czasu do następnego przekroczenia VaR (M)**
    - *Pomysł:* zamiast prognozować samo `y_t ∈ {0, 1}` jutro, modelować **stopę ryzyka (hazard)** wystąpienia kolejnego dużego spadku (`< -5%`) w zależności od tego, ile spokojnych dni minęło od poprzedniego, oraz od `div_rozrzut`, `CDD` i `skew_25d`.

27. **Formalny test przyczynowości nieliniowej *Convergent Cross Mapping (CCM)* (Sugihara i in., 2012) między `tłum`, `wieloryby`, `instytucje` a `zmiennością` (M)**
    - *Pomysł:* w `H6` mieliśmy już liniowego Grangera (istotny) i Transfer Entropy (słabsze). `CCM` to zupełnie inna klasa metod z układów dynamicznych, która działa lepiej niż Granger w układach ze sprzężeniem zwrotnym (jak rynek finansowy, gdzie cena wpływa na nastroje i nastroje na cenę jednocześnie!).

28. **Weryfikacja H5 / H6 w dziedzinie czasowo-częstotliwościowej (*Wavelet Coherence* Torrence–Compo) (M)**
    - *Pomysł:* zamiast zgadywać okna `1`, `7`, `30` dni, wykres koherencji falkowej na płaszczyźnie `(czas × okres 2..128 dni)` od razu pokazuje jedną kolorową mapą: **w jakich latach i na jakich skalach czasowych** `div_rozrzut` / `S&P 500` / `USDT` prowadzą zmienność BTC! Genialna grafika do pracy i prezentacji.

29. **Meta-analiza i „wykres lejkowy” (*Funnel Plot* / *Specification Robustness Heatmap*) wszystkich 92+ testów z `rejestr_testow.csv` (S)**
    - *Pomysł:* zwizualizować wszystkie 92 testy główne na jednym wykresie w układzie `(wielkość efektu × błąd standardowy)` albo `(rok publikacji/okres × t-statystyka)` oraz dodać krzywą `p-curve` (Simonsohn i in., 2014), pokazującą czy rozkład p-wartości w naszych badaniach rzeczywiście wskazuje na realny sygnał (*right-skewed*), a nie szum.

---

## E. Modele i „żywe” funkcje pod obronę i dalszy rozwój (30–34)

30. **Uporządkowany *Benchmark* `H8 v2` + `Entropy Pooling` + `opcje` na nowych danych z `src/live/` co kwartał (automatyczny raport `quarter_check.md`) (S)**
    - *Pomysł:* skrypt generujący co kwartał wyłącznie **opisowy** (zgodnie z prerejestracją!) podgląd postępu obu testów (`H8 v1` do `05.2027` i `H8 v2` do `12.2028`), statusu kotwic `.ots` w blockchainie Bitcoina oraz kompletności 18 źródeł danych.

31. **Integracja *Alerting Bot* do `src/live/` monitorującego `ots upgrade` (domknięcie dowodu w bloku BTC) oraz nagły wzrost `DVOL` > `p80` (S–M)**
    - *Pomysł:* jeśli `anchor.py` wysyła hash do OpenTimestamps, dodać automatyczne `ots upgrade` w kolejnym przebiegu (bez tego dowód zostaje kalendarzowy, nie wpełni zakotwiczony bez dostępu do serwera!) + krótki raport stanu co tydzień.

32. **Rekombinacja `independent_check.py`: rozbudowa niezależnej replikacji także na sam proces budowy `sentiment_panel.parquet` z surowych plików (M)**
    - *Pomysł:* `independent_check.py` (z commita `5d22dbe`) rewelacyjnie zweryfikował H8, H5 i H3, ale sam komentuje w `pytania_recenzenta.md` (pyt. 18): *"Powtórzenie używa tego samego panelu, więc nie sprawdza samych danych"*. Napisanie niezależnego walidatora surowych danych (sprawdzającego losowo 20 dni dla każdego z głównych źródeł wobec surowych API/CSV) zamknęłoby ostatnią lukę audytową!

33. **Szybki „Sandbox Symulatora Ryzyka” w `wehikul_czasu.html` (suwak: ile % portfela w BTC vs gotówka + jaki model VaR chroni Cię przed krachem?) (M)**
    - *Pomysł:* skoro `wehikul_czasu.html` to hit na obronę, dodać w nim tryb **„Symulator Margin Call / Krach”**: użytkownik (lub członek komisji!) wybiera dzień (np. `LUNA 2022`, `FTX 2022`, `05.08.2024`), dźwignię (`1x`–`10x`) i model ryzyka (`HS`, `GARCH-t`, `HAR+rynek`, `H8`, `opcje`) — i na żywo widzi, czy depozyt by wytrzymał czy nastąpiła likwidacja!

34. **Odporność na „Black Swan” spoza danych: generatywny *Historical + Regime-Bootstrapped Stress Test* (10 000 scenariuszy z mieszanki kryzysów) (M)**
    - *Pomysł:* wygenerować syntetyczne 30-dniowe ścieżki cen łączące losowe bloki z `COVID 2020`, `LUNA 2022`, `FTX 2022` i `08.2024` i sprawdzić zachowanie `H8 v1` vs `H8 v2` (wyłączenie nastrojów w stresie!) vs `opcje` na 10 000 scenariuszy krachowych — czyste porównanie bezpieczeństwa `H8 v2` jeszcze zanim nadejdzie następny realny kryzys!

---

## F. Wykorzystanie otwartego właśnie `etykiety_aplikacja.html` i tekstu (35–38)

35. **Wykorzystanie Twoich ręcznych etykiet do „mapy błędów” modeli (Error Taxonomy: sarkazm, slang, cytat newsa, wykresy) (S–M)**
    - *Pomysł:* gdy skończysz klikać `etykiety_aplikacja_01..18.html` (i ewentualnie druga osoba w `data/labels/osoba_2`), nie ograniczać się do jednej liczby $\kappa$ i korelacji. Dodać 100-wierszowy przegląd przypadków, gdzie **człowiek ≠ RoBERTa ≠ LLM**, i pokazać w pracy 3 główne typy błędów NLP na krypto (np. ironiczne *"I love losing money"*, cytaty artykułów z negatywnymi słowami o *bullish* wymowie, memy *diamond hands / ngmi*).

36. **Aktywne uczenie (*Active Learning*): wybierz do drugiej rundy etykietowania 200 postów, w których `RoBERTa` i `LLM` najbardziej się kłócą (S–M)**
    - *Pomysł:* zamiast losować kolejne 500 łatwych postów, wziąć 200 tekstów o największej rozbieżności `|snt_llm − snt_roberta|` (zwłaszcza po `05.2024`). Jedna godzina klikania daje wtedy 3–4× więcej informacji do oceny, który model naprawdę lepiej rozumie trudny slang krypto.

37. **Indeks „Zmęczenia i Ciszy” (*Silence & Disengagement Metric*): czy spadek liczby dyskusji po hossie zapowiada kapitulację albo wygasanie zmienności? (S)**
    - *Pomysł:* zamiast samej *eksplozji* uwagi (klasyczne H2), zbadać **ujemny szok uwagi** (np. liczba unikalnych autorów na Reddicie spada poniżej 20. percentyla ostatnich 180 dni). Często najniższa zmienność i późniejsze gwałtowne wybicia rodzą się właśnie w okresie ciszy (*apathy regime*).

38. **Wielojęzyczna warstwa sentymentu: porównanie dyskusji po angielsku vs azjatyckich / hiszpańskojęzycznych w zbiorach `tweets` i `bluesky` (M)**
    - *Pomysł:* podczas oceny `tweets` i `bluesky` filtrujemy wszystko do języka angielskiego (`py3langid`), odrzucając miliony wpisów po koreańsku, japońsku, chińsku, hiszpańsku i turecku! Sprawdzić, czy np. **sentyment azjatycki lub turecki** (wysoka adopcja BTC przy inflacji walut lokalnych!) wiąże się z `kimchi_premium` albo inaczej reaguje na nocne ruchy BTC (`00:00–08:00 UTC`).

---

## G. SLR, publikacja naukowa i „życie projektu po obronie” (39–42)

39. **Zakończenie pełnego SLR (`thesis/slr/`) przez automatyzację *LLM-assisted Screening* (podwójny sędzia: człowiek + lokalny LLM z raportowaniem zgodności!) (L)**
    - *Pomysł:* w `thesis/slr/` jest już `kandydaci_openalex.csv` oraz `8` opisanych artykułów w LaTeXu. Użyć lokalnego LLM do wstępnej oceny streszczeń względem kryteriów `I1–I4 / E1–E5`, zweryfikować ręcznie próbę 100 prac (pokazując *recall* > 95%!) i zautomatyzować generowanie diagramu PRISMA 2020 oraz tabel syntezy do `thesis/slr/latex/`.

40. **Wydzielenie osobnego, krótkiego *Working Paper / arXiv Preprint* z dwóch najbardziej oryginalnych wyników projektu (L–XL)**
    - *Pomysł:* praca magisterska jest ogromna, ale na arXiv/SSRN (i ew. *Finance Research Letters* / *Journal of International Financial Markets*) znakomicie sprawdzą się **2 krótkie, zwarte artykuły**:
      - *(1)* **Mikrostruktura H3 + asymetria makro + test placebo + `who_first` na Telegramie/Bluesky** (wszystko przechodzi FDR!),
      - *(2)* **Rzetelna replikacja i anatomia błędów H8/LLM/ML w krypto** (*"What actually survives honest testing in Bitcoin risk modeling?"* — 92 prerejestrowane/udokumentowane testy, `independent_check`, `leakage_ablation`, `cutoff` w LLM).

41. **Interaktywna mapa wszystkich 92 testów jako mini-aplikacja statyczna (`docs/index.html` na GitHub Pages bez backendu) (M)**
    - *Pomysł:* spiąć w jednym otwieranym w przeglądarce portalu (link do QR kodu na slajdzie podczas obrony!): `wehikul_czasu.html`, `stan_projektu.html`, wykres *specification curve*, interaktywną tabelę `rejestr_testow.csv` z filtrem po hipotezie `H1–H8` i statusie FDR oraz link do publicznych kotwic OpenTimestamps!

42. **Przekrojowa analiza „Koszt obliczeniowy vs zysk poznawczy” (Pareto Frontier dla ekonometrii vs DL vs LLM vs Foundation!) (S)**
    - *Pomysł:* zebrać dla wszystkich przetestowanych klas modeli (`HAR`, `HAR+warstwy`, `MS-GARCH`, `GAS`, `ES-CAViaR`, `XGBoost`, `LSTM`, `Chronos-2`, `Chronos-2 FT`, `TimesFM 3.0`, `Qwen3-4B`, `DAPT`, `custom_crypto`) **czas uczenia (s/GPU h) vs zysk dokładności względem prostego `HAR`**. Jedna zabójcza tabela i wykres, które pokazują komisji dojrzałość inżynierską i naukową: kiedy warto palić GPU, a kiedy wygrywa 15 linii czystej regresji!

---

## Najmocniejsza krótka lista na „od razu” (top 6 stosunek efekt / czas)

| Kolejność | Nr | Pomysł | Dlaczego akurat teraz |
|---|---|---|---|
| 1 | **1 & 2** | 24-godzinna mapa `00:00 UTC` + test pierwszych 15 min doby | Rozwiązuje najważniejsze otwarte pytanie recenzenta (pyt. 4) w < 1 dzień. |
| 2 | **21** | `avg_trade_size = volume_usdt / trades` z `btc_5m.parquet` | Zero pobierania danych, `979 tys.` wierszy już leży na dysku. |
| 3 | **35** | Mapa błędów modeli po kliknięciu `etykiety_aplikacja.html` | Masz aplikację właśnie otwartą — zamienia ręczną pracę w rewelacyjny rozdział. |
| 4 | **8 & 14** | FOMC `14:00` (komunikat) vs `14:30` (Powell) + kontynuacja/odwrócenie | Podkręca nasz najsilniejszy, odporny na FDR wynik (`H3`). |
| 5 | **3 & 4** | Curve 3pool / Aave v3 USDT vs inne stablecoiny (`USDC`, `EUR/USDT`) | Wyjaśnia zaskakujące `sam USDT = -1,85%`. |
| 6 | **42** | Wykres Pareto „czas GPU / złożoność vs zysk nad HAR” | Zero nowych treningów — genialny slajd zamykający obronę! |
