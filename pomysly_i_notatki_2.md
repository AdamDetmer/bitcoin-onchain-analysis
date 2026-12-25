# Kolejne 50 dużych pomysłów na rozwój projektu i pracy magisterskiej

Dokument uzupełniający [pomysly_i_notatki.md](pomysly_i_notatki.md) (stan projektu na **24.12.2026**, po przeliczeniu pełnego Reddita, wdrożeniu prognoz na żywo w `src/live/`, zakotwiczeniu w OpenTimestamps, testach `cdd_clean`, `premium_parts`, `option_parts`, `foundation_var`, `polymarket`, `eth_replication`, `xper` oraz utworzeniu rejestru `rejestr_testow.csv`).

## Stan realizacji (24.12.2026)

> **Wieczorem 24.12 cała praca została przeliczona na poprawionych cenach i prawdziwych datach raportów CFTC.** Skróty wyników w tabeli są w większości sprzed tej zmiany; poprawione są te wiersze, w których zmienił się wniosek. Aktualne liczby: notebooki i `thesis/raport/rejestr_testow.csv`.

✅ zrobione i coś wyjaśniło · 🟡 wynik mieszany · ❌ wynik negatywny · 🔄 w toku · ⏳ czeka

| Nr | Pomysł | Stan | Wynik w skrócie | Gdzie |
|---|---|---|---|---|
| 1 | VaR i ES uczone razem | 🟡 | w stresie przestaje szkodzić (−1,4% wobec +2,2%), cały okres −0,4% (p = 0,15) | `src/risk/model_variants.py` |
| 2 | Ryzyko stablecoinów osobno | ❌ | osobny kurs USDT nic nie zmienia (0,0%); odchylenie i podaż też nie | jak wyżej |
| 3 | Opcje poprawione o CDD i premię Coinbase | 🟡 | po ETF-ach −1,4% wobec samych opcji, p = 0,057: tuż za progiem; średnia z H8 lepsza od średniej opcji i HAR (−1,7%, p = 0,008, pomocniczo) | `src/risk/entropy_pooling.py`, notebook 17 |
| 4 | Prawy ogon | ✅ | nastroje pomagają tylko przy ryzyku spadków; przy wzrostach +0,4% (p = 0,68), różnica istotna (p = 0,03) | jak wyżej |
| 5 | Silniejsza baza HAR | ✅ | zrobione wcześniej (część III, pkt 12): H8 nadal −1,7% (p = 0,018) | `src/risk/stronger_base.py` |
| 6 | Krótsze okna prognozy | ❌ | w oknach 8-godzinnych nastroje nie pomagają (+0,8%, p = 0,85); przy okazji wyszły **błędy w cenach Yahoo**, poprawione 24.12 w całej pracy (`src/market/corrections.py`) | `src/risk/intraday_windows.py`, `price_source.py` |
| 7 | Kiedy kupić opcję put | ❌ | alarm H8 nie jest istotnie lepszy od alarmu rynku (+1,2 pkt, p = 0,17); ochrona kosztuje więcej, niż daje | `src/risk/put_hedge.py`, notebook 17 |
| 10 | Pozycje z kilku giełd | ❌ | **OKX nie powtarza sygnału z Binance** (0,0%, p = 0,53; korelacja −0,3) | `src/risk/positioning_okx.py` |
| 14 | Zamiennik udziału starych monet na żywo | ✅ | CDD podzielone przez wolumen z blockchain.com: korelacja rang 0,88 od 2024 r.; H8 z zamiennikiem −1,8% (p = 0,010) wobec −2,0% | `src/risk/lth_proxy.py` |
| 16 | Solana | 🟡 | nastroje z Bitcoina: −1,2% (p = 0,15), lepsze od przesuniętych w czasie (p = 0,015); własne nastroje SOL po ETF-ach −1,3% (p = 0,04 po poprawce), ale bez 5 najlepszych dni zysk znika; MSTR, COIN i GLD pominięte, bo brak darmowych danych o opcjach | `src/risk/sol_replication.py`, notebook 17 |
| 17 | Dźwignia rynku | ❌ | trzy miary nic nie dodają do H8 (p od 0,45 do 0,98) ani do reżimów (p = 0,83) | `src/risk/leverage.py`, notebook 17 |
| 21 | Przeciek w LLM na kilku modelach | 🟡 | nie rozstrzyga: po dacie wiedzy zgodność z Fear & Greed nie spada istotnie (p = 0,36), ale kontrola metody nie wyszła (p = 0,27), bo małe modele nie znają nowszych cen | `src/llm/cutoffs.py`, notebook 11 |
| 28 | Płynność a reakcja w bessie | ❌ | tłumaczy tylko 2% dodatkowej reakcji (p = 0,82) | `src/events/liquidity.py` |
| 29 | LLM czyta wiadomości; kto pierwszy | ❌ | treść nie zapowiada zwrotu w 15 minut (p = 0,87); cena rusza się zgodnie z nią już przed wiadomością (p < 0,001); pierwszy jest zwykle Walter Bloomberg (84% wspólnych wiadomości, ok. 6 min przed Watcher Guru) | `src/meta_risk/llm_direction.py`, `who_first.py`, notebook 17 |
| 34 | Uwaga na X | ❌ | udział $BTC na X nie zapowiada zmienności (t = 0,2); Wikipedia nie wyprzedza X (p = 0,74), raczej odwrotnie | `src/textinfo/x_attention.py`, notebook 10 |
| 35 | Test punktu w czasie, kalibracja DVOL, opóźnienia publikacji | ✅ | przeciek skali nieszkodliwy (H8 −2,0%, p = 0,013); raporty CFTC wchodziły do 47 dni za wcześnie, ale z prawdziwymi datami H8 zostaje (−2,5%, p = 0,015) | `src/risk/model_variants.py`, `publication_lags.py` |
| 41 | Uzupełnianie dowodów OpenTimestamps | ✅ | zrobione wcześniej: każdy przebieg uzupełnia stare dowody | `src/live/anchor.py` |
| 43 | Skąd Sharpe 18 w modelach godzinowych | ✅ | błędy oceny wystarczają, by zwykły model miał Sharpe w setkach; po ich usunięciu średnia transakcja to −0,08% (p = 0,76), a AUC kierunku 0,51 | `src/risk/leakage_ablation.py`, notebook 17 |
| 49 | Granice pracy | ✅ | propozycja: rdzeń, aneks, poza pracą; decyzja po stronie autora i promotora | `thesis/raport/granice_pracy.md` |
| 50 | Pytania recenzenta | ✅ | 17 pytań z odpowiedziami na naszych liczbach | `thesis/raport/pytania_recenzenta.md` |
| 45 | Liczby do LaTeXa z wyników | ✅ | 28 makr generowanych jednym poleceniem | `src/summary/export_latex.py` |
| 46 | Studia kryzysów | ✅ | 12 najgorszych dni od 2021 r.: VaR 1% przebity 6 razy (HAR + rynek), 8 (H8), 10 (GARCH-t), 11 (historia); niezgoda podwyższona dzień wcześniej w 11 z 12 | `src/risk/crises.py`, notebook 16 |
| 47 | Poprawka przy zależnych testach | ✅ | po Benjaminim-Yekutielim zostają 3 z 92 testów | `src/summary/test_registry.py` |
| 8, 9, 11, 13, 15, 22, 23, 25, 27, 31, 32, 33, 40, 42 | Pokrywają się z częścią IV | — | stan i wyniki w `pomysly_i_notatki.md` | — |
| 12, 19, 20, 24, 26 | Pokrywają się z częścią IV | — | 12 czeka na `SEC_USER_AGENT`, reszta zrobiona | — |
| 18, 48 | Etykiety dwóch osób, przebudowa tez | ⏳ | po stronie autora i promotora | — |
| 30 | Automatyczne dociąganie wpisów z Bluesky i Telegrama | ✅ | krok w odświeżaniu danych; bez sesji Telegrama pomija go i idzie dalej | `src/events/posts_refresh.py` |
| 36, 37, 39 | Prognozy na żywo | ⏳ | wymagają zmian w repozytorium prognoz, więc najpierw decyzja autora | — |
| 38, 44 | Zbiór z Mendeley, pełny przegląd literatury | ⏳ | 38 czeka na ręczne pobranie pliku, 44 odłożone przez autora | — |

---

**Punkt wyjścia:**
- Główny efekt H8 po ETF-ach (`-2,09%` straty FZ0, `p = 0,011`, `Romano-Wolf p = 0,035`) w świetle `rejestr_testow.csv` ma po poprawce Benjamini-Hochberga na 36 testów głównych wartość `q_BH = 0,078` (ponad 5%, podczas gdy FDR przechodzą tylko `H3` i `H5`).
- `cdd_clean.json` potwierdził, że sygnał wieku monet **nie jest artefaktem** znanych przetasowań portfeli (`-2,05%`, `p = 0,013`).
- `premium_parts.json` pokazał zaskakujący wynik: wariant `sam USDT` zachowuje niemal cały zysk premii Coinbase (`-1,85%`, `p = 0,014`), podobnie jak `bez USDT` (`-1,71%`, `p = 0,021`) — zarówno stres pegów stablecoinów, jak i popyt z USA niosą informację.
- `option_parts.json` pokazał, że proste momenty opcji (`o_vrp`, `o_term`, `o_bfly`) nie poprawiają ogona (`+0,16%`, `p = 0,62`), natomiast pełna nieparametryczna gęstość z `option_tail.py` dorównuje H8 (`-2,4%`, `p = 0,034`).
- Nadal pozostają otwarte: zależność warstwy wielorybów od `top_pos_ls` z jednej giełdy, gorsze wyniki w dniach stresu (`+7,5%` straty), słabość H1/H2/H6, brak ręcznych etykiet (`human_labels.py`) oraz przejście z 8 kart prac w `thesis/slr/` do pełnego rozdziału pracy.

Skala prac: **M** = 2–4 dni · **L** = ok. tydzień · **XL** = duży moduł (1–2+ tygodnie).

---

## A. Ekonomia ryzyka i przebudowa mechanizmu ogona H8 (1–9)

1. **Bezpośrednia regresja łączna `(VaR, ES)` z regularyzacją i ograniczeniem monotoniczności względem stresu (L)**
   - *Problem:* w `src/risk/var_es.py` funkcja `_tail_quantiles` estymuje osobne `QuantileRegressor` dla VaR i mnoży je przez historyczny stosunek `ES/VaR` z okresu treningowego. W dniach skrajnego stresu (`DVOL > p80`) taki mnożnik przestrzela (`+7,5%` straty).
   - *Pomysł:* zastąpić dwuetapowe `VaR + ratio` bezpośrednią estymacją łączną pary `(VaR_α, ES_α)` minimalizującą gładką stratę **FZ0** (Patton, Ziegel i Chen, 2019; Dimitriadis i Bayer, 2019) z karą L2 na współczynniki warstw i wbudowanym wygaszaniem wagi sentymentu przy wysokim `DVOL` jako funkcją uczoną bez zaglądania w przyszłość.
   - *Kryterium:* mniejsza strata FZ0 niż obecny H8 szczególnie w dniach `DVOL > p80` oraz przejście testu ES McNeila-Freya na poziomie 1%.

2. **Wydzielenie „ryzyka infrastruktury stablecoinów” jako osobnego czynnika obok popytu USA (M–L)**
   - *Problem:* w `src/risk/premium_parts.py` wariant `sam USDT` zachował niemal całość przewagi premii Coinbase (`-1,85%`, `p = 0,014`), co podważa tezę, że premia mierzy wyłącznie napływ kapitału z USA.
   - *Pomysł:* zbudować dedykowany wskaźnik **stresu stablecoinów** (odchylenia `USDT/USD`, `USDC/USD`, różnice par BTC/USD vs BTC/USDT vs BTC/FDUSD na Binance/Coinbase/Kraken, tempo emisji/umorzeń z `stablecoins.py`) i sprawdzić w modelu `xper` oraz w równoległej dekompozycji, ile z H8 pochodzi ze stresu stablecoinów, a ile z czystego popytu instytucji USA (`bez USDT`).

3. **Nieparametryczne „przechylanie” gęstości opcyjnej Breedena–Litzenbergera przez Entropy Pooling (L–XL)**
   - *Problem:* proste miary opcji (`option_parts.py`) nic nie dodają, podczas gdy cała gęstość z `option_tail.py` dorównuje H8 (`-2,4%`). Z kolei łączenie gęstości opcji z H8 po fakcie poprawiało wynik (`p = 0,006`).
   - *Pomysł:* wdrożyć metodę **Entropy Pooling** (Meucci): rozkład bazowy na jutro bierzemy bezpośrednio z cen opcji Deribit (gęstość neutralna względem ryzyka skorygowana kalibracją historyczną), a sygnały `CDD` i `premia Coinbase` traktujemy jako warunkowe ograniczenia momentów (minimalizacja dywergencji KL względem gęstości opcji). To elegancka, bezparametrowa synteza rynku opcji i danych on-chain.

4. **Symetryczna analiza prawego ogona (*Short Squeeze / Melt-Up Risk*) (M)**
   - *Problem:* cała praca bada wyłącznie lewy ogon (`r < VaR`), podczas gdy fundusze hedgingowe, sprzedający opcje call i strategie delta-neutralne ponoszą katastrofalne straty również na skokach w górę (`+10%` w dobę).
   - *Pomysł:* powtórzyć procedurę `var_es.py`, `anatomy.py` i `long_eval.py` dla prawego ogona (`95%`, `97,5%`, `99%`). Sprawdzić, czy `div_rozrzut`, `skew_25d` i `top_pos_ls` działają silniej i wcześniej po stronie *short squeeze* niż po stronie spadków.

5. **Pełny benchmark historyczny `HAR+` (`HARQ-F-J` + semivariancje `RS+`/`RS-` + skoki ze znakiem) w całej siatce H8 i na 7/30 dniach (M)**
   - *Problem:* w `src/live/competitors.py` dodano mocniejszy model `HAR+` na żywo, ale historyczne tabele `var_es` i `spec_curve` nadal porównują głównie ze zwykłym `HAR + rynek`.
   - *Pomysł:* przebudować historycznie `var_es` (1, 7 i 30 dni) i krzywą specyfikacji z bazą `HAR+` (rozbicie RV na dobrą i złą zmienność z `btc_5m.parquet`, czynnik skoku i kwartylność `RQ`), żeby definitywnie oddzielić informację z nastrojów od nieliniowości samej mikrostruktury 5-minutowej.

6. **Wewnątrz-dzienny VaR/ES (okna `8h` zsynchronizowane z rozliczeniami *funding rate* i sesją CME) (L)**
   - *Problem:* w `multi_horizon.py` efekt H8 istnieje tylko na `1 dzień` (`-2,2%`) i znika na `7`/`30` dniach. Możliwe, że prawdziwa skala działania informacji on-chain i derywatów jest jeszcze krótsza.
   - *Pomysł:* zbudować na `btc_5m.parquet`, `binance_futures` i `deribit_trades` prognozę VaR/ES w cyklach 8-godzinnych (`00:00`, `08:00`, `16:00 UTC` — dokładne momenty rozliczeń fundingu na Binance/Deribit) i sprawdzić, czy przewaga rośnie przed rozliczeniami albo przed zamknięciem sesji USA (`16:00 ET`).

7. **Ekonomiczna wycena H8 przez dynamiczne zabezpieczenie opcyjne (*Dynamic Protective Put / Collar*) (M–L)**
   - *Problem:* `src/risk/economic.py` mierzy wartość ekonomiczną wyłącznie przez strategię `vol_target 40%`.
   - *Pomysł:* symulacja realnego portfela spot/IBIT, który kupuje krótkoterminowe opcje *put* 5% OTM na Deribit (wycenione po historycznych cenach transakcyjnych z `deribit_trades` + realistyczny spread bid-ask) **tylko w dniach**, gdy model H8 sygnalizuje rozszerzenie lewego ogona powyżej progu. Porównanie Sharpe, maksymalnego obsunięcia i kosztu rolowania ochrony względem strategii bez zabezpieczenia i ze stałym zabezpieczeniem.

8. **Analiza procykliczności depozytów zabezpieczających i kaskad likwidacji (*Margin Procyclicality*) (M)**
   - *Pomysł:* policzyć dla giełdowego systemu marginowego opartego na `VaR 1%` z `HS`, `GARCH-t`, `HAR + rynek` i `H8` stosunek szczytu do dołka wymogu depozytowego (*Peak-to-Trough*), szybkość wzrostu depozytu przed krachami (FTX 2022, 05.08.2024) oraz częstotliwość gwałtownych skoków wymogu (*step-up > 25%* z dnia na dzień). Bezpośrednie połączenie H8 z literaturą o stabilności finansowej (Murphy, Vasios i Vause, 2014).

9. **Modelowanie sieciowe przepływów on-chain w BigQuery: oddzielenie konsolidacji, giełd i OTC (XL)**
   - *Problem:* `cdd_clean.py` usuwa tylko 4 znane dni i proste skoki `> 5x mediany`.
   - *Pomysł:* uruchomić w `bigquery_onchain.py` zapytania rozpoznające heurystycznie typy transakcji UTXO (konsolidacje $N \to 1$ bez reszty, tzw. *peeling chains* wypłat giełdowych, znane portfele ETF-ów / Mt.Gox / górników) i rozbić `CDD` na `CDD_to_exchange` vs `CDD_internal`, odpowiadając na klasyczną krytykę Makarova i Schoara (2021).

---

## B. Nowe źródła instytucjonalne, wieloryby i rozwiązanie problemu `top_pos_ls` (10–17)

10. **Wielo-giełdowy indeks pozycjonowania dużych graczy (`OKX + Bybit + Deribit + CME`) jako alternatywa dla `top_pos_ls` (L–XL)**
    - *Problem:* najważniejsza słabość H4/H5/H6 w `dziennik_i_plan.md` — po odpadnięciu COIN-M i braku efektu na ETH (`positioning.py`) nadal brak alternatywnego wskaźnika pozycji.
    - *Pomysł:* zintegrować archiwa i bieżące API: **OKX** (`top-long-short-account-ratio` + `open-interest`), **Bybit** (`account-ratio`), koncentrację *Open Interest* w opcjach i kontraktach Deribit oraz raporty **CFTC CME** (zmiana pozycji *Leveraged Money* i *Asset Managers*), budując kompozyt niezależny od pojedynczej giełdy Binance.

11. **Oczyszczenie przepływów ETF z arbitrażu *CME Cash-and-Carry Basis Trade* (M–L)**
    - *Pomysł:* połączyć dzienne napływy `etf_flows.py` z rocznym *basisem* kontraktów futures CME (`BTC=F` / krzywa terminowa z CME/Yahoo) oraz zmianami krótkich pozycji `levmoney` w `cftc_cot`. Zbudować dwie osobne zmienne: `etf_directional_flow` (czysty popyt inwestorów) i `etf_arbitrage_flow` (fundusze hedgingowe) i przetestować, która z nich naprawdę napędza H6 i H8.

12. **Premia/dyskonto mNAV spółek skarbcowych BTC (`MSTR`, `MARA`, `RIOT`, `Metaplanet`) oraz opcje na IBIT (M)**
    - *Pomysł:* wykorzystać już istniejące liczby BTC z raportów 8-K Strategy (`influencers.py`) + kapitalizację/dług MSTR do policzenia dziennej premii `mNAV` (od `1x` do `3.5x`), a także dodać wolumen i *put/call* na opcjach ETF-u **IBIT** (uruchomionych w XI 2024 r. na Nasdaq) jako nowej, regulowanej warstwy instytucjonalnej w USA.

13. **Premia i dyskonto spotowych ETF-ów (IBIT, FBTC, BITB) względem dziennego NAV / iNAV (M)**
    - *Pomysł:* analogicznie do istniejącego `src/market/gbtc_premium.py`, zrekonstruować po 11.01.2024 różnicę między ceną zamknięcia IBIT/FBTC na giełdzie w USA a wartością BTC w momencie ustalania NAV (`16:00 ET`), jako bezpośrednią miarę presji kreacji/umorzeń po stronie autoryzowanych uczestników (AP).

14. **Rozszerzenie `bgeometrics.py` i odzyskanie historycznego *LTH Spent Share* na żywo bez BigQuery (M)**
    - *Problem:* od 02.12.2026 `BigQuery` nie było odświeżane; dla CDD zastąpiono je `bgeometrics.py`, ale `lth_spent_share` (udział monet >155 dni) nadal wypada w `src/live/` po kilku dniach.
    - *Pomysł:* policzyć z dostępnych darmowych endpointów (`bitcoin-data.com` / CoinMetrics / blockchain.com: *LTH Supply*, *STH Supply*, *SOPR LTH/STH*) przybliżony odpowiednik aktywności długoterminowych posiadaczy i zweryfikować jego zgodność z historycznym `lth_spent_share` z BigQuery (tak jak zrobiono z CDD: korelacja logarytmów `0,97`).

15. **Płynność netto USA (`Fed WALCL − TGA − RRP`) i globalna podaż M2 + bilanse banków centralnych w H7/H8 (M)**
    - *Pomysł:* zamiast samego VIX/Baa, przetestować w `src/macro/` prawdziwy kanał płynności dolarowej (dane tygodniowe/dzienne z FRED z kluczem `FRED_API_KEY`, bez przecieku publikacyjnego dzięki danym vintage z ALFRED!) i sprawdzić, czy nadwyżkowa płynność wyjaśnia korelację BTC–Nasdaq lepiej niż zmienność akcji.

16. **Rozszerzenie analizy porównawczej na aktywa o różnym stopniu instytucjonalizacji (`SOL`, `MSTR`, `COIN`, `GLD`) (L)**
    - *Problem:* na ETH H8 nie działa (`notebook 14`), ponieważ jak pokazała dekompozycja, na BTC sygnał niosą łącznie wiek monet i opcje.
    - *Pomysł:* przetestować tę samą architekturę na **MSTR** (ekstremalna instytucjonalizacja + płynne opcje + brak on-chain) oraz **SOL** (duży udział detalu i memecoinów, brak spot ETF przez większość próby), aby udowodnić (albo obalić), który mechanizm jest specyficzny dla Bitcoina.

17. **Rekonstrukcja estymowanego wskaźnika dźwigni i stref ryzyka likwidacji (*Estimated Leverage Ratio & OI/Volume Stress*) (M)**
    - *Pomysł:* połączyć `Open Interest` futures Binance/Deribit z rezerwami BTC/stablecoinów na giełdach i stopą finansowania (`funding - SOFR`), aby wyłapywać stany przelewarowania rynku przed gwałtownymi ruchami w H5 i H8.

---

## C. NLP, LLM, ręczne etykiety i „rozpoznawanie” w nowej odsłonie (18–26)

18. **Rozbudowa `human_labels.py` do pełnego *Gold Standard Benchmark* z udziałem 2–3 oceniających i analizą niezgody ludzkiej (M–L)**
    - *Problem:* w `dziennik_i_plan.md` arkusz `etykiety_reczne.xlsx` / `etykiety_aplikacja.html` nadal czeka na ocenę, a planuje się tylko jedną osobę (`500` postów + `40` powtórek).
    - *Pomysł:* zebrać `1000` zróżnicowanych postów (Reddit, Bluesky, Telegram, Hacker News po `05.2024`) ocenionych przez 2 niezależne osoby (np. Ty + drugi oceniający z zespołu `src/hourly`) z podziałem na trudne kategorie (*sarkazm/ironia*, *cytat newsa*, *sygnał on-chain*, *panika/FOMO*). Zmierzyć ludzkie $\kappa$ Cohena jako górny pułap dokładności modeli, zanim porównamy RoBERTa, `custom_crypto` i LLM.

19. **Wieloaspektowa ekstrakcja cech z LLM zamiast jednej osi sentymentu (*Aspect-Based Risk Extraction*) (L)**
    - *Problem:* nawet duży LLM (`Qwen3-4B`) na jednej skali *bullish/bearish* nie pomaga w H1 ani H8 (`|t| < 1,4`), bo zrównuje żart FOMO ze strachem przed bankructwem giełdy.
    - *Pomysł:* na tekstach po dacie wiedzy (`05.2024+`) ekstrakcja z LLM czterech ortogonalnych wymiarów naraz w formacie JSON / logitów: **(1) strach przed krachem / ryzyko systemowe**, **(2) niepewność / brak konsensusu**, **(3) horyzont wypowiedzi (short-term spekulacja vs długi termin)**, **(4) rola wpisu (analiza/fakt vs czysta emocja)**. Te wymiary dużo lepiej pasują do prognozowania lewego ogona (H8) niż zwykły znak sentymentu.

20. **Dwuetapowe uczenie własnego modelu z *Domain-Adaptive Pretraining (DAPT)* na 3,5 mln postów z Reddita (L–XL)**
    - *Problem:* w dotychczasowych próbach (`custom_crypto.py` na StockTwits i `distill.py` z Qwen3) własny model przegrał w walidacji rynkowej z `Twitter-RoBERTa`.
    - *Pomysł:* (1) Kontynuacja pretrenowania MLM (Masked Language Modeling) na oczyszczonych z botów `3,55 mln` postów z `reddit` (`2014–2026`, bez etykiet cenowych!), aby model opanował język krypto na przestrzeni dekady; (2) dopiero potem dostrojenie wielozadaniowe na **ręcznych etykietach** (`human_labels`) + czystych etykietach LLM po dacie odcięcia lub próbie czasowej.

21. **Wielomodelowy test przecieku w LLM: porównanie rodzin modeli o różnych datach odcięcia (`Qwen3`, `Llama-3`, `Gemma`, `Mistral`) (L)**
    - *Problem:* obecny test w `notebook 11` opiera się na jednym modelu (`Qwen3-4B`, cutoff `04.2024`), więc efekt „wiedzy przed `05.2024`” trudno w pełni oddzielić od ewolucji slangu.
    - *Pomysł:* uruchomić dokładnie tę samą procedurę (`masking` + `no-text price test` + `ChronoBERT`) na 3 lokalnych modelach open-weights o znanych, różnych datach odcięcia (np. `2023`, `2024`, `2025/2026`) i wykreślić „krzywą znikania przewagi dokładnie w dniu cutoffu każdego modelu”. Byłby to publikowalny, unikalny wynik metodologiczny do nurtu N6 w SLR!

22. **Rozszerzenie panelu społecznego `2023–2026` o krypto-natywne sieci: Farcaster (200M postów MIT) + Nostr + archiwum Telegrama (L–XL)**
    - *Problem:* dane z X kończą się w 03.2023, Bluesky ma ~70% botów przed filtrem, a Reddit nie reprezentuje najbardziej aktywnych spekulantów on-chain.
    - *Pomysł:* pobrać zbiór `jc4p/farcaster-casts` (Hugging Face, licencja MIT, 2021–10.2025), wybrać posty dotyczące BTC/makro, zastosować ten sam filtr botów (`src.text.bots`) i zestawić jakość sygnału tłumu na Reddicie vs Bluesky vs Farcaster vs Telegram.

23. **Indeks „Rotacji Spekulacji” (*Memecoin & Altcoin Attention Drain*) (M–L)**
    - *Pomysł:* przetestować hipotezę wyjaśniającą, dlaczego posty o BTC po 2023 r. słabo reagują na ryzyko: policzyć z danych DefiLlama/DEX/Google Trends stosunek aktywności memecoinowej (Solana DEX volume / liczba nowych tokenów) do aktywności i uwagi na BTC. Sprawdzić, czy w okresach manii memecoinów korelacja sentymentu BTC z ryzykiem spada, bo detal „wyprowadził się” z dyskusji o BTC.

24. **Detekcja treści generowanych przez AI (`2023–2026`) i ważenie wiarygodnością autorów (M–L)**
    - *Pomysł:* po 2023 r. znacząca część postów na Reddicie i Bluesky to boty/konta wspomagane przez LLM, których pojedyncze wpisy przechodzą klasyczny filtr botów (`notebook 11` potwierdził różnicę na Reddicie!). Dodać statystyczny detektor tekstu AI oraz budowany ściśle *out-of-sample* ranking autorów (wytrwałość w aktywności, historia trafności bez patrzenia w przyszłość, udział nowych kont jako miara FOMO).

25. **Rekonstrukcja tekstowego odpowiednika `DVOL` od 2014 r. (*Crypto-NVIX* wg Maneli i Moreiry, 2017) (L)**
    - *Pomysł:* wykorzystać `Guardian`, `GDELT`, `CryptoVision` oraz tytuły z Reddita (`2014–2026`) do regresji grzbietowej / ElasticNet n-gramów i embeddingów na logarytm `DVOL` na okresie `2021–2026`, a następnie wygenerować bezprzeciekową projekcję `Crypto-NVIX` na lata `2014–2020`. Pozwoli to sprawdzić mechanizm „opcje + wiek monet” nawet przed uruchomieniem rynku opcji na Deribit!

26. **Warstwowanie nastrojów wewnątrz korpusów według tematyki: osobno posty ściśle o BTC vs ogólny rynek krypto (M)**
    - *Pomysł:* w `r/CryptoCurrency` i `Bluesky` wiele wpisów dotyczy ETH, Solany, memecoinów lub polityki, a trafia do `snt_reddit`/`snt_bluesky` przez luźne filtry słów. Klasyfikator tematyczny oddzielający wpisy *pure-BTC* od *alt/macro* pozwoli sprawdzić, czy szum altcoinowy tłumił sygnał H1/H2/H8.

---

## D. Zdarzenia śróddzienne (H3), reżimy (H2, H5, H6) i mikrostruktura (27–34)

27. **Śróddzienna miara zaskoczenia makro z kontraktów Fed Funds / 2Y oraz rynków predykcyjnych (Kalshi/Polymarket) w H3 (L)**
    - *Problem:* w `src/meta_risk/asymmetry.py` zaskoczenie makro mierzono *dzienną* zmianą rentowności 2Y z Departamentu Skarbu USA, która zawiera wszystko, co wydarzyło się tego dnia poza samą minutą publikacji `08:30`/`14:00 ET`.
    - *Pomysł:* zbudować śróddzienne zaskoczenie bezpośrednio z cen kontraktów Polymarket/Kalshi przed `08:30`/`14:00 ET` (kod Polymarket już istnieje w `src/market/polymarket.py`) oraz porównać efekt zaskoczenia stopy procentowej vs zaskoczenia inflacyjnego (CPI) w pierwszych 15 minutach na `btc_5m.parquet`.

28. **Wyjaśnienie „3× silniejszej reakcji w bessie” w H3 przez śróddzienną płynność (Amihud / głębokość przed publikacją) (M)**
    - *Pomysł:* w `dziennik_i_plan.md` zauważono, że w bessie BTC reakcja na szoki makro jest ~3× silniejsza (`p = 0,015`). Zamiast prostego podziału hossa/bessa, sprawdzić na `btc_5m.parquet`, czy całą różnicę wyjaśnia **przedpublikacyjna płynność** (wskaźnik Amihuda i wolumen w oknie `[-60m, -15m]` przed komunikatem) oraz poziom dźwigni (`DVOL` / `funding`).

29. **Zastąpienie reguł słownikowych w `social_shock.py` przez etykiety LLM + analiza „kto publikuje pierwszy” (M)**
    - *Pomysł:* użyć lokalnego LLM do automatycznego oznaczania wpisów z `bluesky_posts.parquet` i `telegram_posts.parquet` (kategoria zdarzenia + kierunek *pozytywna/negatywna/neutralna dla BTC*), a następnie zbadać *lead-lag* między 7 kanałami Telegrama a 11 kontami Bluesky: które źródło faktycznie wyprzedza pozostałe o 1–5 minut, a które tylko powiela ruch ceny.

30. **Budowa automatycznej ścieżki codziennego „backfilla” dla Bluesky i Telegrama zintegrowanej z `src/update_data.py` i `live` (M)**
    - *Problem:* nasłuchy na żywo zatrzymano 22.12 z powodu usypiania komputera, a `telegram_channels.py` wymaga jednorazowego logowania użytkownika.
    - *Pomysł:* dopiąć bezpieczny, przyrostowy krok `backfill` (z obsługą braku sesji Telegrama bez blokowania reszty) do cotygodniowego odświeżania lokalnego oraz automatycznie uruchamiać aktualizację tabeli H3.

31. **Statystyczne modele skoków (*Statistical Jump Models*, Shu, Yu i Mulvey 2024) dla H2 i H5 (L)**
    - *Problem:* w MS-GARCH było tylko 6–9 przejść reżimów w całej próbie, przez co test wpływu tonu w H2 miał znikomą moc.
    - *Pomysł:* zaimplementować *Continuous/Sparse Statistical Jump Model* z regularyzowanym parametrem kary za skok $\lambda$, który wyodrębnia stabilne, dobrze zdefiniowane reżimy zmienności i pozwala uzyskać kontrolowaną liczbę przejść (np. 25–50 w próbie) do uczciwego przetestowania H2 i H5.

32. **Online Bayesian Changepoint Detection (Adams & MacKay, 2007) jako ścisły przyczynowy detektor przejść H2 (M)**
    - *Pomysł:* w każdym dniu $t$ wyliczać wyłącznie z przeszłości rozkład czasu od ostatniego punktu zmiany (*run length distribution*) na dziennym `log(RV)`. Dzięki temu zamiast wygładzonych prawdopodobieństw MS-GARCH (które patrzą w przyszłość!) powstaje czysto przyczynowy szereg „nowych załamań zmienności” — idealny do sprawdzenia, czy uwaga (`Wikipedia`, `Google Trends`, `Guardian`, `x_cashtags`) wyprzedza załamania czy wybucha dopiero po nich.

33. **TVP-VAR z dekompozycją częstotliwościową Baruníka–Křehlíka (krótko- vs długookresowe przenikanie dobrej/złej zmienności) w H6 i H7 (L)**
    - *Pomysł:* zastąpić stałe okna kroczące w `src/etf/` i `src/macro/spillover.py` przez *Time-Varying Parameter VAR* z rozbiciem zmienności na dodatnią (*good*) i ujemną (*bad* z `btc_5m.parquet`) oraz pasma częstotliwości (1–5 dni vs >20 dni). Pokaże dokładnie, czy po wejściu ETF-ów BTC przejmuje od S&P 500 i MOVE głównie *krótkoterminową złą zmienność*.

34. **Włączenie `src/text/x_cashtags.py` ($BTC 2024–2026) do H2 i test przyczynowości między uwagą wyszukiwarek a uwagą na X (M)**
    - *Pomysł:* uzupełnić notebook 10 (`src/textinfo/`) o udział wzmianek `$BTC` na X (`2024–2026`) oraz sprawdzić w relacji *lead-lag*, czy nagły skok zapytań na Wikipedii / Google Trends wyprzedza wysyp postów na X/Bluesky, czy odwrotnie.

---

## E. Test w przód (`src/live/`), niezawodność operacyjna i weryfikacja zewnętrzna (35–42)

35. **Rozbudowa testu `point_in_time.py` o symulację *vintage-aware* (opóźnienia publikacji, rewizje Flash CoinMetrics i dynamiczna kalibracja `dvol_reconstructed`) (M–L)**
    - *Problem:* `point_in_time.py` sam uczciwie zauważa, że nie wykrywa opóźnień publikacji i że `dvol_reconstructed` (2018–03.2021) był skalibrowany na okresie przyszłym (`2021+`).
    - *Pomysł:* (a) Dodać do `point_in_time.py` kontrolę *publication lag* (sprawdzającą, że żadna zmienna z sesji USA / ALFRED / CFTC nie pojawia się przed swoim realnym czasem publikacji); (b) usunąć przeciek kalibracji `dvol_reconstructed` (zostawić surową rekonstrukcję z transakcji opcyjnych albo kalibrować wyłącznie bez wykorzystania przyszłego DVOL).

36. **Automatyczny monitoring zdrowia danych i alerty awarii źródeł w `src/live/ci_update.py` (M)**
    - *Problem:* gdy padło BigQuery CDD lub API Binance z USA, problem wychodził dopiero przy ręcznym przeglądzie `ledger.jsonl`.
    - *Pomysł:* dodać do workflow w prywatnym repo `btc-live-forecast` lekki krok diagnostyczny (wysyłający np. raport na Discord/Telegram lub zapisujący `reports/live/health.md`): które z 18 źródeł nie dostarczyło wczorajszego dnia, czy któryś wskaźnik przekroczył próg dryfu `PSI > 0,25`, czy kotwica OpenTimestamps została potwierdzona w bloku BTC.

37. **Wielo-giełdowa redundancja w `ci_update.py` (Binance + Coinbase + Kraken + Bybit) odporna na blokady regionalne (M)**
    - *Pomysł:* w każdym kluczowym szeregu (`price`, `rv_5m`, `funding`, `open_interest`) ustawić automatyczny łańcuch zapasowy (np. `Binance Vision -> Coinbase -> Kraken` dla ceny i RV, `Binance Premium Index -> Bybit -> OKX` dla fundingu), z zapisem w `ledger.jsonl`, z którego źródła skorzystano danego dnia.

38. **Zewnętrzna walidacja krzyżowa z opublikowanym zbiorem *Suman, Kapil i Kapil (2026)* (Mendeley CC BY 4.0) w `src/live/evaluate.py` i notebooku 05 (M)**
    - *Pomysł:* pobrać z Mendeley gotowe prognozy VaR/ES (`HS`, `GARCH-t-FHS`, `EVT`, `ES-CAViaR`, `GAS-1F`) dla BTC po ETF-ach i wykonać bezpośrednie porównanie 1-do-1 na identycznym zbiorze dat i identycznej stracie FZ0, eliminując podejrzenie, że nasz wewnętrzny model referencyjny (`HAR + rynek` albo `GARCH`) jest nietypowo zaimplementowany.

39. **Panel postępu testu na żywo oparty na *e-values / Always-Valid Confidence Sequences* w `wehikul_czasu.html` (bez naruszania zasady jednej oceny głównej) (M)**
    - *Pomysł:* obok zamrożonego jednorazowego testu po `31.05.2027`, wykreślać wyłącznie diagnostycznie skumulowaną różnicę straty `FZ0(H8) − FZ0(HAR+rynek)` oraz *e-process* wraz z aktualnym porównaniem 4 nowych modeli z `competitors.py` i Polymarketu.

40. **Wielozadaniowy audyt wrażliwości na ziarna losowości (*20-Seed Stability Audit*) dla modeli ML/DL (`XGBoost`, `LSTM`, `Lasy`, `Tension`) (M)**
    - *Pomysł:* uruchomić trening/ewaluację w `src/forecast/` i `src/risk/` dla 20 różnych ziaren losowych i raportować medianę wraz z rozstępem międzykwartylowym (IQR) błędu QLIKE i straty FZ0, zamiast pojedynczego przebiegu `SEED=42`.

41. **Zautomatyzowana walidacja na żywo w `src/live/anchor.py`: automatyczne uaktualnianie dowodów `.ots` po uzyskaniu potwierdzeń w blockchainie Bitcoina (S–M)**
    - *Pomysł:* pliki `.ots` wysłane przez OpenTimestamps początkowo zawierają niepełny dowód kalendarzowy, dopóki nie trafią do bloku BTC (~1–2 godziny); dodać w workflow krok `ots upgrade`, który w kolejną noc domyka poprzednie dowody do pełnych dowodów kryptograficznych weryfikowalnych bez dostępu do serwerów OpenTimestamps.

42. **Pełny pakiet odtwarzalności (*Reproducibility Pack*: `dvc.yaml` / `Makefile` + lockfile + test `smoke-repro` w Dockerze) (L)**
    - *Pomysł:* po zamrożeniu danych w IV 2027 przygotować skrypt weryfikujący sumy SHA-256 zamrożonych plików wejściowych oraz kontener odtwarzający całą ścieżkę obliczeniową od plików `data/raw/` do tabel w pracy magisterskiej i PDF-a.

---

## F. Praca magisterska, SLR (LaTeX), przejrzystość metodologiczna i obrona (43–50)

43. **Kontrolowany eksperyment ablacyjny „Dlaczego `src/hourly` ma Sharpe 18,8, a ekonometria dzienna daje AUC 0,49?” (L)**
    - *Problem:* w jednym repozytorium współistnieją skrajnie różne obrazy przewidywalności: bardzo wysokie wyniki `src/hourly` (kod drugiego zespołu, którego nie modyfikujemy) i ostrożna ekonometria dzienna.
    - *Pomysł:* napisać osobny, edukacyjny skrypt / sekcję metodologiczną (na osobnej kopii w `src/risk/` lub aneksie, bez ruszania `src/hourly/`), który krok po kroku pokazuje ilościowo, jak zmieniają się `AUC`, `Win Rate` i `Sharpe`, gdy kolejno włącza się/wyłącza: (1) przesunięcie danych dziennych o +24h, (2) dobór progu $\tau^*$ na `Val` zamiast na `Test`, (3) zakaz nakładania pozycji, (4) symetryczny Stop-Loss (`target_first_touch`). To potężny argument w rozdziale o pułapkach metodologicznych w ML finansowym!

44. **Dokończenie pełnego SLR (`thesis/slr/`) według PRISMA 2020 z automatycznym generowaniem tabel i diagramu z `ekstrakcja.csv` (XL)**
    - *Problem:* w `thesis/slr/latex/rozdzialy/artykuly/` opisano dotąd 8 prac startowych; protokół zakłada pełny przegląd w nurtach N1–N7 na bazach Scopus, WoS i OpenAlex.
    - *Pomysł:* dokończyć screening i ekstrakcję prac do `ekstrakcja.csv`, napisać skrypt Pythona generujący automatycznie ze zbioru CSV diagram PRISMA (liczby rekordów, powody wykluczeń E1–E5), tabelę syntezy luk badawczych N1–N7 oraz załączniki `.tex` do `thesis/slr/latex/`.

45. **Automatyczny eksport makr liczbowych z `data/processed/` i `rejestr_testow.csv` do LaTeXa (`src/summary/export_latex.py`) (M)**
    - *Pomysł:* zamiast ręcznego przepisywania setek liczb do `.tex`, generować plik `thesis/slr/latex/wyniki_makra.tex` z makrami (np. `\hEightEtfLossChange{-2.1\%}`, `\hEightRwPval{0.035}`, `\fdrSurvivedCount{3}`). Gwarantuje to 100% spójności między kodem, HTML-em a pracą magisterską po każdym przeliczeniu.

46. **Moduł „Studia Przypadków Kryzysowych” (*Black Swan Anatomy*) w `wehikul_czasu.html` i rozdziale empirycznym (M–L)**
    - *Pomysł:* rozbić ogólną metrykę „dni stresu (`DVOL > p80`)” na 5 konkretnych, nazwanych epizodów historycznych: *COVID 03.2020*, *Chiny/Maj 2021*, *LUNA 05.2022*, *FTX 11.2022*, *Yen Carry Trade 08.2024* (+ ewentualnie *szok taryfowy 2025/2026*). Dla każdego epizodu pokazać z osobna: który model zadziałał, jak zachowały się opcje, Polymarket, wieloryby i nagłówki.

47. **Wielo-wymiarowa poprawka na zależność testów (`Benjamini–Yekutieli` + `Romano–Wolf` dla całej rodziny hipotez) w `test_registry.py` (M)**
    - *Problem:* obecnie `test_registry.py` stosuje klasyczne BH (które zakłada niezależność lub PRDS), podczas gdy wiele testów H8 dzieli te same dni po ETF-ach.
    - *Pomysł:* dodać do `rejestr_testow.csv` kolumnę `q_BY` (odporną na dowolną korelację między testami), wygenerować wykres dystrybucji p-wartości (*p-curve*) oraz przygotować formalną tabelę wyników negatywnych do rozdziału dyskusji.

48. **Przebudowa struktury tez i tytułu pracy z promotorem w oparciu o rozkład dowodów (M)**
    - *Pomysł:* uczciwe przestawienie akcentu: zamiast tezy, że „nastroje z internetu przewidują ryzyko”, postawić główną tezę empiryczną, że **w erze po ETF-ach informację o lewym ogonie ryzyka jednodniowego niosą miary zachowań rynkowych (wiek monet, stres stablecoinowy/premia, opcje), a nie teksty w mediach społecznościowych** — z wyraźnym rozgraniczeniem na to, co potwierdzone (`H3`, `H5`, `H8 częściowo`), co słabe/kruche (`H4`, `H6`) i co obalone (`H1`, `H7`, `ETH`, `meta_label`, `GARCH-MIDAS`, `Chronos finetune`).

49. **Jasne rozstrzygnięcie statusu `src/meta_risk` i `src/events/x_scraper.py` w strukturze pracy (S–M)**
    - *Pomysł:* uporządkować granice pracy: część główna = dzienna ekonometria i ryzyko VaR/ES (`H1–H8`) + 5-minutowa mikrostruktura zdarzeń (`H3` z `event_shock.py`, `asymmetry.py`, `social_shock.py`), natomiast godzinowy moduł konformalny (`src/meta_risk/models.py`, `run.py`) i płatne API X (`x_scraper.py`) wydzielić czysto jako **aneks narzędziowy / kierunek dalszych badań** (albo osobny artykuł techniczny).

50. **Symulacja obrony i „Adversarial Reviewer FAQ” bezpośrednio z `rejestr_testow.csv` i `pomysly_i_notatki.md` (M)**
    - *Pomysł:* stworzyć dokument `thesis/raport/pytania_recenzenta.md` z 15–20 najtrudniejszymi pytaniami, jakie może zadać recenzent lub komisja (np. *„Dlaczego tylko 3 z 36 testów przechodzą FDR 5%?”*, *„Czy H8 nie jest w całości zasługą opcji i stablecoina USDT?”*, *„Dlaczego na ETH i w 4 innych klasach modeli efekt znika?”*, *„Czy 160 dni testu na żywo przy mocy 28% wystarczy do wniosków?”*) wraz z zwięzłymi, podpartymi dokładnymi liczbami z repozytorium odpowiedziami.

---

## Sugerowana mapa wdrożenia (I–VI 2027)

| Faza | Okres | Priorytetowe punkty | Cel główny fazy |
|---|---|---|---|
| **Faza 1 — Spotkanie z promotorem i natura H8** | I 2027 | **2, 10, 48, 49, 18** | Wyjaśnić udział `sam USDT` vs popyt USA (`2`), rozwiązać zależność od `top_pos_ls` (`10`), uruchomić ocenę ręcznych etykiet (`18`), uzgodnić zakres pracy i rolę `meta_risk` (`48–49`). |
| **Faza 2 — Naprawa stresu i wzmocnienie modelu H8** | I–II 2027 | **1, 3, 5, 11, 14, 35** | Usunąć przeciążenie ogona w kryzysie (`1`), sprawdzić fuzję Entropy Pooling z opcjami (`3`), przeliczyć historycznie bazę `HAR+` (`5`), domknąć test `point_in_time` (`35`). |
| **Faza 3 — Pogłębienie NLP, H2/H3/H6 i operacje `live`** | II–III 2027 | **19, 20, 21, 27, 28, 31, 36, 37, 38, 41** | Wieloaspektowy LLM + DAPT + test cutoffu (`19–21`), śróddzienne zaskoczenie w H3 (`27–28`), Jump Models w H2 (`31`), wzmocnienie `src/live` (`36–38, 41`). |
| **Faza 4 — Zamrożenie danych, SLR, LaTeX i obrona** | IV–VI 2027 | **42, 43, 44, 45, 46, 47, 50** | Pełny SLR PRISMA (`44`), kontrolowana ablacja `src/hourly` (`43`), automatyzacja makr LaTeX (`45`), pakiet replikacyjny (`42`), przygotowanie do obrony (`46, 50`). |
