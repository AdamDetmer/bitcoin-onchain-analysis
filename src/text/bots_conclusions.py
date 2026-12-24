"""Tekst wniosków notebooka 06 (filtr botów) - aktualizować po przeliczeniu."""

TEXT = """**Wynik:** boty to ogromna część korpusów postów o Bitcoinie, a ich posty głównie powtarzają ruchy ceny. Po ich usunięciu sentyment postów lepiej mierzy nastrój ludzi, a wnioski pracy (H4, H5, turniej modeli, H8) utrzymują się — część się wzmacnia, jedna słabnie.

1. **Skala.** Ok. 1% kont na Twitterze publikuje połowę postów o Bitcoinie (w latach 2012–2016 nawet ok. 95%); na Bluesky 0,7% kont daje 61% postów, a udział botów rośnie od kilku procent w 2023 r. do ok. 70% w latach 2025–2026. Na Reddicie boty to ok. 1% postów (moderacja). Bez filtra skład indeksu „tłumu” zmieniałby się w czasie razem z aktywnością botów.

2. **Boty powtarzają cenę, ludzie wyrażają nastrój.** Na Bluesky sentyment ludzi jest silniej związany z nastrojem rynku (korelacja z Fear & Greed 0,61 wobec 0,46 z botami) i słabiej z samym zwrotem tego dnia (0,19 wobec 0,26) — boty z notowaniami cen „odbijają” ruchy kursu. Na Twitterze korelacja z Fear & Greed po filtrze spada (0,15 wobec 0,34), ale Fear & Greed w części opiera się na aktywności na Twitterze, więc nie jest tu niezależnym sprawdzianem. Na Reddicie filtr prawie nic nie zmienia. Wspólny indeks postów bez botów jest silniej związany z Fear & Greed (0,25 wobec 0,20 na tych samych dniach), ale ma mniej dni z danymi — głównie w latach 2012–2016, gdy ludzi w zbiorze było mało; dla okresu analiz (od 2018 r.) pokrycie jest podobne.

3. **Wpływ na wyniki pracy (po filtrze vs przed; stan z 20.12, przed uzupełnieniem archiwum Reddita — aktualne liczby w notebookach 03–05):**
   - H5 — niezgoda w przejściach reżimów: p ≈ 0,004 (przed: 0,002),
   - turniej, 30 dni — warstwy ponad rynkiem: błąd niższy o 9,5% (przed: 8,0%), test Clarka-Westa p ≈ 0,04 (przed: 0,03),
   - H8 po ETF-ach — model z ogonem zależnym od niezgody: strata VaR/ES 5% niższa o 1,6% (przed: 1,4%), p ≈ 0,03 w obu wersjach,
   - H8 po ETF-ach — niezgoda w przejściach MS-GARCH: 5% −1,2%, p ≈ 0,07 (przed: −1,7%, p < 0,001) — ten wynik zależy od składu warstwy tłumu.

4. **Decyzja:** wersja bez botów jest główna (indeks tłumu ma mierzyć ludzi, nie automatyczne notowania), wersja z botami zostaje jako test odporności (`data/raw/sentiment/nlp_daily.parquet`, wyniki sprzed filtra w `data/processed/bots/z_botami/`).

5. **Naprawa danych przy okazji:** 28% postów Bluesky (392 tys.) nie miało daty z powodu błędu wczytywania i nie trafiało do sentymentu; daty odzyskaliśmy z identyfikatora posta. Do obu wersji weszły też oceny tweetów z lat 2021–2023, które częściowo wypełniają lukę w sentymencie postów.

**Ograniczenia:** reguły są heurystyczne (bez etykiet); przypadki graniczne to półautomatyczne serwisy z newsami prowadzone przez ludzi i pojedyncze akcje kopiuj-wklej. **Dalej:** precyzję filtra sprawdzimy na próbie kont oznaczonej przez model LLM (kolejny etap: LLM jako klasyfikator), a progi reguł — testem wrażliwości."""
