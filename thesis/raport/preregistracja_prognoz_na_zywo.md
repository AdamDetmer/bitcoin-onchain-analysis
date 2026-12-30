# Prerejestracja testu w przód H8 (prognozy ryzyka na żywo)

**Status:** zatwierdzona 22.12.2026. Kopia leży w prywatnym repo prognoz (`btc-live-forecast`, plik `PREREJESTRACJA.md`). Znacznik czasu daje commit tego pliku. Commit jest późniejszy niż pierwsze prognozy (zob. „Zmiany”, 23.12.2026). Każda późniejsza zmiana jest dopisywana na końcu, z datą, w sekcji „Zmiany”.

## 1. Cel

H8 mówi, że modele ryzyka z nastrojami i niezgodą grup uczestników rynku (tłum, wieloryby, instytucje) dają lepsze prognozy VaR/ES poza próbą niż modele z samym rynkiem. Na danych historycznych efekt widać tylko po wejściu ETF-ów. Po przeliczeniu na pełnym archiwum Reddita (22.12.2026) łączna strata VaR/ES jest niższa o 2,1%: p = 0,011, a po poprawce Romano-Wolfa p = 0,035. Test w przód sprawdza ten wynik na danych, których w chwili ustalania modeli nie było. Wyklucza to dopasowanie specyfikacji do wyniku.

## 2. Co jest prognozowane

- **Codziennie** GitHub Actions liczy w prywatnym repo prognozy na dzień *D*. Prognozę zapisuje pierwszy przebieg, który ruszy między 00:05 a 02:45 UTC.
- **Prognoza:** VaR i ES zwrotu BTC (log, w %) dla poziomów 1%, 2,5% i 5%, w horyzontach 1, 7 i 30 dni.
- **Dane:** prognoza korzysta tylko z danych do dnia *D−1*.
- **Modele** (9; nazwy jak w `reports/live/forecasts.csv`):
  - HAR,
  - HAR + rynek,
  - HAR + rynek + warstwy,
  - HAR + rynek + warstwy + Baa,
  - HAR + rynek + warstwy, ogon zależny od niezgody,
  - HAR + rynek + warstwy + Baa, ogon zależny od niezgody,
  - Elastic Net: wszystko,
  - XGBoost: wszystko,
  - Symulacja historyczna (500 dni).
- **Ponowne szacowanie:** modele są szacowane codziennie na wszystkich danych do *D−1*. Specyfikacja jest zamrożona w kodzie `src/risk/var_es.py` (stan z commita prywatnego repo `29ae0e0`).

## 3. Ważność wpisu

- **Liczą się tylko wpisy przed terminem.** Wpis jest ważny, jeśli zapisano go przed 03:00 UTC dnia *D* (pole `stale = false` w `ledger.jsonl`). Wpisy spóźnione zostają w pliku, ale nie wchodzą do oceny.
- **Ochrona przed zmianą po fakcie:**
  - plik prognoz jest tylko dopisywany;
  - `ledger.jsonl` tworzy łańcuch hashy SHA-256;
  - przed oceną łańcuch jest sprawdzany (`python -m src.live.forecast --verify`);
  - commit robota daje zewnętrzny znacznik czasu.
- **Brakujący dzień** (żaden przebieg się nie udał) zostaje brakiem i nie jest uzupełniany później.
- **Pierwszy ważny wpis:** prognoza na 22.12.2026. Wpis na 21.12.2026 zapisano po terminie.

## 4. Reguła brakujących danych (stała, ta sama co w analizach historycznych)

- **Indeks warstwy** to średnia standaryzowanych zmiennych dostępnych w danym dniu. Liczy się go tylko wtedy, gdy dostępne są co najmniej 2 zmienne (`src/divergence/index.py`, `min_vars = 2`).
- **Wypadanie zmiennych.** Zmienna przekształcona średnią kroczącą 7 dni (min. 3 obserwacje) wypada z indeksu ok. 4 dni po ostatniej obserwacji. Zmienne notowane tylko w dni sesyjne są przenoszone najwyżej 4 dni naprzód (`ffill(limit=4)`).
- **Świeżość danych.** Dla każdej zmiennej warstw i rynku zapisujemy datę ostatniej obserwacji (pole `freshness` w `ledger.jsonl`). Opóźnienie źródła nie jest naprawiane wstecz: prognoza zostaje taka, jaka była przy danych dostępnych o tej porze.
- **Źródła znane z opóźnienia** w chwili prerejestracji:

  | Źródło | Stan |
  |---|---|
  | sentyment postów (`snt_social`) | aktualizowany z komputera, opóźnienie kilka dni |
  | CDD i udział monet długoterminowych posiadaczy (BigQuery) | aktualizowane z komputera, opóźnienie do kilkunastu dni |
  | funding Binance | od 22.12.2026 odtwarzany z indeksu premii, gdy API jest niedostępne z USA |
  | skośność opcji i put/call (Deribit) | dane z ostatniego pełnego dnia |
  | premia GBTC | zamknięta 01.2024; wypadła z indeksu, zgodnie z regułą |

- **Zmiany w pobieraniu danych są dozwolone.** Chodzi o nowe źródło zapasowe albo naprawę błędu pobierania. Takie zmiany nie zmieniają specyfikacji modeli. Każdą zapisujemy w sekcji „Zmiany” z datą.

## 5. Hipoteza i test główny

- **Porównanie główne:** „HAR + rynek + warstwy, ogon zależny od niezgody” wobec „HAR + rynek”, prognozy jednodniowe.
- **Miara:** łączna strata FZ0 (Fissler i Ziegel, 2016; Patton i in., 2019). To średnia z trzech poziomów (1%, 2,5%, 5%). Każdy poziom jest dzielony średnią stratą modelu „HAR + rynek” z okresu oceny, jak w `src/risk/long_eval.py`.
- **Test:** jednostronny test Diebolda-Mariano z błędami HAC, α = 0,05.
  - H₀: model z warstwami nie ma niższej straty.
  - H₁: ma niższą.
- **Okres oceny głównej:** ważne wpisy od 23.12.2026 do 31.05.2027, czyli ok. 160 dni.
- **Moc testu.** Na danych historycznych efekt to ok. 2% straty. Przy 160 dniach test ma małą moc, więc wynik nieistotny nie obala H8. Raportujemy wtedy wielkość efektu z przedziałem ufności i porównujemy ją z wynikiem historycznym (czy znak i rząd wielkości się zgadzają).

## 6. Analizy dodatkowe (opisowe, bez poprawki na wielokrotne testowanie)

- każdy poziom VaR/ES osobno;
- wariant z Baa;
- modele maszynowe (Elastic Net, XGBoost) i symulacja historyczna;
- horyzonty 7 i 30 dni (prognozy nakładające się, błędy HAC z opóźnieniem równym horyzontowi);
- przekroczenia VaR (test Kupca) i ich skupiska;
- QLIKE prognozy wariancji względem zmienności zrealizowanej z danych 5-minutowych;
- strategia o stałym ryzyku (40% rocznie, limit dźwigni 2, koszt 10 pb od zmiany ekspozycji) wobec strategii kup i trzymaj;
- ocena kontynuowana po 31.05.2027 jako uzupełnienie, jeśli harmonogram pracy na to pozwoli.

Ocenę liczy `python -m src.live.evaluate` (wynik: `reports/live/evaluation.md`).

## 7. Zmiany

- 22.12.2026: funding Binance odtwarzany z 1-minutowego indeksu premii, gdy API fapi.binance.com jest niedostępne (`src/market/binance_futures.py`). Na 09–11.2026 korelacja dzienna z rzeczywistym fundingiem wynosi 0,99. Zmiana dotyczy danych, nie modelu.
- 22.12.2026: cena BTC — dni brakujące w środku szeregu Yahoo (np. 20.12.2026) są uzupełniane z Binance (`src/market/price.py`). Bez tego zwrot z 21.12 obejmował dwie doby. Prognoza na 22.12 powstała przed poprawką i zostaje bez zmian. Zmiana dotyczy danych, nie modelu.
- 23.12.2026: **uwaga o kolejności.** Treść zatwierdzono 22.12.2026, ale plik trafił do repo później niż pierwsze prognozy. W chwili commita istniała już co najmniej prognoza na 22.12, a zwrot z tego dnia był znany. Do 23.12 nie policzono żadnej oceny prognoz na żywo. Dni sprzed commita nie mają więc zewnętrznego dowodu, że zasady oceny ustalono przed wynikiem.
- 23.12.2026: harmonogram. GitHub uruchomił zaplanowane przebiegi z 22.12 z opóźnieniem ponad 6 godzin (06:47 i 07:56 UTC zamiast 00:17 i 01:47), czyli po terminie ważności. Od teraz termin jest co pół godziny od 17:23 do 02:53 UTC, a prognozę liczy pierwszy przebieg, który faktycznie ruszy między 00:05 a 02:45 UTC. Reguła ważności (przed 03:00 UTC) się nie zmienia. Prognozę na 22.12 zapisał przebieg uruchomiony ręcznie.
- 23.12.2026: początek okresu oceny głównej przesunięty z 22.12 na 23.12.2026. Prognoza na 23.12 (zapis 00:47 UTC) jest pierwszą, która powstała po commicie prerejestracji (`6440a73`, 00:38 UTC). Zmianę wprowadzono, gdy zwrot z 22.12 był już znany, ale bez liczenia strat modeli. Prognoza na 22.12 zostaje w pliku, tylko nie wchodzi do testu głównego.
- 24.12.2026: uruchamianie. Gęstszy harmonogram nie wystarczył: przez dobę GitHub uruchomił tylko 2 zaplanowane przebiegi (06:38 i 21:59 UTC), oba poza oknem. Prognozy ma uruchamiać budzik spoza GitHuba przez API (`src/live/budzik_google.gs`, ok. 00:30 i 01:30 UTC), a harmonogram GitHuba i uruchomienie ręczne zostają jako zapas. Reguła ważności i modele bez zmian.
- 24.12.2026: **jedna ocena główna.** Test główny liczymy raz, po 31.05.2027. Wcześniejsze podglądy (`src.live.evaluate`) służą kontroli technicznej, są opisowe i nie mogą skrócić, wydłużyć ani zmienić testu. Sprawdziliśmy wariant z prawem do zaglądania (sekwencje ufności, Choe i Ramdas, 2024) i odrzuciliśmy go: w symulacji wykrywa efekt historyczny w 5% przypadków.
- 24.12.2026: **moc testu w liczbach** (bootstrap blokowy na stratach z 2024–2026, 160 dni): 28% dla efektu historycznego (−2,1%), 8% dla efektu o połowę mniejszego, 1% fałszywych alarmów. Szansa, że sam znak będzie zgodny z H8: 83% dla efektu historycznego, 65% dla połowy, 44% bez efektu. Do 80% mocy przy efekcie historycznym trzeba ponad 1000 dni.
- 24.12.2026: **kotwica czasu.** Hash łańcucha prognoz (codziennie) i hash tego pliku (po każdej zmianie) są wysyłane do OpenTimestamps i trafiają do blockchaina Bitcoina (`src/live/anchor.py`, dowody w `reports/live/ots/`). Prognozy do 24.12 obejmuje pierwszy dowód z kolejnego przebiegu, bo hash łańcucha zawiera wszystkie wcześniejsze wpisy.
- 24.12.2026: **nowe źródło CDD.** Ostatnie CDD w pliku z BigQuery jest z 02.12.2026, więc zgodnie z regułą z pkt 4 wypadło ono z indeksu wielorybów, a prognozy na 22–24.12 powstały bez niego. Od kolejnej prognozy dni po ostatnim odświeżeniu BigQuery uzupełnia darmowe API bitcoin-data.com (`src/market/bgeometrics.py`). Na 1437 wspólnych dniach mediana różnicy wynosi 0%, a korelacja logarytmów 0,97 po odrzuceniu dni niekompletnych. Udział monet długoterminowych posiadaczy nadal nie ma źródła na żywo. Zmiana dotyczy danych, nie modelu; wcześniejsze prognozy zostają bez zmian.
- 24.12.2026: **cztery modele dodatkowe** (`src/live/competitors.py`), tylko horyzont 1 dnia: „Same opcje (skalibrowane)”, „HAR+ (świece 5 min) + rynek”, „HAR+ (świece 5 min) + rynek, ogon zależny od nastrojów” oraz „HAR + rynek, ogon zależny od CDD i opcji”. Powód: na danych historycznych same opcje dorównują H8, a świece 5-minutowe poprawiają model bazowy. Ostatni model historycznie nie daje zysku (+0,1% po ETF-ach) i służy jako kontrola: sprawdza, czy sam wiek monet i opcje wystarczą bez pozostałych miar. To analizy dodatkowe z pkt 6. Test główny, jego modele i okres się nie zmieniają. Decyzję podjęto przed policzeniem jakiejkolwiek straty na żywo. Błąd w tych modelach nie blokuje prognoz głównych.
- 30.12.2026: **naprawa premii Coinbase.** Premia liczy się z cen godzinowych Coinbase i Binance, a Actions nie odświeżało cen Binance: kończyły się na 20.12.2026, bez komunikatu o błędzie. Zgodnie z regułą brakujących danych miara wypadła z indeksu instytucji i prognozy od 25.12 do wdrożenia poprawki powstały bez niej; zostają bez zmian. Od pierwszej prognozy po wypchnięciu poprawki godziny po ostatniej zapisanej dopisuje publiczne API Binance (`src/market/price_hourly.py`, krok w `src/live/ci_update.py`). Druga zmiana: miesiąc cen Coinbase pobrany przed jego końcem jest po zamknięciu dociągany (`src/market/coinbase_premium.py`); bez tego od 1 stycznia brakowałoby końcówki grudnia. Starsza historia się nie zmienia, poza dniem 19.12.2026, który był zapisany bez dwóch godzin. Zmiana dotyczy danych, nie modelu. Błąd znaleziono w polu `freshness`, bez liczenia strat modeli na żywo.
- 30.12.2026: **ton postów od 18.12 tylko z Bluesky.** Archiwum Reddita (arctic_shift) ma awarię od 30.12, dlatego od 18.12.2026 `snt_social` liczy się z samego Bluesky, zgodnie ze wzorem na średnią dostępnych źródeł; w dniach 1–17.12 doszły późniejsze posty z Bluesky. Ton kończył się na 17.12 i zgodnie z regułą brakujących danych wypadł z indeksu tłumu. Wraca od pierwszej prognozy po wypchnięciu plików (dane do 29.12), a wcześniejsze prognozy zostają bez zmian. Zmiana dotyczy danych, nie modelu.
