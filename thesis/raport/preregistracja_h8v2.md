# Prerejestracja H8 w wersji 2 (osobny test w przód)

**Status:** spisana 24–25.12.2026, przed pierwszą prognozą tej wersji na żywo. Znacznikiem czasu jest commit tego pliku w repozytorium prognoz. Dokument `PREREJESTRACJA.md` (H8 w wersji 1), jego modele, test główny i okres oceny **się nie zmieniają**.

## 1. Po co druga wersja

Wersja 1 pomaga tylko po wejściu ETF-ów, a w okresach stresu nastroje szkodzą. Udział starych monet nie ma też źródła odświeżanego codziennie. Wersja 2 odpowiada na te trzy słabości. Jej składniki wybrano **po** obejrzeniu wyników historycznych, więc wynik historyczny jest zbyt optymistyczny i nie jest dowodem. Dowodem mogą być tylko nowe dni.

## 2. Model

Codzienna prognoza VaR i ES dla poziomów 1%, 2,5% i 5% na jeden dzień naprzód, z danych do dnia poprzedniego.

- **Dzień spokojny:** średnia pół na pół z dwóch prognoz:
  - H8 (HAR + rynek + warstwy, ogon zależny od niezgody), w której udział starych monet zastępuje CDD podzielone przez wolumen wyjść z blockchain.com;
  - rozkładu z opcji Deribit, przesuniętego zgodnie z CDD i premią Coinbase (*entropy pooling*, siła poglądu 0,5).
- **Dzień stresu:** średnia pół na pół z HAR + rynek i rozkładu z opcji bez poglądu, czyli model bez nastrojów.
- **Stres:** logarytm DVOL powyżej 80. percentyla własnej wcześniejszej historii.
- **Odniesienie:** ta sama średnia bez nastrojów (HAR + rynek i opcje bez poglądu) we wszystkie dni. Różnica między modelami to wyłącznie wkład nastrojów.
- **Brak danych z opcji dłużej niż 3 dni:** oba modele używają tylko pierwszego składnika.

Pełny zapis reguł jest w `src/live/h8v2.py`. SHA-256 pliku (końce linii LF): `778443523d1a720f67a464736850845393d1da3e1a6683a62f4929dd1f83aa69`.

## 3. Test

- **Porównanie:** „H8 v2 (H8 + opcje, bez nastrojów w stresie)” wobec „H8 v2: odniesienie bez nastrojów”.
- **Miara i test:** jak w wersji 1, czyli łączna strata FZ0 z trzech poziomów i jednostronny test Diebolda-Mariano z błędami HAC, α = 0,05.
- **Okres:** od pierwszej ważnej prognozy wersji 2 zapisanej po commicie tego pliku do **31.12.2028**, czyli ok. dwóch lat. Ważność wpisu jak w `PREREJESTRACJA.md`, pkt 3.
- **Jedna ocena.** Test liczymy raz, po 31.12.2028. Wcześniejsze wyniki, także podany w pracy stan na 31.05.2027, są opisowe i nie zmieniają ani nie skracają testu.
- **Opisowo:** wersja 2 wobec HAR + rynek i wobec wersji 1.

## 4. Czego się spodziewać

Wynik na historii, policzony raz, po spisaniu reguł:

| Okres | Wobec odniesienia | p | Wobec HAR + rynek | p |
|---|---|---|---|---|
| po ETF-ach (11.01.2024 – 12.2026) | −1,68% | 0,009 | −2,38% | 0,005 |
| 2021–2026 | −0,33% | 0,27 | −0,55% | 0,21 |

Wobec wersji 1 poprawa po ETF-ach to −0,36% (p = 0,21), więc nie ma dowodu, że wersja 2 jest lepsza.

**Moc testu** (losowanie bloków z różnic strat po ETF-ach):

| Liczba dni | Efekt jak w historii | Efekt o połowę mniejszy |
|---|---|---|
| 160 | 27% | 7% |
| 365 | 47% | 12% |
| 730 | 72% | 22% |
| 1095 | 86% | 31% |

Wynik nieistotny nie obali więc wersji 2, zwłaszcza jeśli prawdziwy efekt jest mniejszy niż historyczny.

## 5. Zmiany

Dozwolone są tylko poprawki błędów i źródeł danych. Każdą dopisujemy tutaj z datą. Składników, wag i progów nie zmieniamy.

- 24.12.2026, przed pierwszą prognozą na żywo: poprawiono dwa błędy techniczne (łączenie dni stresu oraz dzień bez danych z opcji). Reguły bez zmian. Wyniki historyczne policzono po pierwszej poprawce, a druga ich nie zmieniła.
- 30.12.2026: **naprawa premii Coinbase.** Premia liczy się z cen godzinowych Coinbase i Binance, a Actions nie odświeżało cen Binance: kończyły się na 20.12.2026, bez komunikatu o błędzie. Zgodnie z regułą brakujących danych miara wypadła z indeksu instytucji i prognozy od 25.12 do wdrożenia poprawki powstały bez niej; zostają bez zmian. Od pierwszej prognozy po wypchnięciu poprawki godziny po ostatniej zapisanej dopisuje publiczne API Binance (`src/market/price_hourly.py`, krok w `src/live/ci_update.py`). Druga zmiana: miesiąc cen Coinbase pobrany przed jego końcem jest po zamknięciu dociągany (`src/market/coinbase_premium.py`); bez tego od 1 stycznia brakowałoby końcówki grudnia. Starsza historia się nie zmienia, poza dniem 19.12.2026, który był zapisany bez dwóch godzin. Zmiana dotyczy danych, nie modelu. Błąd znaleziono w polu `freshness`, bez liczenia strat modeli na żywo.
- 30.12.2026: **ton postów od 18.12 tylko z Bluesky.** Archiwum Reddita (arctic_shift) ma awarię od 30.12, dlatego od 18.12.2026 `snt_social` liczy się z samego Bluesky, zgodnie ze wzorem na średnią dostępnych źródeł; w dniach 1–17.12 doszły późniejsze posty z Bluesky. Ton kończył się na 17.12 i zgodnie z regułą brakujących danych wypadł z indeksu tłumu. Wraca od pierwszej prognozy po wypchnięciu plików (dane do 29.12), a wcześniejsze prognozy zostają bez zmian. Zmiana dotyczy danych, nie modelu.
