# Od surowych danych do wyniku H8

To kontrola jakości istniejącej ścieżki obliczeń; nie dodaje hipotez ani testów do rejestru.
Termin `surowe` oznacza tu pliki w `data/raw`; część zawiera już gotowe dzienne wartości lub agregaty dostawców, a nie surowe transakcje.
Dopiski po niezależnym sprawdzeniu (2026-12-30): kontrola wersji sentymentu, luka `top_pos_ls`, pełnomodelowe testy zatrutej przyszłości (w tym wszystkie końce miesięcy) i kontrola prawdziwych dat publikacji. Są to uzupełnienia kontroli jakości, bez nowych testów H8.

## Zamrożenie danych sentymentu

Cztery pliki pobrano z `btc-live-forecast@a059dc2` do katalogu tymczasowego. Hash zamrożony zgadza się z `sumy_danych.csv`; bieżące kopie w `data/raw` są inne.

| Plik | SHA-256 zamrożony | Bieżący plik: bajty / SHA-12 | W H8 |
|---|---|---|---:|
| `nlp_daily.parquet` | `897d8c5ebc6e0c8b23700b4bca567b8d33b5621a117047ea7f9c422f9857c497` | 232888 B / `e6a7a42ea779` (różny) | nie |
| `nlp_daily_nobots.parquet` | `9a9468d8c282fd26a2eeab4a162eee28b9ae6779751f51bd415d8f033aef4f7d` | 218128 B / `ba5917e8f63a` (różny) | tak |
| `nlp_twitter_daily.parquet` | `74374fa8db77b9089b43644281435a69d2cec802c15248d4e274db10726aa61a` | 411174 B / `01158b42b9ae` (różny) | nie |
| `nlp_twitter_nobots_daily.parquet` | `c717f7a9bfe1fefa8a1263d20d65243d242ab7bf9e640802b5419686afc96eae` | 252251 B / `2e171fc1593e` (różny) | nie |

Dopisek po niezależnym sprawdzeniu:
Zamrożony plik ma 5799 wierszy (217656 B), lokalny 5812 wierszy (218128 B). `snt_social` różni się w 17 / 3242 wspólnych dniach, 2026-12-01–2026-12-17; maksymalna różnica bezwzględna wynosi 0,310355.
Przy niezmienionej specyfikacji modelu zmiana straty H8 wynosi -2.021% na zamrożonej wersji i -2.018% na odświeżonej; różnica to +0.003 pkt proc. To kontrola wersji danych, nie wariant H8 ani nowy test w rejestrze.

## Porównanie dzień po dniu z panelem

Zgodność wymaga tej samej maski braków oraz względnej różnicy < 1e-6 w co najmniej 99,9% wspólnych dni.

| Miara | Poziom startu | Zgodność | Wyjątki |
|---|---|---:|---|
| `price` | dzienna świeca OHLC | tak (100,000% dni; braki zgodne) | brak |
| `log_return` | dzienny close BTC | tak (100,000% dni; braki zgodne) | brak |
| `range_vol` | dzienna świeca high/low | tak (100,000% dni; braki zgodne) | brak |
| `rv` | świece Binance 5m | tak (100,000% dni; braki zgodne) | brak |
| `rv_bv` | świece Binance 5m | tak (100,000% dni; braki zgodne) | brak |
| `dvol_combined` | dzienny close DVOL + dzienna rekonstrukcja z opcji | tak (100,000% dni; braki zgodne) | brak |
| `vix_log` | dzienny VIX dostawcy | tak (100,000% dni; braki zgodne) | brak |
| `total_volume` | dzienny wolumen OHLCV | tak (100,000% dni; braki zgodne) | brak |
| `sp500_ret` | gotowy dzienny zwrot indeksu | tak (100,000% dni; braki zgodne) | brak |
| `dxy_ret` | gotowy dzienny zwrot DXY | tak (100,000% dni; braki zgodne) | brak |
| `us10y` | dzienny odczyt rentowności 10Y | tak (100,000% dni; braki zgodne) | brak |
| `fng_value` | dzienna wartość dostawcy Alternative.me | tak (100,000% dni; braki zgodne) | brak |
| `all_acc_ls` | dzienna agregacja Binance metrics | tak (100,000% dni; braki zgodne) | brak |
| `margin_long_share` | dzienne ostatnie obserwacje API Bitfinex | tak (100,000% dni; braki zgodne) | brak |
| `funding_8h_mean` | dzienny agregat stawek funding Deribit | tak (100,000% dni; braki zgodne) | brak |
| `binance_funding_8h` | dzienna średnia stawek 8h Binance | tak (100,000% dni; braki zgodne) | brak |
| `kimchi_premium_pct` | gotowa dzienna premia Upbit | tak (100,000% dni; braki zgodne) | brak |
| `snt_social` | zamrożona dzienna agregacja wyników klasyfikatora | tak (100,000% dni; braki zgodne) | brak |
| `ex_netflow_btc` | dzienny agregat napływu/odpływu dostawcy | tak (100,000% dni; braki zgodne) | brak |
| `cdd` | dzienny wynik BigQuery; końcówka z dziennego API BGeometrics | tak (100,000% dni; braki zgodne) | brak |
| `lth_spent_share` | gotowy dzienny stosunek z BigQuery | tak (100,000% dni; braki zgodne) | brak |
| `top_pos_ls` | dzienna agregacja Binance metrics | tak (100,000% dni; braki zgodne) | brak |
| `coinbase_premium_pct` | wspólne świece Coinbase/Binance 1h | tak (100,000% dni; braki zgodne) | brak |
| `cot_assetmgr_net_pct` | tygodniowy raport CFTC rozłożony na dni dostępności | tak (100,000% dni; braki zgodne) | brak |
| `gbtc_premium_pct` | dzienna cena GBTC i zapisane składniki NAV | tak (100,000% dni; braki zgodne) | brak |
| `etf_flow_total_musd` | gotowy dzienny agregat netto przepływów ETF | tak (100,000% dni; braki zgodne) | brak |
| `skew_25d` | gotowy dzienny wynik z transakcji opcyjnych | tak (100,000% dni; braki zgodne) | brak |
| `pc_ratio_log` | dzienny wolumen put/call z transakcji opcyjnych | tak (100,000% dni; braki zgodne) | brak |

Indeksy warstw i rozbieżności:

- `tlum`: zgodny, 100.000% dni zgodnych, 0 różnic maski braków.
- `wieloryby`: zgodny, 100.000% dni zgodnych, 0 różnic maski braków.
- `instytucje`: zgodny, 100.000% dni zgodnych, 0 różnic maski braków.
- `div_rozrzut`: zgodny, 100.000% dni zgodnych, 0 różnic maski braków.
- `div_tlum_wieloryby`: zgodny, 100.000% dni zgodnych, 0 różnic maski braków.
- `div_tlum_instytucje`: zgodny, 100.000% dni zgodnych, 0 różnic maski braków.
- `div_wieloryby_instytucje`: zgodny, 100.000% dni zgodnych, 0 różnic maski braków.

## Odtworzenie H8

Własny kod: 1076 dni, 2024-01-11–2026-12-21, zmiana łącznej znormalizowanej straty FZ0 **-2.021%**.
Porównanie z zapisanym H8: różnica wyniku -0.0015 pkt proc.; dni zgodne: 1076 / 1076; limit ±0,05 pkt proc. spełniony.

Maksymalne bezwzględne różnice prognoz względem zapisanego pliku:

- `baseline_sigma`: 6,750156e-14
- `baseline_VaR0.01`: 2,0605739e-13
- `baseline_VaR0.025`: 1,0658141e-13
- `baseline_VaR0.05`: 8,5265128e-14
- `baseline_ES0.01`: 3,6948222e-13
- `baseline_ES0.025`: 2,344791e-13
- `baseline_ES0.05`: 1,7053026e-13
- `h8_sigma`: 3,1974423e-14
- `h8_VaR0.01`: 2,3803182e-13
- `h8_VaR0.025`: 1,4566126e-13
- `h8_VaR0.05`: 1,9184654e-13
- `h8_ES0.01`: 3,9435122e-13
- `h8_ES0.025`: 1,9895197e-13
- `h8_ES0.05`: 2,9665159e-13

## Luka `top_pos_ls` w źródłach

Od 2021-12-31 do 2022-12-13 brakuje 315 z 348 dni; wartość jest dostępna w 33 dniach. W oknie po ETF-ach 2024-01-11–2026-12-21 braki panelu przypadają na: 2026-12-20, 2026-12-21.
W plikach metryk Binance open interest jest we wszystkich 348 / 348 dniach tego okresu, ale `top_pos_ls` tylko w 33. Luka jest po stronie Binance: pola największych traderów w 294 dniach są nadal puste, a 21 dni giełda uzupełniła 2026-12-22, już po naszym pobraniu. Panel zostaje przy wcześniejszej wersji. Na nowych plikach H8 wynosi -1.891% zamiast -2.021%; same poprawki istniejących dni dają -2.021%, więc różnicę robią dni uzupełnione, które wchodzą do danych uczących (`src/risk/binance_versions.py`).

## Zatruta przyszłość

Dwanaście losowych dat (ziarno 20261230): po zatruciu danych po T własny kod zachował identyczną prognozę dla 12 / 12 dat, a kod projektu dla 12 / 12.
Kontrole przecieku przez pełny model dla 52 miar i faz: zmiana prognozy wykryta w 41 przypadkach; 2 bez wartości T+1; 11 bez zmiany prognozy.

| Miara | T | Cel | Wynik | Maks. zmiana | Wyjaśnienie braku zmiany |
|---|---|---|---|---:|---|
| `log_return` | 2023-12-30 | 2023-12-31 | detected | 0,021967111 | — |
| `log_return` | 2024-01-11 | 2024-01-12 | detected | 2,6201068 | — |
| `range_vol` | 2023-12-30 | 2023-12-31 | detected | 0,14594703 | — |
| `range_vol` | 2024-01-11 | 2024-01-12 | detected | 0,50746044 | — |
| `rv` | 2023-12-30 | 2023-12-31 | detected | 0,030216039 | — |
| `rv` | 2024-01-11 | 2024-01-12 | detected | 0,19015751 | — |
| `rv_bv` | 2023-12-01 | 2023-12-02 | unchanged | 0 | skok max(rv²−rv_bv², 0) jest obcięty do zera |
| `rv_bv` | 2024-01-14 | 2024-01-15 | unchanged | 0 | skok max(rv²−rv_bv², 0) jest obcięty do zera |
| `dvol_combined` | 2023-12-30 | 2023-12-31 | detected | 0,11774173 | — |
| `dvol_combined` | 2024-01-11 | 2024-01-12 | detected | 0,016002915 | — |
| `vix_log` | 2023-12-30 | 2023-12-31 | unchanged | 0 | wartości w T i T+1 są identyczne |
| `vix_log` | 2024-01-11 | 2024-01-12 | detected | 0,013949442 | — |
| `total_volume` | 2023-12-30 | 2023-12-31 | detected | 0,003116689 | — |
| `total_volume` | 2024-01-11 | 2024-01-12 | detected | 0,010653044 | — |
| `sp500_ret` | 2023-12-30 | 2023-12-31 | unchanged | 0 | wartości w T i T+1 są identyczne |
| `sp500_ret` | 2024-01-11 | 2024-01-12 | detected | 0,028823061 | — |
| `dxy_ret` | 2023-12-30 | 2023-12-31 | unchanged | 0 | wartości w T i T+1 są identyczne |
| `dxy_ret` | 2024-01-11 | 2024-01-12 | detected | 0,023616045 | — |
| `us10y` | 2023-12-30 | 2023-12-31 | unchanged | 0 | wartości w T i T+1 są identyczne |
| `us10y` | 2024-01-11 | 2024-01-12 | detected | 0,02848811 | — |
| `fng_value` | 2023-12-30 | 2023-12-31 | detected | 0,0016327285 | — |
| `fng_value` | 2024-01-11 | 2024-01-12 | detected | 0,022109812 | — |
| `all_acc_ls` | 2023-12-30 | 2023-12-31 | detected | 0,0080161495 | — |
| `all_acc_ls` | 2024-01-11 | 2024-01-12 | detected | 0,037081072 | — |
| `margin_long_share` | 2023-12-30 | 2023-12-31 | detected | 0,00040657916 | — |
| `margin_long_share` | 2024-01-11 | 2024-01-12 | detected | 0,027152944 | — |
| `funding_8h_mean` | 2023-12-30 | 2023-12-31 | detected | 0,0062740097 | — |
| `funding_8h_mean` | 2024-01-11 | 2024-01-12 | detected | 0,011717519 | — |
| `binance_funding_8h` | 2023-12-30 | 2023-12-31 | unchanged | 0 | standaryzacja krocząca obcina oba wyniki do ±4 |
| `binance_funding_8h` | 2024-01-11 | 2024-01-12 | unchanged | 0 | wartości w T i T+1 są identyczne |
| `kimchi_premium_pct` | 2023-12-30 | 2023-12-31 | detected | 0,0072019133 | — |
| `kimchi_premium_pct` | 2024-01-11 | 2024-01-12 | detected | 0,044051291 | — |
| `snt_social` | 2023-12-30 | 2023-12-31 | detected | 0,020832045 | — |
| `snt_social` | 2024-01-11 | 2024-01-12 | detected | 0,0013515879 | — |
| `ex_netflow_btc` | 2023-12-30 | 2023-12-31 | detected | 0,66626882 | — |
| `ex_netflow_btc` | 2024-01-11 | 2024-01-12 | detected | 0,07259138 | — |
| `cdd` | 2023-12-30 | 2023-12-31 | detected | 0,13024397 | — |
| `cdd` | 2024-01-11 | 2024-01-12 | detected | 0,037586839 | — |
| `lth_spent_share` | 2023-12-30 | 2023-12-31 | detected | 0,029286185 | — |
| `lth_spent_share` | 2024-01-11 | 2024-01-12 | detected | 0,10614894 | — |
| `top_pos_ls` | 2022-12-12 | 2022-12-13 | no_future_observation | 0 | miara nie ma wartości w T+1 |
| `top_pos_ls` | 2024-01-11 | 2024-01-12 | detected | 0,07934417 | — |
| `coinbase_premium_pct` | 2023-12-30 | 2023-12-31 | detected | 0,0013016421 | — |
| `coinbase_premium_pct` | 2024-01-11 | 2024-01-12 | detected | 0,058904317 | — |
| `cot_assetmgr_net_pct` | 2023-12-30 | 2023-12-31 | unchanged | 0 | wartości w T i T+1 są identyczne |
| `cot_assetmgr_net_pct` | 2024-01-11 | 2024-01-12 | detected | 0,010590962 | — |
| `gbtc_premium_pct` | 2023-12-27 | 2023-12-28 | detected | 0,0075192143 | — |
| `gbtc_premium_pct` | 2024-01-11 | 2024-01-12 | unchanged | 0 | wartość wyłączona z indeksu po ETF-ach |
| `etf_flow_total_musd` | 2023-12-30 | 2023-12-31 | no_future_observation | 0 | miara nie ma wartości w T+1 |
| `etf_flow_total_musd` | 2024-01-11 | 2024-01-12 | unchanged | 0 | brak z-score: historia miary nie osiąga minimum 120 obserwacji |
| `skew_25d` | 2023-12-30 | 2023-12-31 | detected | 1,1807221e-05 | — |
| `skew_25d` | 2024-01-11 | 2024-01-12 | detected | 0,063580081 | — |
| `pc_ratio_log` | 2023-12-30 | 2023-12-31 | detected | 0,013758024 | — |
| `pc_ratio_log` | 2024-01-11 | 2024-01-12 | detected | 0,07435421 | — |

Końce miesięcy T od 2021-01-31 do 2026-11-30: 71 dat; własny kod identyczny dla 71 / 71, kod projektu dla 71 / 71.
`etf_flow_total_musd` nie ma obserwacji przed ETF-ami; wybrany T dla `top_pos_ls` leży w luce z 2022 r.; `gbtc_premium_pct` po ETF-ach jest celowo wyłączone z indeksu; przy `rv_bv` podstawiona wartość nadal daje skok równy zero po obcięciu `max(rv²−rv_bv², 0)`.

## Daty dostępności

Wariant prawdziwych dat publikacji jest policzony w `data/processed/risk/publication_lags.json`; po ETF-ach daje −2,52%. To osobna kontrola czasu dostępności, nie otwarta kwestia obecnej reprodukcji panelu.

Wynik jest kontrolą jakości, nie nowym dowodem na H8. Nie dodaje wiersza do rejestru testów.
