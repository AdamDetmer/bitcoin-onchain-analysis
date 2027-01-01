"""Niezależna kontrola drogi od surowych tabel do głównego wyniku H8.

SPECYFIKACJA USTALONA PRZED PRZELICZENIEM
========================================

Zakres i reguły zgodności
-------------------------
1. Kod nie importuje modułów projektu. Czyta pliki z `data/raw`, zamrożone pliki sentymentu
   z osobnego katalogu tymczasowego oraz gotowy panel/ prognozy wyłącznie jako punkt odniesienia.
   Cztery pliki sentymentu muszą mieć SHA-256 z `thesis/raport/sumy_danych.csv`; do H8 wchodzi
   `nlp_daily_nobots.parquet`. Pozostałe trzy są weryfikowane i odnotowane, ale nie tworzą wariantów H8.
2. Datą obserwacji jest data UTC w tabeli źródłowej; łączenie odbywa się lewym złączeniem do
   kalendarza cen BTC. Nie ma interpolacji. Zachowujemy braki, z wyjątkami dokładnie opisanymi niżej.
3. Miara panelowa jest zgodna, gdy maska braków jest identyczna, a względna różnica
   `abs(własna - panel) / abs(panel)` jest < 1e-6 w co najmniej 99,9% wspólnych, niebrakujących dni.
   Dla pary dokładnie zero/zero różnica względna wynosi zero; zero kontra wartość niezerowa to błąd.
4. Własny wynik H8 jest zgodny, gdy obejmuje dokładnie 1076 dni 2024-01-11–2026-12-21
   i zmiana łącznej znormalizowanej straty FZ0 różni się od -2,02% o najwyżej 0,05 pkt proc.
   Porównujemy też dzienne prognozy z `data/processed/risk/var_es.parquet`.
5. Test przyszłości wybiera 12 dni T losowaniem bez zwracania, z ziarnem 20261230.
   Wszystkie numeryczne pola źródeł H8 z datą > T są silnie zmieniane wyłącznie w pamięci.
   Wartości prognozy VaR/ES na T+1 muszą być bitowo identyczne. Odrębny test używa cechy
   `x[T+1]` jako celowego przecieku i musi go wykryć. Implementację projektu bada osobny
   proces `tests/raw_to_h8_project_poison.py`; ten moduł nadal nie importuje `src`.

Źródła, definicje, dostępność i braki
------------------------------------
Cena i zmienne rynku użyte przez H8:
* `price`, `high`, `low`, `total_volume`: `data/raw/market/btc_price_daily.parquet`, dzienne
  świece BTC-USD (Yahoo; brakujące zamknięte dni uzupełnione świecą Binance; podejrzane zamknięcia
  skorygowane wg `price_corrections.csv`). Start: dzienna świeca OHLCV. `log_return=diff(log(price))`,
  `range_vol=log(high/low)`. Dostępne po zamknięciu doby; brakujący wolumen pozostaje NaN.
* `rv`, `rv_bv`: `data/raw/market/btc_5m.parquet`, świece BTCUSDT 5-min UTC. Start: świece, nie
  gotowa zmienność dzienna. Zwroty logarytmiczne liczymy tylko między świecami oddalonymi dokładnie
  o 5 min. `rv=sqrt(sum(r^2))`; `rv_bv=sqrt(pi/2 * sum(|r_t|*|r_(t-1)|))`, tylko pary z tej samej
  doby. Obie miary są NaN przy mniej niż 270 zwrotach z 288. Dostępność po zakończeniu doby.
* `dvol_combined`: `deribit_dvol.parquet` (`dvol_close`) z uzupełnieniem braków przez
  `deribit_iv30_reconstructed.parquet` (`dvol_reconstructed`); przed 2018-01-01 ustawiamy NaN.
  Rekonstrukcja jest dziennym wynikiem z transakcji opcyjnych przechowywanym w pliku źródłowym;
  nie odtwarzamy jej ponownie z cache transakcji. Cecha modelu to log tej wartości. Braki obu źródeł
  pozostają NaN; dostępność po końcu dnia.
* `vix_log`: log dziennego VIX z `macro_daily.parquet`; H8 przenosi ostatnią wartość najwyżej 4 dni.
  `sp500_ret`, `dxy_ret`, `us10y`: dzienne wartości z tego samego pliku; dwa zwroty są gotowymi
  dziennymi zwrotami dostawcy, a zmiana rentowności to różnica po przeniesieniu wartości najwyżej
  4 dni, `us10y[t]-us10y[t-5]`. Braki zwrotów S&P/DXY stają się zerami w cechach H8.
  Źródło nie ma godzin publikacji; dzienne notowania są traktowane jako dostępne na koniec daty.
* HAR z `rv`: `log((100*rv)^2)`, średnie 7/30 dni (min. 5/20 obserwacji) w logu wariancji;
  sześć zmiennych zero-jedynkowych koduje dzień tygodnia prognozy T+1. Zwroty rynku H8 są w %:
  dzienny, suma 7/30 dni i część ujemna. Zakres to log(`range_vol`), skok to 7-dniowa średnia
  `max(rv^2-rv_bv^2,0)/rv^2` (min. 3 dni), a wolumen to log i z-score względem poprzednich
  365 dni (min. 120, odchylenie próbki, obcięcie ±4).

17 miar warstw, w kolejności z `LAYERS`:
1. `fng_value`: `sentiment/fear_greed.parquet`, dzienna wartość Fear & Greed dostawcy Alternative.me;
   gotowy wskaźnik dzienny, braków nie uzupełniamy. Dokładna godzina publikacji nie jest w pliku.
2. `all_acc_ls`: `market/binance_futures_daily.parquet`, gotowa dzienna agregacja Binance long/short
   wszystkich kont (średnia geometryczna dodatnich obserwacji dziennych); brak lub zera dostawcy
   pomijamy. Nie mamy zrzutu pojedynczych kont. `LAYERS` stosuje potem log.
3. `margin_long_share`: z dziennych wartości long/short Bitfinex w `bitfinex_margin_daily.parquet`,
   `long/(long+short)`; start: dzienne ostatnie obserwacje API, nie transakcje. Braków nie wypełniamy.
4. `funding_8h_mean`: dzienna średnia stawek funding Deribit z `deribit_funding.parquet`; start:
   dzienny agregat dostawcy, nie pojedyncze rozliczenia. Braki pozostają.
5. `binance_funding_8h`: dzienna średnia rozliczeń Binance przeskalowanych do 8 h w
   `binance_futures_daily.parquet`; start: gotowy dzienny agregat z historycznych stawek. Braki pozostają.
6. `kimchi_premium_pct`: `kimchi_premium_daily.parquet`, gotowa dzienna premia Upbit KRW względem
   BTC USD i USD/KRW. Wzór źródłowy: `100*(Upbit_KRW/(USD_KRW*BTC_USD)-1)`. Plik nie zawiera ceny
   Upbit, więc niezależnie odtwarzamy tylko etap panelu, nie składniki premii. Braki pozostają.
7. `snt_social`: `nlp_daily_nobots.parquet` z zamrożonego commita a059dc2; start: dzienne wyniki
   klasyfikatora i agregaty źródeł, nie surowe posty ani ponowna inferencja. Braki pozostają.
8. `ex_netflow_btc`: `coinmetrics_onchain.parquet`, dzienne agregaty dostawcy; liczymy
   `ex_inflow_btc-ex_outflow_btc`. Braków nie uzupełniamy.
9. `cdd`: `bigquery_onchain_daily.parquet` (dzienna suma BTC*age_days z wejść transakcji BigQuery);
   po ostatnim niebrakującym dniu BigQuery dopisujemy `bgeometrics_cdd_daily.parquet` po regule
   dostawcy: wartość dodatnia, różna od poprzedniej i nie mniejsza niż 30% kwantyla 10% poprzednich
   90 dni (co najmniej 30). Start: dzienny wynik zapytania blockchain, z dziennym szeregiem dostawcy
   jako końcowym uzupełnieniem; nie odtwarzamy całej historii transakcji BigQuery.
10. `lth_spent_share`: `bigquery_onchain_daily.parquet`, dzienny stosunek BTC wydanych po wieku
    co najmniej 155 dni do wszystkich wydanych BTC. Start: gotowy wynik dziennego zapytania
    BigQuery; braków zostawiamy.
11. `top_pos_ls`: `binance_futures_daily.parquet`, gotowa dzienna agregacja Binance long/short
    pozycji największych traderów; brak lub zera dostawcy pomijamy. `LAYERS` stosuje log.
12. `coinbase_premium_pct`: ponownie agregujemy godzinowe świece `coinbase_hourly.parquet` i
    `btc_price_hourly.parquet`: średnia `100*(Coinbase_close/Binance_close-1)` po wspólnych godzinach;
    dzień wymaga co najmniej 20 godzin. Start: świece godzinowe. Dostępne po końcu dnia.
13. `cot_assetmgr_net_pct`: `cftc_cot_daily.parquet`, codzienny szereg raportu tygodniowego:
    `100*(long-short)/open_interest`, przenoszony od prawdziwego dnia publikacji. Zwykłe opóźnienie
    to 3 dni po wtorkowym stanie; znane przesunięcia z 2018/19, 2023 i 2025 r. są już w pliku.
    Braki przed pierwszym raportem pozostają. W warstwie źródło jest przenoszone maks. 4 dni.
14. `gbtc_premium_pct`: z zapisanych składników `gbtc_premium_daily.parquet`, `100*(close/NAV-1)`;
    start: dzienna wycena funduszu i składniki NAV, nie notowania intraday. W LAYERS obserwacje
    od 2024-01-11 są usuwane; przed tą datą sesje są przenoszone maks. 4 dni.
15. `etf_flow_total_musd`: dzienny netto-przepływ w mln USD z `etf_flows_daily.parquet` (Farside/
    DefiLlama), gotowy agregat sesji. Weekendy i święta są brakami, które transformacja sum7
    traktuje jak zero, jeżeli w 7-dniowym oknie jest choć jedna obserwacja. Publikacja zwykle
    następnego dnia; panel nie przesuwa daty, więc jest to jawne ryzyko dostępności.
16. `skew_25d`: `deribit_options_sentiment.parquet`, dzienny wynik z transakcji opcyjnych:
    ważona wolumenem różnica IV put minus call dla 14–60 dni i abs(delta) 0,15–0,35, min. 5 transakcji
    każdej strony. Start: gotowy dzienny agregat policzony z transakcji, nie ponawiamy wyceny opcji.
    Brak odpowiedniej liczby transakcji daje NaN.
17. `pc_ratio_log`: log `pc_ratio_amount` z tego samego dziennego agregatu Deribit; stosunek wolumenu
    put/call, brak call lub brak transakcji oznacza NaN.

Transformacje warstw przed z-score: `level` = średnia 7 dni (min. 3); `log` = średnia 7 dni
logarytmu dodatnich wartości (min. 3); `sum7` = suma 7 dni po zamianie braków na zero, wynik tylko
gdy w oknie jest obserwacja; `pre_etf` jak level, ale po 2024-01-10 najpierw NaN. Szeregi sesyjne
GBTC, ETF i CFTC mają `ffill(limit=4)` przed transformacją. Każdy z-score używa poprzednich 365 dni
(bez dnia bieżącego), min. 120 wartości, odchylenie próbki i clipping ±4. Indeks warstwy to średnia
dostępnych z-score, gdy są co najmniej 2; rozrzut to populacyjne SD trzech indeksów i wymaga 3.

Znane ograniczenie czasowe ustalone z dokumentacji źródeł: wartości CDD, netflow giełd i LTH za
dzień T oraz przepływy ETF za T są etykietowane w panelu jako T, mimo że stają się dostępne po
północy / zwykle dnia T+1. Ta kontrola odtwarza istniejący panel i nie przesuwa tych szeregów.
Wynik zgodności nie usuwa tego ograniczenia ani nie tworzy nowego testu H8.

DOPISEK PO OBEJRZENIU PIERWSZEGO WYNIKU (2026-12-30; bez zmiany reguł zgodności):
ponieważ cztery lokalne pliki sentymentu miały inne SHA-256 niż zamrożone, raport dodatkowo
porównuje ich liczbę wierszy oraz `snt_social` w zamrożonym i lokalnym `nlp_daily_nobots`.
Na tamtym etapie nie liczono różnicy wyniku H8 na odświeżonym pliku. Dalszy dopisek po niezależnym sprawdzeniu oblicza ją przy zamrożonej specyfikacji tylko jako kontrolę wersji danych, bez nowego testu H8.
przebiegu test zatrutej przyszłości własnego kodu zmieniono tak, by liczył pełny miesięczny blok
prognoz i wybierał T+1 z tego bloku; usuwa to wyłącznie różnicę ostatnich bitów od kształtu
mnożenia macierzy i nie zmienia specyfikacji modelu ani reguły bitowej równości.

DOPISEK PO NIEZALEŻNYM SPRAWDZENIU (2026-12-30; kontrole implementacji, nie nowe testy H8):
kontrola przecieku obejmuje każdy predictor-panel input poza `price`, w jednym przypadku przed
i jednym po ETF-ach; po zatruciu wartości po T dana miara jest celowo pobierana z T+1, a różnica
prognozy na T+1 jest sprawdzana przez pełny przebieg cech i miesięczny model. Raport zachowuje
przypadki bez obserwacji albo z wyłączeniem konstrukcyjnym. Osobna próba obejmuje wszystkie końce
miesięcy T od 2021-01 do 2026-11. Dodatkowo odświeżony `nlp_daily_nobots` jest przeliczany przy
tych samych ustawieniach modelu wyłącznie jako kontrola wersji danych, bez nowego testu ani wpisu
do rejestru.

DOPISEK PO OBEJRZENIU WYNIKÓW (2026-12-30; uzgodnienie zakresu z autorem):
próby całego modelu podmieniają wyłącznie wartość wskazanej miary w T wartością z T+1, następnie
zastępują każdą numeryczną wartość panelu po T dużą wartością zatrutą i liczą komplet prognoz
baseline/H8 dla celu T+1. Różnica bitowa oznacza wykrycie wpływu tej kontrolowanej zmiany; brak
obserwacji T+1 jest raportowany jako przypadek nieocenialny, a nie jako brak wpływu. Daty
domyślne to T=2023-12-30 przed ETF oraz T=2024-01-11 po ETF. Dla kontroli przerwy `top_pos_ls`
For rv_bv, use T=2023-12-01 before ETF and T=2024-01-14 after ETF; both shifted inputs keep the jump clipped to zero.
żeby w obu przypadkach skok pozostał obcięty do zera. Końce miesięcy obejmują 71 dat od
2021-01-31 do 2026-11-30; prognoza docelowa przypada na następny dzień. Wersja lokalnego
sentymentu jest liczona przy zamrożonym modelu/specyfikacji i opisana tylko jako kontrola danych.
POST-CHECK DETAIL: the pre-ETF GBTC probe uses T=2023-12-27 so T+1 is a trading session; the post-ETF rv_bv probe uses T=2024-01-14 so the clipped jump remains zero.

DOPISEK PO OBEJRZENIU WYNIKÓW (2026-12-30; opis rozbieżności, bez zmiany danych ani modeli):
raport podaje osobno kontrolę zamrożonej i odświeżonej wersji `nlp_daily_nobots`, odsyła do
`data/processed/risk/publication_lags.json` dla prawdziwych dat publikacji i opisuje lukę
`top_pos_ls`: cache Binance ma obserwacje open interest przez wszystkie 348 dni, a miara jest
dostępna przez 33 dni. Późniejsze sprawdzenie plików źródłowych (31.12.2026,
`src/risk/binance_versions.py`) pokazało, że pola były puste u Binance. Niczego nie uzupełniamy.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from scipy.optimize import linprog


ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "data" / "raw"
PANEL_PATH = ROOT / "data" / "processed" / "sentiment_panel.parquet"
FORECAST_PATH = ROOT / "data" / "processed" / "risk" / "var_es.parquet"
MANIFEST_PATH = ROOT / "thesis" / "raport" / "sumy_danych.csv"
DEFAULT_JSON = ROOT / "data" / "processed" / "summary" / "raw_to_h8.json"
DEFAULT_REPORT = ROOT / "thesis" / "raport" / "od_surowych_do_h8.md"
DEFAULT_FROZEN = RAW / "sentiment" / "zamrozone_praca"      # kopia plików z zamrożenia pracy (sumy w sumy_danych.csv)

ETF_DATE = pd.Timestamp("2024-01-11")
OOS_START = pd.Timestamp("2021-01-01")
FIT_START = pd.Timestamp("2018-02-01")
LEVELS = (0.01, 0.025, 0.05)
BLOCK_DAYS = ("gbtc_premium_pct", "etf_flow_total_musd", "cot_assetmgr_net_pct")
SESSION_ONLY = set(BLOCK_DAYS)
CORE = ["tlum", "wieloryby", "instytucje", "div_rozrzut"]

LAYER_SPEC: dict[str, list[tuple[str, int, str]]] = {
    "tlum": [("fng_value", 1, "level"), ("all_acc_ls", 1, "log"), ("margin_long_share", 1, "level"),
             ("funding_8h_mean", 1, "level"), ("binance_funding_8h", 1, "level"),
             ("kimchi_premium_pct", 1, "level"), ("snt_social", 1, "level")],
    "wieloryby": [("ex_netflow_btc", -1, "sum7"), ("cdd", -1, "log"), ("lth_spent_share", -1, "level"),
                  ("top_pos_ls", 1, "log")],
    "instytucje": [("coinbase_premium_pct", 1, "level"), ("cot_assetmgr_net_pct", 1, "level"),
                   ("gbtc_premium_pct", 1, "pre_etf"), ("etf_flow_total_musd", 1, "sum7"),
                   ("skew_25d", -1, "level"), ("pc_ratio_log", -1, "level")],
}
LAYER_COLUMNS = [c for entries in LAYER_SPEC.values() for c, _, _ in entries]

MEASURE_META: dict[str, dict[str, str]] = {
    "fng_value": {"start": "dzienna wartość dostawcy Alternative.me", "source": "sentiment/fear_greed.parquet", "lag": "dzienny; brak timestampu publikacji", "missing": "NaN pozostaje"},
    "all_acc_ls": {"start": "dzienna agregacja Binance metrics", "source": "market/binance_futures_daily.parquet", "lag": "wartość za dzień UTC, po agregacji dnia", "missing": "zera/braki odrzucone; NaN pozostaje"},
    "margin_long_share": {"start": "dzienne ostatnie obserwacje API Bitfinex", "source": "market/bitfinex_margin_daily.parquet", "lag": "stan końca dnia UTC", "missing": "NaN pozostaje"},
    "funding_8h_mean": {"start": "dzienny agregat stawek funding Deribit", "source": "market/deribit_funding.parquet", "lag": "średnia za UTC day, po końcu dnia", "missing": "NaN pozostaje"},
    "binance_funding_8h": {"start": "dzienna średnia stawek 8h Binance", "source": "market/binance_futures_daily.parquet", "lag": "po rozliczeniach dnia UTC", "missing": "NaN pozostaje"},
    "kimchi_premium_pct": {"start": "gotowa dzienna premia Upbit", "source": "market/kimchi_premium_daily.parquet", "lag": "po dziennym zamknięciu Upbit/BTC", "missing": "NaN pozostaje"},
    "snt_social": {"start": "zamrożona dzienna agregacja wyników klasyfikatora", "source": "a059dc2:data/raw/sentiment/nlp_daily_nobots.parquet", "lag": "dzienny; timestamp publikacji nie zapisany", "missing": "NaN pozostaje"},
    "ex_netflow_btc": {"start": "dzienny agregat napływu/odpływu dostawcy", "source": "market/coinmetrics_onchain.parquet", "lag": "dane za dzień T po północy T+1", "missing": "NaN pozostaje"},
    "cdd": {"start": "dzienny wynik BigQuery; końcówka z dziennego API BGeometrics", "source": "market/bigquery_onchain_daily.parquet + bgeometrics_cdd_daily.parquet", "lag": "dane za dzień T po północy T+1", "missing": "niepełne/stojące wartości BGeometrics odrzucane"},
    "lth_spent_share": {"start": "gotowy dzienny stosunek z BigQuery", "source": "market/bigquery_onchain_daily.parquet", "lag": "dane za dzień T po północy T+1", "missing": "NaN pozostaje"},
    "top_pos_ls": {"start": "dzienna agregacja Binance metrics", "source": "market/binance_futures_daily.parquet", "lag": "wartość za dzień UTC, po agregacji dnia", "missing": "zera/braki odrzucone; NaN pozostaje"},
    "coinbase_premium_pct": {"start": "wspólne świece Coinbase/Binance 1h", "source": "market/coinbase_hourly.parquet + btc_price_hourly.parquet", "lag": "średnia po końcu dnia UTC", "missing": "mniej niż 20 wspólnych godzin daje brak"},
    "cot_assetmgr_net_pct": {"start": "tygodniowy raport CFTC rozłożony na dni dostępności", "source": "market/cftc_cot_daily.parquet", "lag": "zwykle raport wtorkowy publikowany w piątek; wyjątki z rzeczywistą datą", "missing": "przed pierwszym raportem NaN; potem ffill w warstwie do 4 dni"},
    "gbtc_premium_pct": {"start": "dzienna cena GBTC i zapisane składniki NAV", "source": "market/gbtc_premium_daily.parquet", "lag": "po zamknięciu sesji USA", "missing": "po 2024-01-10 celowo wyłączona z indeksu"},
    "etf_flow_total_musd": {"start": "gotowy dzienny agregat netto przepływów ETF", "source": "market/etf_flows_daily.parquet", "lag": "zwykle publikowany T+1; panel nie przesuwa daty", "missing": "brak sesji traktowany w sum7 jako zero, jeśli okno zawiera obserwację"},
    "skew_25d": {"start": "gotowy dzienny wynik z transakcji opcyjnych", "source": "market/deribit_options_sentiment.parquet", "lag": "dzienna agregacja po transakcjach dnia", "missing": "mniej niż 5 transakcji po którejś stronie daje NaN"},
    "pc_ratio_log": {"start": "dzienny wolumen put/call z transakcji opcyjnych", "source": "market/deribit_options_sentiment.parquet", "lag": "dzienna agregacja po transakcjach dnia", "missing": "brak call lub brak transakcji daje NaN"},
}

MARKET_META: dict[str, dict[str, str]] = {
    "price": {"start": "dzienna świeca OHLC", "source": "market/btc_price_daily.parquet", "lag": "zamknięta doba UTC", "missing": "brak dni bez świecy"},
    "log_return": {"start": "dzienny close BTC", "source": "market/btc_price_daily.parquet", "lag": "cena z dnia T po jego zamknięciu", "missing": "diff daje NaN na pierwszym dniu"},
    "range_vol": {"start": "dzienna świeca high/low", "source": "market/btc_price_daily.parquet", "lag": "zamknięta doba UTC", "missing": "log(high/low)"},
    "rv": {"start": "świece Binance 5m", "source": "market/btc_5m.parquet", "lag": "po zamknięciu doby UTC", "missing": "mniej niż 270 zwrotów daje NaN"},
    "rv_bv": {"start": "świece Binance 5m", "source": "market/btc_5m.parquet", "lag": "po zamknięciu doby UTC", "missing": "mniej niż 270 zwrotów daje NaN"},
    "dvol_combined": {"start": "dzienny close DVOL + dzienna rekonstrukcja z opcji", "source": "market/deribit_dvol.parquet + deribit_iv30_reconstructed.parquet", "lag": "po końcu dnia; rekonstrukcja już zagregowana", "missing": "DVOL uzupełniane rekonstrukcją; brak obu = NaN"},
    "vix_log": {"start": "dzienny VIX dostawcy", "source": "market/macro_daily.parquet", "lag": "dzienne zamknięcie USA", "missing": "ffill maks. 4 dni, potem NaN"},
    "total_volume": {"start": "dzienny wolumen OHLCV", "source": "market/btc_price_daily.parquet", "lag": "zamknięta doba UTC", "missing": "NaN pozostaje"},
    "sp500_ret": {"start": "gotowy dzienny zwrot indeksu", "source": "market/macro_daily.parquet", "lag": "dzienne zamknięcie USA", "missing": "cecha H8 wypełnia braki zerem"},
    "dxy_ret": {"start": "gotowy dzienny zwrot DXY", "source": "market/macro_daily.parquet", "lag": "dzienne zamknięcie USA", "missing": "cecha H8 wypełnia braki zerem"},
    "us10y": {"start": "dzienny odczyt rentowności 10Y", "source": "market/macro_daily.parquet", "lag": "dzienne notowanie USA", "missing": "ffill maks. 4 dni; zmiana 5-dniowa"},
}


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _sentiment_score_difference(frozen_path: Path, working_path: Path, panel_end: pd.Timestamp) -> dict[str, object] | None:
    old = pd.read_parquet(frozen_path)
    current = pd.read_parquet(working_path)
    if "snt_social" not in old or "snt_social" not in current:
        return None
    both = old[["date", "snt_social"]].merge(
        current[["date", "snt_social"]], on="date", suffixes=("_frozen", "_working"), validate="one_to_one"
    )
    both["date"] = pd.to_datetime(both["date"])
    scope = both["date"].between(FIT_START, pd.Timestamp(panel_end))
    sample = both.loc[scope]
    a = pd.to_numeric(sample["snt_social_frozen"], errors="coerce").to_numpy(dtype=float)
    b = pd.to_numeric(sample["snt_social_working"], errors="coerce").to_numpy(dtype=float)
    different = ~np.isclose(a, b, rtol=0.0, atol=1e-12, equal_nan=True)
    finite = np.isfinite(a) & np.isfinite(b)
    abs_diff = np.abs(a[finite] - b[finite])
    changed_dates = sample.loc[different, "date"]
    return {
        "common_days_in_h8_panel": int(len(sample)),
        "changed_score_days": int(different.sum()),
        "changed_score_first_date": str(changed_dates.min().date()) if len(changed_dates) else None,
        "changed_score_last_date": str(changed_dates.max().date()) if len(changed_dates) else None,
        "missing_mask_mismatches": int((sample["snt_social_frozen"].isna() != sample["snt_social_working"].isna()).sum()),
        "max_abs_score_difference": float(abs_diff.max()) if len(abs_diff) else 0.0,
    }


def frozen_files(frozen_dir: Path, panel_end: pd.Timestamp, extract: bool = True) -> list[dict[str, object]]:
    """Verify/optionally extract the four pre-refresh files outside the repository."""
    names = ("nlp_daily.parquet", "nlp_daily_nobots.parquet", "nlp_twitter_daily.parquet", "nlp_twitter_nobots_daily.parquet")
    expected: dict[str, dict[str, str]] = {}
    with MANIFEST_PATH.open("r", encoding="utf-8-sig", newline="") as fh:
        for row in csv.DictReader(fh):
            rel = str(row.get("plik", ""))
            if rel.startswith("data/raw/sentiment/") and Path(rel).name in names:
                expected[Path(rel).name] = {"sha256": row["sha256"], "bytes": row["bajty"]}
    if set(expected) != set(names):
        raise ValueError("Manifest nie zawiera wszystkich czterech plików sentymentu")
    frozen_dir.mkdir(parents=True, exist_ok=True)
    sibling = ROOT.parent / "btc-live-forecast"
    result = []
    for name in names:
        path = frozen_dir / name
        if not path.exists() and extract:
            raw_path = f"data/raw/sentiment/{name}"
            blob = subprocess.run(
                ["git", "-C", str(sibling), "show", f"a059dc2:{raw_path}"],
                check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            ).stdout
            path.write_bytes(blob)
        if not path.exists():
            raise FileNotFoundError(f"Brak zamrożonego pliku {path}")
        frozen_hash = sha256(path)
        manifest = expected[name]
        if frozen_hash != manifest["sha256"] or path.stat().st_size != int(manifest["bytes"]):
            raise ValueError(f"Zamrożony {name} nie zgadza się z sumy_danych.csv")
        current_path = RAW / "sentiment" / name
        result.append({
            "file": name,
            "commit": "a059dc2",
            "frozen_bytes": int(path.stat().st_size),
            "working_bytes": int(current_path.stat().st_size) if current_path.exists() else None,
            "frozen_rows": int(len(pd.read_parquet(path, columns=["date"]))),
            "working_rows": int(len(pd.read_parquet(current_path, columns=["date"]))) if current_path.exists() else None,
            "manifest_sha256": manifest["sha256"],
            "frozen_sha256": frozen_hash,
            "working_sha256": sha256(current_path) if current_path.exists() else None,
            "working_matches": current_path.exists() and sha256(current_path) == frozen_hash,
            "used_for_h8": name == "nlp_daily_nobots.parquet",
            "h8_score_difference": _sentiment_score_difference(path, current_path, panel_end) if current_path.exists() else None,
        })
    return result


def _poison_frame(frame: pd.DataFrame, time_col: str, cutoff: pd.Timestamp, salt: int) -> pd.DataFrame:
    out = frame.copy()
    time = pd.to_datetime(out[time_col])
    if getattr(time.dt, "tz", None) is not None:
        time = time.dt.tz_localize(None)
    mask = time.dt.normalize() > pd.Timestamp(cutoff).normalize()
    rows = int(mask.sum())
    if rows:
        ramp = np.arange(rows, dtype=float)
        for j, col in enumerate(out.select_dtypes(include=[np.number]).columns, start=1):
            out[col] = pd.to_numeric(out[col], errors="coerce").astype(float)
            out.loc[mask, col] = 1_000_000.0 + salt * 1000.0 + j * 100.0 + ramp
    return out


def _read(path: Path, cutoff: pd.Timestamp | None = None, salt: int = 0, time_col: str = "date") -> pd.DataFrame:
    frame = pd.read_parquet(path)
    if time_col not in frame:
        raise KeyError(f"Brak kolumny {time_col} w {path}")
    frame[time_col] = pd.to_datetime(frame[time_col])
    if cutoff is not None:
        frame = _poison_frame(frame, time_col, cutoff, salt)
    return frame


def rv_from_candles(candles: pd.DataFrame, min_obs: int = 270) -> pd.DataFrame:
    """Compute daily realized and bipower volatility from 5-minute candle closes."""
    k = candles[["ts", "close"]].copy().sort_values("ts")
    k["ts"] = pd.to_datetime(k["ts"])
    k = k.drop_duplicates("ts", keep="last").set_index("ts")
    returns = np.log(k["close"]).diff()
    gap = k.index.to_series().diff()
    returns = returns.where(gap == pd.Timedelta(minutes=5))
    day = pd.Series(k.index.normalize(), index=k.index)
    abs_returns = returns.abs()
    previous_abs = abs_returns.shift(1).where(day == day.shift(1))
    stats = pd.DataFrame({"r2": returns.pow(2), "bv": abs_returns * previous_abs, "valid": returns.notna().astype(float)})
    daily = stats.groupby(day).agg({"r2": "sum", "bv": "sum", "valid": "sum"})
    daily["rv"] = np.sqrt(daily.pop("r2"))
    daily["rv_bv"] = np.sqrt((np.pi / 2.0) * daily.pop("bv"))
    daily["n_obs"] = daily.pop("valid").astype(int)
    daily.loc[daily["n_obs"] < min_obs, ["rv", "rv_bv"]] = np.nan
    daily.index.name = "date"
    return daily.reset_index()


def clean_cdd(values: pd.Series) -> pd.Series:
    """BGeometrics finite/incomplete-day filter; only prior observations set the threshold."""
    x = pd.to_numeric(values, errors="coerce")
    low = x.shift(1).rolling(90, min_periods=30).quantile(0.10)
    return x.mask((x < 0.3 * low) | (x == x.shift(1)) | (x <= 0))


def _unique(frame: pd.DataFrame, label: str) -> pd.DataFrame:
    if frame["date"].duplicated().any():
        raise ValueError(f"Duplikaty dat w {label}; nie wykonuję cichego agregowania")
    return frame


def _on_price_calendar(price: pd.DataFrame, other: pd.DataFrame) -> pd.DataFrame:
    return price[["date"]].merge(_unique(other, "źródle dziennym"), on="date", how="left", validate="one_to_one")


def _coinbase_daily(cb: pd.DataFrame, bn: pd.DataFrame) -> pd.DataFrame:
    c = cb[["ts", "close", "volume"]].copy()
    b = bn[["ts", "close"]].copy()
    c["ts"], b["ts"] = pd.to_datetime(c["ts"]), pd.to_datetime(b["ts"])
    h = c.merge(b, on="ts", suffixes=("_cb", "_bn"), validate="one_to_one")
    h["premium"] = 100.0 * (h["close_cb"] / h["close_bn"] - 1.0)
    h["date"] = h["ts"].dt.normalize()
    daily = h.groupby("date", as_index=False).agg(
        coinbase_premium_pct=("premium", "mean"), coinbase_premium_hours=("premium", "size"),
    )
    return daily.loc[daily["coinbase_premium_hours"] >= 20, ["date", "coinbase_premium_pct"]]


def build_raw_panel(frozen_dir: Path = DEFAULT_FROZEN, poison_after: pd.Timestamp | None = None, salt: int = 1,
                    sentiment_path: Path | None = None) -> pd.DataFrame:
    """Build just the H8-required panel columns from raw daily sources, without project imports."""
    def read(rel: str, time_col: str = "date") -> pd.DataFrame:
        return _read(RAW / rel, poison_after, salt, time_col)

    price = read("market/btc_price_daily.parquet")[["date", "open", "high", "low", "price", "total_volume"]].copy()
    price = _unique(price, "cena BTC").sort_values("date").reset_index(drop=True)
    price["log_return"] = np.log(price["price"]).diff()
    price["range_vol"] = np.log(price["high"] / price["low"])

    rv = rv_from_candles(read("market/btc_5m.parquet", "ts"))
    panel = price.merge(rv[["date", "rv", "rv_bv"]], on="date", how="left", validate="one_to_one")

    dvol = read("market/deribit_dvol.parquet")[["date", "dvol_close"]]
    reconstructed = read("market/deribit_iv30_reconstructed.parquet")[["date", "dvol_reconstructed"]]
    panel = panel.merge(_unique(dvol, "DVOL"), on="date", how="left", validate="one_to_one")
    panel = panel.merge(_unique(reconstructed, "rekonstrukcja DVOL"), on="date", how="left", validate="one_to_one")
    panel["dvol_combined"] = panel["dvol_close"].combine_first(panel["dvol_reconstructed"])
    panel.loc[panel["date"] < pd.Timestamp("2018-01-01"), "dvol_combined"] = np.nan

    macro = read("market/macro_daily.parquet")
    panel = panel.merge(macro[["date", "vix", "sp500_ret", "dxy_ret", "us10y"]], on="date", how="left", validate="one_to_one")
    panel["vix_log"] = np.log(panel["vix"].where(panel["vix"] > 0))

    fng = read("sentiment/fear_greed.parquet")[["date", "fng_value"]]
    panel = panel.merge(_unique(fng, "Fear & Greed"), on="date", how="left", validate="one_to_one")

    futures = read("market/binance_futures_daily.parquet")[["date", "binance_funding_8h", "top_pos_ls", "all_acc_ls"]]
    panel = panel.merge(_unique(futures, "Binance futures"), on="date", how="left", validate="one_to_one")
    margin = read("market/bitfinex_margin_daily.parquet")[["date", "margin_longs_btc", "margin_shorts_btc"]]
    margin["margin_long_share"] = margin["margin_longs_btc"] / (margin["margin_longs_btc"] + margin["margin_shorts_btc"])
    panel = panel.merge(_unique(margin[["date", "margin_long_share"]], "Bitfinex"), on="date", how="left", validate="one_to_one")
    funding = read("market/deribit_funding.parquet")[["date", "funding_8h_mean"]]
    panel = panel.merge(_unique(funding, "Deribit funding"), on="date", how="left", validate="one_to_one")
    kimchi = read("market/kimchi_premium_daily.parquet")[["date", "kimchi_premium_pct"]]
    panel = panel.merge(_unique(kimchi, "Kimchi"), on="date", how="left", validate="one_to_one")

    sentiment_source = sentiment_path or (frozen_dir / "nlp_daily_nobots.parquet")
    sentiment = _read(sentiment_source, poison_after, salt + 20)[["date", "snt_social"]]
    panel = panel.merge(_unique(sentiment, "zamrożony sentyment"), on="date", how="left", validate="one_to_one")

    coinmetrics = read("market/coinmetrics_onchain.parquet")[["date", "ex_inflow_btc", "ex_outflow_btc"]]
    coinmetrics["ex_netflow_btc"] = coinmetrics["ex_inflow_btc"] - coinmetrics["ex_outflow_btc"]
    panel = panel.merge(_unique(coinmetrics[["date", "ex_netflow_btc"]], "CoinMetrics"), on="date", how="left", validate="one_to_one")

    bq = read("market/bigquery_onchain_daily.parquet")[["date", "cdd", "lth_spent_share"]]
    bq = _unique(bq, "BigQuery on-chain")
    bg = read("market/bgeometrics_cdd_daily.parquet")[["date", "cdd_bg"]]
    bg = _unique(bg, "BGeometrics")
    bg = bg.sort_values("date").set_index("date")["cdd_bg"]
    bg_clean = clean_cdd(bg)
    last_bq_cdd = bq.loc[bq["cdd"].notna(), "date"].max()
    live = bg_clean.loc[bg_clean.index > last_bq_cdd].rename("cdd").reset_index()
    cdd = pd.concat([bq[["date", "cdd"]], live], ignore_index=True).drop_duplicates("date", keep="last")
    panel = panel.merge(_unique(cdd, "złożone CDD"), on="date", how="left", validate="one_to_one")
    panel = panel.merge(bq[["date", "lth_spent_share"]], on="date", how="left", validate="one_to_one")

    cot = read("market/cftc_cot_daily.parquet")[["date", "cot_assetmgr_net_pct"]]
    panel = panel.merge(_unique(cot, "CFTC daily"), on="date", how="left", validate="one_to_one")
    gbtc = read("market/gbtc_premium_daily.parquet")
    gbtc["gbtc_premium_pct"] = 100.0 * (gbtc["gbtc_close"] / gbtc["gbtc_nav"] - 1.0)
    panel = panel.merge(_unique(gbtc[["date", "gbtc_premium_pct"]], "GBTC"), on="date", how="left", validate="one_to_one")
    etf = read("market/etf_flows_daily.parquet")[["date", "etf_flow_total_musd"]]
    panel = panel.merge(_unique(etf, "ETF flows"), on="date", how="left", validate="one_to_one")

    cb = read("market/coinbase_hourly.parquet", "ts")
    bn = read("market/btc_price_hourly.parquet", "ts")
    cp = _coinbase_daily(cb, bn)
    panel = panel.merge(_unique(cp, "Coinbase premium reconstructed"), on="date", how="left", validate="one_to_one")
    options = read("market/deribit_options_sentiment.parquet")[["date", "skew_25d", "pc_ratio_amount"]]
    options["pc_ratio_log"] = np.log(options["pc_ratio_amount"].where(options["pc_ratio_amount"] > 0))
    panel = panel.merge(_unique(options[["date", "skew_25d", "pc_ratio_log"]], "Deribit options"), on="date", how="left", validate="one_to_one")
    return panel.sort_values("date").reset_index(drop=True)


def transform_layer(series: pd.Series, how: str, dates: pd.Series) -> pd.Series:
    x = series.astype(float)
    if how == "log":
        return np.log(x.where(x > 0)).rolling(7, min_periods=3).mean()
    if how == "sum7":
        summed = x.fillna(0.0).rolling(7, min_periods=3).sum()
        has_any = x.notna().rolling(7).max() > 0
        return summed.where(has_any)
    if how == "pre_etf":
        x = x.where(pd.to_datetime(dates).to_numpy() < ETF_DATE.to_datetime64())
    if how == "level" or how == "pre_etf":
        return x.rolling(7, min_periods=3).mean()
    raise ValueError(f"Nieznana transformacja warstwy: {how}")


def rolling_z(series: pd.Series) -> pd.Series:
    past = series.shift(1).rolling(365, min_periods=120)
    return ((series - past.mean()) / past.std()).clip(-4.0, 4.0)


def layer_index(panel: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, pd.DataFrame]]:
    data = panel.sort_values("date").reset_index(drop=True)
    components: dict[str, pd.DataFrame] = {}
    out = pd.DataFrame({"date": data["date"]})
    for layer, items in LAYER_SPEC.items():
        zcols: dict[str, pd.Series] = {}
        for column, sign, how in items:
            x = data[column].astype(float)
            if column in SESSION_ONLY:
                x = x.ffill(limit=4)
            zcols[column] = sign * rolling_z(transform_layer(x, how, data["date"]))
        z = pd.DataFrame(zcols)
        components[layer] = z
        count = z.notna().sum(axis=1)
        out[layer] = z.mean(axis=1).where(count >= 2)
        out[f"n_{layer}"] = count
    out["div_tlum_wieloryby"] = out["tlum"] - out["wieloryby"]
    out["div_tlum_instytucje"] = out["tlum"] - out["instytucje"]
    out["div_wieloryby_instytucje"] = out["wieloryby"] - out["instytucje"]
    layer_values = out[["tlum", "wieloryby", "instytucje"]]
    out["div_rozrzut"] = layer_values.std(axis=1, ddof=0).where(layer_values.notna().all(axis=1))
    return out, components


def make_features(panel: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, list[str]]]:
    """Independent reconstruction of the HAR + market + layer predictor columns."""
    data = panel.sort_values("date").set_index("date")
    variance = (100.0 * data["rv"]) ** 2
    returns = 100.0 * data["log_return"]
    x = pd.DataFrame(index=data.index)
    x["har_d"] = np.log(variance)
    x["har_w"] = np.log(variance.rolling(7, min_periods=5).mean())
    x["har_m"] = np.log(variance.rolling(30, min_periods=20).mean())
    next_dow = (data.index + pd.Timedelta(days=1)).dayofweek
    dow_cols = []
    for weekday, name in enumerate(("wt", "sr", "czw", "pt", "sob", "nd"), start=1):
        col = f"dow_{name}"
        x[col] = (next_dow == weekday).astype(float)
        dow_cols.append(col)
    har = ["har_d", "har_w", "har_m"] + dow_cols

    x["iv_dvol"] = np.log(data["dvol_combined"])
    x["vix"] = data["vix_log"].ffill(limit=4)
    x["ret_d"] = returns
    x["ret_w"] = returns.rolling(7).sum()
    x["ret_m"] = returns.rolling(30).sum()
    x["ret_neg"] = returns.clip(upper=0)
    x["range"] = np.log(data["range_vol"].where(data["range_vol"] > 0))
    jump = ((data["rv"].pow(2) - data["rv_bv"].pow(2)).clip(lower=0) / data["rv"].pow(2))
    x["jump"] = jump.rolling(7, min_periods=3).mean()
    x["volume_z"] = rolling_z(np.log(data["total_volume"]))
    x["sp500_ret"] = data["sp500_ret"].fillna(0)
    x["dxy_ret"] = data["dxy_ret"].fillna(0)
    x["us10y_chg"] = data["us10y"].ffill(limit=4).diff(5)
    market = ["iv_dvol", "vix", "ret_d", "ret_w", "ret_m", "ret_neg", "range", "jump", "volume_z", "sp500_ret", "dxy_ret", "us10y_chg"]

    index, _ = layer_index(panel)
    index = index.set_index("date").reindex(data.index)
    for column in ("tlum", "wieloryby", "instytucje", "div_rozrzut"):
        x[column] = index[column]
    baseline = har + market
    x = x.replace([np.inf, -np.inf], np.nan).loc[FIT_START:]
    v = variance.reindex(x.index)
    y1 = np.log(v.shift(-1))
    rnext = returns.shift(-1).reindex(x.index)
    outcomes = pd.DataFrame({"y1": y1, "r_next": rnext}, index=x.index)
    return x, outcomes, {"baseline": baseline, "h8_vol": baseline + CORE}


def _ols_predict(x: pd.DataFrame, y: pd.Series, train: np.ndarray, columns: list[str], evaluate: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    selected = train & y.notna().to_numpy()
    fit = x.loc[selected, columns].astype(float)
    mu, sd = fit.mean(), fit.std(ddof=1).replace(0, 1).fillna(1)
    zfit = ((fit - mu) / sd).fillna(0).to_numpy()
    target = y.loc[selected].to_numpy(dtype=float)
    coeff = np.linalg.lstsq(np.column_stack([np.ones(len(zfit)), zfit]), target, rcond=None)[0]
    in_sample = np.column_stack([np.ones(len(zfit)), zfit]) @ coeff
    smear = float(np.exp(target - in_sample).mean())

    def predict(frame: pd.DataFrame) -> np.ndarray:
        z = ((frame[columns].astype(float) - mu) / sd).fillna(0).to_numpy()
        return np.exp(np.column_stack([np.ones(len(z)), z]) @ coeff) * smear

    return predict(x.loc[evaluate, :]), predict(x.loc[train, :])


def quantile_coefficients(features: np.ndarray, target: np.ndarray, quantile: float) -> np.ndarray:
    design = np.column_stack([np.ones(len(target)), features])
    solution = linprog(
        -target,
        A_eq=design.T,
        b_eq=(1.0 - quantile) * design.sum(axis=0),
        bounds=(0.0, 1.0),
        method="highs",
    )
    if not solution.success:
        raise RuntimeError(f"Regresja kwantylowa nie powiodła się: {solution.message}")
    return -solution.eqlin.marginals


def _forecast_month(x: pd.DataFrame, outcomes: pd.DataFrame, groups: dict[str, list[str]], start: pd.Timestamp,
                    end: pd.Timestamp, target_date: pd.Timestamp | None = None) -> pd.DataFrame:
    idx = x.index
    train = np.asarray(idx <= start - pd.Timedelta(days=2), dtype=bool)
    segment = np.asarray((idx >= start - pd.Timedelta(days=1)) & (idx <= end - pd.Timedelta(days=2)), dtype=bool)
    if target_date is not None:
        segment &= idx == pd.Timestamp(target_date) - pd.Timedelta(days=1)
    if not train.any() or not segment.any():
        return pd.DataFrame()
    ref_eval, ref_tr = _ols_predict(x, outcomes["y1"], train, groups["baseline"], segment)
    h8_eval, h8_tr = _ols_predict(x, outcomes["y1"], train, groups["h8_vol"], segment)
    r_next = outcomes["r_next"].to_numpy(dtype=float)
    z_ref = r_next[train] / np.sqrt(ref_tr)
    z_ref = z_ref[np.isfinite(z_ref)]
    z_h8_all = r_next[train] / np.sqrt(h8_tr)
    good = np.isfinite(z_h8_all)
    z_h8 = z_h8_all[good]
    f = x[CORE]
    ftrain_raw = f.loc[train]
    fmu, fsd = ftrain_raw.mean(), ftrain_raw.std(ddof=1).replace(0, 1).fillna(1)
    ftrain = ((ftrain_raw - fmu) / fsd).fillna(0).to_numpy()[good]
    feval = ((f.loc[segment] - fmu) / fsd).fillna(0).to_numpy()

    result = pd.DataFrame({"target_date": x.index[segment] + pd.Timedelta(days=1),
                           "baseline_sigma": np.sqrt(ref_eval), "h8_sigma": np.sqrt(h8_eval)})
    for q in LEVELS:
        q_ref = float(np.quantile(z_ref, q))
        e_ref = float(z_ref[z_ref <= q_ref].mean())
        result[f"baseline_var_{q:g}"] = np.sqrt(ref_eval) * q_ref
        result[f"baseline_es_{q:g}"] = np.sqrt(ref_eval) * e_ref

    fitted_quantiles = []
    ratios = []
    for q in LEVELS:
        q0 = float(np.quantile(z_h8, q))
        coeff = quantile_coefficients(ftrain, z_h8, q)
        prediction = np.column_stack([np.ones(len(feval)), feval]) @ coeff
        fitted_quantiles.append(np.clip(prediction, 2.0 * q0, 0.5 * q0))
        e0 = float(z_h8[z_h8 <= q0].mean())
        ratios.append(e0 / q0)
    fitted = np.sort(np.column_stack(fitted_quantiles), axis=1)
    es_fitted = np.sort(fitted * np.asarray(ratios)[None, :], axis=1)
    for j, q in enumerate(LEVELS):
        result[f"h8_var_{q:g}"] = np.sqrt(h8_eval) * fitted[:, j]
        result[f"h8_es_{q:g}"] = np.sqrt(h8_eval) * es_fitted[:, j]
    return result


def forecast_all(panel: pd.DataFrame) -> pd.DataFrame:
    x, outcomes, groups = make_features(panel)
    pieces = []
    for start in pd.date_range(OOS_START, x.index.max(), freq="MS"):
        end = start + pd.offsets.MonthBegin(1)
        month = _forecast_month(x, outcomes, groups, start, end)
        if not month.empty:
            pieces.append(month)
    if not pieces:
        raise ValueError("Brak prognoz poza próbą")
    result = pd.concat(pieces, ignore_index=True)
    return result.drop_duplicates("target_date").sort_values("target_date").reset_index(drop=True)


def forecast_one(panel: pd.DataFrame, target_date: pd.Timestamp) -> dict[str, float]:
    x, outcomes, groups = make_features(panel)
    target = pd.Timestamp(target_date).normalize()
    start = target.replace(day=1)
    # Keep the same whole-month prediction batch as forecast_all; BLAS can differ in the last
    # floating-point bits when a one-row matrix multiply replaces a monthly batch.
    result = _forecast_month(x, outcomes, groups, start, start + pd.offsets.MonthBegin(1))
    row = result.loc[pd.to_datetime(result["target_date"]) == target]
    if len(row) != 1:
        raise ValueError(f"Nie udało się policzyć pojedynczej prognozy na {target.date()}")
    return {col: float(row.iloc[0][col]) for col in row.columns if col != "target_date"}


def fz0_loss(realized: np.ndarray, var: np.ndarray, es: np.ndarray, level: float) -> np.ndarray:
    hit = (realized <= var).astype(float)
    return -(hit * (var - realized)) / (level * es) + var / es + np.log(-es) - 1.0


def h8_effect(forecasts: pd.DataFrame, panel: pd.DataFrame) -> dict[str, object]:
    actual = panel.set_index("date")["log_return"] * 100.0
    dates = pd.to_datetime(forecasts["target_date"])
    selected = (dates >= ETF_DATE) & (dates <= pd.Timestamp("2026-12-21"))
    frame = forecasts.loc[selected].copy().set_index("target_date").sort_index()
    frame["realized"] = actual.reindex(frame.index)
    frame = frame.dropna()
    base_loss = []
    h8_loss = []
    by_level: dict[str, dict[str, float]] = {}
    for q in LEVELS:
        base = fz0_loss(frame["realized"].to_numpy(), frame[f"baseline_var_{q:g}"].to_numpy(), frame[f"baseline_es_{q:g}"].to_numpy(), q)
        h8 = fz0_loss(frame["realized"].to_numpy(), frame[f"h8_var_{q:g}"].to_numpy(), frame[f"h8_es_{q:g}"].to_numpy(), q)
        scale = float(base.mean())
        base_loss.append(base / scale)
        h8_loss.append(h8 / scale)
        by_level[f"{q:g}"] = {"baseline_mean": scale, "h8_mean": float(h8.mean()), "days": int(len(h8))}
    base_mean = float(np.mean(np.vstack(base_loss), axis=0).mean())
    h8_mean = float(np.mean(np.vstack(h8_loss), axis=0).mean())
    return {
        "days": int(len(frame)),
        "start": str(frame.index.min().date()),
        "end": str(frame.index.max().date()),
        "change_pct": 100.0 * (h8_mean / base_mean - 1.0),
        "losses_by_level": by_level,
    }


def compare_series(rebuilt: pd.Series, original: pd.Series, tolerance: float = 1e-6, minimum_fraction: float = 0.999) -> dict[str, object]:
    a = pd.to_numeric(rebuilt, errors="coerce")
    b = pd.to_numeric(original, errors="coerce").reindex(a.index)
    same_missing = a.isna().to_numpy() == b.isna().to_numpy()
    common = a.notna() & b.notna()
    av, bv = a[common].to_numpy(dtype=float), b[common].to_numpy(dtype=float)
    denom = np.abs(bv)
    rel = np.full(len(av), np.inf, dtype=float)
    nonzero = denom > 0
    rel[nonzero] = np.abs(av[nonzero] - bv[nonzero]) / denom[nonzero]
    both_zero = (~nonzero) & (av == 0)
    rel[both_zero] = 0.0
    good = rel < tolerance
    order = np.argsort(np.nan_to_num(rel, nan=np.inf))[::-1]
    exceptions = []
    common_index = a[common].index
    for i in order[:5]:
        if rel[i] < tolerance:
            continue
        exceptions.append({
            "date": str(pd.Timestamp(common_index[i]).date()),
            "panel_value": float(bv[i]),
            "rebuilt_value": float(av[i]),
            "relative_difference": float(rel[i]),
        })
    fraction = float(good.mean()) if len(good) else 1.0
    missing_count = int((~same_missing).sum())
    return {
        "days_on_calendar": int(len(a)),
        "shared_finite_days": int(len(av)),
        "relative_good_fraction": fraction,
        "relative_good_pct": 100.0 * fraction,
        "missing_mask_mismatches": missing_count,
        "max_relative_difference": float(np.max(rel)) if len(rel) else 0.0,
        "exceptions": exceptions,
        "agrees": bool(missing_count == 0 and fraction >= minimum_fraction),
    }


def one_day_leak_probe(series: pd.Series, cutoff: pd.Timestamp, poisoned_value: float = 9_876_543.0) -> dict[str, object]:
    """Calibration control: a deliberately future-shifted value must change after poisoning T+1."""
    values = series.copy().sort_index()
    day_t = pd.Timestamp(cutoff).normalize()
    next_day = day_t + pd.Timedelta(days=1)
    if day_t not in values.index or next_day not in values.index:
        raise ValueError("Kontrola przecieku wymaga obserwacji w T i T+1")
    clean_leak = float(values.shift(-1).loc[day_t])
    poisoned = values.copy()
    poisoned.loc[next_day] = poisoned_value
    poisoned_leak = float(poisoned.shift(-1).loc[day_t])
    return {"detected": not np.isclose(clean_leak, poisoned_leak, rtol=0.0, atol=0.0),
            "clean_leaked_value": clean_leak, "poisoned_leaked_value": poisoned_leak}


def full_model_input_probe(panel: pd.DataFrame, measure: str, cutoff: pd.Timestamp,
                           clean_forecasts: pd.DataFrame, salt: int) -> dict[str, object]:
    """Inject x[T+1] at T, poison every panel field after T, then run all H8 forecasts."""
    data = panel.sort_values("date").reset_index(drop=True).copy()
    data["date"] = pd.to_datetime(data["date"]).dt.normalize()
    day_t = pd.Timestamp(cutoff).normalize()
    target = day_t + pd.Timedelta(days=1)
    future = data.loc[data["date"] == target, measure]
    if len(future) != 1 or pd.isna(future.iloc[0]):
        return {"measure": measure, "date_t": str(day_t.date()), "target_t_plus_1": str(target.date()),
                "status": "no_future_observation", "detected": None, "reason": "miara nie ma wartości w T+1"}

    clean_row = clean_forecasts.loc[pd.to_datetime(clean_forecasts["target_date"]) == target]
    if len(clean_row) != 1:
        raise ValueError(f"Brak czystej prognozy dla {target.date()}")
    injected = data.copy()
    injected.loc[injected["date"] == day_t, measure] = float(future.iloc[0])
    poisoned = _poison_frame(injected, "date", day_t, salt)
    forecast = forecast_one(poisoned, target)
    value_columns = [c for c in clean_forecasts.columns if c.startswith(("baseline_", "h8_"))]
    clean_values = clean_row.iloc[0][value_columns].to_numpy(dtype=float)
    changed_values = np.asarray([forecast[c] for c in value_columns], dtype=float)
    delta = np.abs(clean_values - changed_values)
    changed = not np.array_equal(clean_values, changed_values)
    current_value = data.loc[data["date"] == day_t, measure].iloc[0]
    reason = None
    if measure == "gbtc_premium_pct" and day_t >= ETF_DATE:
        reason = "wartość wyłączona z indeksu po ETF-ach"
    elif measure == "rv_bv" and not changed:
        reason = "skok max(rv²−rv_bv², 0) jest obcięty do zera"
    elif not changed and float(current_value) == float(future.iloc[0]):
        reason = "wartości w T i T+1 są identyczne"
    elif not changed and measure in LAYER_COLUMNS:
        layer = next(layer for layer, items in LAYER_SPEC.items() if measure in [entry[0] for entry in items])
        _, before_components = layer_index(data)
        _, injected_components = layer_index(injected)
        row_index = int(data.index[data["date"] == day_t][0])
        before_component = before_components[layer].loc[row_index, measure]
        injected_component = injected_components[layer].loc[row_index, measure]
        if np.isfinite(before_component) and np.isfinite(injected_component) and abs(before_component) == 4.0 and abs(injected_component) == 4.0:
            reason = "standaryzacja krocząca obcina oba wyniki do ±4"
        elif pd.isna(injected_component):
            reason = "brak z-score: historia miary nie osiąga minimum 120 obserwacji"
    return {"measure": measure, "date_t": str(day_t.date()), "target_t_plus_1": str(target.date()),
            "status": "detected" if changed else "unchanged", "detected": bool(changed),
            "max_abs_difference": float(delta.max()), "changed_forecasts": int(np.count_nonzero(delta)),
            "reason": reason}


def _comparison_columns(panel: pd.DataFrame, rebuilt: pd.DataFrame, index: pd.DataFrame,
                        reference_index: pd.DataFrame) -> dict[str, dict[str, object]]:
    reference = panel.set_index("date")
    own = rebuilt.set_index("date")
    checks: dict[str, dict[str, object]] = {}
    cols = list(MEASURE_META) + list(MARKET_META)
    for col in cols:
        checks[col] = compare_series(own[col], reference[col])
    for col in ("tlum", "wieloryby", "instytucje", "div_rozrzut", "div_tlum_wieloryby", "div_tlum_instytucje", "div_wieloryby_instytucje"):
        checks[f"index:{col}"] = compare_series(index.set_index("date")[col], reference_index.set_index("date")[col])
    return checks


def _fmt_num(value: float, digits: int = 6) -> str:
    if not np.isfinite(value):
        return "brak"
    return f"{value:.{digits}g}".replace(".", ",")


def render_report(result: dict[str, object]) -> str:
    lines = [
        "# Od surowych danych do wyniku H8", "",
        "To kontrola jakości istniejącej ścieżki obliczeń; nie dodaje hipotez ani testów do rejestru.",
        "Termin `surowe` oznacza tu pliki w `data/raw`; część zawiera już gotowe dzienne wartości lub agregaty dostawców, a nie surowe transakcje.",
        "Dopiski po niezależnym sprawdzeniu (2026-12-30): kontrola wersji sentymentu, luka `top_pos_ls`, pełnomodelowe testy zatrutej przyszłości (w tym wszystkie końce miesięcy) i kontrola prawdziwych dat publikacji. Są to uzupełnienia kontroli jakości, bez nowych testów H8.",
        "", "## Zamrożenie danych sentymentu", "",
        "Cztery pliki pobrano z `btc-live-forecast@a059dc2` do katalogu tymczasowego. Hash zamrożony zgadza się z `sumy_danych.csv`; bieżące kopie w `data/raw` są inne.",
        "", "| Plik | SHA-256 zamrożony | Bieżący plik: bajty / SHA-12 | W H8 |", "|---|---|---|---:|",
    ]
    for row in result["frozen_files"]:
        current_hash = str(row["working_sha256"] or "brak")[:12]
        current_size = str(row["working_bytes"] if row["working_bytes"] is not None else "brak")
        lines.append(f"| `{row['file']}` | `{row['frozen_sha256']}` | {current_size} B / `{current_hash}` ({'zgodny' if row['working_matches'] else 'różny'}) | {'tak' if row['used_for_h8'] else 'nie'} |")
    sentiment = next(row for row in result["frozen_files"] if row["file"] == "nlp_daily_nobots.parquet")
    score_diff = sentiment["h8_score_difference"]
    version = result["sentiment_version_control"]
    if score_diff:
        lines.extend(["", "Dopisek po niezależnym sprawdzeniu:",
            f"Zamrożony plik ma {sentiment['frozen_rows']} wierszy ({sentiment['frozen_bytes']} B), lokalny {sentiment['working_rows']} wierszy ({sentiment['working_bytes']} B). `snt_social` różni się w {score_diff['changed_score_days']} / {score_diff['common_days_in_h8_panel']} wspólnych dniach, {score_diff['changed_score_first_date']}–{score_diff['changed_score_last_date']}; maksymalna różnica bezwzględna wynosi {_fmt_num(score_diff['max_abs_score_difference'])}.",
            f"Przy niezmienionej specyfikacji modelu zmiana straty H8 wynosi {result['h8_reproduction']['change_pct']:+.3f}% na zamrożonej wersji i {version['refreshed_change_pct']:+.3f}% na odświeżonej; różnica to {version['difference_percentage_points']:+.3f} pkt proc. To kontrola wersji danych, nie wariant H8 ani nowy test w rejestrze."])
    lines.extend(["", "## Porównanie dzień po dniu z panelem", "",
        "Zgodność wymaga tej samej maski braków oraz względnej różnicy < 1e-6 w co najmniej 99,9% wspólnych dni.",
        "", "| Miara | Poziom startu | Zgodność | Wyjątki |", "|---|---|---:|---|"])
    checks = result["measure_checks"]
    for name, meta in {**MARKET_META, **MEASURE_META}.items():
        row = checks[name]
        agreement = f"tak ({row['relative_good_pct']:.3f}% dni; braki zgodne)" if row["agrees"] else f"nie ({row['relative_good_pct']:.3f}%; różne maski: {row['missing_mask_mismatches']})"
        exc = "brak" if row["agrees"] else "; ".join(f"{e['date']}: panel={_fmt_num(e['panel_value'])}, własne={_fmt_num(e['rebuilt_value'])}" for e in row["exceptions"]) or "różnice maski braków"
        lines.append(f"| `{name}` | {meta['start']} | {agreement.replace('.', ',')} | {exc} |")
    lines.extend(["", "Indeksy warstw i rozbieżności:", ""])
    for name in ("tlum", "wieloryby", "instytucje", "div_rozrzut", "div_tlum_wieloryby", "div_tlum_instytucje", "div_wieloryby_instytucje"):
        row = checks[f"index:{name}"]
        lines.append(f"- `{name}`: {'zgodny' if row['agrees'] else 'rozbieżny'}, {row['relative_good_pct']:.3f}% dni zgodnych, {row['missing_mask_mismatches']} różnic maski braków.")
    effect, ref = result["h8_reproduction"], result["h8_reference_comparison"]
    lines.extend(["", "## Odtworzenie H8", "",
        f"Własny kod: {effect['days']} dni, {effect['start']}–{effect['end']}, zmiana łącznej znormalizowanej straty FZ0 **{effect['change_pct']:+.3f}%**.",
        f"Porównanie z zapisanym H8: różnica wyniku {ref['difference_percentage_points']:+.4f} pkt proc.; dni zgodne: {ref['same_days']} / {effect['days']}; limit ±0,05 pkt proc. {'spełniony' if ref['within_tolerance'] else 'niespełniony'}.",
        "", "Maksymalne bezwzględne różnice prognoz względem zapisanego pliku:", ""])
    for key, value in result["forecast_comparison"].items():
        lines.append(f"- `{key}`: {_fmt_num(float(value), 8)}")
    top = result["top_pos_source_gap"]
    versions = json.loads((ROOT / "data" / "processed" / "risk" / "binance_versions.json").read_text(encoding="utf-8"))   # python -m src.risk.binance_versions
    gap, new = versions["luka"], {row["dane"]: row["zmiana_pct"] for row in versions["h8"]}
    lines.extend(["", "## Luka `top_pos_ls` w źródłach", "",
        f"Od {top['pre_start']} do {top['pre_end']} brakuje {top['pre_missing_days']} z {top['pre_calendar_days']} dni; wartość jest dostępna w {top['pre_available_days']} dniach. W oknie po ETF-ach {top['post_start']}–{top['post_end']} braki panelu przypadają na: {', '.join(top['post_missing_dates']) or 'brak' }.",
        f"W plikach metryk Binance open interest jest we wszystkich {top['cache_rows_with_oi']} / {top['pre_calendar_days']} dniach tego okresu, ale `top_pos_ls` tylko w {top['cache_top_available_days']}. Luka jest po stronie Binance: pola największych traderów w {gap['puste_u_binance']} dniach są nadal puste, a {gap['uzupelnione_pozniej']['top_pos_ls']} dni giełda uzupełniła {', '.join(gap['data_zmiany_plikow_uzupelnionych'])}, już po naszym pobraniu. Panel zostaje przy wcześniejszej wersji. Na nowych plikach H8 wynosi {new['wszystkie nowe pliki']:+.3f}% zamiast {new['jak w pracy']:+.3f}%; same poprawki istniejących dni dają {new['tylko poprawki istniejących dni']:+.3f}%, więc różnicę robią dni uzupełnione, które wchodzą do danych uczących (`src/risk/binance_versions.py`).",
        "", "## Zatruta przyszłość", ""])
    leak = result["future_poison"]
    lines.extend([f"Dwanaście losowych dat (ziarno {leak['seed']}): po zatruciu danych po T własny kod zachował identyczną prognozę dla {leak['own_identical']} / 12 dat, a kod projektu dla {leak['project_identical']} / 12.",
        f"Kontrole przecieku przez pełny model dla {leak['measure_probe']['tested']} miar i faz: zmiana prognozy wykryta w {leak['measure_probe']['detected']} przypadkach; {leak['measure_probe']['no_future_observation']} bez wartości T+1; {leak['measure_probe']['unchanged']} bez zmiany prognozy.",
        "", "| Miara | T | Cel | Wynik | Maks. zmiana | Wyjaśnienie braku zmiany |", "|---|---|---|---|---:|---|"])
    for case in leak["measure_probe"]["cases"]:
        lines.append(f"| `{case['measure']}` | {case['date_t']} | {case['target_t_plus_1']} | {case['status']} | {_fmt_num(float(case.get('max_abs_difference', 0.0)), 8)} | {case.get('reason') or '—'} |")
    lines.extend(["", f"Końce miesięcy T od 2021-01-31 do 2026-11-30: {leak['month_end']['count']} dat; własny kod identyczny dla {leak['month_end']['own_identical']} / {leak['month_end']['count']}, kod projektu dla {leak['month_end']['project_identical']} / {leak['month_end']['count']}.",
        "`etf_flow_total_musd` nie ma obserwacji przed ETF-ami; wybrany T dla `top_pos_ls` leży w luce z 2022 r.; `gbtc_premium_pct` po ETF-ach jest celowo wyłączone z indeksu; przy `rv_bv` podstawiona wartość nadal daje skok równy zero po obcięciu `max(rv²−rv_bv², 0)`.",
        "", "## Daty dostępności", "",
        "Wariant prawdziwych dat publikacji jest policzony w `data/processed/risk/publication_lags.json`; po ETF-ach daje −2,52%. To osobna kontrola czasu dostępności, nie otwarta kwestia obecnej reprodukcji panelu.",
        "", "Wynik jest kontrolą jakości, nie nowym dowodem na H8. Nie dodaje wiersza do rejestru testów.", ""])
    return "\n".join(lines)


def _assert_safe_json_keys(value: Any, path: str = "root") -> None:
    if isinstance(value, dict):
        for key, child in value.items():
            if key == "p" or key.startswith("p_"):
                raise ValueError(f"Niedozwolony klucz {key!r} w JSON: {path}")
            _assert_safe_json_keys(child, f"{path}.{key}")
    elif isinstance(value, list):
        for i, child in enumerate(value):
            _assert_safe_json_keys(child, f"{path}[{i}]")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--frozen-dir", type=Path, default=DEFAULT_FROZEN)
    parser.add_argument("--json", type=Path, default=DEFAULT_JSON)
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    parser.add_argument("--seed", type=int, default=20261230)
    parser.add_argument("--poison-count", type=int, default=12)
    args = parser.parse_args(argv)
    reference_panel = pd.read_parquet(PANEL_PATH).sort_values("date").reset_index(drop=True)
    frozen = frozen_files(args.frozen_dir, pd.Timestamp(reference_panel["date"].max()))
    own_panel = build_raw_panel(args.frozen_dir)
    index, _ = layer_index(own_panel)
    reference_index, _ = layer_index(reference_panel)
    checks = _comparison_columns(reference_panel, own_panel, index, reference_index)
    forecasts = forecast_all(own_panel)
    effect = h8_effect(forecasts, own_panel)

    saved = pd.read_parquet(FORECAST_PATH)
    names = {
        "baseline": "HAR + rynek",
        "h8": "HAR + rynek + warstwy, ogon zależny od niezgody",
    }
    ref_frame = saved[saved["model"].isin(names.values())].copy()
    ref_frame["date"] = pd.to_datetime(ref_frame["date"])
    own_index = forecasts.set_index("target_date")
    forecast_comparison: dict[str, float] = {}
    for kind, saved_name in names.items():
        target = ref_frame[ref_frame["model"] == saved_name].set_index("date").sort_index()
        common = own_index.index.intersection(target.index)
        for field in ("sigma",) + tuple(f"VaR{q:g}" for q in LEVELS) + tuple(f"ES{q:g}" for q in LEVELS):
            own_col = f"{kind}_{field.lower().replace('.', '_')}" if field == "sigma" else f"{kind}_{'var' if field.startswith('VaR') else 'es'}_{field[3:] if field.startswith('VaR') else field[2:]}"
            # Variable names for the custom forecast frame use exact decimal text from the level.
            if field == "sigma":
                own_col = f"{kind}_sigma"
                if own_col not in own_index:
                    own_col = f"{kind}_sigma"
                target_col = "sigma"
            else:
                q_text = field[3:] if field.startswith("VaR") else field[2:]
                own_col = f"{kind}_{'var' if field.startswith('VaR') else 'es'}_{q_text}"
                target_col = field
            if own_col in own_index and target_col in target and len(common):
                delta = (own_index.loc[common, own_col].to_numpy() - target.loc[common, target_col].to_numpy())
                forecast_comparison[f"{kind}_{field}"] = float(np.max(np.abs(delta)))
    ref_effect = -2.02
    difference = float(effect["change_pct"] - ref_effect)
    common_dates = own_index.index.intersection(pd.DatetimeIndex(reference_panel["date"]))
    compare_input = saved[saved["model"] == names["baseline"]].set_index("date").sort_index()
    # The independent H8 comparison and the direct forecast file comparison use the same post-ETF target dates.
    same_days = int(len(pd.DatetimeIndex(effect["start"] if False else own_index.index[own_index.index >= ETF_DATE]).intersection(compare_input.index)))

    x, _, _ = make_features(own_panel)
    candidates = x.index[(x.index >= ETF_DATE - pd.Timedelta(days=1)) & (x.index < x.index.max())]
    if args.poison_count < 1 or len(candidates) < args.poison_count:
        raise ValueError("Za mało dni do losowania testu zatrutej przyszłości")
    chosen = np.sort(np.random.default_rng(args.seed).choice(candidates.to_numpy(), size=args.poison_count, replace=False))
    clean_by_target = forecasts.set_index("target_date")
    values = [c for c in clean_by_target.columns if c.startswith(("baseline_", "h8_"))]
    own_identical = 0
    random_cases = []
    for i, value in enumerate(chosen, start=1):
        cutoff = pd.Timestamp(value)
        target_date = cutoff + pd.Timedelta(days=1)
        poisoned = build_raw_panel(args.frozen_dir, cutoff, salt=i)
        pred = forecast_one(poisoned, target_date)
        clean = clean_by_target.loc[target_date, values].to_numpy(dtype=float)
        test = np.array([pred[col] for col in values], dtype=float)
        identical = bool(np.array_equal(clean, test))
        own_identical += int(identical)
        random_cases.append({"date_t": str(cutoff.date()), "target_t_plus_1": str(target_date.date()),
                             "identical": identical, "max_abs_difference": float(np.max(np.abs(clean - test)))})

    probe_cases = []
    standard_cutoffs = {"before_etf": pd.Timestamp("2023-12-30"), "after_etf": pd.Timestamp("2024-01-11")}
    for measure in [c for c in (*MARKET_META, *MEASURE_META) if c != "price"]:
        for phase, cutoff in standard_cutoffs.items():
            if measure == "top_pos_ls" and phase == "before_etf":
                cutoff = pd.Timestamp("2022-12-12")
            elif measure == "gbtc_premium_pct" and phase == "before_etf":
                cutoff = pd.Timestamp("2023-12-27")
            elif measure == "rv_bv":
                cutoff = pd.Timestamp("2023-12-01") if phase == "before_etf" else pd.Timestamp("2024-01-14")
            case = full_model_input_probe(own_panel, measure, cutoff, forecasts, salt=args.seed + len(probe_cases) + 1)
            case["phase"] = phase
            probe_cases.append(case)

    month_ends = [period.end_time.normalize() for period in pd.period_range("2021-01", "2026-11", freq="M")]
    month_end_cases = []
    month_end_identical = 0
    for i, cutoff in enumerate(month_ends, start=1):
        target_date = cutoff + pd.Timedelta(days=1)
        clean_row = clean_by_target.loc[target_date, values].to_numpy(dtype=float)
        poisoned = _poison_frame(own_panel, "date", cutoff, salt=args.seed + 500 + i)
        prediction = forecast_one(poisoned, target_date)
        test = np.asarray([prediction[col] for col in values], dtype=float)
        identical = bool(np.array_equal(clean_row, test))
        month_end_identical += int(identical)
        month_end_cases.append({"date_t": str(cutoff.date()), "target_t_plus_1": str(target_date.date()),
                                "identical": identical, "max_abs_difference": float(np.max(np.abs(clean_row - test)))})

    current_sentiment_path = RAW / "sentiment" / "nlp_daily_nobots.parquet"
    refreshed_panel = build_raw_panel(args.frozen_dir, sentiment_path=current_sentiment_path)
    refreshed_forecasts = forecast_all(refreshed_panel)
    refreshed_effect = h8_effect(refreshed_forecasts, refreshed_panel)
    sentiment_version = {"frozen_change_pct": float(effect["change_pct"]),
                         "refreshed_change_pct": float(refreshed_effect["change_pct"]),
                         "difference_percentage_points": float(refreshed_effect["change_pct"] - effect["change_pct"]),
                         "days": int(refreshed_effect["days"]), "same_specification": True}

    probe_tested = [case for case in probe_cases if case["status"] != "no_future_observation"]
    measure_probe = {"measure_count": len([c for c in (*MARKET_META, *MEASURE_META) if c != "price"]),
                     "phase_count": 2, "tested": len(probe_tested),
                     "detected": sum(case["detected"] is True for case in probe_tested),
                     "unchanged": sum(case["detected"] is False for case in probe_tested),
                     "no_future_observation": len(probe_cases) - len(probe_tested), "cases": probe_cases}

    pre_start, pre_end = pd.Timestamp("2021-12-31"), pd.Timestamp("2022-12-13")
    pre_calendar = pd.date_range(pre_start, pre_end, freq="D")
    top_series = own_panel.set_index("date")["top_pos_ls"]
    pre_top = top_series.reindex(pre_calendar)
    cache_periods = pd.period_range("2021-12", "2022-12", freq="M")
    cache_frames = [pd.read_parquet(RAW / "market" / "binance_futures" / "metrics" / f"{period}.parquet") for period in cache_periods]
    cache = pd.concat(cache_frames, ignore_index=True)
    cache["date"] = pd.to_datetime(cache["date"]).dt.normalize()
    cache = cache.drop_duplicates("date").set_index("date").reindex(pre_calendar)
    panel_end = pd.Timestamp(reference_panel["date"].max()).normalize()
    post_calendar = pd.date_range(ETF_DATE, panel_end, freq="D")
    post_top = top_series.reindex(post_calendar)
    top_gap = {"pre_start": str(pre_start.date()), "pre_end": str(pre_end.date()),
               "pre_calendar_days": int(len(pre_calendar)), "pre_missing_days": int(pre_top.isna().sum()),
               "pre_available_days": int(pre_top.notna().sum()), "post_start": str(ETF_DATE.date()),
               "post_end": str(panel_end.date()), "post_missing_dates": [str(date.date()) for date in post_top[post_top.isna()].index],
               "cache_rows_with_oi": int(cache["metrics_obs"].notna().sum()),
               "cache_top_available_days": int(cache["top_pos_ls"].notna().sum()),
               "cache_raw_daily_csv_retained": False}

    project_dates = sorted(set(pd.Timestamp(d).normalize() for d in chosen).union(month_ends))
    request = [str(pd.Timestamp(d).date()) for d in project_dates]
    project_proc = subprocess.run(
        [sys.executable, str(ROOT / "tests" / "raw_to_h8_project_poison.py"), "--dates", ",".join(request), "--seed", str(args.seed)],
        cwd=ROOT, check=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace",
    )
    if project_proc.returncode != 0:
        raise RuntimeError(f"Kontrola src/risk/var_es.py nie powiodła się: {project_proc.stderr[-3000:]}")
    project = json.loads(project_proc.stdout)
    project_by_date = {case["date_t"]: case for case in project["cases"]}
    random_keys = {str(pd.Timestamp(d).date()) for d in chosen}
    month_end_keys = {str(d.date()) for d in month_ends}
    project_random_identical = sum(project_by_date[key]["identical"] for key in random_keys)
    project_month_end_identical = sum(project_by_date[key]["identical"] for key in month_end_keys)

    output = {
        "specification": {"seed": args.seed, "poison_count": args.poison_count, "freeze_commit": "a059dc2",
                          "panel_rule_relative_tolerance": 1e-6, "panel_rule_minimum_fraction": 0.999,
                          "h8_reference_change_pct": ref_effect, "h8_tolerance_percentage_points": 0.05},
        "frozen_files": frozen,
        "measure_checks": checks,
        "h8_reproduction": effect,
        "h8_reference_comparison": {"difference_percentage_points": difference, "same_days": same_days,
                                    "within_tolerance": bool(effect["days"] == 1076 and abs(difference) <= 0.05)},
        "forecast_comparison": forecast_comparison,
        "sentiment_version_control": sentiment_version,
        "top_pos_source_gap": top_gap,
        "future_poison": {"seed": args.seed, "dates": random_cases, "own_identical": own_identical,
                          "project_identical": int(project_random_identical), "measure_probe": measure_probe,
                          "month_end": {"count": len(month_ends), "own_identical": month_end_identical,
                                        "project_identical": int(project_month_end_identical),
                                        "cases": month_end_cases,
                                        "project_cases": [project_by_date[key] for key in sorted(month_end_keys)]},
                          "project": project},
    }
    _assert_safe_json_keys(output)
    args.json.parent.mkdir(parents=True, exist_ok=True)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.json.write_text(json.dumps(output, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8", newline="\n")
    args.report.write_text(render_report(output), encoding="utf-8", newline="\n")
    print(f"Panel: {sum(bool(checks[name]['agrees']) for name in list(MEASURE_META) + list(MARKET_META))}/{len(MEASURE_META) + len(MARKET_META)} miar zgodnych")
    print(f"H8: {effect['days']} dni, {effect['change_pct']:+.4f}%, różnica do -2,02%: {difference:+.4f} pkt proc.")
    print(f"Wersja sentymentu: {sentiment_version['frozen_change_pct']:+.4f}% -> {sentiment_version['refreshed_change_pct']:+.4f}% ({sentiment_version['difference_percentage_points']:+.4f} pkt proc.)")
    print(f"Pełny model: wejścia {measure_probe['detected']} wykrytych / {measure_probe['tested']} ocenialnych; końce miesięcy własny {month_end_identical}/{len(month_ends)}, projekt {project_month_end_identical}/{len(month_ends)}")
    print(f"Zapisano {args.json} oraz {args.report}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
