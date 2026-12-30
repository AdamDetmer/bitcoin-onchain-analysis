"""Odświeżenie danych do prognozy na żywo w GitHub Actions (minimalny zestaw, kilka minut).

Różnice wobec src.update_data (pełne odświeżenie na komputerze):
  - zmienność zrealizowana tylko dla ostatnich dni (src.market.binance_klines.update_recent), bez
    pobierania całej historii świec 5-minutowych (ok. 90 MB);
  - pomijamy źródła, których modele H8 nie używają albo które nie zmieniają się codziennie (komunikaty FOMC,
    kalendarz zdarzeń krypto, premia GBTC - zamknięta po zamianie funduszu w ETF w 01.2024, raport jakości);
  - cena godzinowa Binance tylko przyrostowo z API (potrzebna do premii Coinbase; dodane 30.12.2026);
  - opcje Deribit (skośność, put/call) i margin Bitfinex tylko przyrostowo (update_recent): brakujące dni
    / bieżący miesiąc, bez cache transakcji z całej historii;
  - źródła z długim pobieraniem (GDELT, sentyment postów, BigQuery) zostają w wersji ze snapshotu w repo -
    tak samo nieświeże jak na komputerze; świeżość każdej zmiennej trafia do ledger.jsonl.
Błąd jednego źródła nie blokuje pozostałych (jak w src.update_data); lista błędów trafia do logu.

Uruchomienie z katalogu głównego repo:
    python -m src.live.ci_update
"""
from __future__ import annotations

import time

from src.events import macro_calendar
from src.live import competitors
from src.market import (bgeometrics, binance_futures, binance_klines, bitfinex_margin, blockchain_com, cftc_cot, coinbase_premium,
                        coinmetrics_onchain, deribit, deribit_options_sentiment, etf_flows, fear_greed, kimchi_premium,
                        macro, price, price_hourly, stablecoins)
from src.sentiment import panel
from src.text import guardian, uncertainty_indices, wikipedia

STEPS = [
    ("cena BTC", price.main),
    ("zmienność zrealizowana (ostatnie dni)", binance_klines.update_recent),
    ("Fear & Greed", fear_greed.main),
    ("Wikipedia", wikipedia.main),
    ("Deribit (DVOL, funding)", deribit.main),
    ("opcje Deribit (skośność, put/call)", deribit_options_sentiment.update_recent),
    ("rywale H8 (świece 5 min, krótkie opcje)", competitors.main),
    ("margin Bitfinex", bitfinex_margin.update_recent),
    ("CoinMetrics", coinmetrics_onchain.main),
    ("CDD (bitcoin-data.com)", bgeometrics.main),
    ("CFTC", cftc_cot.main),
    ("stablecoiny", stablecoins.main),
    ("cena godzinowa Binance (do premii Coinbase)", price_hourly.update_recent),
    ("premia Coinbase", coinbase_premium.main),
    ("przepływy ETF", etf_flows.main),
    ("kimchi premium", kimchi_premium.main),
    ("Binance futures", binance_futures.main),
    ("blockchain.com", blockchain_com.main),
    ("makro, VIX, EPU, GPR", macro.main),
    ("kalendarz publikacji makro", macro_calendar.main),
    ("indeksy niepewności", uncertainty_indices.main),
    ("The Guardian", guardian.main),
    ("panel dzienny", panel.main),
]
CRITICAL = {"cena BTC", "zmienność zrealizowana (ostatnie dni)", "panel dzienny"}


def main() -> list[str]:
    failed = []
    for name, step in STEPS:
        t0 = time.time()
        print(f"\n=== {name} ===", flush=True)
        try:
            step()
            print(f"  ({time.time() - t0:.0f} s)", flush=True)
        except Exception as exc:                        # noqa: BLE001 - jedno źródło nie blokuje reszty
            print(f"BŁĄD ({name}): {type(exc).__name__}: {str(exc)[:300]}", flush=True)
            failed.append(name)
    print("\nGotowe." if not failed else f"\nNie udało się: {', '.join(failed)}", flush=True)
    if CRITICAL & set(failed):
        raise SystemExit(f"Krytyczne źródło nie działa: {', '.join(sorted(CRITICAL & set(failed)))}")
    return failed


if __name__ == "__main__":
    main()
