"""Odświeża szybkie źródła (kilka minut) i przebudowuje panel dzienny.

Długie pobierania uruchamiaj osobno, najlepiej w tle:
    python -m src.text.gdelt_gkg1            # newsy, ok. doby dla pełnej historii, wznawialne
    python -m src.text.reddit                # ok. doby dla pełnej historii, wznawialne
    python -m src.market.bitfinex_margin     # kilka godzin, wznawialne
    python -m src.market.deribit_iv_history  # rekonstrukcja zmienności implikowanej, ok. 2 h
    python -m src.text.hackernews            # Hacker News, ok. 2 h, wznawialne
    python -m src.text.bluesky               # Bluesky (wymaga .env), kilka godzin, wznawialne
    python -m src.market.deribit_options_sentiment   # opcje: put/call, skośność; wznawialne
    python -m src.text.cryptovision          # newsy branżowe, jednorazowo (zbiór zamknięty na 08.2025)
    python -m src.market.bigquery_onchain    # wieloryby, SOPR z BigQuery; raz w miesiącu (limit 1 TB/mies.)

Uruchomienie z katalogu głównego repo:
    python -m src.update_data
"""
from src.events import crypto_events, macro_calendar, posts_refresh
from src.market import (binance_futures, binance_klines, blockchain_com, cftc_cot, coinbase_premium, coinmetrics_onchain, corrections, deribit,
                        etf_flows, fear_greed, gbtc_premium, kimchi_premium, macro, price, price_hourly, stablecoins)
from src.sentiment import panel, quality
from src.text import fomc, guardian, uncertainty_indices, wikipedia

STEPS = [
    ("cena BTC", price.main),
    ("cena godzinowa (CryptoDataDownload)", price_hourly.main),
    ("świece 5-min Binance i zmienność zrealizowana", binance_klines.main),
    ("Fear & Greed", fear_greed.main),
    ("Wikipedia", wikipedia.main),
    ("Deribit (DVOL, funding)", deribit.main),
    ("CoinMetrics: przepływy na giełdy, MVRV, adresy", coinmetrics_onchain.main),
    ("CFTC: pozycje instytucji na CME", cftc_cot.main),
    ("stablecoiny (DefiLlama)", stablecoins.main),
    ("premia Coinbase", coinbase_premium.main),   # po pierwszym pobraniu odświeża tylko bieżący miesiąc
    ("poprawki: błędne ceny Yahoo, daty publikacji CFTC", corrections.main),   # przed kimchi premium i panelem
    ("przepływy ETF (Farside)", etf_flows.main),
    ("kimchi premium (Upbit)", kimchi_premium.main),
    ("komunikaty FOMC", fomc.main),               # pobiera tylko nowe komunikaty
    ("Binance futures: pozycje i funding", binance_futures.main),   # po pierwszym razie tylko bieżący miesiąc
    ("sieć i górnicy (blockchain.com)", blockchain_com.main),
    ("makro, VIX, EPU, GPR", macro.main),
    ("kalendarz publikacji makro (ALFRED)", macro_calendar.main),  # pobiera tylko nowe wersje
    ("kalendarz zdarzeń krypto", crypto_events.main),
    ("indeksy niepewności (UCRY, ICEA, TEU)", uncertainty_indices.main),
    ("premia GBTC", gbtc_premium.main),
    ("The Guardian", guardian.main),             # dociąga tylko nowe artykuły (wymaga GUARDIAN_API_KEY)
    ("wpisy z Bluesky i Telegrama (H3)", posts_refresh.main),   # Telegram tylko z zapisaną sesją
    ("panel dzienny", panel.main),
    ("raport jakości danych", quality.main),
]


def main() -> None:
    failed = []
    for name, step in STEPS:
        print(f"\n=== {name} ===")
        try:
            step()
        except Exception as exc:          # jedno źródło nie blokuje pozostałych
            print(f"BŁĄD ({name}): {exc}")
            failed.append(name)
    print("\nGotowe." if not failed else f"\nNie udało się: {', '.join(failed)}")


if __name__ == "__main__":
    main()
