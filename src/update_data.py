"""Odświeża szybkie źródła (kilka minut) i przebudowuje panel dzienny.

Długie pobierania uruchamiaj osobno, najlepiej w tle:
    python -m src.text.gdelt      # ok. 15-20 min
    python -m src.text.reddit     # ok. doby dla pełnej historii, wznawialne

Uruchomienie z katalogu głównego repo:
    python -m src.update_data
"""
from src.market import deribit, fear_greed, price, price_hourly
from src.sentiment import panel
from src.text import wikipedia

STEPS = [
    ("cena BTC", price.main),
    ("cena godzinowa i zmienność zrealizowana", price_hourly.main),
    ("Fear & Greed", fear_greed.main),
    ("Wikipedia", wikipedia.main),
    ("Deribit (DVOL, funding)", deribit.main),
    ("panel dzienny", panel.main),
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
