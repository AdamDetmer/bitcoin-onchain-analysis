"""Składa katalog prywatnego repo do prognoz na żywo w GitHub Actions (kod + snapshot danych + workflow).

Do repo trafia:
  - src/ bez src/hourly (kod innego zespołu, niepotrzebny do prognoz) i bez __pycache__,
  - minimalny snapshot danych (ok. 60 MB): dzienne pliki wejściowe panelu, pamięci podręczne źródeł
    dociąganych przyrostowo (Guardian, Coinbase, Binance futures, ALFRED) - bez świec 5-minutowych,
    transakcji opcjami, tekstów postów i newsów,
  - .github/workflows/live_forecast.yml, requirements.txt, .gitignore, README.md,
  - reports/live/ (prognozy i łańcuch hashy, jeśli już są - łańcuch przenosi się razem z plikami).
Klucze API NIE są kopiowane (.env zostaje na komputerze; w repo - sekrety Actions).

Uruchomienie z katalogu głównego repo:
    python -m src.live.export_repo ../btc-live-forecast
"""
from __future__ import annotations

import argparse
import os
import shutil

HERE = os.path.dirname(os.path.abspath(__file__))
TEMPLATE = os.path.join(HERE, "repo_template")
RAW = os.path.join("data", "raw")

# katalogi danych kopiowane w całości, z wyłączeniami (ciężkie lub niepotrzebne do prognozy)
DATA_DIRS = {
    os.path.join(RAW, "market"): {"btc_5m.parquet", "binance_5m", "deribit_trades"},
    os.path.join(RAW, "sentiment"): {"gkg1_cache"},
}
DATA_FILES = [
    os.path.join(RAW, "events", "macro_releases.parquet"),
    os.path.join(RAW, "events", "macro_releases_daily.parquet"),
    os.path.join(RAW, "events", "crypto_events_daily.parquet"),
    os.path.join(RAW, "text", "guardian", "articles.parquet"),
    os.path.join(RAW, "text", "guardian", "monthly_totals.parquet"),
    os.path.join("data", "processed", "sentiment_panel.parquet"),
]
DATA_TREES = [os.path.join(RAW, "events", "alfred_vintages")]
SKIP_EXT = (".log", ".session", ".session-journal", ".sqlite")

README = """# Prognozy ryzyka BTC na żywo

Codzienne prognozy VaR/ES i zmienności BTC z modeli hipotezy H8 (praca magisterska), liczone przez
GitHub Actions między 00:05 a 02:45 UTC, tylko na danych do poprzedniego dnia.

- `reports/live/forecasts.csv` - prognozy (tylko dopisywane),
- `reports/live/ledger.jsonl` - łańcuch hashy SHA-256 (sprawdzenie: `python -m src.live.forecast --verify`),
- historia commitów robota = zewnętrzny znacznik czasu każdej prognozy.

Sekrety repo (Settings -> Secrets and variables -> Actions): `FRED_API_KEY`, `GUARDIAN_API_KEY`.
Kod i dane źródłowe: repozytorium pracy; ten katalog składa `python -m src.live.export_repo`.
"""


def _ignore(skip: set[str]):
    def f(_dir, names):
        return {n for n in names if n in skip or n == "__pycache__" or n.endswith(SKIP_EXT)}
    return f


def export(dst: str) -> None:
    if os.path.exists(dst) and os.listdir(dst) and not os.path.isdir(os.path.join(dst, ".git")):
        raise SystemExit(f"{dst} istnieje i nie jest pusty - podaj nowy katalog albo sklonowane repo")
    os.makedirs(dst, exist_ok=True)
    shutil.copytree("src", os.path.join(dst, "src"), dirs_exist_ok=True, ignore=_ignore({"hourly", "repo_template"}))
    for d, skip in DATA_DIRS.items():
        shutil.copytree(d, os.path.join(dst, d), dirs_exist_ok=True, ignore=_ignore(skip))
    for d in DATA_TREES:
        if os.path.isdir(d):
            shutil.copytree(d, os.path.join(dst, d), dirs_exist_ok=True, ignore=_ignore(set()))
    for f in DATA_FILES:
        if os.path.exists(f):
            os.makedirs(os.path.dirname(os.path.join(dst, f)), exist_ok=True)
            shutil.copy2(f, os.path.join(dst, f))
    live = os.path.join("reports", "live")
    os.makedirs(os.path.join(dst, live), exist_ok=True)
    for f in ("forecasts.csv", "ledger.jsonl"):
        if os.path.exists(os.path.join(live, f)):
            shutil.copy2(os.path.join(live, f), os.path.join(dst, live, f))
    wf = os.path.join(dst, ".github", "workflows")
    os.makedirs(wf, exist_ok=True)
    shutil.copy2(os.path.join(TEMPLATE, "live_forecast.yml"), os.path.join(wf, "live_forecast.yml"))
    shutil.copy2(os.path.join(TEMPLATE, "requirements.txt"), os.path.join(dst, "requirements.txt"))
    shutil.copy2(os.path.join(TEMPLATE, "gitignore.txt"), os.path.join(dst, ".gitignore"))
    # łańcuch hashy liczony bajt w bajt: bez zamiany \n na \r\n przy checkout w Windows
    shutil.copy2(os.path.join(TEMPLATE, "gitattributes.txt"), os.path.join(dst, ".gitattributes"))
    with open(os.path.join(dst, "README.md"), "w", encoding="utf-8") as fh:
        fh.write(README)
    size = sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(dst) if ".git" not in r for f in fs)
    big = [(os.path.join(r, f), os.path.getsize(os.path.join(r, f))) for r, _, fs in os.walk(dst) for f in fs
           if os.path.getsize(os.path.join(r, f)) > 50e6]
    print(f"Zapisano {dst}: {size / 1e6:.1f} MB" + (f"; pliki > 50 MB: {big}" if big else ""))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("dst", help="katalog docelowy (nowy albo sklonowane puste repo)")
    export(ap.parse_args().dst)


if __name__ == "__main__":
    main()
