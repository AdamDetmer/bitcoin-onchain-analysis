"""Google Trends dla hasła "bitcoin" z ręcznie pobranych plików CSV.

pytrends jest zarchiwizowany (04.2025) i często blokowany, a oficjalne API jest
w ograniczonej wersji alfa. Dlatego pliki pobieramy ręcznie ze strony
trends.google.com (legalnie, bez scrapowania), a ten skrypt je skleja.

Problem: Google podaje dane dzienne tylko dla okresów do ok. 9 miesięcy, a każdy
plik ma własną skalę 0-100 (100 = maksimum w danym oknie). Sklejanie:
każde okno dzienne skalujemy tak, by jego średnie miesięczne zgadzały się z
jednym długim szeregiem miesięcznym (wspólna skala dla całego okresu), a w
miejscach, gdzie okna się nakładają, uśredniamy.

Krok 1 - lista linków do kliknięcia (zapisze też LINKI.md w katalogu na pliki):
    python -m src.text.google_trends --links
Krok 2 - na każdej stronie: przycisk pobierania CSV przy wykresie "Zainteresowanie
    w czasie"; pliki zapisz do data/raw/sentiment/google_trends/ pod nazwami z listy.
Krok 3 - sklejenie:
    python -m src.text.google_trends
"""
import argparse
import os
from datetime import date
from urllib.parse import quote

import numpy as np
import pandas as pd

TERM = "bitcoin"
IN_DIR = os.path.join("data", "raw", "sentiment", "google_trends")
OUT_PATH = os.path.join("data", "raw", "sentiment", "google_trends_daily.parquet")
START = date(2012, 1, 1)
WINDOW_MONTHS, STEP_MONTHS = 8, 6      # okna dzienne: 8 miesięcy, nakładka 2 miesiące


def _url(start: date, end: date | None) -> str:
    rng = "all" if end is None else f"{start:%Y-%m-%d} {end:%Y-%m-%d}"
    return f"https://trends.google.com/trends/explore?date={quote(rng)}&q={TERM}"


def daily_windows(today: date | None = None) -> list[tuple[date, date]]:
    today = today or date.today()
    out, s = [], pd.Timestamp(START)
    while s.date() <= today:
        e = min((s + pd.DateOffset(months=WINDOW_MONTHS) - pd.Timedelta(days=1)).date(), today)
        out.append((s.date(), e))
        if e == today:
            break
        s = s + pd.DateOffset(months=STEP_MONTHS)
    return out


def write_links() -> str:
    lines = [
        f"# Google Trends: \"{TERM}\", cały świat",
        "",
        "Na każdej stronie pobierz CSV z wykresu \"Zainteresowanie w czasie\" i zapisz",
        f"do `{IN_DIR}` pod podaną nazwą. Sprawdź, czy region to \"Cały świat\".",
        "",
        f"1. [monthly_all.csv]({_url(START, None)}) - szereg miesięczny od 2004 (kręgosłup skali)",
    ]
    for i, (s, e) in enumerate(daily_windows(), start=2):
        lines.append(f"{i}. [daily_{s:%Y-%m-%d}_{e:%Y-%m-%d}.csv]({_url(s, e)})")
    text = "\n".join(lines) + "\n"
    os.makedirs(IN_DIR, exist_ok=True)
    with open(os.path.join(IN_DIR, "LINKI.md"), "w", encoding="utf-8") as f:
        f.write(text)
    return text


def read_trends_csv(path: str) -> pd.Series:
    """Czyta eksport Google Trends niezależnie od języka nagłówków:
    bierze wiersze, których pierwsza kolumna jest datą. '<1' -> 0.5."""
    dates, values = [], []
    with open(path, encoding="utf-8-sig") as f:
        for line in f:
            parts = [p.strip().strip('"') for p in line.strip().split(",")]
            if len(parts) < 2:
                continue
            d = pd.to_datetime(parts[0], errors="coerce")
            if pd.isna(d):
                continue
            v = parts[1]
            dates.append(d)
            values.append(0.5 if v.startswith("<") else float(v) if v else np.nan)
    if not dates:
        raise ValueError(f"Nie znaleziono danych w {path} - sprawdź, czy to eksport z Google Trends")
    return pd.Series(values, index=pd.DatetimeIndex(dates), name=TERM).sort_index()


def stitch(monthly: pd.Series, windows: list[pd.Series]) -> pd.DataFrame:
    """Skaluje każde okno dzienne do skali szeregu miesięcznego i skleja."""
    monthly = monthly.copy()
    monthly.index = monthly.index.to_period("M")
    scaled = []
    for w in windows:
        w_month = w.groupby(w.index.to_period("M")).mean()
        # tylko pełne miesiące okna (pierwszy/ostatni bywają ucięte)
        counts = w.groupby(w.index.to_period("M")).size()
        full = counts[counts >= 28].index
        common = w_month.index.intersection(monthly.index).intersection(full)
        if len(common) == 0 or w_month[common].sum() == 0:
            print(f"  pomijam okno {w.index.min():%Y-%m-%d}: brak wspólnych pełnych miesięcy")
            continue
        factor = monthly[common].sum() / w_month[common].sum()
        scaled.append(w * factor)
    all_points = pd.concat(scaled, axis=1)
    out = pd.DataFrame({
        "gt_bitcoin": all_points.mean(axis=1),
        "gt_windows": all_points.notna().sum(axis=1),   # ile okien pokrywa dzień
    })
    out.index.name = "date"
    return out.reset_index()


def main() -> None:
    parser = argparse.ArgumentParser(description="Google Trends z ręcznie pobranych CSV")
    parser.add_argument("--links", action="store_true", help="wypisz listę linków do pobrania")
    args = parser.parse_args()
    if args.links:
        print(write_links())
        return

    monthly_path = os.path.join(IN_DIR, "monthly_all.csv")
    if not os.path.exists(monthly_path):
        raise FileNotFoundError(f"Brak {monthly_path} - uruchom najpierw z --links i pobierz pliki")
    present = {f for f in os.listdir(IN_DIR) if f.startswith("daily_") and f.endswith(".csv")}
    # porównujemy daty początku okien - koniec ostatniego okna zależy od dnia pobrania
    missing = sorted({f"{s:%Y-%m-%d}" for s, _ in daily_windows()} - {f[6:16] for f in present})
    if missing:
        print(f"Brakuje {len(missing)} plików dziennych (sklejam z tego, co jest), np.: {missing[:3]}")

    windows = [read_trends_csv(os.path.join(IN_DIR, f)) for f in sorted(present)]
    df = stitch(read_trends_csv(monthly_path), windows)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}) -> {OUT_PATH}")


if __name__ == "__main__":
    main()
