"""Coin Days Destroyed z bitcoin-data.com (BGeometrics) - darmowe publiczne API bez klucza, jedno zapytanie dziennie.

Po co: CDD z BigQuery odświeżamy ręcznie co kilka tygodni, więc w prognozach na żywo miara wypadała z indeksu wielorybów, choć to
ona (razem z opcjami) niesie efekt H8 (notebook 14). To źródło ma dane do wczoraj. BigQuery zostaje źródłem głównym: panel bierze
stąd tylko dni po ostatnim dniu z BigQuery.
Zgodność na 1437 wspólnych dniach (12.2022-12.2026): mediana różnicy 0%, a w 2026 r. zwykle poniżej 7%. Dostawca ma jednak pojedyncze
niepełne dni (wartość niższa nawet o 98%), dlatego dzień poniżej 30% dziesiątego percentyla z poprzednich 90 dni albo identyczny z
poprzednim traktujemy jako brak. Limit API: 10 zapytań na godzinę i 15 na dobę.

    python -m src.market.bgeometrics
Wynik: data/raw/market/bgeometrics_cdd_daily.parquet (date, cdd_bg)
"""
import os

import pandas as pd
import requests

OUT = os.path.join("data", "raw", "market", "bgeometrics_cdd_daily.parquet")
URL = "https://bitcoin-data.com/v1/cdd"
REFRESH_DAYS = 10                                  # ostatnie dni pobieramy ponownie (dostawca uzupełnia niepełne)


def clean(s: pd.Series) -> pd.Series:
    """Niepełne i powtórzone dni -> brak. Reguła używa tylko wcześniejszych dni."""
    low = s.shift(1).rolling(90, min_periods=30).quantile(0.10)
    return s.mask((s < 0.3 * low) | (s == s.shift(1)) | (s <= 0))


def main() -> None:
    old = pd.read_parquet(OUT) if os.path.exists(OUT) else pd.DataFrame(columns=["date", "cdd_bg"])
    yesterday = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize() - pd.Timedelta(days=1)
    start = pd.Timestamp("2022-12-24") if old.empty else old["date"].max() - pd.Timedelta(days=REFRESH_DAYS)
    r = requests.get(URL, params={"startday": f"{start:%Y-%m-%d}", "endday": f"{yesterday:%Y-%m-%d}"}, timeout=60)
    r.raise_for_status()
    new = pd.DataFrame(r.json())
    new = pd.DataFrame({"date": pd.to_datetime(new["d"]), "cdd_bg": new["cdd"].astype(float)})
    d = pd.concat([old[old["date"] < start], new]).drop_duplicates("date", keep="last").sort_values("date").reset_index(drop=True)
    d.to_parquet(OUT, index=False)
    bad = clean(d.set_index("date")["cdd_bg"]).isna()
    print(f"CDD (bitcoin-data.com): {len(d)} dni do {d['date'].max():%Y-%m-%d}; dni odrzucone jako niepełne w ostatnim roku: {int(bad[-365:].sum())}")


if __name__ == "__main__":
    main()
