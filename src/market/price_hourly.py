"""Godzinowa cena BTC/USDT z Binance (przez CryptoDataDownload), od 2017-08.

To samo źródło co w src/hourly (dane drugiego zespołu), ale zapisywane osobno
w data/raw/market/, żeby nie ruszać ich plików i mieć dane aktualne do dziś.

Uwaga: zmienność zrealizowana liczona jest teraz w src/market/binance_klines.py ze świec 5-minutowych
(to źródło od 2025 r. ma luki - zwykle 22 z 24 godzin). Funkcja realized_volatility zostaje do
porównań; main() zapisuje tylko ceny godzinowe (używane przez premię Coinbase i GBTC).

Uruchomienie z katalogu głównego repo:
    python -m src.market.price_hourly
"""
import io
import os

import numpy as np
import pandas as pd
import requests

URL = "https://www.cryptodatadownload.com/cdd/Binance_BTCUSDT_1h.csv"
OUT_HOURLY = os.path.join("data", "raw", "market", "btc_price_hourly.parquet")
OUT_RV = os.path.join("data", "raw", "market", "btc_realized_vol_daily.parquet")
MIN_HOURS_PER_DAY = 20   # dni z większą luką w danych nie dostają RV


def fetch_hourly() -> pd.DataFrame:
    # requests zamiast pd.read_csv(URL): urllib na Windows nie widzi certyfikatu tej strony
    resp = requests.get(URL, timeout=180)
    resp.raise_for_status()
    df = pd.read_csv(io.StringIO(resp.text), skiprows=1)   # pierwszy wiersz to opis źródła
    df = df.rename(columns={
        "Date": "ts", "Open": "open", "High": "high", "Low": "low", "Close": "close",
        "Volume BTC": "volume_btc", "Volume USDT": "volume_usdt", "tradecount": "trades",
    })
    df["ts"] = pd.to_datetime(df["ts"], format="mixed")
    cols = ["ts", "open", "high", "low", "close", "volume_btc", "volume_usdt", "trades"]
    return df[cols].drop_duplicates("ts").sort_values("ts").reset_index(drop=True)


def realized_volatility(hourly: pd.DataFrame) -> pd.DataFrame:
    """Dzienna zmienność zrealizowana: pierwiastek z sumy kwadratów godzinowych log-zwrotów."""
    h = hourly.set_index("ts")["close"]
    # zwroty tylko między kolejnymi godzinami, żeby luka w danych nie dała sztucznego skoku
    ret = np.log(h).diff()
    ret[h.index.to_series().diff() != pd.Timedelta(hours=1)] = np.nan
    daily = ret.groupby(ret.index.normalize()).agg(
        rv=lambda r: np.sqrt((r.dropna() ** 2).sum()),
        hours=lambda r: r.notna().sum(),
    )
    daily.loc[daily["hours"] < MIN_HOURS_PER_DAY, "rv"] = np.nan
    daily.index.name = "date"
    return daily.reset_index()


def update_recent() -> None:
    """Tryb na żywo (GitHub Actions): dopisuje zamknięte godziny po ostatniej zapisanej, z publicznego API Binance.

    Bez tego kroku premia Coinbase stoi w miejscu bez żadnego błędu, bo liczy się tylko z godzin wspólnych dla obu giełd (tak było 24-29.12.2026).
    Starszej historii nie zmienia."""
    from src.market.binance_klines import COLS, REST_HOSTS, SYMBOL
    old = pd.read_parquet(OUT_HOURLY)
    now = pd.Timestamp.now(tz="UTC").tz_localize(None).floor("h")            # świeca otwarta o tej godzinie jeszcze trwa
    start, frames = old["ts"].max() + pd.Timedelta(hours=1), []
    while start < now:
        rows, err = None, None
        for host in REST_HOSTS:
            try:
                r = requests.get(f"{host}/api/v3/klines", params={"symbol": SYMBOL, "interval": "1h", "limit": 1000, "startTime": int(start.timestamp() * 1000),
                                                                  "endTime": int(now.timestamp() * 1000) - 1}, timeout=30)
                if r.status_code == 200:
                    rows = r.json()
                    break
                err = f"HTTP {r.status_code}"
            except requests.RequestException as exc:
                err = type(exc).__name__
        if rows is None:
            raise RuntimeError(f"API Binance niedostępne ({err})")
        if not rows:
            break
        k = pd.DataFrame(rows, columns=COLS)
        k["ts"] = pd.to_datetime(k["open_time"].astype("int64"), unit="ms")
        frames.append(k)
        start = k["ts"].max() + pd.Timedelta(hours=1)
    if frames:
        cols = ["ts", "open", "high", "low", "close", "volume_btc", "volume_usdt", "trades"]
        new = pd.concat(frames)[cols].astype({c: float for c in cols[1:-1]} | {"trades": "int64"})
        old = pd.concat([old, new], ignore_index=True).drop_duplicates("ts").sort_values("ts").reset_index(drop=True)
        old.to_parquet(OUT_HOURLY, index=False)
    print(f"Cena godzinowa Binance: +{sum(map(len, frames))} godzin, ostatnia {old['ts'].max()}")


def main() -> None:
    hourly = fetch_hourly()
    os.makedirs(os.path.dirname(OUT_HOURLY), exist_ok=True)
    hourly.to_parquet(OUT_HOURLY, index=False)

    expected = pd.date_range(hourly["ts"].min(), hourly["ts"].max(), freq="h")
    missing = expected.difference(hourly["ts"])
    print(f"Zapisano {len(hourly)} godzin ({hourly['ts'].min()} - {hourly['ts'].max()}) -> {OUT_HOURLY}")
    print(f"Brakujące godziny: {len(missing)} ({100 * len(missing) / len(expected):.2f}%)")



if __name__ == "__main__":
    main()
