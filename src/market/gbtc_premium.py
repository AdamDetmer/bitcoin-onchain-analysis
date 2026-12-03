"""Premia/dyskonto GBTC (Grayscale Bitcoin Trust) względem wartości posiadanych BTC, od 05.2015.

Przed ETF-ami spot (01.2024) GBTC był głównym sposobem, w jaki instytucje w USA kupowały
ekspozycję na BTC przez rachunek maklerski. Akcje nie dało się umorzyć na BTC, więc cena
odklejała się od wartości aktywów:
- premia (np. +100% w 2017, +40% pod koniec 2020) = popyt instytucji większy niż podaż akcji,
- dyskonto (do -49% w 12.2022) = instytucje chcą wyjść, a nie mogą.
To miara sentymentu instytucji sprzed ETF; po konwersji na ETF (11.01.2024) arbitraż
trzyma premię blisko zera, więc od 2024 szereg nie niesie już informacji.

premia = cena GBTC / (BTC na akcję * cena BTC) - 1

- cena GBTC: Yahoo Finance (zamknięcie sesji w USA, 16:00 czasu nowojorskiego),
- BTC na akcję: kwartalne raporty funduszu w SEC (EDGAR XBRL: liczba BTC / liczba akcji,
  od 31.12.2017). Między raportami ubywa go płynnie przez opłatę za zarządzanie
  (2% rocznie, od 11.01.2024 1,5%), więc interpolujemy log-liniowo; przed 2017-12-31
  cofamy się z opłatą 2% (fundusz pobierał ją od początku). Wyjątek: 31.07.2024 część BTC
  wydzielono do nowego funduszu (Mini Trust) - tam jest skok, nie płynny spadek,
- cena BTC: zamknięcie świecy godzinowej Binance o 16:00 czasu nowojorskiego (ten sam moment
  co zamknięcie GBTC); przed 08.2017 brak danych godzinowych - zamknięcie doby UTC.

Wartości tylko dla dni sesji w USA, znane po zamknięciu giełdy - w prognozach z opóźnieniem 1 dnia.

Wymaga wcześniej: python -m src.market.price oraz python -m src.market.price_hourly
Uruchomienie z katalogu głównego repo:
    python -m src.market.gbtc_premium
"""
import os

import numpy as np
import pandas as pd
import requests
import yfinance as yf

SEC_FACTS = "https://data.sec.gov/api/xbrl/companyfacts/CIK0001588489.json"   # Grayscale Bitcoin Trust
SEC_HEADERS = {"User-Agent": "bitcoin-thesis-research-script"}
PRICE_DAILY = os.path.join("data", "raw", "market", "btc_price_daily.parquet")
PRICE_HOURLY = os.path.join("data", "raw", "market", "btc_price_hourly.parquet")
ANCHORS_PATH = os.path.join("data", "raw", "market", "gbtc_btc_per_share_sec.parquet")
OUT_PATH = os.path.join("data", "raw", "market", "gbtc_premium_daily.parquet")
FEE_OLD, FEE_NEW = 0.02, 0.015
ETF_DATE = pd.Timestamp("2024-01-11")
SPINOFF_DATE = pd.Timestamp("2024-07-31")       # wydzielenie Grayscale Bitcoin Mini Trust


def fetch_sec_anchors() -> pd.DataFrame:
    """BTC na akcję na koniec każdego kwartału z raportów 10-Q/10-K."""
    resp = requests.get(SEC_FACTS, headers=SEC_HEADERS, timeout=60)
    resp.raise_for_status()
    facts = resp.json()["facts"]["us-gaap"]

    def series(name: str) -> pd.Series:
        rows = [x for unit in facts[name]["units"].values() for x in unit]
        df = pd.DataFrame(rows).sort_values("filed").drop_duplicates("end", keep="last")
        return df.set_index(pd.to_datetime(df["end"]))["val"].astype(float)

    df = pd.concat([series("InvestmentOwnedBalanceContracts").rename("btc_held"),
                    series("SharesOutstanding").rename("shares")], axis=1, sort=True).dropna()
    df["btc_per_share"] = df["btc_held"] / df["shares"]
    df.index.name = "date"
    return df.reset_index().sort_values("date")


def _fee(t: pd.Timestamp) -> float:
    return FEE_NEW if t >= ETF_DATE else FEE_OLD


def btc_per_share_daily(anchors: pd.DataFrame, start: str, end: pd.Timestamp) -> pd.Series:
    """Dzienna liczba BTC na akcję: log-liniowo między raportami, opłata poza ich zakresem."""
    a = anchors.set_index("date")["btc_per_share"]
    days = pd.date_range(start, end, freq="D")
    out = pd.Series(np.nan, index=days)
    first, last = a.index[0], a.index[-1]
    # przed pierwszym raportem i po ostatnim: stała opłata za zarządzanie
    before = days[days < first]
    out[before] = a.iloc[0] * np.exp(FEE_OLD * (first - before).days / 365)
    after = days[days > last]
    out[after] = a.iloc[-1] * np.exp(-FEE_NEW * (after - last).days / 365)
    for (t0, v0), (t1, v1) in zip(a.iloc[:-1].items(), a.iloc[1:].items()):
        seg = days[(days >= t0) & (days <= t1)]
        if t0 < SPINOFF_DATE <= t1:
            # przed wydzieleniem: spadek z opłatą od t0; od wydzielenia: z opłatą wstecz od t1
            pre, post = seg[seg < SPINOFF_DATE], seg[seg >= SPINOFF_DATE]
            out[pre] = v0 * np.exp(-_fee(t0) * (pre - t0).days / 365)
            out[post] = v1 * np.exp(_fee(t1) * (t1 - post).days / 365)
        else:
            w = (seg - t0).days / (t1 - t0).days
            out[seg] = np.exp((1 - w) * np.log(v0) + w * np.log(v1))
    return out


def btc_at_us_close(dates: pd.DatetimeIndex) -> pd.Series:
    """Cena BTC o 16:00 czasu nowojorskiego (zamknięcie świecy 15:00-16:00), wcześniej zamknięcie doby UTC."""
    h = pd.read_parquet(PRICE_HOURLY)
    ny = pd.to_datetime(h["ts"]).dt.tz_localize("UTC").dt.tz_convert("America/New_York")
    last_hour = ny.dt.hour.eq(15)                       # świeca otwarta o 15:00, zamknięta o 16:00
    hourly = pd.Series(h.loc[last_hour, "close"].values,
                       index=ny[last_hour].dt.tz_localize(None).dt.normalize().values)
    daily = pd.read_parquet(PRICE_DAILY).set_index("date")["price"]
    daily.index = pd.to_datetime(daily.index)
    return hourly.reindex(dates).fillna(daily.reindex(dates))


def build() -> pd.DataFrame:
    anchors = fetch_sec_anchors()
    anchors.to_parquet(ANCHORS_PATH, index=False)
    print(f"SEC: {len(anchors)} raportów kwartalnych ({anchors['date'].min():%Y-%m-%d} - {anchors['date'].max():%Y-%m-%d})")

    gbtc = yf.Ticker("GBTC").history(start="2015-01-01", auto_adjust=False)
    gbtc.index = gbtc.index.tz_localize(None).normalize()
    gbtc = gbtc[gbtc["Close"] > 0]
    dates = gbtc.index
    bps = btc_per_share_daily(anchors, f"{dates.min():%Y-%m-%d}", dates.max())

    df = pd.DataFrame({
        "date": dates,
        "gbtc_close": gbtc["Close"].values,
        "gbtc_volume_usd": (gbtc["Close"] * gbtc["Volume"]).values,
        "gbtc_btc_per_share": bps.reindex(dates).values,
        "btc_usd_at_us_close": btc_at_us_close(dates).values,
    })
    df["gbtc_nav"] = df["gbtc_btc_per_share"] * df["btc_usd_at_us_close"]
    # Yahoo przeskalował całą historię sprzed wydzielenia Mini Trust (31.07.2024) o wartość
    # wydzielonych akcji, bez zapisu w akcjach korporacyjnych. Współczynnik odtwarzamy z okresu
    # ETF przed wydzieleniem, gdy arbitraż (kreacja/umorzenie) trzymał premię przy zerze.
    etf_pre = df["date"].between(ETF_DATE + pd.Timedelta(days=20), SPINOFF_DATE - pd.Timedelta(days=1))
    factor = (df.loc[etf_pre, "gbtc_close"] / df.loc[etf_pre, "gbtc_nav"]).median()
    print(f"Korekta Yahoo za wydzielenie Mini Trust: ceny sprzed {SPINOFF_DATE:%Y-%m-%d} / {factor:.4f}")
    pre = df["date"] < SPINOFF_DATE
    df.loc[pre, ["gbtc_close", "gbtc_volume_usd"]] = df.loc[pre, ["gbtc_close", "gbtc_volume_usd"]] / factor
    df["gbtc_premium_pct"] = 100 * (df["gbtc_close"] / df["gbtc_nav"] - 1)
    df["gbtc_is_etf"] = (df["date"] >= ETF_DATE).astype("int8")
    return df.dropna(subset=["gbtc_premium_pct"]).reset_index(drop=True)


def main() -> None:
    df = build()
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni sesji ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}) -> {OUT_PATH}")
    yearly = df.groupby(df["date"].dt.year)["gbtc_premium_pct"].agg(["median", "min", "max"]).round(1)
    print(yearly.to_string())


if __name__ == "__main__":
    main()
