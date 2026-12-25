"""Tanie dodatkowe miary dzienne (pomysły IV-6, IV-29, IV-31 i IV-35). Wszystkie znane do końca dnia t (UTC).

  liq_cs, liq_ar  - spread Corwina-Schultza (2012) i Abdiego-Ranaldo (2017) z dziennych świec Binance, średnia 7 dni, w %;
  liq_amihud      - miara Amihuda: |zwrot| / obrót (mld USD), log średniej z 7 dni;
  cme_basis       - bazis kontraktu CME (Yahoo BTC=F, najbliższy termin) wobec spotu w USD (Coinbase) z tej samej godziny (15:00-16:00 w Nowym
                    Jorku), w skali roku; przy mniej niż 7 dniach do wygaśnięcia pomijamy (dzielenie przez prawie zero);
  net_liq_28d     - płynność netto Fed: WALCL - TGA (WDTGAL) - reverse repo (RRPONTSYD), zmiana log z 28 dni. Bilans jest ze środy i wychodzi
                    w czwartek po 16:30 w Nowym Jorku, więc przesuwamy go o 2 dni, a reverse repo o 1 dzień. Dane po rewizjach (nie ALFRED);
  etf_premium     - premia IBIT i FBTC: log(zamknięcie / cena BTC w USD o 16:00 w Nowym Jorku) minus mediana z poprzednich 20 sesji. Mediana
                    zastępuje liczbę BTC na akcję (maleje o ok. 0,001% dziennie), więc mierzymy odchylenie, a nie poziom premii.
Spot w USD z Coinbase, a nie z Binance: para z USDT dodaje odchylenie kursu USDT (src.risk.premium_parts).

Uruchomienie z katalogu głównego repo (ok. 1 min):
    python -m src.market.extra_series
Wynik: data/raw/market/extra_series_daily.parquet
"""
import os

import numpy as np
import pandas as pd

RAW = os.path.join("data", "raw", "market")
OUT = os.path.join(RAW, "extra_series_daily.parquet")


def liquidity() -> pd.DataFrame:
    h = pd.read_parquet(os.path.join(RAW, "btc_price_hourly.parquet")).set_index("ts")
    d = h.resample("D").agg({"high": "max", "low": "min", "close": "last", "volume_usdt": "sum"})
    d = d[h["close"].resample("D").size() >= 20].asfreq("D")
    H, L, c = np.log(d["high"]), np.log(d["low"]), np.log(d["close"])
    beta = (H - L) ** 2 + (H.shift() - L.shift()) ** 2
    gamma = (pd.concat([H, H.shift()], axis=1).max(axis=1, skipna=False) - pd.concat([L, L.shift()], axis=1).min(axis=1, skipna=False)) ** 2
    k = 3 - 2 * np.sqrt(2)
    a = (np.sqrt(2 * beta) - np.sqrt(beta)) / k - np.sqrt(gamma / k)
    cs = (2 * (np.exp(a) - 1) / (1 + np.exp(a))).clip(lower=0)
    eta = (H + L) / 2
    ar2 = 4 * (c.shift() - eta.shift()) * (c.shift() - eta)                      # para (t-1, t), znana w dniu t
    m = lambda s: s.rolling(7, min_periods=5).mean()
    amihud = (c.diff().abs() / (d["volume_usdt"] / 1e9)).replace([np.inf], np.nan)
    return pd.DataFrame({"liq_cs": 100 * m(cs), "liq_ar": 100 * np.sqrt(m(ar2).clip(lower=0)), "liq_amihud": np.log(m(amihud))})


def spot_usd_ny(hour: int = 15) -> pd.Series:
    """Cena BTC w USD (Coinbase) na koniec świecy otwartej o `hour` w Nowym Jorku."""
    h = pd.read_parquet(os.path.join(RAW, "coinbase_hourly.parquet"))
    ny = h["ts"].dt.tz_localize("UTC").dt.tz_convert("America/New_York")
    m = ny.dt.hour == hour
    s = pd.Series(h.loc[m, "close"].to_numpy(), index=ny[m].dt.tz_localize(None).dt.normalize())
    return s[~s.index.duplicated()]


def yahoo(t: str) -> pd.Series:
    import yfinance as yf
    s = yf.Ticker(t).history(start="2017-12-01", auto_adjust=False)["Close"]
    s.index = pd.to_datetime(s.index).tz_localize(None).normalize()
    return s[~s.index.duplicated()]


def cme_basis(spot: pd.Series) -> pd.Series:
    f = yahoo("BTC=F")
    last_fri = lambda p: (p.end_time.normalize() - pd.Timedelta(days=(p.end_time.dayofweek - 4) % 7))
    exp = pd.Series([(lambda e, d: e if e >= d else last_fri(d.to_period("M") + 1))(last_fri(d.to_period("M")), d) for d in f.index], index=f.index)
    days = (exp - f.index.to_series()).dt.days
    return (100 * np.log(f / spot.reindex(f.index)) * 365 / days.where(days >= 7)).rename("cme_basis")


def net_liquidity() -> pd.Series:
    from src.market.macro import _fred_series
    w, t, r = (_fred_series(x) for x in ("WALCL", "WDTGAL", "RRPONTSYD"))         # mln, mln, mld USD
    days = pd.date_range("2015-01-01", pd.Timestamp.today().normalize())
    f = lambda s, lag: s.sort_index().shift(lag, freq="D").reindex(days, method="ffill")
    n = f(w, 2) - f(t, 2) - 1000 * f(r, 1).fillna(0)
    return (100 * np.log(n / n.shift(28))).rename("net_liq_28d")


def etf_premium(spot: pd.Series) -> pd.Series:
    out = []
    for t in ("IBIT", "FBTC"):
        r = np.log(yahoo(t).loc["2024-01-11":] / spot).dropna()
        out.append(100 * (r - r.shift().rolling(20, min_periods=5).median()))
    return pd.concat(out, axis=1).mean(axis=1).rename("etf_premium")


def main() -> None:
    spot = spot_usd_ny()
    d = pd.concat([liquidity(), cme_basis(spot), net_liquidity(), etf_premium(spot)], axis=1).sort_index().loc["2017-08-17":]
    d.rename_axis("date").reset_index().to_parquet(OUT, index=False)
    print(d.describe().round(3).to_string()); print("ostatni dzień:", {c: f"{d[c].last_valid_index():%Y-%m-%d}" for c in d}); print(d.corr().round(2).to_string())
    print(d.groupby(d.index.year).median().round(3).to_string())


if __name__ == "__main__":
    main()
