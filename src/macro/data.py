"""Dane do H7: zsynchronizowane zwroty BTC i rynków tradycyjnych, niepewność, reżimy.

Problem asynchronicznych cen: dzienna cena BTC w panelu to zamknięcie o 00:00 UTC, a rynki w USA
zamykają się o 16:00 czasu nowojorskiego (20:00/21:00 UTC). Korelacja zwrotów z różnych godzin jest
zaniżona (efekt Eppsa). Dlatego cenę BTC bierzemy z 5-minutowych świec Binance dokładnie o 16:00 ET
w dni sesji (dostępne od 08.2017) i liczymy zwroty z sesji na sesję - weekendowy ruch BTC trafia do
zwrotu poniedziałkowego, tak jak dla akcji. Dla odporności - zwroty tygodniowe (piątek-piątek).

Uwaga: złoto, ropa i dolar to kontrakty / indeksy z zamknięciem nie dokładnie o 16:00 ET (Yahoo) -
dla nich synchronizacja jest przybliżona.
"""
import os
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

PANEL = "data/processed/sentiment_panel.parquet"
BTC_5M = "data/raw/market/btc_5m.parquet"
REG = "data/processed/regimes"
START = pd.Timestamp("2017-08-18")
NY = ZoneInfo("America/New_York")

# zwroty logarytmiczne (%) albo zmiany (punkty) - nazwa: (kolumna panelu, sposób)
MARKETS = {
    "BTC": (None, "logret"),
    "S&P 500": ("sp500", "logret"),
    "Nasdaq": ("nasdaq", "logret"),
    "złoto": ("gold", "logret"),
    "dolar (DXY)": ("dxy", "logret"),
    "ropa WTI": ("oil_wti", "logret"),
    "rentowność 10Y": ("us10y", "diff"),
    "VIX": ("vix", "logret"),
    "MOVE": ("move", "logret"),
    "COIN": ("coin_stock", "logret"),
    "MSTR": ("mstr_stock", "logret"),
}


def btc_at_us_close(days: pd.DatetimeIndex) -> pd.Series:
    """Cena BTC/USDT z zamknięcia świecy kończącej się o 16:00 ET w podane dni (świeca otwarta 15:55 ET);
    gdy jej brak - ostatnia wcześniejsza świeca."""
    k = pd.read_parquet(BTC_5M, columns=["ts", "close"]).set_index("ts")["close"].sort_index()
    ts = pd.DatetimeIndex([pd.Timestamp(d.year, d.month, d.day, 16, 0, tzinfo=NY).tz_convert("UTC").tz_localize(None)
                           for d in days]) - pd.Timedelta(minutes=5)
    pos = k.index.searchsorted(ts, side="right") - 1
    return pd.Series(k.to_numpy()[pos], index=days)


def daily_frame(panel: pd.DataFrame | None = None) -> pd.DataFrame:
    """Dni sesji w USA od 08.2017: zwroty / zmiany wszystkich rynków (%) z sesji na sesję."""
    p = (pd.read_parquet(PANEL) if panel is None else panel).set_index("date").sort_index()
    days = p.index[(p["us_session"] == 1) & (p.index >= START)]
    lv = pd.DataFrame(index=days)
    lv["BTC"] = btc_at_us_close(days)
    for name, (col, _) in MARKETS.items():
        if col:
            lv[name] = p.loc[days, col]
    out = pd.DataFrame(index=days)
    for name, (_, how) in MARKETS.items():
        s = lv[name].where(lv[name] > 0) if how == "logret" else lv[name]
        out[name] = 100 * np.log(s).diff() if how == "logret" else s.diff()
    return out


def weekly_frame(daily: pd.DataFrame) -> pd.DataFrame:
    """Zwroty tygodniowe (ostatnia sesja tygodnia do ostatniej sesji poprzedniego): suma zwrotów log."""
    return daily.resample("W-FRI").sum(min_count=3)


def regime_by_day(index: pd.DatetimeIndex) -> pd.Series:
    """Reżim burzliwy (1) / spokojny (0) z tygodniowego modelu Markowa (notebook 03): P(burzliwy) > 0,5.
    Uwaga: prawdopodobieństwo wygładzone (z całej próby) - do opisu zależności w reżimach, nie do prognoz."""
    wk = pd.read_parquet(os.path.join(REG, "weekly_regimes.parquet"))["k2_r1"]
    turb = (wk > 0.5).astype(float)
    week_end = index.to_period("W-SUN").to_timestamp(how="end").normalize()
    return pd.Series(turb.reindex(week_end).to_numpy(), index=index)


def uncertainty_frame(panel: pd.DataFrame | None = None) -> pd.DataFrame:
    """Dzienne miary niepewności i stresu (wszystkie dni kalendarza), standaryzowane względem
    poprzednich 365 dni (bez zaglądania w przyszłość), średnia z 7 dni."""
    from src.divergence.index import rolling_z
    p = (pd.read_parquet(PANEL) if panel is None else panel).set_index("date").sort_index()
    raw = {
        "VIX": np.log(p["vix"]), "MOVE": np.log(p["move"]), "EPU (polityka gosp. USA)": np.log(p["epu_daily"]),
        "GPR (ryzyko geopolityczne)": np.log1p(p["gpr_daily"]), "UCRY (niepewność polityki krypto)": p["ucry_policy"],
        "UCRY (niepewność cen krypto)": p["ucry_price"], "ICEA (uwaga krypto)": p["icea"],
        "TEU (niepewność z Twittera)": np.log(p["teu_wgt"]), "spread Baa": p["baa_spread"],
        "krzywa 10Y-2Y": p["yield_curve_10y2y"], "DXY": np.log(p["dxy"]),
    }
    return pd.DataFrame({k: rolling_z(v.ffill(limit=7).rolling(7, min_periods=3).mean()) for k, v in raw.items()})
