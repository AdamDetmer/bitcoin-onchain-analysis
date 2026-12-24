"""Rynki tradycyjne, makro i indeksy niepewności - zmienne kontrolne z literatury.

- Yahoo Finance: S&P 500, Nasdaq, VIX (strach na akcjach), MOVE (strach na obligacjach),
  indeks dolara DXY, złoto, ropa WTI, rentowność 10-letnich obligacji USA,
  akcje "krypto-proxy": Coinbase (COIN, od 2021) i MicroStrategy/Strategy (MSTR).
- FRED (klucz opcjonalny: FRED_API_KEY w .env, inaczej plik CSV): EPU - dzienny indeks niepewności polityki gospodarczej
  (Baker, Bloom, Davis), stopa Fed, nachylenie krzywej 10Y-2Y, oczekiwana inflacja,
  spread obligacji korporacyjnych Baa (apetyt na ryzyko).
- GPR - dzienny indeks ryzyka geopolitycznego (Caldara, Iacoviello).

Rynki w USA działają w dni robocze, BTC codziennie: wartości z weekendów i świąt
uzupełniamy ostatnią znaną (najwyżej 4 dni), a us_session = 1 oznacza dzień sesji.
Zwroty (*_ret) liczymy tylko między dniami sesji; w dni bez sesji = 0.

Uruchomienie z katalogu głównego repo:
    python -m src.market.macro
"""
import io
import os
import time

import numpy as np
import pandas as pd
import requests
import yfinance as yf

OUT_PATH = os.path.join("data", "raw", "market", "macro_daily.parquet")
START = "2010-01-01"
FFILL_DAYS = 4
YAHOO = {
    "^GSPC": "sp500", "^IXIC": "nasdaq", "^VIX": "vix", "^MOVE": "move",
    "DX-Y.NYB": "dxy", "GC=F": "gold", "CL=F": "oil_wti", "^TNX": "us10y",
    "COIN": "coin_stock", "MSTR": "mstr_stock",
}
RETURNS = ["sp500", "nasdaq", "dxy", "gold", "oil_wti", "coin_stock", "mstr_stock"]
FRED = {
    "USEPUINDXD": "epu_daily", "DFF": "fed_funds", "T10Y2Y": "yield_curve_10y2y",
    # spread Baa (Moody's) - pełna historia; spread high-yield ICE jest na FRED tylko za ostatnie 3 lata
    "T10YIE": "breakeven_10y", "BAA10Y": "baa_spread",
}
FRED_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv"
GPR_URL = "https://www.matteoiacoviello.com/gpr_files/data_gpr_daily_recent.xls"


def fetch_yahoo() -> pd.DataFrame:
    cols = {}
    for ticker, name in YAHOO.items():
        for attempt in range(1, 4):
            h = yf.Ticker(ticker).history(start=START, auto_adjust=True)
            if not h.empty:
                break
            time.sleep(10 * attempt)
        if h.empty:
            print(f"Yahoo {ticker}: brak danych, pomijam")
            continue
        s = h["Close"]
        s.index = pd.to_datetime(s.index).tz_localize(None).normalize()
        cols[name] = s[~s.index.duplicated()]
        print(f"Yahoo {ticker} -> {name}: {len(s)} sesji od {s.index.min():%Y-%m-%d}")
    return pd.DataFrame(cols)


FRED_API = "https://api.stlouisfed.org/fred/series/observations"


def _fred_key() -> str | None:
    if os.environ.get("FRED_API_KEY"):
        return os.environ["FRED_API_KEY"]
    if os.path.exists(".env"):
        for line in open(".env", encoding="utf-8"):
            if line.strip().startswith("FRED_API_KEY="):
                return line.split("=", 1)[1].strip().strip('"').strip("'") or None
    return None


def _fred_series(sid: str) -> pd.Series:
    """Szereg z FRED: oficjalne API (jeśli jest darmowy klucz FRED_API_KEY w .env), inaczej plik CSV."""
    key = _fred_key()
    if key:
        resp = requests.get(FRED_API, params={"series_id": sid, "api_key": key, "file_type": "json",
                                              "observation_start": START}, timeout=120)
        resp.raise_for_status()
        obs = pd.DataFrame(resp.json()["observations"])
        s = pd.to_numeric(obs["value"], errors="coerce")
        s.index = pd.to_datetime(obs["date"])
        return s.dropna()
    resp = requests.get(FRED_URL, params={"id": sid, "cosd": START}, timeout=120)
    resp.raise_for_status()
    df = pd.read_csv(io.StringIO(resp.text))
    s = pd.to_numeric(df[sid], errors="coerce")
    s.index = pd.to_datetime(df["observation_date"])
    return s.dropna()


def fetch_fred() -> pd.DataFrame:
    """Przy błędzie pobierania (np. 403 z FRED bez klucza) zostawia ostatnie zapisane wartości szeregu,
    żeby jedno niedostępne źródło nie zatrzymało odświeżania pozostałych danych makro."""
    old = pd.read_parquet(OUT_PATH).set_index("date") if os.path.exists(OUT_PATH) else pd.DataFrame()
    cols = {}
    for sid, name in FRED.items():
        try:
            s = _fred_series(sid)
            print(f"FRED {sid} -> {name}: {len(s)} obserwacji")
        except Exception as exc:                      # noqa: BLE001
            if name not in old.columns:
                raise
            s = old[name].dropna()
            s = s[~s.index.duplicated()]
            print(f"FRED {sid}: błąd pobierania ({type(exc).__name__}), zostają dane do {s.index.max():%Y-%m-%d}")
        cols[name] = s
    return pd.DataFrame(cols)


def fetch_gpr() -> pd.DataFrame:
    resp = requests.get(GPR_URL, timeout=120)
    resp.raise_for_status()
    df = pd.read_excel(io.BytesIO(resp.content))            # wymaga xlrd (stary format .xls)
    df["date"] = pd.to_datetime(df["DAY"].astype(int).astype(str), format="%Y%m%d")
    out = df.set_index("date")[["GPRD", "GPRD_ACT", "GPRD_THREAT"]]
    out.columns = ["gpr_daily", "gpr_acts", "gpr_threats"]
    print(f"GPR: {len(out)} dni do {out.index.max():%Y-%m-%d}")
    return out.loc[START:]


def build_macro() -> pd.DataFrame:
    yahoo = fetch_yahoo()
    session = yahoo["sp500"].notna()
    # zwroty logarytmiczne między kolejnymi sesjami danego instrumentu
    rets = {f"{c}_ret": np.log(yahoo[c].dropna()).diff() for c in RETURNS if c in yahoo}
    days = pd.date_range(START, pd.Timestamp.today().normalize(), freq="D")
    df = yahoo.reindex(days).ffill(limit=FFILL_DAYS)
    df["us_session"] = session.reindex(days, fill_value=False).astype("int8")
    for name, r in rets.items():
        df[name] = r.reindex(days).fillna(0.0).where(df[name.removesuffix("_ret")].notna())
    other = pd.concat([fetch_fred(), fetch_gpr()], axis=1).reindex(days)
    other = other.ffill(limit=FFILL_DAYS)
    df = pd.concat([df, other], axis=1)
    df["vix_log"] = np.log(df["vix"])
    df["epu_log"] = np.log1p(df["epu_daily"])
    df.index.name = "date"
    return df.reset_index()


def main() -> None:
    df = build_macro()
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni, {df.shape[1] - 1} kolumn ({df['date'].min():%Y-%m-%d} - "
          f"{df['date'].max():%Y-%m-%d}) -> {OUT_PATH}")


if __name__ == "__main__":
    main()
