"""Dzienne przepływy do spotowych ETF-ów na BTC w USA (Farside Investors), od 11.01.2024.

Strona farside.co.uk publikuje jedną tabelę z całą historią: przepływ netto
każdego ETF-u w mln USD na dzień sesji. Pobieramy ją jednym zapytaniem.

Kolumny: etf_flow_<ticker>_musd dla największych funduszy, etf_flow_total_musd
(suma), etf_flow_cum_musd (skumulowany napływ od startu ETF-ów).

Uwaga na czas: przepływy z dnia sesji (data w tabeli) znane są dopiero po
zamknięciu giełdy w USA (wieczorem czasu europejskiego), a Farside publikuje je
zwykle następnego dnia. W prognozach używaj ich z opóźnieniem co najmniej 1 dnia.
W dni bez sesji (weekendy, święta w USA) przepływu nie ma - zostaje brak danych.

Źródło zapasowe: Farside blokuje serwery GitHub Actions (HTTP 403). Wtedy nowe dni (po ostatnim dniu
w pliku) bierzemy z publicznego JSON-a DefiLlama (etfs.llama.fi/flows, dane z Farside; tylko suma, bez
rozbicia na fundusze). Zgodność na 738 wspólnych dniach (01.2024-12.2026): korelacja 1,0, jedna różnica
4,2 mln USD; DefiLlama pomija święta w USA, które Farside wpisuje jako 0 - w indeksie warstw (suma 7 dni,
brak = 0) to bez znaczenia.

Uruchomienie z katalogu głównego repo:
    python -m src.market.etf_flows
"""
import io
import os

import pandas as pd
import requests

URL = "https://farside.co.uk/bitcoin-etf-flow-all-data/"
LLAMA_URL = "https://etfs.llama.fi/flows"
OUT_PATH = os.path.join("data", "raw", "market", "etf_flows_daily.parquet")
MAIN_TICKERS = ["IBIT", "FBTC", "GBTC", "ARKB", "BITB"]


def _num(v) -> float:
    """'(95.1)' -> -95.1, '-' -> brak, '1,234.5' -> 1234.5"""
    s = str(v).strip().replace(",", "")
    if s in ("", "-", "nan"):
        return float("nan")
    if s.startswith("(") and s.endswith(")"):
        return -float(s[1:-1])
    return float(s)


def fetch_etf_flows() -> pd.DataFrame:
    resp = requests.get(URL, timeout=120)
    resp.raise_for_status()
    table = pd.read_html(io.StringIO(resp.text), attrs={"class": "etf"})[0]
    table.columns = [str(c).strip() for c in table.columns]
    table["date"] = pd.to_datetime(table["Date"], format="%d %b %Y", errors="coerce")
    table = table.dropna(subset=["date"])          # odrzuca wiersze podsumowań (Total, Average...)
    tickers = [c for c in table.columns if c not in ("Date", "date")]
    out = pd.DataFrame({"date": table["date"]})
    for t in tickers:
        out[f"etf_flow_{t.lower()}_musd"] = table[t].map(_num)
    total_col = "etf_flow_total_musd"
    keep = ["date", total_col] + [f"etf_flow_{t.lower()}_musd" for t in MAIN_TICKERS if t in tickers]
    out = out[keep].sort_values("date").reset_index(drop=True)
    out["etf_flow_cum_musd"] = out[total_col].fillna(0).cumsum()
    return out


def fetch_llama_total() -> pd.DataFrame:
    """Suma dziennych przepływów do spotowych ETF-ów na BTC (mln USD) z DefiLlama."""
    resp = requests.get(LLAMA_URL, timeout=60)
    resp.raise_for_status()
    d = pd.DataFrame(resp.json())
    d = d[d["gecko_id"] == "bitcoin"]
    out = pd.DataFrame({"date": pd.to_datetime(d["day"]).dt.tz_localize(None).dt.normalize(),
                        "etf_flow_total_musd": d["total_flow_usd"].astype(float) / 1e6})
    return out.dropna().drop_duplicates("date").sort_values("date").reset_index(drop=True)


def extend_with_llama(old: pd.DataFrame) -> tuple[pd.DataFrame, list[str]]:
    """Dopisuje do pliku z Farside dni późniejsze niż ostatni (tylko suma; fundusze = brak)."""
    new = fetch_llama_total()
    new = new[new["date"] > old["date"].max()]
    df = pd.concat([old, new], ignore_index=True).sort_values("date").reset_index(drop=True)
    df["etf_flow_cum_musd"] = df["etf_flow_total_musd"].fillna(0).cumsum()
    return df, [f"{d:%Y-%m-%d}" for d in new["date"]]


def main() -> None:
    try:
        df = fetch_etf_flows()
    except Exception as exc:                    # np. 403 z serwerów GitHuba
        if not os.path.exists(OUT_PATH):
            raise
        print(f"Farside niedostępne ({type(exc).__name__}: {str(exc)[:120]}) - nowe dni z DefiLlama")
        old = pd.read_parquet(OUT_PATH)
        old["date"] = pd.to_datetime(old["date"])
        df, added = extend_with_llama(old)
        print(f"DefiLlama: dopisane dni {', '.join(added) if added else 'brak (plik aktualny)'}")
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni sesji ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}) -> {OUT_PATH}")
    print(f"Skumulowany napływ: {df['etf_flow_cum_musd'].iloc[-1] / 1000:,.1f} mld USD; "
          f"największy napływ dzienny {df['etf_flow_total_musd'].max():,.0f} mln, "
          f"największy odpływ {df['etf_flow_total_musd'].min():,.0f} mln USD")


if __name__ == "__main__":
    main()
