"""Kalendarz zdarzeń krypto: halvingi, włamania, upadki, regulacje, adopcja, szoki makro.

Dwa źródła:
1. Lista 50 zdarzeń z lat 2019-2025 z pracy Farzulla (2026), "Do Cryptocurrency Markets Differentiate
   Infrastructure from Regulatory Shocks?" (arXiv:2602.07046), repozytorium replikacyjne
   github.com/dissensus-ai/crypto-event-study (licencja MIT). Autor podaje źródła i uzasadnienie
   klasyfikacji każdego zdarzenia. Zdarzenia dotyczące tylko innych kryptowalut (np. aktualizacje
   Ethereum) zostają na liście, ale z btc_relevant = 0.
2. Własna lista (OWN_EVENTS) - lata 2012-2018, których tamta praca nie obejmuje, oraz zdarzenia
   ważne dla BTC dodane po 2019 (np. MicroStrategy, PayPal, Mt.Gox, wybory w USA). Tylko zdarzenia
   o powszechnie znanej dacie; przed użyciem w pracy warto sprawdzić datę w źródle z kolumny note.

Data zdarzenia = dzień (UTC), w którym informacja stała się publiczna. Część zdarzeń wypadła
wieczorem w USA, czyli już następnego dnia UTC - w event study używać okna co najmniej [0, +1].

Zapis:
- data/raw/events/crypto_events.parquet - lista zdarzeń,
- data/raw/events/crypto_events_daily.parquet - dzienne flagi event_<kategoria>, event_any
  oraz days_since_halving (faza cyklu halvingowego, znana z góry, bez zaglądania w przyszłość).

Uruchomienie z katalogu głównego repo:
    python -m src.events.crypto_events
"""
import io
import os

import pandas as pd
import requests

FARZULLA_URL = "https://raw.githubusercontent.com/dissensus-ai/crypto-event-study/HEAD/data/events.csv"
RAW_DIR = os.path.join("data", "raw", "events")
FARZULLA_PATH = os.path.join(RAW_DIR, "farzulla_events.csv")
OUT_LIST = os.path.join(RAW_DIR, "crypto_events.parquet")
OUT_DAILY = os.path.join(RAW_DIR, "crypto_events_daily.parquet")
START = "2012-01-01"

HALVINGS = ["2012-11-28", "2016-07-09", "2020-05-11", "2024-04-20"]

# kategoria dla każdego zdarzenia Farzulli (id -> kategoria); other_crypto = nie dotyczy BTC
FARZULLA_CATEGORY = {
    1: "collapse", 2: "regulation", 3: "hack", 4: "regulation", 5: "other_crypto", 6: "regulation",
    7: "macro_shock", 8: "halving", 9: "other_crypto", 10: "other_crypto", 11: "other_crypto",
    12: "regulation", 13: "adoption", 14: "adoption", 15: "regulation", 16: "regulation",
    17: "other_crypto", 18: "hack", 19: "regulation", 20: "regulation", 21: "technical",
    22: "technical", 23: "regulation", 24: "collapse", 25: "collapse", 26: "other_crypto", 27: "hack",
    28: "collapse", 29: "collapse", 30: "other_crypto", 31: "regulation", 32: "regulation",
    33: "regulation", 34: "regulation", 35: "regulation", 36: "regulation", 37: "regulation",
    38: "other_crypto", 39: "halving", 40: "other_crypto", 41: "regulation", 42: "other_crypto",
    43: "hack", 44: "regulation", 45: "regulation", 46: "regulation", 47: "other_crypto",
    48: "regulation", 49: "regulation", 50: "regulation",
}

# (data, kategoria, opis, uwaga/źródło do weryfikacji)
OWN_EVENTS = [
    ("2012-11-28", "halving", "Pierwszy halving BTC (50 -> 25 BTC)", "blok 210000"),
    ("2013-03-16", "macro_shock", "Cypr: porozumienie o podatku od depozytów bankowych", "Eurogrupa"),
    ("2013-03-18", "regulation", "FinCEN: wytyczne dla walut wirtualnych (FIN-2013-G001)", "FinCEN"),
    ("2013-10-02", "regulation", "FBI zamyka Silk Road", "DOJ"),
    ("2013-11-18", "regulation", "Przesłuchanie w Senacie USA o walutach wirtualnych", "Senat USA"),
    ("2013-12-05", "regulation", "Ludowy Bank Chin zakazuje instytucjom finansowym obrotu BTC", "PBoC"),
    ("2014-02-07", "collapse", "Mt.Gox wstrzymuje wypłaty BTC", "Mt.Gox"),
    ("2014-02-24", "collapse", "Mt.Gox wstrzymuje handel, strona znika", "Mt.Gox"),
    ("2014-02-28", "collapse", "Mt.Gox ogłasza upadłość w Japonii", "sąd w Tokio"),
    ("2014-03-25", "regulation", "IRS: BTC traktowany podatkowo jako majątek (Notice 2014-21)", "IRS"),
    ("2015-01-05", "hack", "Włamanie na Bitstamp (ok. 19 tys. BTC)", "Bitstamp"),
    ("2015-06-03", "regulation", "Nowy Jork: ostateczna wersja BitLicense", "NYDFS"),
    ("2015-09-17", "regulation", "CFTC uznaje BTC za towar (sprawa Coinflip)", "CFTC"),
    ("2016-07-09", "halving", "Drugi halving BTC (25 -> 12,5 BTC)", "blok 420000"),
    ("2016-08-02", "hack", "Włamanie na Bitfinex (ok. 120 tys. BTC)", "Bitfinex"),
    ("2017-03-10", "regulation", "SEC odrzuca ETF Winklevossów", "SEC"),
    ("2017-04-01", "regulation", "Japonia: BTC legalnym środkiem płatniczym (Payment Services Act)", "FSA Japan"),
    ("2017-08-01", "technical", "Rozwidlenie Bitcoin Cash", "blok 478558"),
    ("2017-08-24", "technical", "Aktywacja SegWit", "blok 481824"),
    ("2017-09-04", "regulation", "Chiny zakazują ICO", "PBoC"),
    ("2017-12-10", "adoption", "Start kontraktów futures na BTC na Cboe", "Cboe"),
    ("2017-12-18", "adoption", "Start kontraktów futures na BTC na CME", "CME"),
    ("2018-01-11", "regulation", "Korea Płd.: minister sprawiedliwości zapowiada zakaz giełd krypto", "MoJ Korea"),
    ("2018-01-26", "hack", "Włamanie na Coincheck (NEM, ok. 530 mln USD)", "Coincheck"),
    ("2018-03-07", "regulation", "SEC: oświadczenie o nielegalnych platformach handlu aktywami cyfrowymi", "SEC"),
    ("2018-03-14", "adoption", "Google zapowiada zakaz reklam krypto", "Google"),
    ("2018-04-05", "regulation", "Indie: bank centralny zakazuje bankom obsługi krypto", "RBI"),
    ("2018-06-10", "hack", "Włamanie na Coinrail", "Coinrail"),
    ("2018-06-20", "hack", "Włamanie na Bithumb", "Bithumb"),
    ("2018-11-15", "technical", "Wojna o hashrate przy rozwidleniu Bitcoin Cash", "BCH/BSV"),
    ("2019-04-25", "regulation", "Prokurator generalny NY oskarża Bitfinex/Tether", "NYAG"),
    ("2019-09-23", "adoption", "Start Bakkt (futures BTC z dostawą fizyczną)", "ICE"),
    ("2019-11-27", "hack", "Włamanie na Upbit", "Upbit"),
    ("2020-03-04", "regulation", "Indie: Sąd Najwyższy uchyla zakaz banku centralnego", "Sąd Najwyższy Indii"),
    ("2020-03-11", "macro_shock", "WHO ogłasza pandemię COVID-19", "WHO"),
    ("2020-08-11", "adoption", "MicroStrategy ogłasza pierwszy zakup BTC", "MicroStrategy"),
    ("2020-09-26", "hack", "Włamanie na KuCoin", "KuCoin"),
    ("2020-10-01", "regulation", "CFTC i DOJ oskarżają BitMEX", "CFTC/DOJ"),
    ("2020-10-21", "adoption", "PayPal wprowadza kupno i sprzedaż krypto", "PayPal"),
    ("2021-01-29", "adoption", "Elon Musk dodaje #bitcoin do opisu na Twitterze", "Twitter"),
    ("2021-05-12", "adoption", "Tesla wstrzymuje płatności w BTC (tweet Muska)", "Tesla"),
    ("2021-09-07", "regulation", "Salwador: BTC prawnym środkiem płatniczym (wejście w życie)", "Salwador"),
    ("2022-03-29", "hack", "Ujawnienie włamania na most Ronin (ok. 620 mln USD)", "Sky Mavis"),
    ("2022-11-02", "collapse", "CoinDesk publikuje bilans Alameda Research", "CoinDesk"),
    ("2022-11-08", "collapse", "FTX wstrzymuje wypłaty", "FTX"),
    ("2024-01-11", "adoption", "Start notowań spot ETF na BTC w USA", "NYSE/Nasdaq/Cboe"),
    ("2024-05-31", "hack", "Włamanie na DMM Bitcoin (ok. 4,5 tys. BTC)", "DMM"),
    ("2024-07-05", "market", "Mt.Gox zaczyna wypłaty BTC wierzycielom", "Mt.Gox trustee"),
    ("2024-07-18", "hack", "Włamanie na WazirX", "WazirX"),
    ("2024-11-05", "politics", "Wybory prezydenckie w USA", "-"),
    ("2025-01-23", "regulation", "USA: rozporządzenie prezydenta o aktywach cyfrowych", "Biały Dom"),
    ("2025-03-06", "regulation", "USA: rozporządzenie o Strategicznej Rezerwie Bitcoina", "Biały Dom"),
    ("2025-04-02", "macro_shock", "USA ogłaszają cła 'Liberation Day'", "Biały Dom"),
    ("2025-10-10", "macro_shock", "Zapowiedź 100% ceł na Chiny, rekordowe likwidacje na rynku krypto", "Biały Dom"),
]


def farzulla_events() -> pd.DataFrame:
    if not os.path.exists(FARZULLA_PATH):
        resp = requests.get(FARZULLA_URL, timeout=60)
        resp.raise_for_status()
        os.makedirs(RAW_DIR, exist_ok=True)
        with open(FARZULLA_PATH, "wb") as f:
            f.write(resp.content)
    df = pd.read_csv(FARZULLA_PATH)
    df["category"] = df["event_id"].map(FARZULLA_CATEGORY)
    if df["category"].isna().any():
        raise RuntimeError(f"Nowe zdarzenia bez kategorii: {df.loc[df['category'].isna(), 'event_id'].tolist()}")
    return pd.DataFrame({
        "date": pd.to_datetime(df["date"]), "category": df["category"], "event": df["title"],
        "source": "farzulla2026", "note": df["type"],
    })


def all_events() -> pd.DataFrame:
    own = pd.DataFrame(OWN_EVENTS, columns=["date", "category", "event", "note"])
    own["date"] = pd.to_datetime(own["date"])
    own["source"] = "własna lista"
    df = pd.concat([farzulla_events(), own], ignore_index=True)
    df["btc_relevant"] = (df["category"] != "other_crypto").astype("int8")
    dup = df.duplicated(["date", "category"], keep=False)
    if dup.any():
        print("Uwaga, możliwe duplikaty:\n", df[dup].to_string())
    return df.sort_values("date").reset_index(drop=True)


def daily(events: pd.DataFrame) -> pd.DataFrame:
    days = pd.date_range(START, pd.Timestamp.today().normalize(), freq="D")
    out = pd.DataFrame(index=days)
    btc = events[events["btc_relevant"] == 1]
    for cat, part in btc.groupby("category"):
        out[f"event_{cat}"] = part.groupby("date").size().reindex(days, fill_value=0).astype("int8")
    out["event_any"] = btc.groupby("date").size().reindex(days, fill_value=0).astype("int8")
    halvings = pd.to_datetime(HALVINGS)
    last = pd.Series(halvings, index=halvings).reindex(days, method="ffill")
    out["days_since_halving"] = (days - last.values).days.astype("float")
    out.index.name = "date"
    return out.reset_index()


def main() -> None:
    events = all_events()
    events.to_parquet(OUT_LIST, index=False)
    d = daily(events)
    d.to_parquet(OUT_DAILY, index=False)
    print(f"{len(events)} zdarzeń ({events['btc_relevant'].sum()} dotyczy BTC) -> {OUT_LIST}")
    print(events[events["btc_relevant"] == 1].groupby([events["date"].dt.year, "category"]).size()
          .unstack(fill_value=0).to_string())
    print(f"Dziennie: {len(d)} dni -> {OUT_DAILY}")


if __name__ == "__main__":
    main()
