"""Które dane z USA poza CPI, NFP i Fed ruszają Bitcoina (trzecia lista pomysłów, pkt 15). Opis, nie test hipotezy.

Sprawdzamy: PPI, PCE, sprzedaż detaliczną, JOLTS (wolne miejsca pracy), wnioski o zasiłek oraz aukcje obligacji 10- i 30-letnich.
CPI, NFP i Fed są w tabeli jako punkt odniesienia, policzone tą samą miarą.

USTALONE PRZED URUCHOMIENIEM (31.12.2026):
  - od 2018 r.; godziny nowojorskie: 8:30 (PPI, PCE, sprzedaż, zasiłki, CPI, NFP, PKB), 10:00 (JOLTS), 14:00 (Fed), aukcje o godzinie zamknięcia
    ofert z danych Departamentu Skarbu (zwykle 13:00);
  - zdarzenie "czyste": w promieniu 60 minut nie ma innej publikacji z listy. Zasiłki ukazują się co tydzień, więc nie wykluczają innych, ale same
    są wykluczane, gdy cokolwiek się z nimi pokrywa;
  - tło: ta sama godzina nowojorska w 20 poprzednich dniach roboczych bez publikacji (zasiłki się liczą). Tydzień wcześniej się nie nadaje, bo
    zasiłki wychodzą co czwartek;
  - miara główna: zmienność z trzech świec 5-minutowych po publikacji podzielona przez medianę tła. Pomocniczo: wielkość ruchu w 15 minut;
  - mediana z przedziałem 99% (bootstrap, 5000 losowań), bo porównujemy dziesięć rodzajów zdarzeń. "Rusza Bitcoina" = cały przedział powyżej 1;
  - osobno: przed ETF-ami i po nich, bez rozstrzygania o różnicy;
  - aukcje: popyt = stosunek ofert do sprzedaży minus średnia z 6 poprzednich aukcji tego samego typu; korelacja rang ze zwrotem BTC w godzinę
    po zamknięciu ofert, przedział 90%.
Rozbicie na 2018-2021, 2022 - start ETF-ów i po ETF-ach dodano PO obejrzeniu wyników (klucz `lata_po_fakcie`).
Zastrzeżenie: po zamknięciu urzędów w 2025 r. część publikacji mogła wyjść o innej godzinie; dni bierzemy z FRED, godzinę zakładamy stałą.

Uruchomienie z katalogu głównego repo (ok. 1 min, darmowy klucz FRED_API_KEY w .env):
    python -m src.meta_risk.other_releases
Wynik: data/raw/events/other_releases.parquet, data/processed/events/other_releases.json
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd
import requests

from src.market.macro import _fred_key

RAW, OUT = os.path.join("data", "raw", "events", "other_releases.parquet"), os.path.join("data", "processed", "events", "other_releases.json")
FRED = {"PPI": (46, "08:30"), "PCE": (54, "08:30"), "sprzedaż detaliczna": (9, "08:30"), "JOLTS": (192, "10:00"), "zasiłki": (180, "08:30")}
AUCTIONS = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query"
START, ETF, BARS, N_BG = "2018-01-01", pd.Timestamp("2024-01-11"), 3, 20
REFERENCE = ("CPI", "NFP", "Fed")


def download() -> pd.DataFrame:
    rows = []
    for name, (rid, hour) in FRED.items():
        r = requests.get("https://api.stlouisfed.org/fred/release/dates", timeout=60, params={"release_id": rid, "api_key": _fred_key(), "file_type": "json", "realtime_start": START, "limit": 10000})
        if not r.ok:                                   # bez raise_for_status: komunikat błędu zawierałby klucz
            raise RuntimeError(f"FRED, publikacja {rid}: kod {r.status_code}")
        rows += [(name, x["date"], hour, np.nan) for x in r.json()["release_dates"]]
    r = requests.get(AUCTIONS, timeout=60, params={"filter": f"auction_date:gte:{START},security_type:in:(Note,Bond)", "page[size]": "5000", "sort": "auction_date"})
    r.raise_for_status()
    a = pd.DataFrame(r.json()["data"])
    a = a[a["original_security_term"].isin(["10-Year", "30-Year"]) & (a["inflation_index_security"] == "No") & (a["floating_rate"] == "No")]
    a["btc_ratio"] = pd.to_numeric(a["bid_to_cover_ratio"], errors="coerce")
    a["hour"] = pd.to_datetime(a["closing_time_comp"], format="%I:%M %p", errors="coerce").dt.strftime("%H:%M")
    a = a.dropna(subset=["btc_ratio", "hour"])
    rows += [("aukcja " + t.replace("-Year", "-letnich"), d, h, b) for t, d, h, b in zip(a["original_security_term"], a["auction_date"], a["hour"], a["btc_ratio"])]
    d = pd.DataFrame(rows, columns=["rodzaj", "dzien", "godzina", "popyt"]).drop_duplicates(["rodzaj", "dzien"])
    d["dzien"] = pd.to_datetime(d["dzien"])
    d.to_parquet(RAW, index=False)
    return d


def reference() -> pd.DataFrame:
    m = pd.read_parquet("data/raw/events/macro_releases.parquet")
    m = m[m["series"].isin(["cpi", "nfp", "gdp"])]
    f = pd.read_parquet("data/raw/text/fomc_statements.parquet").query("not unscheduled")
    return pd.concat([pd.DataFrame({"rodzaj": m["series"].map({"cpi": "CPI", "nfp": "NFP", "gdp": "PKB"}), "dzien": pd.to_datetime(m["date"]), "godzina": "08:30"}),
                      pd.DataFrame({"rodzaj": "Fed", "dzien": pd.to_datetime(f["date"]), "godzina": "14:00"})])


def to_utc(ny: pd.Series | pd.DatetimeIndex) -> pd.DatetimeIndex:
    return pd.DatetimeIndex(ny).tz_localize("America/New_York").tz_convert("UTC").tz_localize(None)


class Candles:
    """Świece 5-minutowe BTC; `at` zwraca (ruch %, zmienność %) z pierwszych `bars` świec od chwili t."""

    def __init__(self) -> None:
        d = pd.read_parquet("data/raw/market/btc_5m.parquet", columns=["ts", "close"]).sort_values("ts").drop_duplicates("ts")
        s = d.set_index("ts")["close"].asfreq("5min")
        self.start, self.p = s.index[0], np.log(s.to_numpy(float))

    def at(self, t: pd.Timestamp, bars: int = BARS) -> tuple[float, float]:
        i = int((t - self.start) // pd.Timedelta(minutes=5))
        if i < 1 or i + bars > len(self.p):
            return np.nan, np.nan
        w = 100 * np.diff(self.p[i - 1:i + bars])
        return float(w.sum()), float(np.sqrt((w ** 2).sum()))


def ci(x: np.ndarray, level: float, stat=np.median, n: int = 5000) -> list[float]:
    rng = np.random.default_rng(0)
    b = stat(x[rng.integers(0, len(x), (n, len(x)))], axis=1)
    return [float(v) for v in np.quantile(b, [(1 - level) / 2, (1 + level) / 2])]


def main() -> None:
    d = pd.concat([download(), reference()], ignore_index=True)
    d = d[d["dzien"] >= START].reset_index(drop=True)
    d["ny"] = d["dzien"] + pd.to_timedelta(d["godzina"] + ":00")
    d["utc"] = to_utc(d["ny"])
    C, big = Candles(), d[d["rodzaj"] != "zasiłki"]
    d["czyste"] = [not ((big["ny"].sub(r.ny).abs() <= pd.Timedelta(minutes=60)) & (big["rodzaj"] != r.rodzaj)).any() for r in d.itertuples()]
    busy = d["ny"]
    rows = []
    for r in d[d["czyste"]].itertuples():
        bg, day = [], r.ny
        while len(bg) < N_BG and day > r.ny - pd.Timedelta(days=60):
            day -= pd.offsets.BDay()
            if not (busy.sub(day).abs() <= pd.Timedelta(minutes=60)).any():
                bg.append(C.at(to_utc([day])[0]))
        b = np.array(bg, float).reshape(-1, 2)
        b = b[np.isfinite(b).all(axis=1)]
        ret, rv = C.at(r.utc)
        if len(b) >= 10 and np.isfinite(rv):
            rows.append({"rodzaj": r.rodzaj, "dzien": r.dzien, "rv_x": rv / np.median(b[:, 1]), "ruch_x": abs(ret) / np.median(np.abs(b[:, 0])), "ruch_pct": abs(ret), "zwrot_1h": C.at(r.utc, 12)[0], "popyt": r.popyt})
    E = pd.DataFrame(rows).sort_values("dzien")
    out = []
    for name, g in E.groupby("rodzaj"):
        o = {"rodzaj": name, "n": len(g), "zmiennosc_x": float(g["rv_x"].median()), "zmiennosc_ci": ci(g["rv_x"].to_numpy(), .99), "ruch_x": float(g["ruch_x"].median()), "ruch_ci": ci(g["ruch_x"].to_numpy(), .99), "ruch_pct": float(g["ruch_pct"].median())}
        o["rusza"] = o["zmiennosc_ci"][0] > 1
        for k, s in (("przed_etf", g[g["dzien"] < ETF]), ("po_etf", g[g["dzien"] >= ETF])):
            o[k] = {"n": len(s), "zmiennosc_x": float(s["rv_x"].median()), "ci": ci(s["rv_x"].to_numpy(), .99)}
        o["lata_po_fakcie"] = {k: {"n": len(s), "zmiennosc_x": float(s["rv_x"].median()), "ci": ci(s["rv_x"].to_numpy(), .99)} for k, s in
                               (("2018–2021", g[g["dzien"] < "2022"]), ("2022 – przed ETF-ami", g[(g["dzien"] >= "2022") & (g["dzien"] < ETF)]), ("po ETF-ach", g[g["dzien"] >= ETF]))}
        out.append(o)
    out.sort(key=lambda o: -o["zmiennosc_x"])
    A = E[E["rodzaj"].str.startswith("aukcja")].copy()
    A["zaskoczenie"] = A.groupby("rodzaj")["popyt"].transform(lambda s: s - s.shift(1).rolling(6).mean())
    A = A.dropna(subset=["zaskoczenie", "zwrot_1h"])
    x, y = A["zaskoczenie"].to_numpy(), A["zwrot_1h"].to_numpy()
    rng = np.random.default_rng(0)
    boot = [pd.Series(x[i]).corr(pd.Series(y[i]), method="spearman") for i in rng.integers(0, len(x), (2000, len(x)))]
    res = {"wyniki": out, "aukcje_popyt": {"n": len(A), "korelacja": float(A["zaskoczenie"].corr(A["zwrot_1h"], method="spearman")), "ci": [float(v) for v in np.quantile(boot, [.05, .95])]},
           "wykluczone_nakladajace_sie": d.loc[~d["czyste"], "rodzaj"].value_counts().to_dict()}
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    pd.set_option("display.width", 250, "display.max_columns", 30)
    T = pd.DataFrame(out)
    for k in ("przed_etf", "po_etf"):
        T[k] = T[k].map(lambda v: f"{v['zmiennosc_x']:.2f} ({v['ci'][0]:.2f}-{v['ci'][1]:.2f}), n={v['n']}")
    T["lata_po_fakcie"] = T["lata_po_fakcie"].map(lambda v: " | ".join(f"{x['zmiennosc_x']:.2f} n={x['n']}" for x in v.values()))
    print(T.drop(columns=["ruch_ci"]).round(2).to_string(index=False)); print(res["aukcje_popyt"], res["wykluczone_nakladajace_sie"])


if __name__ == "__main__":
    main()
