"""H3, opis: komunikat Fed (14:00 ET) a konferencja prasowa (14:30 ET) oraz czy pierwszy ruch po danych się utrzymuje (pomysły VI-8 i VI-14).

OPIS, poza listą testów głównych. Reguły zapisane przed uruchomieniem (30.12.2026):
  1. Konferencja. Zaplanowane posiedzenia od 2019 r. (od tego roku konferencja jest po każdym) z komunikatem o 14:00 ET. Ruch = |zwrot| w oknie
     14:00-14:30 (komunikat) i 14:30-15:30 (konferencja), kontrola: te same godziny ET 7 dni wcześniej. Konferencja "rusza rynek", gdy sparowany
     test Wilcoxona (jednostronny) daje p < 0,05.
  2. Odwrócenie po komunikacie: korelacja rangowa zwrotu 14:00-14:30 ze zwrotem 14:30-15:30; ujemna = odwrócenie, dodatnia = kontynuacja; test permutacyjny
     dwustronny (9 999 losowań).
  3. Pierwsze 15 minut a kolejne 15-240 minut po CPI, NFP i FOMC: ta sama korelacja, osobno przed i po starcie ETF-ów; korekta Holma na sześć testów.

Uruchomienie z katalogu głównego repo (kilka sekund):
    python -m src.meta_risk.fomc_presser
Wynik: data/processed/events/fomc_presser.json
"""
import json
import os

import numpy as np
import pandas as pd
from scipy.stats import spearmanr, wilcoxon

OUT = os.path.join("data", "processed", "events", "fomc_presser.json")
ETF = pd.Timestamp("2024-01-11")
RNG = np.random.default_rng(20261230)


def perm(a: np.ndarray, b: np.ndarray) -> dict:
    r = spearmanr(a, b)[0]
    x, y = pd.Series(a).rank().to_numpy(), pd.Series(b).rank().to_numpy()
    x, y = (x - x.mean()) / x.std(), (y - y.mean()) / y.std()
    sim = np.array([x @ RNG.permutation(y) / len(x) for _ in range(9999)])
    return {"n": len(a), "korelacja": float(r), "p_permutacyjne": float((1 + (abs(sim) >= abs(r) - 1e-12).sum()) / 10000), "ten_sam_kierunek_pct": float(100 * np.mean(np.sign(a) == np.sign(b)))}


def main() -> None:
    k = pd.read_parquet("data/raw/market/btc_5m.parquet", columns=["ts", "close"]).set_index("ts")["close"].sort_index()
    k.index = k.index + pd.Timedelta(minutes=5)                              # cena w chwili zamknięcia świecy

    def ret(t0: pd.Series, a: int, b: int) -> np.ndarray:
        p = [k.reindex(t0 + pd.Timedelta(minutes=m)).to_numpy() for m in (a, b)]
        return 100 * np.log(p[1] / p[0])

    e = pd.read_parquet("data/processed/events/macro_5m.parquet")
    e["t"] = pd.to_datetime(e["event_time"])                                 # czas UTC
    e = e.drop_duplicates(["event_type", "t"]).sort_values("t")
    et = e["t"].dt.tz_localize("UTC").dt.tz_convert("America/New_York")
    print(e.groupby("event_type").size().to_dict())

    f = e[(e["event_type"] == "fomc") & (et.dt.hour == 14) & (et.dt.minute == 0) & (e["t"] >= "2019-01-01")].copy()
    back = (f["t"].dt.tz_localize("UTC").dt.tz_convert("America/New_York").dt.tz_localize(None) - pd.Timedelta(days=7)).dt.tz_localize("America/New_York").dt.tz_convert("UTC").dt.tz_localize(None)
    out = {"posiedzenia": len(f), "od": f"{f['t'].min():%Y-%m-%d}", "do": f"{f['t'].max():%Y-%m-%d}"}
    for name, a, b in (("komunikat_14:00-14:30", 0, 30), ("konferencja_14:30-15:30", 30, 90)):
        x, c = np.abs(ret(f["t"], a, b)), np.abs(ret(back, a, b))
        ok = np.isfinite(x) & np.isfinite(c)
        out[name] = {"n": int(ok.sum()), "mediana_pct": float(np.median(x[ok])), "kontrola_pct": float(np.median(c[ok])), "p_wilcoxon": float(wilcoxon(x[ok], c[ok], alternative="greater").pvalue)}
    s, c = ret(f["t"], 0, 30), ret(f["t"], 30, 90)
    ok = np.isfinite(s) & np.isfinite(c)
    out["odwrocenie_po_komunikacie"] = perm(s[ok], c[ok])

    rows = []
    for typ in ("cpi", "nfp", "fomc"):
        for era, m in (("przed ETF", e["t"] < ETF), ("po ETF", e["t"] >= ETF)):
            q = e[(e["event_type"] == typ) & m]
            a, b = ret(q["t"], 0, 15), ret(q["t"], 15, 240)
            ok = np.isfinite(a) & np.isfinite(b)
            rows.append({"publikacja": typ, "okres": era, **perm(a[ok], b[ok])})
    T = pd.DataFrame(rows).sort_values("p_permutacyjne")
    T["p_holm"] = np.minimum(np.maximum.accumulate(T["p_permutacyjne"].to_numpy() * np.arange(len(T), 0, -1)), 1)
    out["kontynuacja_15_240"] = T.to_dict("records")
    print(json.dumps({k: v for k, v in out.items() if k != "kontynuacja_15_240"}, ensure_ascii=False, indent=1))
    print(T.round(3).to_string(index=False))
    json.dump(out, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
