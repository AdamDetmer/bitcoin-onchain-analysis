"""Czy późniejsze poprawki plików Binance zmieniają H8? Kontrola wersji danych (opis, nie test hipotezy).

Kontekst: w dniach 31.12.2021–13.12.2022 panel nie ma pozycji największych traderów (top_pos_ls) przez 315 dni. Skrypt sprawdza dzień po dniu, czy pola źródłowe
w plikach "metrics" są puste, i kiedy Binance ostatnio zmieniło każdy plik (nagłówek Last-Modified). Potem liczy H8 własnym kodem (src/summary/raw_to_h8.py)
na panelu z podmienionymi wartościami top_pos_ls i all_acc_ls: ze wszystkich nowych plików, tylko z poprawek dni, które już mieliśmy, i tylko z dni uzupełnionych.
Reguła wartości dziennej jest ta sama co w src/market/binance_futures.py (średnia logarytmów wartości dodatnich). Danych pracy to nie zmienia: panel jest zamrożony.

    python -m src.risk.binance_versions              (z zapisanych plików, ok. 2 min)
    python -m src.risk.binance_versions --download   (pobiera pliki Binance na nowo, kilka minut; wynik może się zmienić, jeśli Binance znów coś poprawi)
Wynik: data/processed/risk/binance_versions.json, wartości dzienne: data/processed/risk/binance_versions_daily.csv
"""
from __future__ import annotations

import csv
import http.client
import io
import json
import math
import sys
import zipfile
from concurrent.futures import ThreadPoolExecutor
from email.utils import parsedate_to_datetime
from pathlib import Path

import pandas as pd

DAILY = Path("data/processed/risk/binance_versions_daily.csv")
OUT = Path("data/processed/risk/binance_versions.json")
HOST, URL = "data.binance.vision", "/data/futures/um/daily/metrics/BTCUSDT/BTCUSDT-metrics-{}.zip"
FIELDS = {"top_pos_ls": "sum_toptrader_long_short_ratio", "all_acc_ls": "count_long_short_ratio"}
GAP, COMPARED = ("2021-12-31", "2022-12-13"), "2023-12-01"      # okres luki; poprawki istniejących dni porównujemy od COMPARED
DOWNLOADED = "2026-12-20"                                       # do tego dnia panel pracy pobierał pliki


def fetch(days: list[str]) -> list[dict]:
    connection, rows = http.client.HTTPSConnection(HOST, timeout=40), []
    for day in days:
        for attempt in range(4):
            try:
                connection.request("GET", URL.format(day))
                response = connection.getresponse()
                body, modified = response.read(), response.getheader("Last-Modified")
                archive = zipfile.ZipFile(io.BytesIO(body))
                records = list(csv.DictReader(io.TextIOWrapper(archive.open(archive.namelist()[0]), "utf-8")))
                row = {"date": day, "modified": parsedate_to_datetime(modified).date().isoformat(), "rows": len(records)}
                for name, field in {**FIELDS, "open_interest": "sum_open_interest"}.items():
                    values = [float(r[field]) for r in records if r.get(field) not in (None, "")]
                    values = [math.log(v) for v in values if v > 0]
                    row[name], row[f"{name}_n"] = (math.exp(sum(values) / len(values)) if values else None), len(values)
                rows.append(row)
                break
            except (OSError, http.client.HTTPException, zipfile.BadZipFile, KeyError, ValueError):
                connection = http.client.HTTPSConnection(HOST, timeout=40)
        else:
            raise RuntimeError(f"Nie pobrano pliku z dnia {day}")
    return rows


def download() -> None:
    days = [str(d.date()) for d in pd.date_range(*GAP).union(pd.date_range(COMPARED, "2026-12-19"))]
    with ThreadPoolExecutor(8) as pool:
        rows = [r for part in pool.map(fetch, [days[i::8] for i in range(8)]) for r in part]
    pd.DataFrame(rows).sort_values("date").to_csv(DAILY, index=False)


def main() -> None:
    from src.summary import raw_to_h8 as R
    if "--download" in sys.argv or not DAILY.exists():
        download()
    new = pd.read_csv(DAILY, parse_dates=["date", "modified"]).set_index("date")
    panel = R.build_raw_panel(R.DEFAULT_FROZEN)
    dates = pd.to_datetime(panel["date"])

    gap = new.loc[GAP[0]:GAP[1]]
    old = panel.set_index(dates)
    filled = {c: int((gap[c].notna() & old[c].reindex(gap.index).isna()).sum()) for c in FIELDS}
    post = new.loc["2024-01-11":]
    result = {"luka": {"dni": len(gap), "brak_w_panelu": int(old["top_pos_ls"].reindex(gap.index).isna().sum()),
                       "puste_u_binance": int((gap["top_pos_ls_n"] == 0).sum()), "z_open_interest": int((gap["open_interest_n"] > 0).sum()),
                       "uzupelnione_pozniej": filled,
                       "dni_uzupelnione": [str(d.date()) for d in gap.index[gap["top_pos_ls"].notna() & old["top_pos_ls"].reindex(gap.index).isna()]],
                       "data_zmiany_plikow_uzupelnionych": sorted({str(d.date()) for d in gap.loc[gap["top_pos_ls"].notna() & old["top_pos_ls"].reindex(gap.index).isna(), "modified"]})},
              "po_etf": {"dni": len(post), "pliki_zmienione_po_pobraniu": int((post["modified"] > DOWNLOADED).sum()),
                         "roznica_wzgledna_pct": {c: {"srednia": float((post[c] / old[c].reindex(post.index) - 1).abs().mean() * 100),
                                                      "maks": float((post[c] / old[c].reindex(post.index) - 1).abs().max() * 100)} for c in FIELDS}},
              "h8": []}

    def h8(name: str, use) -> dict:
        P = panel.copy()
        for c in FIELDS:
            value = pd.Series(dates.map(new[c]).to_numpy(), index=P.index)
            P[c] = P[c].where(~(value.notna() & use(P[c])), value)
        return {"dane": name, "zmiana_pct": R.h8_effect(R.forecast_all(P), P)["change_pct"]}

    result["h8"] = [h8("jak w pracy", lambda s: s.isna() & s.notna()), h8("wszystkie nowe pliki", lambda s: s.isna() | s.notna()),
                    h8("tylko poprawki istniejących dni", lambda s: s.notna()), h8("tylko dni uzupełnione", lambda s: s.isna())]
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
