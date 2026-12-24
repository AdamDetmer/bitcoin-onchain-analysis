"""Test "punktu w czasie": czy panel i zmienne modeli z dnia t nie zależą od danych późniejszych niż t (pomysł IV-25).

Dla wybranych dni t budujemy panel i zmienne od nowa z plików źródłowych obciętych do dnia t i porównujemy z pełną wersją na wspólnych
dniach. Każda różnica to przeciek przyszłości: średnia z całej próby, bfill, interpolacja, wyrównanie z późniejszą obserwacją.
Test nie wykrywa opóźnień publikacji ani rewizji (te opisuje pole freshness w prognozach na żywo) ani przeliczeń wykonanych wcześniej
w samych plikach źródłowych. Znany przypadek: dvol_reconstructed (2018 - 03.2021) skalibrowano na okresie wspólnym z DVOL, czyli na
danych późniejszych; dotyczy to tylko okresu nauki, nie oceny po 2024 r.
Kontrola samego testu (24.12.2026): podłożony z-score z całej próby i cena z jutra zostały wykryte.

Uruchomienie z katalogu głównego repo (ok. 1 min), warto przed każdym przeliczeniem:
    python -m src.sentiment.point_in_time [--days 4]
"""
from __future__ import annotations

import argparse
import contextlib
import io
import os

import numpy as np
import pandas as pd

import src.sentiment.panel as P

START = "2018-02-01"
KNOWN_AHEAD = {"macro_release_next"}                          # kalendarz publikacji makro ogłaszany z wyprzedzeniem
_read = pd.read_parquet


def _cut(t: pd.Timestamp):
    def read(path, *a, **k):
        d = _read(path, *a, **k)
        for c in ("date", "day", "created", "ts"):
            if c in d and pd.api.types.is_datetime64_any_dtype(d[c]):
                x = d[c].dt.tz_localize(None) if d[c].dt.tz is not None else d[c]
                return d[x < t + pd.Timedelta(days=1)]
        return d
    return read


def build_at(t: pd.Timestamp | None) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Panel i zmienne modeli z danych do dnia t (None = wszystkie). Bez liczby postów z Reddita (miliony wierszy, modele jej nie używają)."""
    from src.forecast.features import build
    old = P.REDDIT_DIR
    P.REDDIT_DIR = os.path.join("data", "_brak_")
    if t is not None:
        pd.read_parquet = _cut(t)
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            panel = P.build_panel()
            X, _, _ = build(panel)
    finally:
        pd.read_parquet, P.REDDIT_DIR = _read, old
    return panel.set_index("date").sort_index(), X


def compare(full: pd.DataFrame, cut: pd.DataFrame, t: pd.Timestamp) -> pd.DataFrame:
    a, b = full.loc[START:t], cut.loc[START:t]
    rows = []
    for c in a.columns.intersection(b.columns):
        if c in KNOWN_AHEAD or not pd.api.types.is_numeric_dtype(a[c]):
            continue
        x, y = a[c].astype(float), b[c].reindex(a.index).astype(float)
        bad = (x.isna() != y.isna()) | ((x - y).abs() > 1e-6 * (1 + x.abs()))
        if bad.any():
            rows.append({"zmienna": c, "t": f"{t:%Y-%m-%d}", "różnych dni": int(bad.sum()), "pierwszy": f"{bad.idxmax():%Y-%m-%d}", "ostatni": f"{bad[bad].index.max():%Y-%m-%d}",
                         "maks. różnica / odch.": float(((x - y).abs() / x.std()).max())})
    missing = a.columns.difference(b.columns)
    return pd.DataFrame(rows + [{"zmienna": c, "t": f"{t:%Y-%m-%d}", "różnych dni": -1} for c in missing if a[c].notna().any()])


def run(days: int = 4, seed: int = 0) -> pd.DataFrame:
    full = build_at(None)
    idx = full[1].loc["2019-01-01":].index[:-1]
    out = []
    for t in sorted(np.random.default_rng(seed).choice(idx, days, replace=False)):
        t = pd.Timestamp(t)
        cut = build_at(t)
        for name, f, c in (("panel", full[0], cut[0]), ("zmienne", full[1], cut[1])):
            out.append(compare(f, c, t).assign(tabela=name))
    return pd.concat(out, ignore_index=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=4)
    ap.add_argument("--seed", type=int, default=0)
    a = ap.parse_args()
    R = run(a.days, a.seed)
    pd.set_option("display.width", 200)
    print(R.to_string(index=False) if len(R) else f"OK: {a.days} dni, żadna zmienna nie zależy od przyszłości")


if __name__ == "__main__":
    main()
