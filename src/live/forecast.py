"""Prognozy ryzyka na żywo (H8, test w przód): prognoza zapisana PRZED dniem, którego dotyczy.

Codziennie po północy UTC:
  1. (opcjonalnie --update) odświeża szybkie źródła danych i panel dzienny (src.update_data);
  2. uczy modele z H8 (src.risk.var_es) na wszystkich danych do dnia t i prognozuje dzień t+1:
     - VaR i ES jednodniowego zwrotu (1%, 2,5%, 5%) z modeli zmienności z warstwami i bez nich,
       z ogonem zależnym od niezgody, symulacja historyczna (500 dni);
     - VaR i ES zwrotu skumulowanego na 7 i 30 dni;
     - docelową ekspozycję na BTC w strategii o stałym ryzyku (40% rocznie, limit 2x; src.risk.economic);
  3. dopisuje wynik do reports/live/forecasts.csv i jeden wiersz do reports/live/ledger.jsonl.

Ochrona przed poprawianiem wyników po fakcie:
  - plik prognoz jest tylko dopisywany; prognozy na dzień, który już ma wpis, nie są liczone ponownie;
  - ledger.jsonl to łańcuch hashy: wpis dnia zawiera SHA-256 jego prognoz i hash poprzedniego wpisu,
    więc zmiana dowolnej starszej prognozy psuje cały dalszy łańcuch (sprawdza: --verify);
  - czas wykonania (UTC) jest zapisany; ocena (src.live.evaluate) bierze tylko prognozy zapisane
    przed końcem pierwszych 3 godzin dnia prognozowanego;
  - świeżość danych: dla każdej zmiennej warstw i rynku zapisujemy datę ostatniej obserwacji.
Commit tych plików do gita (robi użytkownik) daje dodatkowy, zewnętrzny znacznik czasu.

Uruchomienie z katalogu głównego repo:
    python -m src.live.forecast --update     # na komputerze (pełne odświeżenie, src.update_data)
    python -m src.live.forecast --ci         # GitHub Actions (minimalne odświeżenie, src.live.ci_update)
    python -m src.live.forecast --verify     # sprawdzenie łańcucha hashy
Docelowo prognozy liczy GitHub Actions (.github/workflows/live_forecast.yml) w osobnym prywatnym repo:
stała pora niezależna od komputera, a commit robota daje zewnętrzny znacznik czasu.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import subprocess
import warnings

import numpy as np
import pandas as pd

warnings.filterwarnings("ignore")

LIVE_DIR = os.path.join("reports", "live")
FORECASTS = os.path.join(LIVE_DIR, "forecasts.csv")
LEDGER = os.path.join(LIVE_DIR, "ledger.jsonl")
PANEL = os.path.join("data", "processed", "sentiment_panel.parquet")
TARGET_VOL = 40.0
MAX_LEVERAGE = 2.0
FRESH_COLS = ["har_d", "iv_dvol", "vix", "sp500_ret", "mk_baa"]


def _git_head() -> str:
    try:
        return subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True,
                              timeout=10).stdout.strip()
    except Exception:                                   # noqa: BLE001
        return ""


def _ledger() -> list[dict]:
    if not os.path.exists(LEDGER):
        return []
    return [json.loads(line) for line in open(LEDGER, encoding="utf-8") if line.strip()]


def _hash(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def compute(X, groups, T, r) -> tuple[pd.DataFrame, pd.Timestamp]:
    """Prognozy na dzień t+1 (1 dzień) i okna t+1..t+h (h = 7, 30), t = ostatni dzień z danymi."""
    from src.risk.var_es import LEVELS, _multi_step, _vol_step

    t = X["har_d"].last_valid_index()
    X, T = X.loc[:t], T.loc[:t]
    R, Rn = t + pd.Timedelta(days=1), t + pd.Timedelta(days=2)
    rn = r.shift(-1).reindex(X.index)
    rows = [f.assign(h=1) for f in _vol_step(X, groups, T["y1"], rn, R, Rn)]
    rows += _multi_step(X, groups, T, r.loc[:t], R, Rn)
    # symulacja historyczna 1-dniowa: ostatnie 500 zwrotów do dnia t
    w = r.loc[:t].dropna().to_numpy()[-500:]
    hs = {"date": R, "model": "Symulacja historyczna (500 dni)", "r": np.nan, "sigma": w.std(), "h": 1}
    for lv in LEVELS:
        q = np.quantile(w, lv)
        hs[f"VaR{lv:g}"], hs[f"ES{lv:g}"] = q, w[w <= q].mean()
    rows.append(pd.DataFrame([hs]))
    try:                                    # rywale H8 (analizy dodatkowe) - ich błąd nie blokuje prognoz głównych
        from src.live import competitors
        rows += [f.assign(h=1) for f in competitors.forecasts(X, groups, T["y1"], rn, R, Rn)]
    except Exception as exc:                # noqa: BLE001
        print(f"Rywale H8 pominięci: {type(exc).__name__}: {str(exc)[:200]}")
    out = pd.concat(rows, ignore_index=True)
    out["origin"] = t                       # dzień, na którego koniec znamy dane
    out["date"] = R                         # pierwszy prognozowany dzień
    out = out.drop(columns=["r"])
    # docelowa ekspozycja w strategii o stałym ryzyku: sigma dzienna = sigma_h / pierwiastek z h
    sig_d = out["sigma"] / np.sqrt(out["h"])
    out["weight_voltarget"] = np.minimum(TARGET_VOL / np.sqrt(365) / sig_d, MAX_LEVERAGE)
    cols = ["origin", "date", "h", "model", "sigma", "weight_voltarget"] + \
        [f"{k}{lv:g}" for lv in LEVELS for k in ("VaR", "ES")]
    return out[cols].sort_values(["h", "model"]).reset_index(drop=True), t


def freshness(X: pd.DataFrame) -> dict[str, str]:
    cols = FRESH_COLS + ["tlum", "wieloryby", "instytucje", "div_rozrzut"] + \
        [c for c in X.columns if c.startswith("z_")]
    return {c: str(X[c].last_valid_index().date()) if X[c].last_valid_index() is not None else "brak"
            for c in cols if c in X.columns}


def run(update: bool, force_stale: bool, ci: bool = False) -> None:
    failed: list[str] = []
    today = str(pd.Timestamp.now(tz="UTC").date())
    if any(e["date"] == today for e in _ledger()):          # np. zapasowy termin w Actions - bez odświeżania
        print(f"Prognoza na {today} już zapisana - nic nie robię.")
        return
    if ci:
        from src.live import ci_update
        failed = ci_update.main()
    elif update:
        from src import update_data
        update_data.main()
    from src.forecast.features import build

    X, groups, T = build()
    panel = pd.read_parquet(PANEL).set_index("date").sort_index()
    r = (100 * panel["log_return"]).loc[X.index.min():]
    now = pd.Timestamp.now(tz="UTC").tz_localize(None)
    t = X["har_d"].last_valid_index()
    target = t + pd.Timedelta(days=1)

    led = _ledger()
    if any(e["date"] == str(target.date()) for e in led):
        print(f"Prognoza na {target.date()} już zapisana - nic nie robię (wpisów nie nadpisujemy).")
        return
    if now >= target + pd.Timedelta(days=1) and not force_stale:
        print(f"Dane kończą się na {t.date()}, a jest już {now:%Y-%m-%d %H:%M} UTC: prognoza na {target.date()} "
              "byłaby po fakcie. Odśwież dane (--update) albo użyj --force-stale (wpis zostanie oznaczony).")
        return

    fc, t = compute(X, groups, T, r)
    fc.insert(0, "run_utc", now.isoformat(timespec="seconds"))
    buf = io.StringIO()
    fc.to_csv(buf, index=False, header=False, float_format="%.6g", lineterminator="\n")   # \n także w Windows
    body = buf.getvalue()
    os.makedirs(LIVE_DIR, exist_ok=True)
    new_file = not os.path.exists(FORECASTS)
    with open(FORECASTS, "a", encoding="utf-8", newline="") as fh:
        if new_file:
            fh.write(",".join(fc.columns) + "\n")
        fh.write(body)

    prev = led[-1]["chain_hash"] if led else "0" * 64
    hours_before = (target - now).total_seconds() / 3600
    entry = {
        "date": str(target.date()), "origin": str(t.date()), "run_utc": now.isoformat(timespec="seconds"),
        "hours_before_target_start": round(hours_before, 2), "stale": bool(now >= target + pd.Timedelta(hours=3)),
        "n_rows": int(len(fc)), "git_head": _git_head(),
        "runner": "github-actions" if os.environ.get("GITHUB_ACTIONS") == "true" else "local",
        "failed_sources": failed, "freshness": freshness(X),
        "rows_sha256": _hash(body), "prev_hash": prev,
    }
    entry["chain_hash"] = _hash(prev + entry["rows_sha256"] + entry["date"] + entry["run_utc"])
    with open(LEDGER, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, ensure_ascii=False) + "\n")

    m = fc[fc["h"] == 1].set_index("model")
    print(f"Prognoza na {target.date()} (dane do {t.date()}, zapis {now:%Y-%m-%d %H:%M} UTC):")
    for name in ("HAR + rynek", "HAR + rynek + warstwy", "HAR + rynek + warstwy, ogon zależny od niezgody",
                 "Symulacja historyczna (500 dni)"):
        if name in m.index:
            x = m.loc[name]
            print(f"  {name:<50} sigma {x['sigma']:.2f}%  VaR1% {x['VaR0.01']:.2f}%  ES1% {x['ES0.01']:.2f}%  "
                  f"ekspozycja {x['weight_voltarget']:.2f}")
    stale = {k: v for k, v in entry["freshness"].items() if v < str((t - pd.Timedelta(days=3)).date())}
    if stale:
        print(f"  Zmienne starsze niż 3 dni: {stale}")


def verify() -> bool:
    led = _ledger()
    if not led:
        print("Brak wpisów.")
        return True
    with open(FORECASTS, encoding="utf-8", newline="") as fh:      # bez zamiany końców linii - hash bajt w bajt
        lines = fh.read().splitlines(keepends=True)[1:]
    pos, prev, ok = 0, "0" * 64, True
    for e in led:
        body = "".join(lines[pos:pos + e["n_rows"]])
        pos += e["n_rows"]
        if _hash(body) != e["rows_sha256"] or e["prev_hash"] != prev or \
                _hash(prev + e["rows_sha256"] + e["date"] + e["run_utc"]) != e["chain_hash"]:
            print(f"NIEZGODNOŚĆ we wpisie na {e['date']}")
            ok = False
        prev = e["chain_hash"]
    if pos != len(lines):
        print(f"Plik prognoz ma {len(lines) - pos} wierszy spoza łańcucha")
        ok = False
    print(f"Łańcuch: {len(led)} wpisów, {'OK' if ok else 'USZKODZONY'}")
    return ok


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--update", action="store_true", help="najpierw odśwież dane (src.update_data)")
    ap.add_argument("--verify", action="store_true", help="sprawdź łańcuch hashy")
    ap.add_argument("--ci", action="store_true", help="GitHub Actions: minimalne odświeżenie (src.live.ci_update)")
    ap.add_argument("--force-stale", action="store_true", help="zapisz mimo spóźnienia (wpis oznaczony stale)")
    a = ap.parse_args()
    if a.verify:
        raise SystemExit(0 if verify() else 1)
    else:
        run(a.update, a.force_stale, a.ci)


if __name__ == "__main__":
    main()
