"""H3 - czy silniejszą reakcję w bessie tłumaczy płytszy rynek przed publikacją (druga lista pomysłów, pkt 28).

W bessie BTC reaguje na zaskoczenia makro prawie trzy razy mocniej (src.meta_risk.asymmetry). Możliwe wyjaśnienie: w bessie zlecenia są cieńsze.
Płynność mierzymy TUŻ PRZED publikacją, w oknie od -60 do -15 minut: miara Amihuda (|zwrot 5 min| / obrót w USDT), jako log odchylenia od
mediany z tego samego okna w poprzednich 30 dniach. Dodatnia = rynek płytszy niż zwykle o tej porze.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - regresja jak w asymmetry: zwrot BTC w 1 godzinę (%) na zmianie rentowności 2-letniej (na 10 pb), bessie i ich iloczynie, HC3;
  - test główny: iloczyn zaskoczenia i płytkości rynku, dwustronnie, p < 0,05 (w modelu, w którym jest też iloczyn z bessą);
  - "płynność tłumaczy bessę", gdy test główny przechodzi ORAZ dodatkowa reakcja w bessie maleje o co najmniej połowę;
  - pomocniczo: to samo dla 15 minut oraz z dźwignią zamiast płynności (|funding| Binance z poprzedniego dnia, z-score 365 dni).

Uruchomienie z katalogu głównego repo (CPU, sekundy):
    python -m src.events.liquidity
Wynik: data/processed/events/liquidity.json
"""
import json
import os

import numpy as np
import pandas as pd
from statsmodels.regression.linear_model import OLS


def illiquidity(times: pd.Series) -> pd.Series:
    b = pd.read_parquet("data/raw/market/btc_5m.parquet").set_index("ts").sort_index()
    usd = b["volume_usdt"]
    am = (b["close"].pct_change().abs() / usd.where(usd > 0)).dropna()
    win = lambda t: am.loc[t - pd.Timedelta(minutes=60):t - pd.Timedelta(minutes=16)].mean()
    out = []
    for t in times:
        hist = [win(t - pd.Timedelta(days=k)) for k in range(1, 31)]
        out.append(np.log(win(t)) - np.log(np.nanmedian(hist)))
    return pd.Series(out, index=times.index)


def reg(d: pd.DataFrame, y: str, mods: list[str]) -> dict:
    x = pd.DataFrame({"d2y": d["d2y_bp"] / 10})
    for m in mods:
        x[m], x[f"d2y_x_{m}"] = d[m], d["d2y_bp"] / 10 * d[m]
    j = pd.concat([(100 * d[y]).rename("y"), x], axis=1).replace([np.inf, -np.inf], np.nan).dropna()
    f = OLS(j["y"], j.drop(columns="y").assign(stala=1.0)).fit(cov_type="HC3")
    return {"n": len(j), "beta": {k: float(v) for k, v in f.params.items()}, "p_dwustronne": {k: float(v) for k, v in f.pvalues.items()}, "r2": float(f.rsquared)}


def main() -> None:
    from src.divergence.index import rolling_z
    from src.meta_risk.asymmetry import build_macro_table
    E = build_macro_table().dropna(subset=["d2y_bp", "bear", "ret_1h"]).reset_index(drop=True)
    E["event_time"] = pd.to_datetime(E["event_time"])
    E = E.drop_duplicates("event_time")
    E["plytkosc"] = illiquidity(E["event_time"])
    fund = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date")["binance_funding_8h"].abs()
    E["dzwignia"] = E["date"].map(rolling_z(fund).shift(1))
    E = E.replace([np.inf, -np.inf], np.nan).dropna(subset=["plytkosc"])
    res = {}
    for y in ("ret_1h", "ret_15m"):
        res[y] = {"bessa": reg(E, y, ["bear"]), "bessa + płytkość": reg(E, y, ["bear", "plytkosc"]), "płytkość": reg(E, y, ["plytkosc"]), "bessa + dźwignia": reg(E, y, ["bear", "dzwignia"])}
    print("średnia płytkość: hossa/bessa", E.groupby("bear")["plytkosc"].mean().round(3).to_dict(), "odch. std", round(E["plytkosc"].std(), 3))
    for y, r in res.items():
        for k, v in r.items():
            print(f"{y} | {k} | n={v['n']} R2={v['r2']:.3f} |", {c: f"{v['beta'][c]:+.2f} (p {v['p_dwustronne'][c]:.3f})" for c in v["beta"] if c.startswith("d2y")})
    a, b = res["ret_1h"]["bessa"]["beta"]["d2y_x_bear"], res["ret_1h"]["bessa + płytkość"]
    out = {"glowny": {"zmienna": "zaskoczenie x płytkość rynku", "beta": b["beta"]["d2y_x_plytkosc"], "p_dwustronne": b["p_dwustronne"]["d2y_x_plytkosc"]},
           "spadek_efektu_bessy": 1 - b["beta"]["d2y_x_bear"] / a, "plytkosc_w_stanach": E.groupby("bear")["plytkosc"].mean().to_dict(), "regresje": res}
    print(json.dumps({k: out[k] for k in ("glowny", "spadek_efektu_bessy")}, ensure_ascii=False))
    json.dump(out, open(os.path.join("data", "processed", "events", "liquidity.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
