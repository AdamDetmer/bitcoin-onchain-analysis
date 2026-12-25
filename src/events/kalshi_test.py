"""H3 z prawdziwą miarą zaskoczenia: odczyt minus oczekiwania rynku Kalshi sprzed publikacji (pomysł IV-32).

Dotąd zaskoczenie mierzyły: zmiana rentowności 2-letnich obligacji z CAŁEGO dnia (zawiera to, co stało się później) i odczyt minus średnia sześciu
poprzednich (nie jest zaskoczeniem, jeśli rynek zmianę przewidział). Tu oczekiwania są znane co najmniej 25 minut przed publikacją.

USTALONE PRZED URUCHOMIENIEM (24.12.2026, przed obejrzeniem pobranych danych):
  - test główny: zwrot BTC (%) w 15 minut po CPI na zaskoczeniu CPI (w odch. std.), HC3, dwustronnie, p < 0,05; przewidywany znak ujemny
    (wyższa inflacja = jastrzębio);
  - pomocniczo: 1 i 4 godziny; CPI bazowe, zatrudnienie (NFP), stopa Fed; wszystkie razem z efektem typu; siła reakcji (log RV 15 min / tło)
    na |zaskoczeniu|; placebo: 15 minut przed publikacją;
  - porównanie R2 na tych samych dniach CPI: zaskoczenie z Kalshi, zmiana DGS2, odczyt minus średnia sześciu poprzednich.

Uruchomienie z katalogu głównego repo (CPU, sekundy):
    python -m src.events.kalshi_test
Wynik: data/processed/events/kalshi_test.json, kalshi_events.parquet
"""
import json
import os

import numpy as np
import pandas as pd
from statsmodels.regression.linear_model import OLS

BASE = {"CPI": "cpi", "CPI bazowe": "cpi", "NFP": "nfp", "FOMC": "fomc"}


def fit(y: pd.Series, X: pd.DataFrame, key: str) -> dict:
    d = pd.concat([y.rename("y"), X], axis=1).replace([np.inf, -np.inf], np.nan).dropna()
    if len(d) < 12:
        return {"n": len(d)}
    f = OLS(d["y"], d[X.columns].assign(stala=1.0)).fit(cov_type="HC3")
    return {"n": len(d), "beta": float(f.params[key]), "t": float(f.tvalues[key]), "p_dwustronne": float(f.pvalues[key]), "r2": float(f.rsquared)}


def main() -> None:
    from src.meta_risk.asymmetry import build_macro_table
    U, E = pd.read_parquet("data/raw/events/kalshi_surprise.parquet"), build_macro_table()
    E["event_time"] = pd.to_datetime(E["event_time"]).astype("datetime64[us]")
    U["publikacja"] = pd.to_datetime(U["publikacja"]).astype("datetime64[us]")
    rows, parts = [], []
    for typ, ev in BASE.items():
        u = U[U["typ"] == typ].drop_duplicates("publikacja")
        d = E[E["event_type"] == ev].merge(u, left_on="event_time", right_on="publikacja")
        d["z"] = d["zaskoczenie"] / d["zaskoczenie"].std()
        for h, lab in (("ret_15m", "15 min"), ("ret_1h", "1 godz."), ("ret_4h", "4 godz."), ("pre_15m_ret", "placebo: 15 min przed")):
            rows.append({"typ": typ, "cel": lab, "test": "główny" if (typ, lab) == ("CPI", "15 min") else "", **fit(100 * d[h], d[["z"]], "z")})
        rows.append({"typ": typ, "cel": "siła reakcji 15 min", "test": "", **fit(np.log(d["w0_15m_rv_ratio"].clip(lower=1e-3)), d["z"].abs().to_frame(), "z")})
        parts.append(d.assign(typ=typ))
        if typ == "CPI":
            same = d.dropna(subset=["z", "d2y_bp", "surprise", "ret_15m"])
            r2 = {n: fit(100 * same["ret_15m"], same[[c]].astype(float), c) for n, c in (("Kalshi", "z"), ("zmiana DGS2 z całego dnia", "d2y_bp"), ("odczyt minus średnia 6", "surprise"))}
            cor = same[["z", "d2y_bp", "surprise"]].astype(float).corr(method="spearman").round(2).to_dict()
            big = d.reindex(d["z"].abs().sort_values(ascending=False).index)[["event_time", "odczyt", "oczekiwane", "zaskoczenie", "ret_15m"]].head(8)
    A = pd.concat([p for p in parts if p["typ"].iloc[0] != "CPI bazowe"])
    dum = pd.get_dummies(A["typ"], drop_first=True).astype(float)
    for h, lab in (("ret_15m", "15 min"), ("ret_1h", "1 godz.")):
        rows.append({"typ": "razem", "cel": lab, "test": "", **fit(100 * A[h], pd.concat([A["z"], dum], axis=1), "z")})
    pd.concat(parts)[["typ", "event_time", "odczyt", "oczekiwane", "zaskoczenie", "z", "pre_15m_ret", "ret_15m", "ret_1h", "ret_4h"]].to_parquet(os.path.join("data", "processed", "events", "kalshi_events.parquet"), index=False)
    print(pd.DataFrame(rows).round(3).to_string(index=False)); print("R2, te same dni CPI:", json.dumps(r2, ensure_ascii=False)); print(cor); print(big.round(4).to_string(index=False))
    json.dump({"tests": rows, "porownanie_miar_cpi": r2, "korelacje": cor}, open(os.path.join("data", "processed", "events", "kalshi_test.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
