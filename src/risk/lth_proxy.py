"""Zamiennik udziału starych monet z darmowych, codziennych źródeł (pomysł 14 z drugiej listy).

Udział monet starszych niż 155 dni w wydanych (lth_spent_share) mamy tylko z BigQuery, odświeżanego ręcznie, więc w prognozach na żywo miara po kilku
dniach wypada z indeksu wielorybów. Sprawdzone zamienniki:
  - rozkład SOPR na SOPR starych i młodych monet: udział wynika z trzech liczb, ale starych monet jest ok. 1%, więc drobne różnice w definicjach dają błąd
    większy niż sama miara (korelacja rang 0,20) - odrzucony;
  - CDD (bitcoin-data.com, codziennie) podzielone przez wolumen wyjść (blockchain.com, codziennie): średni wiek wydanej monety, korelacja rang 0,92 od 2018 r.
    i 0,88 od 2024 r. (policzone przed zapisaniem reguły niżej).
Zamiennik przeliczamy na skalę udziału prostą regresją logarytmów na danych sprzed 2021 r. i dalej jej nie zmieniamy.

USTALONE PRZED URUCHOMIENIEM (24.12.2026): zamiennik jest dobry, gdy H8 z nim zamiast udziału starych monet jest po ETF-ach nadal istotnie lepsza od
HAR + rynek (p < 0,05), a zmiana straty różni się od pełnego modelu o mniej niż 0,3 pkt. Dla porównania liczymy H8 bez tej miary: jeśli jest równie dobra,
zamiennik nie jest potrzebny. Modelu z prerejestracji to nie zmienia; ewentualne użycie na żywo tylko jako osobny, nowy model.

    python -m src.risk.lth_proxy      (CPU, ok. 1 min)
Wynik: data/processed/risk/lth_proxy.json
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd

import src.risk.var_es as V
from src.divergence.index import build_index
from src.risk.premium_parts import compare, swap


def proxy(panel: pd.DataFrame) -> pd.Series:
    p = panel.set_index("date")
    x, y = np.log(p["cdd"] / p["output_volume_btc"]), np.log(p["lth_spent_share"].where(p["lth_spent_share"] > 0))
    ok = (x.notna() & y.notna() & np.isfinite(x))[lambda s: s.index < "2021-01-01"]
    b, a = np.polyfit(x[ok[ok].index], y[ok[ok].index], 1)
    return np.exp(a + b * x)


def main() -> None:
    from src.risk.robust_layers import core_without
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    CORE, z = list(V.CORE), proxy(panel)
    y = panel.set_index("date")["lth_spent_share"]
    kor = {k: float(z.loc[a:b].corr(y.loc[a:b], method="spearman")) for k, a, b in (("2018-2020 (dopasowanie)", "2018", "2020"), ("2021-2023", "2021", "2023"), ("od 2024", "2024", None))}
    S = {"pełny model": (build_index(panel).set_index("date")[CORE], CORE), "zamiennik": (swap(panel, "lth_spent_share", z.where(y.notna())), CORE),
         "bez udziału starych monet": (core_without(panel, "wieloryby", "lth_spent_share")[CORE], CORE)}
    T, vs, _, _ = compare(S, 3)
    e = T[T["okres"] == "po ETF"].set_index("wariant")
    good = bool(e.loc["zamiennik", "p_jednostronne"] < .05 and abs(e.loc["zamiennik", "zmiana_pct"] - e.loc["pełny model", "zmiana_pct"]) < .3)
    print("korelacja rang:", {k: round(v, 3) for k, v in kor.items()}); print(T.round(4).to_string()); print("zamiennik dobry według reguły:", good)
    json.dump({"tests": T.to_dict("records"), "vs_pelny": vs, "korelacja_rang": kor, "dobry": good}, open(os.path.join("data", "processed", "risk", "lth_proxy.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
