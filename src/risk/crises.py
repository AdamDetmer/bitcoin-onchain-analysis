"""Studia przypadków: jak modele weszły w najgorsze dni Bitcoina 2021-2026 (pomysł 46). Opis, bez testów.

Dni wybiera reguła, nie my: 15 najniższych zwrotów dziennych od 2021 r. (prognozy poza próbą z var_es.parquet), a sąsiednie (do 7 dni) łączymy
w jeden epizod i zostawiamy jego najgorszy dzień. Nazwy zdarzeń dopisane ręcznie do znanych dat; brak nazwy = brak oczywistej przyczyny.

    python -m src.risk.crises      (ok. 10 s)
Wynik: data/processed/risk/crises.json
"""
import json
import os

import pandas as pd

from src.divergence.index import build_index

OUT = os.path.join("data", "processed", "risk")
N = 15
MODELS = {"HAR + rynek": "HAR + rynek", "HAR + rynek + warstwy, ogon zależny od niezgody": "H8", "GARCH-t": "GARCH-t", "Symulacja historyczna (500 dni)": "historia 500 dni"}
NAMES = [("2021-01-05", "2021-01-25", "korekta po rekordzie"), ("2021-02-20", "2021-02-28", "korekta po rekordzie"), ("2021-05-10", "2021-05-25", "zakaz w Chinach"),
         ("2021-09-05", "2021-09-10", "Salwador, likwidacje"), ("2021-12-03", "2021-12-05", "Omikron, likwidacje"), ("2022-01-18", "2022-01-25", "Fed, wyprzedaż akcji"),
         ("2022-05-05", "2022-05-15", "upadek LUNA"), ("2022-06-10", "2022-06-20", "Celsius, 3AC"), ("2022-11-07", "2022-11-12", "upadek FTX"),
         ("2024-08-01", "2024-08-07", "jen, carry trade"), ("2025-04-02", "2025-04-10", "cła USA"), ("2025-10-09", "2025-10-12", "cła na Chiny, likwidacje")]


def main() -> None:
    D = pd.read_parquet(os.path.join(OUT, "var_es.parquet"))
    D = D[D["model"].isin(MODELS)].assign(model=lambda x: x["model"].map(MODELS))
    r = D[D["model"] == "HAR + rynek"].set_index("date")["r"].copy()
    worst = r.nsmallest(N)
    days = []
    for d in worst.index:                                  # od najgorszego; sąsiedzi wchodzą do istniejącego epizodu
        if all(abs((d - x).days) > 7 for x in days):
            days.append(d)
    idx = build_index(pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")).set_index("date")
    rk = idx[["tlum", "wieloryby", "instytucje", "div_rozrzut"]].loc["2021":].rank(pct=True) * 100
    rows = []
    for d in days:
        g = D[D["date"] == d].set_index("model")
        name = next((n for a, b, n in NAMES if pd.Timestamp(a) <= d <= pd.Timestamp(b)), "")
        rows.append({"dzien": f"{d:%Y-%m-%d}", "zdarzenie": name, "zwrot": float(r[d])} | {f"VaR1 {m}": float(g.loc[m, "VaR0.01"]) for m in MODELS.values() if m in g.index}
                    | {f"ES1 {m}": float(g.loc[m, "ES0.01"]) for m in ("HAR + rynek", "H8")} | {f"dzień przed: {k}": float(rk[k].get(d - pd.Timedelta(days=1))) for k in rk})
    T = pd.DataFrame(rows).sort_values("dzien")
    print(T.round(1).to_string())
    hit = {m: int((T["zwrot"] < T[f"VaR1 {m}"]).sum()) for m in MODELS.values()}
    print("przekroczeń VaR 1%:", hit, "z", len(T), "| H8 ostrzejszy od HAR + rynek w:", int((T["VaR1 H8"] < T["VaR1 HAR + rynek"]).sum()))
    json.dump({"epizody": T.to_dict("records"), "przekroczenia": hit}, open(os.path.join(OUT, "crises.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
