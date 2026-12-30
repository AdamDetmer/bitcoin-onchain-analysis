"""Interaktywny "wehikuł czasu": nastroje grup, prognoza VaR/ES i wynik dla każdego dnia 2021-2026 + gra przeciw modelowi + symulator krachu.

Jeden plik HTML bez zależności i bez internetu (na obronę i dla promotora). Prognozy z src.risk.var_es (poza próbą).
Nastroje pokazane dla dnia D pochodzą z dnia D-1, bo tyle wiedział model.

Symulator krachu (pomysł VI-33): pozycja długa z dźwignią L. "Ty" trzymasz ją bez zmian; cztery modele codziennie ustawiają dźwignię
min(L, 1/3 : ES 1%), czyli w najgorszym 1% dni strata ma średnio zjeść najwyżej 1/3 depozytu. Likwidacja, gdy przy najniższej cenie dnia (świece 5 min
z Binance) depozyt spada do 0,5% wartości pozycji. Bez opłat i kosztu finansowania. To pokaz, a nie test: progu 1/3 nie dobierano pod wynik.

Uruchomienie z katalogu głównego repo:
    python -m src.summary.time_machine
Wynik: thesis/raport/wehikul_czasu.html
"""
import json
import os

import numpy as np
import pandas as pd

from src.divergence.index import build_index
from src.risk.long_eval import REF, VAR_ES
from src.risk.placebo import TAIL

HERE = os.path.dirname(__file__)
OUT = os.path.join("thesis", "raport", "wehikul_czasu.html")
HIST = "Symulacja historyczna (500 dni)"
GARCH = "GARCH-t"
EVENTS = [
    ("2021-02-08", "Tesla kupuje BTC za 1,5 mld USD"), ("2021-04-14", "Debiut Coinbase na Nasdaq"), ("2021-05-12", "Tesla wstrzymuje płatności w BTC"),
    ("2021-05-19", "Chiny zapowiadają walkę z kopaniem BTC"), ("2021-06-09", "Salwador uchwala BTC jako środek płatniczy"), ("2021-09-24", "Chiny zakazują transakcji krypto"),
    ("2021-10-19", "Pierwszy ETF na kontrakty BTC w USA (BITO)"), ("2022-05-09", "Upadek Terra/UST"), ("2022-06-12", "Celsius wstrzymuje wypłaty"),
    ("2022-11-02", "CoinDesk publikuje bilans Alameda Research"), ("2022-11-08", "FTX wstrzymuje wypłaty"), ("2022-11-11", "FTX ogłasza upadłość"),
    ("2023-03-10", "Upadek banku SVB, USDC traci parytet"), ("2023-06-05", "SEC pozywa Binance"), ("2023-06-06", "SEC pozywa Coinbase"),
    ("2023-06-15", "BlackRock składa wniosek o ETF na BTC"), ("2023-08-29", "Grayscale wygrywa z SEC w sądzie"), ("2023-11-21", "Ugoda Binance z Departamentem Sprawiedliwości USA"),
    ("2024-01-10", "SEC zatwierdza spotowe ETF-y na BTC"), ("2024-01-11", "Start notowań spotowych ETF-ów na BTC"), ("2024-04-20", "Czwarty halving"),
    ("2024-07-05", "Mt.Gox zaczyna wypłaty dla wierzycieli"), ("2024-11-05", "Wybory prezydenckie w USA"), ("2025-01-23", "USA: rozporządzenie o aktywach cyfrowych"),
    ("2025-02-21", "Włamanie na Bybit, ok. 1,5 mld USD"), ("2025-03-06", "USA: rozporządzenie o rezerwie Bitcoina"), ("2025-04-02", "USA ogłaszają cła „Liberation Day”"),
    ("2025-10-10", "Zapowiedź 100% ceł na Chiny, rekordowe likwidacje"),
]


def main() -> None:
    F = pd.read_parquet(VAR_ES)
    g = {m: F[F["model"] == m].set_index("date").sort_index() for m in (TAIL, REF, HIST, GARCH)}
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
    I = build_index(panel).set_index("date").shift(1)                     # dzień D widzi nastroje z D-1
    D = pd.DataFrame({"r": g[TAIL]["r"], "v": g[TAIL]["VaR0.025"], "e": g[TAIL]["ES0.025"], "h": g[REF]["VaR0.025"],
                      "v5": g[TAIL]["VaR0.05"], "h5": g[REF]["VaR0.05"], "s5": g[HIST]["VaR0.05"]}).dropna()
    D = D.join(panel.set_index("date")["price"].rename("p")).join(I[["tlum", "wieloryby", "instytucje", "div_rozrzut"]]).dropna(subset=["p"])
    # w modelu zwroty są logarytmiczne; czytelnikowi pokazujemy zwykłe procenty
    pin = pd.DataFrame({c: (0.05 - (D["r"] <= D[c])) * 100 * (np.exp(D["r"] / 100) - np.exp(D[c] / 100)) for c in ("v5", "h5", "s5")})
    loss, late = pin.mean().tolist(), pin[pin.index >= "2024-01-11"].mean().tolist()
    for c in ("r", "v", "e", "h", "v5", "h5", "s5"):
        D[c] = 100 * (np.exp(D[c] / 100) - 1)
    k5 = pd.read_parquet("data/raw/market/btc_5m.parquet", columns=["ts", "low", "close"])
    b = k5.groupby(k5["ts"].dt.floor("D")).agg(low=("low", "min"), close=("close", "last"))
    prev = b["close"].shift().where(b.index.to_series().diff() == pd.Timedelta(days=1))
    D["lo"], D["q"] = (100 * (b["low"] / prev - 1)).reindex(D.index), (100 * (b["close"] / prev - 1)).reindex(D.index)
    miss = D.index[D["lo"].isna()]                                         # świece kończą się dzień przed panelem: ostatni dzień z cen dziennych
    pp = panel.set_index("date")
    D.loc[miss, "lo"] = (100 * (np.minimum(pp["low"], pp["price"]) / pp["price"].shift() - 1)).reindex(miss)
    D.loc[miss, "q"] = (100 * (pp["price"] / pp["price"].shift() - 1)).reindex(miss)
    assert len(miss) <= 3 and D[["lo", "q"]].notna().all().all() and (D["lo"] <= D["q"] + 1e-9).all()
    for c, m in (("eT", TAIL), ("eR", REF), ("eG", GARCH), ("eS", HIST)):
        D[c] = 100 * (np.exp(g[m]["ES0.01"].reindex(D.index) / 100) - 1)
    num = lambda s, k: [None if not np.isfinite(x) else round(float(x), k) for x in s]
    data = {"d": [d.strftime("%Y-%m-%d") for d in D.index], "p": num(D["p"], 0), "x": num(D["div_rozrzut"], 2),
            **{c: num(D[c], 2) for c in ("r", "v", "e", "h", "v5", "h5", "s5", "tlum", "wieloryby", "instytucje", "lo", "q", "eT", "eR", "eG", "eS")},
            "x20": float(D["div_rozrzut"].quantile(.2)), "x80": float(D["div_rozrzut"].quantile(.8)), "avg": loss, "late": late}
    post = D[D.index >= "2024-01-11"]
    s = lambda t: t.strftime("%Y-%m-%d")
    jumps = [("2021-05-19", "Chiny i krach z maja 2021"), ("2022-06-13", "dzień po zamrożeniu wypłat przez Celsius"), ("2022-11-08", "FTX wstrzymuje wypłaty"),
             ("2024-01-11", "start ETF-ów"), (s(post["r"].idxmin()), f"największy spadek po ETF-ach (−{-post['r'].min():.1f}%)".replace(".", ",")),
             (s(post["div_rozrzut"].idxmax()), "największa niezgoda grup po ETF-ach"), ("2025-10-10", "cła na Chiny i rekordowe likwidacje"),
             (s((post["v"] / post["h"]).idxmax()), "nastroje najbardziej zaostrzyły prognozę")]
    jumps = sorted({k: v for k, v in jumps if k in set(data["d"])}.items())
    html = open(os.path.join(HERE, "time_machine.html"), encoding="utf-8").read()
    js = lambda x: json.dumps(x, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
    html = html.replace("__DATA__", js(data)).replace("__EVENTS__", js(EVENTS)).replace("__JUMPS__", js(jumps)).replace("__END__", D.index.max().strftime("%d.%m.%Y"))
    with open(OUT, "w", encoding="utf-8") as f:
        f.write(html)
    print(f"Zapisano {OUT}: {len(D)} dni, {os.path.getsize(OUT) / 1e6:.2f} MB; przebicia VaR 2,5%: {(D['r'] <= D['v']).mean():.2%}; kary: {np.round(loss, 4)}, po ETF {np.round(late, 4)}\n{jumps}")


if __name__ == "__main__":
    main()
