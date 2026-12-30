"""Dlaczego pozycje największych traderów z Binance działają, a z OKX nie (trzecia lista pomysłów, pkt 5; H4, H8).

Test zapisany wcześniej (src.risk.positioning_okx) pokazał, że miara z OKX nie zastępuje miary z Binance. Tu szukamy powodu.
Analiza jest OPISOWA: nie liczymy wartości p, nie dodajemy testu do rejestru, model z prerejestracji się nie zmienia.

USTALONE PRZED URUCHOMIENIEM (30.12.2026), pytania i odpowiadające im liczby:
  A. Czy to ta sama wielkość? Rozrzut logarytmu miary, autokorelacja po 1, 7 i 30 dniach, korelacja poziomów i zmian 7-dniowych.
  B. Czy duzi gracze idą z ceną, czy pod prąd? Korelacja (Spearman) zmiany miary ze zwrotem z tego samego dnia i z poprzednich 7 dni;
     to samo dla wszystkich kont na obu giełdach.
  C. Czy jedna giełda wyprzedza drugą? Korelacja dziennych zmian z przesunięciem od -7 do +7 dni.
  D. Czy znak związku między giełdami jest stały? Korelacja z-score w kolejnych półroczach.
  E. Ile z zysku H8 zostaje, gdy miara z Binance jest starsza o 1, 2, 3, 7, 14 i 30 dni. Osobno przesunięcie o 1 dzień w przód: wartość z jutra
     nie jest dostępna dla prognozy, służy tylko za punkt odniesienia. Gdyby zysk żył z jednego dnia, sygnał byłby podejrzany;
     powolny spadek oznacza informację o poziomie pozycji.
Okres A-D: wspólne dni od 22.03.2024. Okres E: po ETF-ach (od 11.01.2024), łączna strata FZ0 jak w src.risk.long_eval.

Definicje (dokumentacja giełd): Binance - 20% kont z największym saldem depozytu, średnia z 288 odczytów na dobę; OKX - 5% kont z największym
depozytem, jedna wartość na dobę UTC, średnia kontraktów w USDT i USD. Skład kont nie jest publiczny.

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min):
    python -m src.risk.positioning_audit [--jobs 6]
Wynik: data/processed/risk/positioning_audit.json
"""
import argparse
import json
import os

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

import src.risk.var_es as V
from src.divergence.index import layer_components
from src.risk.anatomy import forecasts, joint
from src.risk.long_eval import ETF, REF
from src.risk.model_variants import base
from src.risk.placebo import TAIL, _data, _losses
from src.risk.positioning_okx import index

OUT = os.path.join("data", "processed", "risk", "positioning_audit.json")
LAGS = [-1, 0, 1, 2, 3, 7, 14, 30]
NAMES = {"top_binance": "Binance, najwięksi (pozycje)", "top_okx": "OKX, najwięksi (pozycje)", "konta_binance": "Binance, najwięksi (konta)", "konta_okx": "OKX, najwięksi (konta)",
         "all_binance": "Binance, wszystkie konta", "all_okx": "OKX, wszystkie konta", "all_bybit": "Bybit, wszystkie konta"}


def series(panel: pd.DataFrame) -> pd.DataFrame:
    p = panel.set_index("date").sort_index()
    M = pd.read_parquet("data/raw/market/positioning_multi.parquet").reindex(p.index)
    return pd.DataFrame({"top_binance": np.log(p["top_pos_ls"]), "top_okx": M["okx_top_pos"], "konta_binance": np.log(p["top_acc_ls"]), "konta_okx": M["okx_top_acc"],
                         "all_binance": np.log(p["all_acc_ls"]), "all_okx": M["okx_all_acc"], "all_bybit": M["bybit_acc"], "zwrot": p["log_return"]})


def describe(S: pd.DataFrame) -> dict:
    s = S.loc[S["top_okx"].first_valid_index():].dropna(subset=["top_binance", "top_okx"])
    r, r7 = s["zwrot"], s["zwrot"].shift(1).rolling(7).sum()
    sp = lambda a, b: float(a.corr(b, method="spearman"))
    A = [{"miara": NAMES[c], "rozrzut_log": float(s[c].std()), "mediana_ilorazu": float(np.exp(s[c].median())), **{f"autokorelacja_{k}d": float(s[c].autocorr(k)) for k in (1, 7, 30)},
          "zmiana_a_zwrot_tego_dnia": sp(s[c].diff(), r), "zmiana_a_zwrot_7_dni_wczesniej": sp(s[c].diff(), r7), "poziom_a_zwrot_7_dni_wczesniej": sp(s[c], r7)} for c in NAMES]
    d = s.diff()
    lead = [{"dni": k, "korelacja": sp(d["top_binance"], d["top_okx"].shift(-k))} for k in range(-7, 8)]            # k > 0: OKX rusza się k dni po Binance
    return {"od": f"{s.index[0]:%Y-%m-%d}", "do": f"{s.index[-1]:%Y-%m-%d}", "dni": len(s), "miary": A, "przesuniecia": lead,
            "korelacja_poziomow": sp(s["top_binance"], s["top_okx"]), "korelacja_zmian_7d": sp(s["top_binance"].diff(7), s["top_okx"].diff(7)),
            "polrocza": [{"polrocze": f"{y} {'I' if h == 1 else 'II'}", "dni": len(g), "korelacja": sp(g["top_binance"], g["top_okx"])}
                         for (y, h), g in s.groupby([s.index.year, np.where(s.index.month <= 6, 1, 2)]) if len(g) >= 60]}


def staleness(panel: pd.DataFrame, jobs: int) -> list[dict]:
    comps = layer_components(panel)
    w = comps["wieloryby"]
    cores = {"bez": index(comps | {"wieloryby": w.drop(columns="top_pos_ls")})} | {k: index(comps | {"wieloryby": w.assign(top_pos_ls=w["top_pos_ls"].shift(k))}) for k in LAGS}
    data = _data()
    X, CORE = data[0], list(V.CORE)
    B, *Ds = Parallel(n_jobs=jobs)([delayed(base)(data)] + [delayed(forecasts)(I.reindex(X.index)[CORE], CORE, data) for I in cores.values()])
    ref = {lv: s[REF].dropna() for lv, s in _losses(B).items()}
    J = {k: joint(d, ref, lambda i: i >= ETF) for k, d in zip(cores, Ds)}
    days = J[0].index
    for j in J.values():
        days = days.intersection(j.index)                                    # wszystkie warianty na tych samych dniach
    m = {k: float(j.loc[days, TAIL].mean()) for k, j in J.items()}
    b = float(J[0].loc[days, REF].mean())
    return [{"opoznienie_dni": k, "n": len(days), "zmiana_pct_wobec_rynku": 100 * (m[k] / b - 1), "zmiana_pct_wobec_bez_pozycji": 100 * (m[k] / m["bez"] - 1)} for k in cores]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    R = {"opis": describe(series(panel)), "opoznienia": staleness(panel, a.jobs)}
    pd.set_option("display.width", 230)
    o = R["opis"]
    print(o["od"], o["do"], o["dni"], "| korelacja poziomów", round(o["korelacja_poziomow"], 2), "| zmian 7-dniowych", round(o["korelacja_zmian_7d"], 2))
    for k in ("miary", "przesuniecia", "polrocza"):
        print(pd.DataFrame(o[k]).round(3).to_string(index=False))
    print(pd.DataFrame(R["opoznienia"]).round(3).to_string(index=False))
    json.dump(R, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
