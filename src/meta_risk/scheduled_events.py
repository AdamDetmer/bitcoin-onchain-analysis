"""H3, opis: co dzieje się PRZED zapowiedzianymi publikacjami i po wygasaniu opcji (trzecia lista pomysłów, pkt 11 i 12).

OPIS poza listą testów głównych: przedziały 90% z bootstrapu po zdarzeniach zamiast wartości p. USTALONE PRZED URUCHOMIENIEM (30.12.2026):
  A. Dryf przed publikacją (Lucca i Moench, 2015: akcje USA rosną w dobie przed decyzją Fed). Średni zwrot BTC od -24 h do -5 min przed FOMC, CPI i NFP minus ten sam
     odcinek tydzień wcześniej (ta sama godzina w Nowym Jorku). Główna liczba: FOMC, cały okres od 2018 r. "BTC rośnie przed Fed" piszemy tylko wtedy, gdy przedział tej
     różnicy nie zawiera zera; okresy (2018-2019, 2020-10.01.2024, po ETF-ach) oraz CPI i NFP to opis.
  B. Przeciek z ostatniego kwadransa: korelacja rang zwrotu od -15 do -1 min ze zwrotem 15 min po publikacji (świece 1 s). Przeciek = przedział powyżej zera.
     (Wersję z ostatnich 5 minut liczy src.meta_risk.reaction_speed.)
  C. Wygasanie opcji Deribit: ostatni piątek miesiąca, 08:00 UTC, od 2018 r. Kontrola: piątek tydzień wcześniej (wygasają wtedy tylko opcje tygodniowe). Zmienność
     zrealizowana (pierwiastek z sumy kwadratów zwrotów 5-min) w oknach -24-0 h, -2-0 h, 0-2 h, 0-24 h; efekt = średni logarytm ilorazu, podany jako "ile razy".
     Główna liczba: wygasania kwartalne, okno 0-24 h. "Wygasanie zmienia zmienność" piszemy tylko wtedy, gdy jej przedział nie zawiera 1.
  D. Halving: są tylko dwa w okresie danych 5-minutowych, więc podajemy same liczby, bez wniosków.
Pominięte z pkt 12: EBC, Bank Japonii, wyniki Strategy i Coinbase oraz zmiany indeksów, bo nie mamy dla nich sprawdzonych godzin publikacji.

    python -m src.meta_risk.scheduled_events      (CPU, poniżej 1 min; wcześniej src.meta_risk.event_shock i src.market.btc_1s_events)
Wynik: data/processed/events/scheduled_events.json, scheduled_events_path.parquet (średnia ścieżka ceny przed publikacją)
"""
import json
import os

import numpy as np
import pandas as pd

from src.market.btc_1s_events import events

OUT = os.path.join("data", "processed", "events")
ERAS = {"cały okres": ("2018-01-01", "2100-01-01"), "2018–2019": ("2018-01-01", "2020-01-01"), "2020 – przed ETF-ami": ("2020-01-01", "2024-01-11"), "po ETF-ach": ("2024-01-11", "2100-01-01")}
HALVINGS = {"2020": "2020-05-11 19:23", "2024": "2024-04-20 00:09"}
H, BOOT = 12, 5000                                                                      # świec 5-min w godzinie
RNG = np.random.default_rng(20261230)


def boot(x: np.ndarray) -> list[float]:
    m = x[RNG.integers(0, len(x), (BOOT, len(x)))].mean(axis=1)
    return [float(v) for v in np.quantile(m, [0.05, 0.95])]


def main() -> None:
    c = pd.read_parquet("data/raw/market/btc_5m.parquet", columns=["ts", "close"]).drop_duplicates("ts").set_index("ts")["close"].sort_index()
    c.index = c.index + pd.Timedelta(minutes=5)                                         # cena znana w chwili końca świecy
    grid = c.asfreq("5min")
    miss, lp = grid.isna().to_numpy().cumsum(), 100 * np.log(grid.ffill()).to_numpy()
    r2 = np.append(0, np.diff(lp) ** 2).cumsum()
    pos = lambda t: grid.index.get_indexer(pd.DatetimeIndex(t).floor("5min"))

    def valid(i: np.ndarray, a: int, b: int) -> np.ndarray:                             # okno w zakresie danych i najwyżej 10% brakujących świec
        ok = (i >= 0) & (i + a >= 0) & (i + b < len(lp))
        j = np.where(ok, i, -a)
        return ok & (miss[j + b] - miss[j + a] <= 0.1 * (b - a))

    # A. dryf przed publikacją
    E = events()
    w = E.pivot(index=["event_type", "zdarzenie"], columns="kontrola", values="t").reset_index()
    i, k = pos(w[False]), pos(w[True])
    ok = valid(i, -24 * H, 0) & valid(k, -24 * H, 0)
    w, i, k = w[ok].reset_index(drop=True), i[ok], k[ok]
    w["dryf"], w["kontrola_dryf"] = lp[i - 1] - lp[i - 24 * H], lp[k - 1] - lp[k - 24 * H]
    A = []
    for typ in ("fomc", "cpi", "nfp"):
        for era, (s, e) in ERAS.items():
            x = w[(w["event_type"] == typ) & (w["zdarzenie"] >= s) & (w["zdarzenie"] < e)]
            d = (x["dryf"] - x["kontrola_dryf"]).to_numpy()
            A.append({"publikacja": typ.upper(), "okres": era, "n": len(x), "sredni_zwrot_pct": float(x["dryf"].mean()), "sredni_ci": boot(x["dryf"].to_numpy()), "tydzien_wczesniej_pct": float(x["kontrola_dryf"].mean()),
                      "roznica_pp": float(d.mean()), "roznica_ci": boot(d), "mediana_pct": float(x["dryf"].median()), "wzrosty_pct": float(100 * (x["dryf"] > 0).mean())})
    path = pd.concat([pd.DataFrame({"publikacja": t.upper(), "h": np.arange(-24 * H, 2 * H + 1) / H, "zdarzenie": (lp[i[m][:, None] + np.arange(-24 * H, 2 * H + 1)] - lp[i[m] - 24 * H][:, None]).mean(axis=0),
                                    "kontrola": (lp[k[m][:, None] + np.arange(-24 * H, 2 * H + 1)] - lp[k[m] - 24 * H][:, None]).mean(axis=0)}) for t in ("fomc", "cpi", "nfp") for m in [(w["event_type"] == t).to_numpy() & (i + 2 * H < len(lp))]])
    path.to_parquet(os.path.join(OUT, "scheduled_events_path.parquet"), index=False)

    # B. przeciek z ostatniego kwadransa (świece 1 s)
    S = pd.read_parquet("data/raw/market/btc_1s_events.parquet")
    S = S[~S["kontrola"].astype(bool) & S["s"].isin([-900, -61, -1, 899])].pivot_table(index=["typ", "zdarzenie"], columns="s", values="cena")
    S = np.log(S)
    lead, after, B = (S[-61] - S[-900]).rename("a"), (S[899] - S[-1]).rename("b"), []
    for typ in ("cpi", "nfp", "fomc"):
        for era, (s, e) in ERAS.items():
            x = pd.concat([lead, after], axis=1).loc[typ]
            x = x[(x.index >= s) & (x.index < e)].dropna()
            bs = [x["a"].iloc[j].reset_index(drop=True).corr(x["b"].iloc[j].reset_index(drop=True), method="spearman") for j in RNG.integers(0, len(x), (1000, len(x)))]
            B.append({"publikacja": typ.upper(), "okres": era, "n": len(x), "korelacja": float(x["a"].corr(x["b"], method="spearman")), "ci": [float(v) for v in np.quantile(bs, [0.05, 0.95])]})

    # C. wygasanie opcji Deribit
    ends = pd.date_range("2018-01-31", grid.index.max(), freq="ME")
    fri = pd.DatetimeIndex([d - pd.Timedelta(days=(d.weekday() - 4) % 7) for d in ends]) + pd.Timedelta(hours=8)
    i, k, C = pos(fri), pos(fri - pd.Timedelta(days=7)), []
    rv = lambda j, a, b: np.sqrt(r2[j + b] - r2[j + a])
    for name, q in {"kwartalne": fri.month % 3 == 0, "pozostałe miesięczne": fri.month % 3 != 0}.items():
        for era, (s, e) in ERAS.items():
            for a, b in ((-24, 0), (-2, 0), (0, 2), (0, 24)):
                m = np.asarray(q & (fri >= s) & (fri < e)) & valid(i, a * H, b * H) & valid(k, a * H, b * H)
                x = np.log(rv(i[m], a * H, b * H) / rv(k[m], a * H, b * H))
                C.append({"wygasanie": name, "okres": era, "okno_h": f"{a} do {b}", "n": int(m.sum()), "ile_razy": float(np.exp(x.mean())), "ci": [float(np.exp(v)) for v in boot(x)]})

    # D. halving
    D = []
    for y, t in HALVINGS.items():
        t = pd.Timestamp(t)
        j, j7 = pos([t]), pos([t - pd.Timedelta(days=7)])
        D.append({"halving": y, "czas_UTC": str(t), "zwrot_24h_po_pct": float((lp[j + 24 * H] - lp[j])[0]), "zmiennosc_24h_po_pct": float(rv(j, 0, 24 * H)[0]), "zmiennosc_24h_przed_pct": float(rv(j, -24 * H, 0)[0]), "zmiennosc_24h_po_tydzien_wczesniej_pct": float(rv(j7, 0, 24 * H)[0])})

    pd.set_option("display.width", 230); pd.set_option("display.max_columns", 30)
    f = lambda x: [round(v, 2) for v in x] if isinstance(x, list) else x
    for t in (A, B, C, D):
        print(pd.DataFrame(t).map(f).round(2).to_string(index=False), "\n")
    json.dump({"dryf": A, "przeciek_15min": B, "wygasanie": C, "halving": D}, open(os.path.join(OUT, "scheduled_events.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
