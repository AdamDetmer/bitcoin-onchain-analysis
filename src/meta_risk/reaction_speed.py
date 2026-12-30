"""H3, opis: w ile sekund Bitcoin wycenia dane makro i decyzje Fed oraz czy po ETF-ach robi to szybciej (trzecia lista pomysłów, pkt 10, częściowo 11).

OPIS poza listą testów głównych: przedziały z bootstrapu po zdarzeniach zamiast wartości p. USTALONE PRZED URUCHOMIENIEM (30.12.2026):
  - dane: świece 1 s z Binance (src.market.btc_1s_events), CPI, NFP i FOMC od 2018 r.; okresy: 2018-2019, 2020-10.01.2024, po ETF-ach;
  - sekunda 0 to świeca zaczynająca się w chwili publikacji; punkt odniesienia to ostatnia cena sprzed publikacji (świeca -1);
  - A. udział ruchu z 15 minut dokonany do sekundy s (weighted price contribution): suma r(s)*znak(R) / suma |R|, gdzie R to zwrot po 15 minutach.
       Główna liczba: udział po 1, 5, 10, 60 i 300 sekundach. Wartość ponad 1 oznacza, że początkowy ruch później się częściowo cofnął;
  - B. sekunda pierwszego skoku: pierwsza sekunda (0-299), w której |zwrot 1 s| przekracza największy |zwrot 1 s| z 10 minut przed publikacją;
       kontrola: ta sama miara o tej samej porze 7 dni wcześniej (tam skok jest przypadkowy);
  - C. ile razy więcej transakcji jest w pierwszych 10 sekundach niż średnio w 10 minutach przed publikacją;
  - D. przeciek: korelacja rang zwrotu z 5 minut przed publikacją ze zwrotem 15 minut po niej, przedział 90%; dodatnia oznaczałaby, że rynek zna wynik;
  - "po ETF-ach szybciej" piszemy tylko wtedy, gdy 90-procentowy przedział różnicy udziału po 10 s (po ETF-ach minus 2020-10.01.2024) nie zawiera zera.
DOPISANE PO OBEJRZENIU WYNIKÓW (30.12.2026): rozbicie na lata (CPI i NFP razem, FOMC osobno), żeby sprawdzić, czy zmiana przyszła z ETF-ami, czy wcześniej.

Ograniczenie: znacznik czasu Binance i chwila publikacji nie są zsynchronizowane co do ułamka sekundy, a serwisy danych bywają szybsze lub wolniejsze o ok. 1 s,
więc różnic poniżej 1-2 sekund nie interpretujemy.

Uruchomienie z katalogu głównego repo (poniżej 1 min):
    python -m src.meta_risk.reaction_speed
Wynik: data/processed/events/reaction_speed.json, reaction_speed_path.parquet (udział A w każdej sekundzie do wykresu)
"""
import json
import os

import numpy as np
import pandas as pd

OUT = os.path.join("data", "processed", "events")
ERAS = {"2018–2019": ("2018-01-01", "2020-01-01"), "2020 – przed ETF-ami": ("2020-01-01", "2024-01-11"), "po ETF-ach": ("2024-01-11", "2100-01-01")}
NAMES = {"cpi": "CPI", "nfp": "NFP", "fomc": "FOMC"}
SECS, BOOT = (1, 5, 10, 60, 300), 5000
RNG = np.random.default_rng(20261230)
ci = lambda x: [float(np.nanquantile(x, 0.05)), float(np.nanquantile(x, 0.95))]


def paths(D: pd.DataFrame, col: str) -> pd.DataFrame:
    w = D.pivot_table(index=["typ", "zdarzenie", "kontrola"], columns="s", values=col, aggfunc="last").reindex(columns=range(-900, 3600))
    return w.ffill(axis=1) if col == "cena" else w.fillna(0)


def main() -> None:
    D = pd.read_parquet("data/raw/market/btc_1s_events.parquet")
    P, V = paths(D, "cena"), paths(D, "transakcje")
    ok = P[-600].notna() & P[899].notna() & (V.loc[:, -600:899].gt(0).sum(axis=1) > 150)                      # okna z przerwą techniczną giełdy odpadają
    print("okna:", len(P), "| odrzucone:", list(P.index[~ok].map(lambda x: f"{x[0]} {x[1]:%Y-%m-%d}{' (kontrola)' if x[2] else ''}")))
    P, V = np.log(P[ok]), V[ok]
    R = 100 * P.sub(P[-1], axis=0)                                                                              # zwrot (%) od ceny tuż przed publikacją; R[s] = koniec sekundy s
    one = 100 * P.diff(axis=1).abs()
    lim = one.loc[:, -600:-1].max(axis=1)
    hit = one.loc[:, 0:299].gt(lim, axis=0)
    info = pd.DataFrame({"skok_s": hit.idxmax(axis=1).where(hit.any(axis=1)), "ruch_15m": R[899], "przed_5m": -R[-301], "transakcje_x": V.loc[:, 0:9].mean(axis=1) / V.loc[:, -600:-1].mean(axis=1)}).reset_index()
    info["okres"] = pd.cut(info["zdarzenie"], [pd.Timestamp(a) for a, _ in ERAS.values()] + [pd.Timestamp("2100-01-01")], right=False, labels=list(ERAS)).astype(str)
    A = R.to_numpy()[:, 900:1800]                                                                               # sekundy 0..899
    rows, curves, keep = [], [], {}
    share = lambda i: (A[i] * np.sign(A[i][:, -1:])).sum(axis=0) / np.abs(A[i][:, -1]).sum()
    for typ in ("cpi", "nfp", "fomc"):
        for era in ERAS:
            i = np.flatnonzero((info["typ"] == typ) & (info["okres"] == era) & ~info["kontrola"].astype(bool))
            c = info[(info["typ"] == typ) & (info["okres"] == era) & info["kontrola"].astype(bool)]
            x = info.iloc[i]
            w = share(i)
            bs = np.array([share(RNG.choice(i, len(i)))[[s - 1 for s in SECS]] for _ in range(BOOT)])
            keep[typ, era] = bs[:, SECS.index(10)]
            r = x["przed_5m"].corr(x["ruch_15m"], method="spearman")
            rb = [x.iloc[k]["przed_5m"].corr(x.iloc[k]["ruch_15m"], method="spearman") for k in RNG.integers(0, len(x), (1000, len(x)))]
            med = [np.nanmedian(x["skok_s"].fillna(300).to_numpy()[k]) for k in RNG.integers(0, len(x), (BOOT, len(x)))]
            rows.append({"publikacja": NAMES[typ], "okres": era, "n": len(i), "typowy_ruch_15m_pct": float(x["ruch_15m"].abs().median()),
                         **{f"udzial_{s}s": float(w[s - 1]) for s in SECS}, **{f"udzial_{s}s_ci": ci(bs[:, j]) for j, s in enumerate(SECS)},
                         "skok_mediana_s": float(x["skok_s"].fillna(300).median()), "skok_mediana_ci": ci(med), "skok_do_5s_pct": float(100 * (x["skok_s"] < 5).mean()), "skok_do_5s_kontrola_pct": float(100 * (c["skok_s"] < 5).mean()),
                         "transakcje_x": float(x["transakcje_x"].median()), "transakcje_x_kontrola": float(c["transakcje_x"].median()), "przeciek_korelacja": float(r), "przeciek_ci": ci(rb)})
            curves.append(pd.DataFrame({"publikacja": NAMES[typ], "okres": era, "s": np.arange(1, 901), "udzial": w}))
    a, b = "po ETF-ach", "2020 – przed ETF-ami"
    diff = [{"publikacja": NAMES[t], "roznica_udzialu_10s": next(r["udzial_10s"] for r in rows if r["publikacja"] == NAMES[t] and r["okres"] == a) - next(r["udzial_10s"] for r in rows if r["publikacja"] == NAMES[t] and r["okres"] == b),
             "ci": ci(keep[t, a] - keep[t, b])} for t in NAMES]
    z = info[~info["kontrola"].astype(bool)].assign(grupa=lambda d: np.where(d["typ"] == "fomc", "FOMC", "CPI i NFP"), rok=lambda d: d["zdarzenie"].dt.year)
    lata = [{"grupa": g, "rok": int(y), "n": len(x), "skok_do_5s_pct": float(100 * (x["skok_s"] < 5).mean()), "udzial_10s": float(share(x.index.to_numpy())[9]), "udzial_60s": float(share(x.index.to_numpy())[59]),
             "typowy_ruch_15m_pct": float(x["ruch_15m"].abs().median()), "transakcje_x": float(x["transakcje_x"].median())} for (g, y), x in z.groupby(["grupa", "rok"])]
    T = pd.DataFrame(rows)
    pd.set_option("display.width", 250); pd.set_option("display.max_columns", 40)
    print(T.drop(columns=[c for c in T if c.endswith("_ci")]).round(2).to_string(index=False)); print(T[["publikacja", "okres"] + [c for c in T if c.endswith("_ci")]].map(lambda x: [round(v, 2) for v in x] if isinstance(x, list) else x).to_string(index=False))
    print(pd.DataFrame(diff).to_string(index=False)); print(pd.DataFrame(lata).round(2).to_string(index=False))
    pd.concat(curves).to_parquet(os.path.join(OUT, "reaction_speed_path.parquet"), index=False)
    json.dump({"wyniki": rows, "roznice_po_ETF": diff, "lata_po_fakcie": lata}, open(os.path.join(OUT, "reaction_speed.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
