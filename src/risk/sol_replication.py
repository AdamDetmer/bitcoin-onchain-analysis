"""H8 na trzeciej kryptowalucie: Solana (pomysł 16 z drugiej listy).

Powtórzenie na ETH (src.risk.eth_replication) się nie udało, a rozkład na miary pokazał, że okrojony zestaw miar nie działa też na BTC: brakuje
wieku monet i opcji. Dla SOL tych miar również nie ma. Dlatego główne pytanie jest inne: czy niezgoda grup zmierzona na BITCOINIE (pełny zestaw)
ostrzega przed ryzykiem także na innej monecie. ETF-y na SOL ruszyły 28.10.2025, więc jest to też trzecia data w naturalnym eksperymencie.
Kod i ustawienia jak dla ETH; uczenie od 04.2021, prognozy od 01.2023. DVOL Bitcoina zamiast własnego (Deribit nie liczy go dla SOL).

USTALONE PRZED URUCHOMIENIEM (24.12.2026), łączna strata FZ0, Diebold-Mariano jednostronnie, poprawka Holma na dwa testy główne:
  - główny A: SOL z nastrojami z BTC (pełny zestaw), H8 vs HAR + rynek, od 11.01.2024 (era ETF-ów na BTC);
  - główny B: SOL z własnymi nastrojami (okrojony zestaw), od 28.10.2025. Mało dni (ok. 420), więc brak istotności nie jest dowodem braku efektu;
  - pomocniczo: te same modele przed i po dacie, różnica w różnicach, "bez rozrzutu", ETH + SOL razem z nastrojami z BTC (średnia strat obu monet
    w dniu), placebo dla testu A (200 przesunięć nastrojów w czasie).
Znany wcześniej wynik ETH z nastrojami z BTC: -1,4% od 23.07.2024 (p 0,11).

DODANE PO PIERWSZYM URUCHOMIENIU, bo test B wyszedł istotny (testy główne bez zmian): placebo także dla B, B bez 5 i 10 najlepszych dni, B przy każdym
początku okresu od 01.2025 do 03.2026, B z podziałem na poziomy VaR oraz ETH i BTC z tymi samymi, okrojonymi miarami w tym samym okresie.

    python -m src.market.sol
    python -m src.risk.sol_replication --placebo 200      # CPU, kilka minut
Wynik: data/processed/risk/sol_replication.json, sol_replication.parquet
"""
from __future__ import annotations

import argparse
import json
import os
import time

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

from src.divergence.index import build_index
from src.risk.eth_replication import CORE, MISSING, OUT, RAW, did, gain, panels, prepare, test
from src.risk.long_eval import ETF, LEVELS, REF
from src.risk.placebo import TAIL, _losses

SOL_ETF = pd.Timestamp("2025-10-28")
DROP = ["funding_8h_mean", "ex_netflow_btc"]                                    # dla SOL niedostępne, a w panelu są wartości dla BTC


def panel() -> pd.DataFrame:
    btc = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True).drop(columns=MISSING + DROP)
    S = lambda n: pd.read_parquet(os.path.join(RAW, "sol", f"{n}.parquet"))
    k = S("klines")
    k["log_return"], k["range_vol"] = np.log(k["price"]).diff(), np.log(k["high"] / k["low"])
    krw = pd.read_parquet(os.path.join(RAW, "kimchi_premium_daily.parquet"))[["date", "usd_krw"]]
    up = S("upbit").merge(k[["date", "price"]], on="date").merge(krw, on="date", how="left")
    up["kimchi_premium_pct"] = 100 * (up["krw"] / (up["usd_krw"].ffill() * up["price"]) - 1)
    parts = [k, S("binance_funding"), S("margin"), S("coinbase"), up[["date", "kimchi_premium_pct"]], S("cot"), S("etf"), S("positioning")[["date", "all_acc_ls", "top_pos_ls"]]]
    sol = btc.drop(columns=[c for p in parts for c in p.columns if c != "date" and c in btc])
    for p in parts:
        sol = sol.merge(p.drop_duplicates("date"), on="date", how="left")
    return sol


def shifted(s: int, data, core: pd.DataFrame, ref, since: pd.Timestamp = ETF) -> float:
    from src.risk.eth_replication import run
    D = run(data, pd.DataFrame(np.roll(core.to_numpy(), s, axis=0), core.index, core.columns), CORE, ref=False)
    return test(gain(D, ref), lambda i: i >= since)["zmiana_pct"]


def main() -> None:
    from src.risk.eth_replication import run as job
    from src.risk.sol_replication import shifted as sjob                          # z modułu, nie z __main__ (procesy loky)
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=4)
    ap.add_argument("--placebo", type=int, default=0)
    a = ap.parse_args()
    t0, P = time.time(), panel()
    Q = panels()
    sol, eth, btc = prepare(P), prepare(Q["ETH"]), prepare(Q["BTC"])
    cov = P.set_index("date").loc["2021-04-01":sol[0].index.max(), ["rv", "dvol_combined", "all_acc_ls", "margin_long_share", "binance_funding_8h", "kimchi_premium_pct", "top_pos_ls", "coinbase_premium_pct", "cot_assetmgr_net_pct", "etf_flow_total_musd"]].notna().mean()
    full = build_index(pd.read_parquet("data/processed/sentiment_panel.parquet")).set_index("date")[CORE]
    print("Kompletność:", cov.round(2).to_dict()); print("Korelacja nastrojów SOL i BTC:", {c: round(float(sol[-1][c].corr(full[c])), 2) for c in CORE}, flush=True)
    b = full.reindex(sol[0].index)
    jobs = {"SOL z nastrojami BTC": (sol, b, CORE), "SOL, własne nastroje": (sol, sol[-1], CORE), "SOL z nastrojami BTC, bez rozrzutu": (sol, b, CORE[:3]), "ETH z nastrojami BTC": (eth, full.reindex(eth[0].index), CORE),
            "ETH, własne nastroje": (eth, eth[-1], CORE), "BTC, ten sam zestaw co ETH": (btc, btc[-1], CORE), "BTC, pełny zestaw": (btc, full.reindex(btc[0].index), CORE)}
    res = dict(zip(jobs, Parallel(n_jobs=a.jobs)(delayed(job)(*x) for x in jobs.values())))
    G = {k: gain(D) for k, D in res.items()}
    x, y = G["SOL z nastrojami BTC"].align(G["ETH z nastrojami BTC"], join="inner", axis=0)
    norm = lambda g: g / pd.Series({c: g[(c[0], REF)][g.index >= ETF].mean() for c in g.columns}).abs()
    G["ETH + SOL z nastrojami BTC"] = (norm(x) + norm(y)) / 2
    per = {"od 11.01.2024": lambda i: i >= ETF, "od 28.10.2025": lambda i: i >= SOL_ETF, "11.01.2024-27.10.2025": lambda i: (i >= ETF) & (i < SOL_ETF), "2023": lambda i: i < ETF, "od 01.2023": lambda i: i >= pd.Timestamp(0)}
    main_t = {("SOL z nastrojami BTC", "od 11.01.2024"): "główny A", ("SOL, własne nastroje", "od 28.10.2025"): "główny B"}
    rows = [{"model": k, "okres": n, "test": main_t.get((k, n), ""), **test(g, w)} for k, g in G.items() for n, w in per.items()]
    m = sorted((r for r in rows if r["test"]), key=lambda r: r["p_jednostronne"])
    m[0]["p_holm"] = min(1.0, 2 * m[0]["p_jednostronne"])
    m[1]["p_holm"] = max(m[0]["p_holm"], m[1]["p_jednostronne"])
    dd = [{"model": k, "data": str(d.date()), **did(G[k], d)} for k, d in (("SOL z nastrojami BTC", ETF), ("SOL, własne nastroje", SOL_ETF))]
    T = pd.DataFrame(rows)
    T["wynik"] = [f"{z:+.2f} (p {q:.3f})" for z, q in zip(T["zmiana_pct"], T["p_jednostronne"])]
    pd.set_option("display.width", 230)
    print(T.pivot_table(index="model", columns="okres", values="wynik", aggfunc="first", sort=False).to_string()); print("Dni:", T.groupby("okres", sort=False)["n"].first().to_dict())
    print(T[T["test"] != ""][["model", "test", "n", "zmiana_pct", "p_jednostronne", "p_holm"]].round(4).to_string(index=False)); print(pd.DataFrame(dd).round(3).to_string(index=False), f"{time.time() - t0:.0f} s", flush=True)
    g = G["SOL, własne nastroje"][lambda x: x.index >= SOL_ETF]
    d = sum((g[(lv, TAIL)] - g[(lv, REF)]) / g[(lv, REF)].mean() for lv in LEVELS)
    chk = {f"bez {k} najlepszych dni": test(g.drop(d.nsmallest(k).index), lambda i: i >= SOL_ETF) for k in (5, 10)}
    chk |= {f"od {s:%m.%Y}": test(G["SOL, własne nastroje"], lambda i, s=s: i >= s) for s in pd.date_range("2025-01-01", "2026-03-01", freq="2MS")}
    chk |= {f"poziom {lv}": {"zmiana_pct": 100 * float((g[(lv, TAIL)] - g[(lv, REF)]).mean() / g[(lv, REF)].mean())} for lv in LEVELS}
    print(pd.DataFrame(chk).T.round(3).to_string(), "\nnajlepsze dni:", (100 * d.nsmallest(5) / len(LEVELS) / len(d)).round(2).to_dict(), flush=True)
    out, path = {"sprawdzenie_B": chk, "tests": rows, "did": dd, "kompletnosc": cov.round(3).to_dict()}, os.path.join(OUT, "sol_replication.json")
    save = lambda: json.dump(out, open(path, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    save()
    pd.concat([D.assign(wariant=k) for k, D in res.items()]).to_parquet(os.path.join(OUT, "sol_replication.parquet"), index=False)
    if a.placebo:
        L = _losses(res["SOL z nastrojami BTC"])
        shifts = np.random.default_rng(0).choice(np.arange(90, len(b) - 90), a.placebo, replace=False)
        v = Parallel(n_jobs=a.jobs)(delayed(sjob)(int(s), sol, b, {lv: L[lv][REF] for lv in LEVELS}) for s in shifts)
        real = rows[0]["zmiana_pct"]
        out["placebo"] = {"n": len(v), "p": (1 + sum(q <= real for q in v)) / (1 + len(v)), "mediana": float(np.median(v)), "wartosci": np.round(v, 4).tolist()}
        save()
        L, own = _losses(res["SOL, własne nastroje"]), sol[-1]
        u = Parallel(n_jobs=a.jobs)(delayed(sjob)(int(s), sol, own, {lv: L[lv][REF] for lv in LEVELS}, SOL_ETF) for s in shifts)
        real = next(r["zmiana_pct"] for r in rows if r["test"] == "główny B")
        out["placebo_B"] = {"n": len(u), "p": (1 + sum(q <= real for q in u)) / (1 + len(u)), "mediana": float(np.median(u)), "wartosci": np.round(u, 4).tolist()}
        save()
        for n in ("placebo", "placebo_B"):
            print(n, {k: q for k, q in out[n].items() if k != "wartosci"}, f"{time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
