"""Dlaczego okrojony zestaw miar nie działa nawet na BTC? DODANE PO WYNIKACH src.risk.eth_replication (24.12.2026), eksploracyjnie.

Do zestawu wspólnego z ETH dokładamy po jednej grupie miar, których dla ETH nie ma: wiek monet (CDD, udział starych monet),
opcje (skośność, put/call), premię GBTC. Tylko BTC, te same ustawienia i okno co w powtórzeniu na ETH. Cel: ocenić, czy
warto pobierać opcje ETH (6-7 h), czyli czy test na ETH może być w ogóle uczciwy.

Uruchomienie z katalogu głównego repo (CPU, ok. 20 s):
    python -m src.risk.eth_decomposition
Wynik: data/processed/risk/eth_decomposition.json
"""
import json
import os

import pandas as pd
from joblib import Parallel, delayed

from src.divergence.index import build_index
from src.risk.eth_replication import CORE, ETF, ETH_ETF, MISSING, OUT, gain, prepare, test

ADD = {"wspólny z ETH": [], "+ wiek monet": ["cdd", "lth_spent_share"], "+ tylko CDD": ["cdd"], "+ opcje": ["skew_25d", "pc_ratio_log"], "+ premia GBTC": ["gbtc_premium_pct"],
       "+ wiek monet i opcje": ["cdd", "lth_spent_share", "skew_25d", "pc_ratio_log"], "pełny": MISSING}


def main() -> None:
    from src.risk.eth_replication import run as job
    P = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    data = prepare(P)
    core = {k: build_index(P.drop(columns=[c for c in MISSING if c not in a]), min_vars=1).set_index("date")[CORE].reindex(data[0].index) for k, a in ADD.items()}
    G = dict(zip(core, Parallel(n_jobs=4)(delayed(job)(data, c, CORE) for c in core.values())))
    rows = [{"zestaw": k, "okres": n, **test(gain(D), w)} for k, D in G.items() for n, w in (("po ETF na BTC", lambda i: i >= ETF), ("po ETF na ETH", lambda i: i >= ETH_ETF), ("2023", lambda i: i < ETF))]
    json.dump(rows, open(os.path.join(OUT, "eth_decomposition.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    T = pd.DataFrame(rows)
    T["w"] = [f"{z:+.2f} (p {p:.3f})" for z, p in zip(T["zmiana_pct"], T["p_jednostronne"])]
    print(T.pivot(index="zestaw", columns="okres", values="w").loc[list(ADD)].to_string())


if __name__ == "__main__":
    main()
