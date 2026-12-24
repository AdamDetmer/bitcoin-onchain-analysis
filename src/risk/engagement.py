"""Ton Reddita ważony zaangażowaniem i napływ nowicjuszy (pomysł IV-37). Posty z r/Bitcoin, r/BitcoinMarkets i r/CryptoCurrency.

  ton_wazony  - średnia z (p_pos - p_neg) z wagą log(1 + głosy + komentarze); p z Twitter-RoBERTa, bez botów, jak w panelu;
  ton_zwykly  - to samo bez wag (punkt odniesienia);
  nowicjusze  - udział postów autorów, którzy piszą w tych trzech społecznościach pierwszy raz (historia autorów od 2012 r.);
  nowi_log    - log liczby takich autorów w dniu.
Głosy i komentarze zbierają się PO opublikowaniu posta, a archiwum podaje stan późniejszy. Ton ważony opóźniamy więc o jeden dzień (większość
głosów pada w pierwszej dobie), ale resztkowe zaglądanie w przyszłość zostaje: dodatni wynik trzeba by sprawdzić na głosach zbieranych na żywo.
Wynik ujemny jest wiarygodny, bo przeciek może miarę tylko poprawić. Nowicjusze są znani od razu i bez tego zastrzeżenia.

USTALONE PRZED URUCHOMIENIEM (24.12.2026), łączna strata FZ0, po 11.01.2024, DM jednostronny, korekta Holma na dwa testy główne:
  1. snt_social w indeksie tłumu zastąpiony tonem ważonym vs H8;
  2. H8 + nowicjusze (udział, z-score, w skali i ogonie) vs H8;
  pomocniczo: snt_social zastąpiony tonem zwykłym z samego Reddita, same miary vs HAR + rynek, korelacja nowicjuszy ze zwrotem z 30 dni (FOMO).

Uruchomienie z katalogu głównego repo (CPU, ok. 2 min):
    python -m src.risk.engagement [--jobs 6]
Wynik: data/processed/risk/engagement_daily.parquet, engagement.json
"""
from __future__ import annotations

import argparse
import glob
import json
import os

import numpy as np
import pandas as pd

RED, NLP = os.path.join("data", "raw", "text", "reddit"), os.path.join("data", "processed", "nlp", "twitter_nobots")
OUT = os.path.join("data", "processed", "risk")


def daily() -> pd.DataFrame:
    sec = lambda s: pd.to_datetime(s).dt.tz_localize(None).astype("datetime64[s]")
    R = pd.concat([pd.read_parquet(f, columns=["id", "created", "author", "score", "num_comments"]) for f in glob.glob(os.path.join(RED, "*.parquet"))], ignore_index=True)
    R = R.dropna(subset=["created"]).drop_duplicates("id")
    R["created"] = sec(R["created"])
    R = R.sort_values(["created", "id"])
    R["w"] = np.log1p(pd.to_numeric(R["score"], errors="coerce").fillna(0).clip(lower=0) + pd.to_numeric(R["num_comments"], errors="coerce").fillna(0))
    A = R[~R["author"].isin(["[deleted]", "AutoModerator", None]) & R["author"].notna()]
    first = ~A["author"].duplicated()
    day = A["created"].dt.normalize()
    out = pd.DataFrame({"nowicjusze": first.groupby(day).mean(), "nowi_log": np.log1p(first.groupby(day).sum()), "posty": first.groupby(day).size()})
    S = pd.concat([pd.read_parquet(f, columns=["created", "p_neg", "p_pos"]) for f in glob.glob(os.path.join(NLP, "reddit_*.parquet"))], ignore_index=True)
    S["created"] = sec(S["created"])
    w = R.groupby("created")["w"].mean()                                         # ta sama sekunda: średnia (ok. 0,5% postów)
    S["w"], S["t"] = S["created"].map(w), S["p_pos"] - S["p_neg"]
    print(f"oceny z dopasowanym zaangażowaniem: {100 * S['w'].notna().mean():.1f}% z {len(S):,}")
    S = S.dropna(subset=["w"])
    g = S.assign(wt=S["w"] * S["t"]).groupby(S["created"].dt.normalize())
    out["ton_zwykly"], out["ton_wazony"] = g["t"].mean(), (g["wt"].sum() / g["w"].sum()).where(g["w"].sum() > 0)
    return out.where(out["posty"] >= 20).asfreq("D")


def main() -> None:
    import src.risk.var_es as V
    from scipy.stats import norm
    from src.divergence.index import build_index, rolling_z
    from src.risk.new_measures import holm
    from src.risk.premium_parts import compare, swap
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    D = daily()
    D["ton_wazony"] = D["ton_wazony"].shift(1)
    D.rename_axis("date").to_parquet(os.path.join(OUT, "engagement_daily.parquet"))
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    p = panel.set_index("date")
    z = lambda s: rolling_z(s.rolling(7, min_periods=3).mean())
    n = z(D["nowicjusze"]).rename("nowicjusze").to_frame().assign(nowi_log=z(D["nowi_log"]))
    r30 = (100 * p["log_return"]).rolling(30).sum()
    info = {"korelacje_od_2018": D.loc["2018":].assign(zwrot_30d=r30, snt_social=p["snt_social"]).corr(method="spearman").round(3).to_dict(), "nowicjusze_w_latach": D.loc["2018":].groupby(D.loc["2018":].index.year)["nowicjusze"].mean().round(3).to_dict(),
            "nowi_z_vs_zwrot_30d": float(n["nowi_log"].corr(r30.reindex(n.index), method="spearman"))}
    CORE, A = list(V.CORE), build_index(panel).set_index("date").join(n)
    S = {"H8": (A, CORE), "H8, ton ważony": (swap(panel, "snt_social", D["ton_wazony"]), CORE), "H8 + nowicjusze": (A, CORE + ["nowicjusze"]), "H8, ton zwykły z Reddita": (swap(panel, "snt_social", D["ton_zwykly"]), CORE),
         "H8 + liczba nowych": (A, CORE + ["nowi_log"]), "nowicjusze": (A, ["nowicjusze"]), "liczba nowych": (A, ["nowi_log"])}
    T, vs, _, _ = compare(S, a.jobs)
    vs = pd.DataFrame(vs)
    vs["p_jednostronne"] = np.where(vs["zmiana_pct"] < 0, vs["p_dwustronne"] / 2, 1 - vs["p_dwustronne"] / 2)
    m = vs["wariant"].isin(["H8, ton ważony", "H8 + nowicjusze"])
    vs.loc[m, "p_holm"] = holm(vs.loc[m, "p_jednostronne"])
    print(pd.DataFrame(info["korelacje_od_2018"]).to_string()); print(info["nowicjusze_w_latach"], info["nowi_z_vs_zwrot_30d"])
    print(vs[vs["wariant"].str.startswith("H8")].round(3).to_string(index=False)); print(T[T["okres"] == "po ETF"].round(3).to_string(index=False))
    json.dump({"opis": info, "tests": vs.to_dict("records"), "vs_ref": T.to_dict("records")}, open(os.path.join(OUT, "engagement.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
