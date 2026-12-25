"""H3: czy znaczenie wiadomości (odczytane przez LLM) mówi, dokąd ruszy cena? (pomysł 29 z drugiej listy)

Dotąd wiadomości z Telegrama i Bluesky dzieliliśmy słownikiem na rodziny, bez kierunku. Tu Qwen3-4B ocenia każdą wiadomość: czy jest dobra, zła czy
obojętna dla ceny bitcoina. Wynik = P(dobra) - P(zła), odczytany z prawdopodobieństw pierwszego słowa, jak w src.llm.classify.
Zdarzenia z src.meta_risk.social_shock (data/processed/events/social_5m.parquet): pierwsza wiadomość z serii, bez okien wokół publikacji makro.
Relacje ceny ("Bitcoin falls below...") pomijamy, bo opisują ruch, który już był.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - ocena główna tylko od 05.2024: wcześniejsze wiadomości model może znać z treningu razem ze skutkiem (data wiedzy 04.2024, notebook 11);
  - test główny: zwrot z 15 minut po wiadomości ~ wynik LLM + zwrot z 15 minut przed nią, wszystkie rodziny razem, błędy odporne z grupowaniem po
    dniach, współczynnik > 0, jednostronnie, p < 0,05;
  - pomocniczo: zwrot PRZED wiadomością (czy ruch wyprzedza wpis), od 15 minut do godziny i od godziny do 4 godzin po niej, rodziny osobno,
    |wynik| > 0,5, okres przed 05.2024 (możliwy przeciek), placebo: ta sama pora 7 dni wcześniej.

    python -m src.meta_risk.llm_direction --score     # GPU, ok. 10 min
    python -m src.meta_risk.llm_direction
Wynik: data/processed/events/llm_direction.parquet, llm_direction.json
"""
from __future__ import annotations

import argparse
import json
import os
import re
import time

import numpy as np
import pandas as pd

OUT = os.path.join("data", "processed", "events")
SCORES, CUT = os.path.join(OUT, "llm_direction.parquet"), pd.Timestamp("2024-05-01")
FAMILIES = ["btc_news", "macro_news", "hack"]
ASK = ("Is the following news good, bad or neutral for the price of Bitcoin over the next hour? "
       "Answer with exactly one word: bullish, bearish or neutral.\n\nNews: \"{text}\"")


def events() -> pd.DataFrame:
    d = pd.read_parquet(os.path.join(OUT, "social_5m.parquet"))
    return d[d["family"].isin(FAMILIES)].sort_values("time").reset_index(drop=True)


def score() -> None:
    from src.llm.classify import LLM
    d, t0, llm = events(), time.time(), LLM()
    txt = [re.sub(r"\s+", " ", re.sub(r"https?://\S+", "", t)).strip()[:600] for t in d["text"]]
    r = llm.label_probs([ASK.format(text=t) for t in txt], "sent")
    r.assign(time=d["time"].to_numpy(), source=d["source"].to_numpy(), family=d["family"].to_numpy()).to_parquet(SCORES)
    print(f"{len(d)} wiadomości, {(time.time() - t0) / 60:.1f} min, masa etykiet {r['mass'].mean():.3f}; {r[['p_bull', 'p_bear', 'p_neu']].idxmax(axis=1).value_counts().to_dict()}")


def main() -> None:
    from scipy.stats import norm
    from statsmodels.regression.linear_model import OLS
    d, s = events(), pd.read_parquet(SCORES)
    assert len(d) == len(s) and (d["time"].to_numpy() == s["time"].to_numpy()).all()
    d["wynik"] = (s["p_bull"] - s["p_bear"]).to_numpy()

    def reg(x: pd.DataFrame, y: str, ctrl: str | None, **info) -> dict:
        x = x.dropna(subset=[y, "wynik"] + ([ctrl] if ctrl else []))
        lo, hi = x[y].quantile([.001, .999])
        X = x[["wynik"] + ([ctrl] if ctrl else [])].assign(stala=1.0)
        f = OLS(100 * x[y].clip(lo, hi), X).fit(cov_type="cluster", cov_kwds={"groups": x["time"].dt.normalize().astype("int64").to_numpy()})
        t = float(f.tvalues["wynik"])
        return info | {"cel": y, "beta_pct": float(f.params["wynik"]), "t": t, "p_jednostronne": float(norm.sf(t)), "p_dwustronne": float(f.pvalues["wynik"]), "n": len(x)}
    po, przed, pre, main_y = d[d["time"] >= CUT], d[d["time"] < CUT], "pre_15m_ret", "w0_15m_ret"
    rows = [reg(po, main_y, pre, zbior="wszystkie od 05.2024", test="główny"), reg(po, pre, None, zbior="wszystkie od 05.2024", test="")]
    rows += [reg(po, y, pre, zbior="wszystkie od 05.2024", test="") for y in ("w15m_1h_ret", "w1h_4h_ret")]
    rows += [reg(po[po["family"] == f], main_y, pre, zbior=f, test="") for f in FAMILIES]
    rows += [reg(po[po["wynik"].abs() > .5], main_y, pre, zbior="|wynik| > 0,5", test=""), reg(przed, main_y, pre, zbior="przed 05.2024", test=""),
             reg(po, "ctrl_" + main_y, "ctrl_" + pre, zbior="placebo: 7 dni wcześniej", test="")]
    g = po.assign(ocena=np.select([po["wynik"] > .5, po["wynik"] < -.5], ["dobra", "zła"], "obojętna")).groupby("ocena")[[pre, main_y, "w15m_1h_ret"]].agg(["mean", "size"])
    pd.set_option("display.width", 220)
    print(pd.DataFrame(rows).round(4).to_string()); print((100 * g.xs("mean", axis=1, level=1)).round(4).to_string(), g.xs("size", axis=1, level=1).iloc[:, 0].to_dict())
    json.dump({"tests": rows, "srednie_pct": (100 * g.xs("mean", axis=1, level=1)).round(5).to_dict("index"), "liczba": {k: int(v) for k, v in g.xs("size", axis=1, level=1).iloc[:, 0].items()}},
              open(os.path.join(OUT, "llm_direction.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--score", action="store_true")
    score() if ap.parse_args().score else main()
