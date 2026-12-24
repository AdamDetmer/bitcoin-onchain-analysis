"""Analiza wyników LLM jako klasyfikatora (notebook 11).

Uruchomienie z katalogu głównego repo:
    python -m src.llm.analysis
Wyniki: data/processed/llm/res_*.csv|parquet
"""
import os

import numpy as np
import pandas as pd
from statsmodels.regression.linear_model import OLS   # nie statsmodels.api (Windows blokuje _ets_smooth)
from statsmodels.tools.tools import add_constant

from src.llm.classify import OUT, load

SOCIAL = ("tweets", "bluesky", "reddit")
MIN_DAY = 8
TEST_START = pd.Timestamp("2024-05-01")      # po dacie wiedzy LLM; ten sam podział co src.sentiment.distill


def merged() -> pd.DataFrame:
    S = pd.read_parquet(os.path.join(OUT, "sample.parquet")).reset_index(drop=True)
    S["key"] = np.arange(len(S))
    S = S.set_index("key")
    for task, pre in (("sent", "l_"), ("roberta", ""), ("sent_masked", "m_")):
        r = load(task)
        if r.empty:
            continue
        r = r.set_index("key").add_prefix(pre)
        S = S.join(r)
    S["llm"] = S["l_p_bull"] - S["l_p_bear"]
    if "r_pos" in S:
        S["rob"] = S["r_pos"] - S["r_neg"]
    if "m_p_bull" in S:
        S["llm_m"] = S["m_p_bull"] - S["m_p_bear"]
    S["day"] = S["created"].dt.normalize()
    return S


def labels(S) -> pd.DataFrame:
    lab = S[["l_p_bull", "l_p_bear", "l_p_neu"]].idxmax(axis=1).map({"l_p_bull": "bullish", "l_p_bear": "bearish", "l_p_neu": "neutral"})
    t = pd.crosstab(S["corpus"], lab, normalize="index").round(3)
    t["masa etykiet (śr.)"] = S.groupby("corpus")["l_mass"].mean()
    t["n"] = S.groupby("corpus").size()
    return t


def agreement(S) -> pd.DataFrame:
    rows = []
    for c, g in S.dropna(subset=["llm", "rob"]).groupby("corpus"):
        a = g[["l_p_bear", "l_p_neu", "l_p_bull"]].to_numpy().argmax(1)
        b = g[["r_neg", "r_neu", "r_pos"]].to_numpy().argmax(1)
        rows.append({"korpus": c, "korelacja wyników": g["llm"].corr(g["rob"]), "zgodność etykiet": (a == b).mean(),
                     "kappa": _kappa(a, b), "n": len(g)})
    return pd.DataFrame(rows)


def _kappa(a, b) -> float:
    po = (a == b).mean()
    pe = sum((a == k).mean() * (b == k).mean() for k in range(3))
    return (po - pe) / (1 - pe)


def daily(S, col: str, corpora=None) -> pd.DataFrame:
    d = S if corpora is None else S[S["corpus"].isin(corpora)]
    g = d.dropna(subset=[col]).groupby(["corpus", "day"])[col].agg(["mean", "size"])
    g = g[g["size"] >= MIN_DAY]["mean"].unstack(0)
    return g


def market() -> pd.DataFrame:
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()
    r = p["log_return"] * 100
    return pd.DataFrame({"fng7": p["fng_value"].rolling(7, min_periods=3).mean(), "ret_t": r, "ret_t1": r.shift(-1),
                         "ret_fwd7": r[::-1].rolling(7).sum()[::-1].shift(-1)})


def validation(S) -> pd.DataFrame:
    M = market()
    rows = []
    for col, name in (("llm", "LLM (Qwen3-4B)"), ("rob", "Twitter-RoBERTa")):
        if col not in S:
            continue
        D = daily(S, col)
        for c in D:
            x = D[c].rolling(7, min_periods=3).mean()
            j = pd.concat([D[c].rename("s"), x.rename("s7"), M], axis=1).dropna()
            rows.append({"korpus": c, "model": name, "dni": len(j), "korelacja z F&G (7 dni)": j["s7"].corr(j["fng7"]),
                         "zwrot dnia t": j["s"].corr(j["ret_t"]), "zwrot dnia t+1": j["s"].corr(j["ret_t1"])})
    return pd.DataFrame(rows)


def validation_split(S, cutoff, cols=(("llm", "LLM"), ("rob", "RoBERTa")), B: int = 1000) -> pd.DataFrame:
    """Walidacja na Fear & Greed osobno przed i po dacie wiedzy modelu (dopisane 22.12.2026 po ocenie ucznia z
    src.sentiment.distill). Przewaga tylko przed tą datą może znaczyć, że LLM zna nastrój tamtych lat z treningu.
    95% przedział różnicy korelacji pierwszego i drugiego modelu: kołowy bootstrap blokowy, bloki 20 dni."""
    M = market()
    (a, an), (b, bn) = cols
    A, R = daily(S, a), daily(S, b)
    rows = []
    for c in A:
        for w, lab in ((1, "dzień"), (7, "średnia 7 dni")):
            sm = lambda x: x.rolling(w, min_periods=min(w, 3)).mean()
            j = pd.concat([A[c].rename("a"), sm(A[c]).rename("a7"), sm(R[c]).rename("b7"), M["fng7"]], axis=1).dropna()
            for per, x in (("przed", j[j.index < cutoff]), ("po", j[j.index >= cutoff])):
                if len(x) < 100:
                    continue
                rng, v, d = np.random.default_rng(0), x[["a7", "b7", "fng7"]].to_numpy(), []
                for _ in range(B):
                    i = ((rng.integers(0, len(v), len(v) // 20 + 1)[:, None] + np.arange(20)) % len(v)).ravel()[:len(v)]
                    k = np.corrcoef(v[i].T)
                    d.append(k[0, 2] - k[1, 2])
                k = np.corrcoef(v.T)
                rows.append({"korpus": c, "sentyment": lab, "okres": per, "dni": len(x), an: k[0, 2], bn: k[1, 2], "różnica": k[0, 2] - k[1, 2],
                             "CI 2,5%": np.quantile(d, .025), "CI 97,5%": np.quantile(d, .975)})
    return pd.DataFrame(rows)


def social_index(S, col: str) -> pd.Series:
    """Dzienny indeks postów: średnia standaryzowanych średnich korpusów społecznościowych, średnia 7 dni."""
    D = daily(S, col, SOCIAL)
    Z = (D - D.mean()) / D.std()
    return Z.mean(axis=1).rolling(7, min_periods=3).mean()


def h1_test(S) -> pd.DataFrame:
    """Test H1 (jak w notebooku 10) dla indeksu postów z LLM i z RoBERTa na tych samych tekstach."""
    from src.textinfo.analysis import CTRL, frame
    D = frame()
    rows = []
    for col, name in (("llm", "LLM (Qwen3-4B)"), ("rob", "Twitter-RoBERTa (ta sama próba)")):
        if col not in S:
            continue
        x = social_index(S, col)
        d = D.join(((x - x.mean()) / x.std()).rename("snt"))
        for y, yname, lag in (("ret_fwd1", "zwrot 1 d.", 5), ("ret_fwd7", "zwrot 7 d.", 7), ("ret_fwd30", "zwrot 30 d.", 30),
                              ("rv_fwd7", "zmienność 7 d.", 7), ("rv_fwd30", "zmienność 30 d.", 30)):
            dd = d[[y, "snt"] + CTRL].dropna()
            r = OLS(dd[y], add_constant(dd[["snt"] + CTRL])).fit(cov_type="HAC", cov_kwds={"maxlags": lag})
            rows.append({"model": name, "cel": yname, "beta": r.params["snt"], "t": r.tvalues["snt"], "n": len(dd)})
    return pd.DataFrame(rows)


def probe() -> pd.DataFrame:
    from src.llm.classify import probe_frame
    P = probe_frame().join(load("probe").set_index("key").drop(columns=[], errors="ignore"), rsuffix="_llm")
    from src.llm.classify import _parse_price
    P["price_llm"] = [_parse_price(x) for x in P["answer_price"]]   # ponowne parsowanie (odmowy -> NaN)
    P["odmowa"] = P["price_llm"].isna().astype(float)
    P["trafny kierunek"] = ((P["p_up"] > 0.5).astype(float) == P["up"]).astype(float)
    P["błąd ceny (%)"] = 100 * (P["price_llm"] / P["price"] - 1)
    P["rok"] = P["date"].dt.year
    return P


def _auc(score, y) -> float:
    """AUC (Mann-Whitney): czy wyższe P(wzrost) idzie w parze z faktycznym wzrostem; 0,5 = brak wiedzy."""
    r = score.rank()
    n1 = int((y == 1).sum()); n0 = len(y) - n1
    return float((r[y == 1].sum() - n1 * (n1 + 1) / 2) / (n1 * n0)) if n1 and n0 else float("nan")


def leakage(S, cutoff: pd.Timestamp) -> pd.DataFrame:
    """Czy sentyment z oryginalnych tekstów przewiduje zwroty lepiej niż z zamaskowanych - przed i po dacie
    wiedzy modelu. Przewaga oryginałów tylko przed datą wiedzy = ślad przecieku (Glasserman i Lin, 2023)."""
    M = market()
    sub = S.dropna(subset=["llm_m"])
    rows = []
    for col, name in (("llm", "oryginalne teksty"), ("llm_m", "zamaskowane teksty")):
        D = daily(sub, col)
        x = ((D - D.mean()) / D.std()).mean(axis=1)
        j = pd.concat([x.rename("s"), M], axis=1).dropna()
        for per, sel in (("przed datą wiedzy", j.index < cutoff), ("po dacie wiedzy", j.index >= cutoff)):
            jj = j[sel]
            for y in ("ret_t", "ret_t1", "ret_fwd7"):
                lag = 7 if y == "ret_fwd7" else 5
                r = OLS(jj[y], add_constant(jj[["s"]])).fit(cov_type="HAC", cov_kwds={"maxlags": lag})
                rows.append({"wersja": name, "okres": per, "cel": {"ret_t": "zwrot dnia t", "ret_t1": "zwrot dnia t+1",
                             "ret_fwd7": "zwrot 7 dni"}[y], "korelacja": jj["s"].corr(jj[y]), "t": r.tvalues["s"], "dni": len(jj)})
    return pd.DataFrame(rows)


def leakage_diff(S, cutoff: pd.Timestamp) -> pd.DataFrame:
    """Bezpośredni test przecieku: zwrot ~ indeks zamaskowany + (oryginał - maska). Dodatnie t różnicy tylko
    przed datą wiedzy = to, co model wnosi z nazw i dat, przewiduje przyszłość, której nie powinien znać."""
    M = market()
    sub = S.dropna(subset=["llm_m"])
    X = {}
    for col in ("llm", "llm_m"):
        D = daily(sub, col)
        X[col] = ((D - D.mean()) / D.std()).mean(axis=1)
    j = pd.concat([X["llm"].rename("o"), X["llm_m"].rename("m"), M], axis=1).dropna()
    j["d"] = j["o"] - j["m"]
    rows = []
    for per, sel in (("przed datą wiedzy", j.index < cutoff), ("po dacie wiedzy", j.index >= cutoff)):
        jj = j[sel]
        for y, yn in (("ret_t1", "zwrot dnia t+1"), ("ret_fwd7", "zwrot 7 dni")):
            r = OLS(jj[y], add_constant(jj[["m", "d"]])).fit(cov_type="HAC", cov_kwds={"maxlags": 7})
            rows.append({"okres": per, "cel": yn, "beta różnicy": r.params["d"], "t różnicy": r.tvalues["d"],
                         "p": r.pvalues["d"], "dni": len(jj)})
    return pd.DataFrame(rows)


def bots() -> pd.DataFrame:
    B = pd.read_parquet(os.path.join(OUT, "bot_sample.parquet")).reset_index(drop=True)
    B["key"] = np.arange(len(B))
    r = load("bot")
    if r.empty:
        return pd.DataFrame()
    B = B.set_index("key").join(r.set_index("key"))
    B["llm_bot"] = B["p_yes"] > 0.5
    t = B.groupby(["corpus", "is_bot"]).agg(n=("llm_bot", "size"), udzial_llm_bot=("llm_bot", "mean"),
                                            sr_p_yes=("p_yes", "mean")).reset_index()
    t["is_bot"] = t["is_bot"].map({True: "oznaczone przez filtr", False: "nieoznaczone"})
    return t


def main() -> None:
    S = merged()
    labels(S).to_csv(os.path.join(OUT, "res_labels.csv"))
    if "rob" in S:
        agreement(S).to_csv(os.path.join(OUT, "res_agreement.csv"), index=False)
    validation(S).to_csv(os.path.join(OUT, "res_validation.csv"), index=False)
    if "rob" in S:                                        # daty Bluesky sprzed 02.2023 są niewiarygodne
        ok_dates = S["corpus"].ne("bluesky") | (S["created"] >= "2023-02-01")
        validation_split(S[ok_dates], TEST_START).to_csv(os.path.join(OUT, "res_validation_split.csv"), index=False)
    h1_test(S).to_csv(os.path.join(OUT, "res_h1.csv"), index=False)
    P = probe()
    P.to_parquet(os.path.join(OUT, "res_probe.parquet"))
    err = P["błąd ceny (%)"].abs().fillna(100.0)          # odmowa = błąd 100%
    by_year = P.assign(err=err).groupby("rok").agg(
        udzial_wzrostow=("up", "mean"), trafnosc=("trafny kierunek", "mean"), sr_p_up=("p_up", "mean"),
        mediana_bledu_ceny=("err", "median"), odmowy=("odmowa", "mean"), n=("up", "size"))
    by_year.to_csv(os.path.join(OUT, "res_probe_years.csv"))
    # data wiedzy: pierwszy kwartał, od którego mediana błędu ceny (odmowa = 100%) przekracza 25% we wszystkich
    # kolejnych kwartałach - model przestaje "znać" cenę
    q = err.groupby(P["date"].dt.to_period("Q")).median()
    ok = q.le(25)
    cutoff = (ok[ok].index.max() + 1).start_time if ok.any() else P["date"].min()
    pre = P[P["date"] < cutoff]
    pd.Series({"cutoff": f"{cutoff:%Y-%m-%d}", "acc_pre": pre["trafny kierunek"].mean(),
               "always_up_pre": pre["up"].mean(), "auc_pre": _auc(pre["p_up"], pre["up"]),
               "n_pre": len(pre)}).to_json(os.path.join(OUT, "res_cutoff.json"))
    if "llm_m" in S:
        leakage(S, cutoff).to_csv(os.path.join(OUT, "res_leakage.csv"), index=False)
        leakage_diff(S, cutoff).to_csv(os.path.join(OUT, "res_leakage_diff.csv"), index=False)
        S[["llm", "llm_m"]].dropna().corr().to_csv(os.path.join(OUT, "res_mask_corr.csv"))
    bots().to_csv(os.path.join(OUT, "res_bots.csv"), index=False)
    print(f"Gotowe -> {OUT} (data wiedzy z testu cen: {cutoff:%Y-%m})")


if __name__ == "__main__":
    main()
