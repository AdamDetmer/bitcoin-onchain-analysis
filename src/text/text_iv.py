"""Tekstowy odpowiednik zmienności implikowanej, metodą NVIX (pomysł IV-40; Manela i Moreira, 2017).

Nagłówki Crypto News (cryptovision) i tytuły The Guardian z ostatnich 7 dni -> TF-IDF (słowa i pary słów) -> regresja grzbietowa na log DVOL.
Nauka 24.03.2021 - 31.12.2023 (DVOL istnieje od 03.2021), potem prognoza w przód (2024 - 08.2025) i WSTECZ (2018 - 03.2021).
Wstecz porównujemy ze zmiennością implikowaną odtworzoną z transakcji Deribit (iv30, src.market.deribit_iv_history), której model nie widział.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny: czy miara z tekstu mówi coś o zmienności implikowanej wstecz ponad zwykłą zmiennością z 1, 7 i 30 dni: regresja log iv30 na
    mierze i tych trzech zmiennych, 2018 - 03.2021, HAC (30 dni), dwustronnie, p < 0,05 i znak dodatni;
  - miara trafia do próby H8 sprzed 2021 r. tylko wtedy, gdy test główny przechodzi ORAZ korelacja wstecz wynosi co najmniej 0,5;
  - kara wybrana na ostatnich 20% próby uczącej; bez zmian po obejrzeniu wyników.

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min):
    python -m src.text.text_iv
Wynik: data/processed/nlp/text_iv.parquet, text_iv.json
"""
import json
import os

import numpy as np
import pandas as pd

OUT = os.path.join("data", "processed", "nlp")
A, B = pd.Timestamp("2021-03-24"), pd.Timestamp("2023-12-31")


def main() -> None:
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.linear_model import Ridge
    from statsmodels.regression.linear_model import OLS
    from src.text.narratives import news
    N = news()
    g = pd.read_parquet("data/raw/text/guardian/articles.parquet", columns=["created", "title"])
    g["date"] = pd.to_datetime(g["created"]).dt.tz_localize(None).dt.normalize()
    N = pd.concat([N, g.loc[g["date"] >= "2018-01-01", ["date", "title"]]])
    day = N.groupby("date")["title"].agg(" . ".join)
    days = pd.date_range("2018-01-08", N["date"].max())
    day = day.reindex(pd.date_range("2018-01-01", days[-1])).fillna("")
    n = N.groupby("date").size().reindex(day.index).fillna(0).rolling(7).sum()
    doc = pd.Series([" . ".join(day.loc[d - pd.Timedelta(days=6):d]) for d in days], index=days)[n.reindex(days) >= 20]
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()
    y = np.log(p["dvol_close"]).reindex(doc.index)
    tr = (doc.index >= A) & (doc.index <= B) & y.notna().to_numpy()
    # bez liczb: ceny w nagłówkach zdradzają okres
    tv = TfidfVectorizer(ngram_range=(1, 2), min_df=60, max_df=.95, stop_words="english", sublinear_tf=True, token_pattern=r"(?u)\b[a-zA-Z][a-zA-Z]+\b").fit(doc[tr])
    Z, k = tv.transform(doc), np.flatnonzero(tr)
    c = int(.8 * len(k))
    f = lambda a, i: Ridge(alpha=a).fit(Z[i], y.iloc[i])
    alpha = min((.1, .3, 1, 3, 10, 30, 100), key=lambda a: float(((f(a, k[:c - 7]).predict(Z[k[c:]]) - y.iloc[k[c:]]) ** 2).mean()))
    m = f(alpha, k)
    s = pd.Series(m.predict(Z), index=doc.index, name="text_iv")
    lrv = np.log(p["rv"])
    D = pd.DataFrame({"text_iv": s, "iv30": np.log(p["iv30_atm"]), "dvol": np.log(p["dvol_close"]), "rv1": lrv, "rv7": lrv.rolling(7, min_periods=5).mean(), "rv30": lrv.rolling(30, min_periods=20).mean()}).loc[doc.index]
    rows = []
    for lab, a, b, t in (("wstecz 2018–03.2021", "2018", "2021-03-23", "iv30"), ("w próbie", A, B, "dvol"), ("w przód 2024–2025", "2024", "2026", "dvol")):
        d = D.loc[a:b, [t, "text_iv", "rv1", "rv7", "rv30"]].dropna()
        X = ((d.drop(columns=t) - d.drop(columns=t).mean()) / d.drop(columns=t).std()).assign(stala=1.0)
        r = OLS(d[t], X).fit(cov_type="HAC", cov_kwds={"maxlags": 30})
        rows.append({"okres": lab, "test": "główny" if t == "iv30" else "", "n": len(d), "korelacja": float(d[t].corr(d["text_iv"])), "korelacja_rv30": float(d[t].corr(d["rv30"])), "beta": float(r.params["text_iv"]), "t": float(r.tvalues["text_iv"]), "p_dwustronne": float(r.pvalues["text_iv"])})
    w = pd.Series(m.coef_, index=tv.get_feature_names_out()).sort_values()
    print("kara", alpha, "| słów", len(w)); print(pd.DataFrame(rows).round(3).to_string(index=False)); print("wysoka zmienność:", list(w.index[-15:][::-1])); print("niska:", list(w.index[:15]))
    s.to_frame().rename_axis("date").to_parquet(os.path.join(OUT, "text_iv.parquet"))
    json.dump({"tests": rows, "kara": alpha, "slowa_wysoka": list(w.index[-15:][::-1]), "slowa_niska": list(w.index[:15])}, open(os.path.join(OUT, "text_iv.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
