"""H3: kto podaje wiadomość pierwszy? (druga część pomysłu 29 z drugiej listy; opis, bez testu hipotezy)

Łączymy wpisy różnych źródeł (Telegram i Bluesky) o tej samej wiadomości: podobieństwo treści (TF-IDF słów i par słów, cosinus >= PROG) i najwyżej
6 godzin odstępu. Połączone wpisy tworzą grupę; pierwszy wpis w grupie wyznacza czas, od którego liczymy opóźnienia pozostałych.
Tylko wpisy o Bitcoinie, krypto i makro (słowniki z src.meta_risk.social_shock), od 05.2024, bez alertów o przelewach i ogłoszeń Binance.
Próg podobieństwa wybrany po obejrzeniu par, bez patrzenia na czasy i ceny.

USTALONE PRZED URUCHOMIENIEM (24.12.2026): źródło "wyprzedza", gdy jest pierwsze w ponad połowie swoich grup, dolna granica 95% przedziału Wilsona
> 0,5 i grup jest co najmniej 50. Dla ceny: ruch bitcoina (wartość bezwzględna) w 15 minut przed wpisem i po nim, względem tej samej pory 7 dni wcześniej.

POPRAWKA PO PIERWSZYM URUCHOMIENIU: Watcher Guru publikuje to samo na Telegramie i Bluesky (4011 wspólnych wiadomości, odstęp 15 sekund), więc oba
konta to jedno źródło; wcześniej zawyżało to jego udział pierwszych wpisów do 90%.
Ograniczenie: konta redakcji na Bluesky publikują później niż ich płatne serwisy, więc wynik mówi o kanałach, a nie o tym, kto pierwszy zdobył informację.

    python -m src.meta_risk.who_first [--przyklady]     (CPU, ok. 1 min)
Wynik: data/processed/events/who_first.json
"""
from __future__ import annotations

import argparse
import json
import os
import re

import numpy as np
import pandas as pd

PROG, GODZ, START = 0.4, 6, pd.Timestamp("2024-05-01")
SKIP = {"whale_alert_io", "whale-alert.io", "binance_announcements"}
OUT = os.path.join("data", "processed", "events", "who_first.json")


def posts() -> pd.DataFrame:
    from src.meta_risk.social_shock import BTC_RE, CRYPTO_RE, MACRO_RE, load_posts
    d = load_posts()
    d = d[(d["time"] >= START) & ~d["source"].isin(SKIP)]
    d = d[d["text"].str.contains(BTC_RE) | d["text"].str.contains(CRYPTO_RE) | d["text"].str.contains(MACRO_RE)].copy()
    d["source"] = d["source"].replace("watcher.guru", "WatcherGuru")
    d["czysty"] = d["text"].map(lambda t: re.sub(r"\s+", " ", re.sub(r"https?://\S+|\b\w+\.\w{2,3}/\S+", " ", t))[:300].strip().lower())
    return d[d["czysty"].str.split().str.len() >= 5].reset_index(drop=True)


def pairs(d: pd.DataFrame) -> pd.DataFrame:
    from sklearn.feature_extraction.text import TfidfVectorizer
    M = TfidfVectorizer(ngram_range=(1, 2), min_df=2, sublinear_tf=True, stop_words="english", dtype=np.float32).fit_transform(d["czysty"])
    t, out, step = d["time"].to_numpy(), [], 2000
    for a in range(0, len(d), step):
        b = min(a + step, len(d))
        hi = np.searchsorted(t, t[b - 1] + np.timedelta64(GODZ, "h"), side="right")
        S = (M[a:b] @ M[a:hi].T).tocoo()
        i, j = S.row + a, S.col + a
        k = (S.data >= PROG) & (j > i) & (t[j] - t[i] <= np.timedelta64(GODZ, "h"))
        out.append(pd.DataFrame({"i": i[k], "j": j[k], "podob": S.data[k]}))
    P = pd.concat(out, ignore_index=True)
    s = d["source"].to_numpy()
    return P[s[P["i"]] != s[P["j"]]]


def main() -> None:
    from scipy.sparse import coo_matrix
    from scipy.sparse.csgraph import connected_components
    ap = argparse.ArgumentParser()
    ap.add_argument("--przyklady", action="store_true")
    d = posts()
    P = pairs(d)
    if ap.parse_args().przyklady:
        for lo, hi in ((.35, .45), (.45, .5), (.5, .55), (.55, .65), (.65, .8)):
            q = P[P["podob"].between(lo, hi)]
            print(f"\n== {lo}-{hi}: {len(q)} par")
            for r in q.sample(min(5, len(q)), random_state=0).itertuples():
                print("  A", d["czysty"][r.i][:110], "\n  B", d["czysty"][r.j][:110], "\n")
        return
    _, lab = connected_components(coo_matrix((np.ones(len(P)), (P["i"], P["j"])), shape=(len(d), len(d))), directed=False)
    d["grupa"] = lab
    g = d.sort_values("time").drop_duplicates(["grupa", "source"])                       # pierwszy wpis źródła w grupie
    g = g[g.groupby("grupa")["source"].transform("nunique") >= 2].copy()
    g["opoznienie_min"] = (g["time"] - g.groupby("grupa")["time"].transform("min")).dt.total_seconds() / 60
    g["pierwszy"] = g["opoznienie_min"] == 0
    p = pd.read_parquet("data/raw/market/btc_5m.parquet", columns=["ts", "close"]).set_index("ts")["close"]
    at = lambda t: p.reindex(t.dt.floor("5min") - pd.Timedelta(minutes=5)).to_numpy()     # ostatnie zamknięcie znane w chwili t
    m, w = pd.Timedelta(minutes=15), pd.Timedelta(days=7)
    for n, s in (("przed", -1), ("po", 1)):
        mv = lambda t: np.abs(np.log(at(t + s * m) / at(t)))
        g[f"ruch_{n}"], g[f"ruch_{n}_k"] = mv(g["time"]), mv(g["time"] - w)
    rows = []
    for s, x in g.groupby("source"):
        n, k = len(x), int(x["pierwszy"].sum())
        c, z = k / n, 1.96
        half, mid = z * np.sqrt(c * (1 - c) / n + z * z / 4 / n ** 2) / (1 + z * z / n), (c + z * z / 2 / n) / (1 + z * z / n)
        rows.append({"zrodlo": s, "grup": n, "pierwszy_pct": 100 * c, "ci_lo": 100 * (mid - half), "ci_hi": 100 * (mid + half), "wyprzedza": bool(n >= 50 and mid - half > .5), "mediana_opoznienia_min": float(x.loc[~x["pierwszy"], "opoznienie_min"].median()),
                     "ruch_przed_x": float(x["ruch_przed"].mean() / x["ruch_przed_k"].mean()), "ruch_po_x": float(x["ruch_po"].mean() / x["ruch_po_k"].mean())})
    T = pd.DataFrame(rows).sort_values("pierwszy_pct", ascending=False)
    big = T.loc[T["grup"] >= 50, "zrodlo"].tolist()
    L = g.pivot(index="grupa", columns="source", values="time")[big]
    duel = {a: {b: (None if a == b or (n := int((q := (L[b] - L[a]).dropna()).size)) < 30 else {"n": n, "a_pierwszy_pct": 100 * float((q > pd.Timedelta(0)).mean()), "mediana_min": float(q.dt.total_seconds().median() / 60)}) for b in big} for a in big}
    pd.set_option("display.width", 220)
    print(f"{len(d)} wpisów, {g['grupa'].nunique()} wiadomości podanych przez co najmniej dwa źródła, mediana odstępu pierwszy-drugi {g[~g['pierwszy']].groupby('grupa')['opoznienie_min'].min().median():.1f} min")
    print(T.round(2).to_string(index=False)); print(pd.DataFrame({a: {b: (f"{v['a_pierwszy_pct']:.0f}% ({v['mediana_min']:+.0f} min, {v['n']})" if v else "") for b, v in r.items()} for a, r in duel.items()}).T.to_string())
    f = g[g["pierwszy"]]
    print("pierwszy wpis w grupie: ruch przed / po względem kontroli:", round(f["ruch_przed"].mean() / f["ruch_przed_k"].mean(), 2), round(f["ruch_po"].mean() / f["ruch_po_k"].mean(), 2))
    json.dump({"wiadomosci": int(g["grupa"].nunique()), "zrodla": T.to_dict("records"), "pary": duel, "pierwszy_wpis": {"ruch_przed_x": float(f["ruch_przed"].mean() / f["ruch_przed_k"].mean()), "ruch_po_x": float(f["ruch_po"].mean() / f["ruch_po_k"].mean())}},
              open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
