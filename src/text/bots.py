"""Filtr botów w korpusach postów (tweety, Bluesky, Reddit): cechy kont, reguły, flagi postów.

Reguły są jawne (heurystyki z literatury o wykrywaniu botów - np. Varol i in., 2017; Kudugunta i Ferrara,
2018; dla kryptowalut: Nizzoli i in., 2020 o kampaniach pump-and-dump), bo nie mamy etykiet;
ich trafność sprawdzamy ręcznie na przykładach i później etykietami z LLM.

Konto jest botem, gdy spełnia którąkolwiek regułę:
  nazwa         - nazwa kończy się na "bot" / zawiera "_bot"/"bot_" albo jest na liście kont technicznych
  wolumen       - w jakimś dniu co najmniej MAX_DAILY postów (Reddit: MAX_DAILY_REDDIT)
  szablon       - min. połowa postów (przy >= 20) to powtórzenia własnego szablonu: ten sam tekst po zamianie
                  liczb, adresów i nazw użytkowników na symbole (np. "BTC: $0 (+0%) #bitcoin")
  notowania     - min. 60% postów to notowania cen (kwota z walutą) i min. 30% to szablon
  całodobowo    - min. 100 postów rozłożonych prawie równo na wszystkie godziny doby (entropia godzin
                  >= 97% maksimum) - ludzie mają rytm dobowy
  regularność   - min. 50 odstępów między postami o współczynniku zmienności < 0,3 (publikacja "co X minut")
  kanał notowań - min. 300 postów, w tym min. 45% z notowaniami cen (automatyczne kanały rynkowe)
  linki         - min. 300 postów, w tym min. 90% z linkiem (agregatory newsów)
  (wolumen obejmuje też średnio min. 20 postów na aktywny dzień przy min. 50 postach, na Reddicie 5 i 20; reguła całodobowo -
   tylko konta z min. 5 postami na aktywny dzień, bo aktywni ludzie piszący przez lata o różnych
   porach też mają wysoką entropię godzin)
Post jest też odrzucany (bez względu na konto), gdy należy do kampanii: ten sam szablon tekstu w danym
miesiącu od min. CAMPAIGN_USERS różnych kont i min. CAMPAIGN_POSTS razy (spam, akcje kopiuj-wklej);
retweety ("RT @...") z tej reguły wyłączamy - powtarzają cudzy tekst z natury.

Uruchomienie z katalogu głównego repo:
    python -m src.text.bots [--corpora tweets bluesky reddit]
Wynik: data/processed/bots/<korpus>_accounts.parquet (cechy i decyzja dla każdego konta),
       data/processed/bots/<korpus>_campaigns.parquet (szablony kampanii: miesiąc, hash),
       data/processed/bots/summary.csv
"""
import argparse
import glob
import os
import re
import time

import numpy as np
import pandas as pd

OUT = os.path.join("data", "processed", "bots")
RAW = os.path.join("data", "raw", "text")
MAX_DAILY, MAX_DAILY_REDDIT = 50, 20
MIN_TEMPLATE_POSTS = 20
CAMPAIGN_USERS, CAMPAIGN_POSTS = 5, 10
TECH_ACCOUNTS = {"automoderator", "changetip", "tippr", "remindmebot", "transcribot", "tipjarbot", "coinbot",
                 "totesmessenger", "sneakpeekbot", "wikitextbot", "gifv-bot", "repostsleuthbot", "savevideo"}

CORPORA = {   # korpus -> (wzorzec plików, kolumna autora, funkcja tekstu)
    "tweets": (f"{RAW}/tweets/2*.parquet", "user", lambda d: d["text"]),
    "bluesky": (f"{RAW}/bluesky/*.parquet", "author", lambda d: d["text"]),
    "reddit": (f"{RAW}/reddit/*.parquet", "author", lambda d: d["title"].fillna("") + " " + d["selftext"].fillna("")),
}

_URL = re.compile(r"https?://\S+|www\.\S+|pic\.twitter\.com/\S+")
_USER = re.compile(r"@[\w.]+")
_NUM = re.compile(r"[$€£¥₿]?\s?\d[\d,.\s]*\d%?|\d%?")
_PRICE = re.compile(r"[$€£¥]\s?\d|\d[\d,.]*\s?(usd|usdt|eur|gbp|jpy|mxn|brl|try|tl|rub|krw|cny|btc)\b", re.I)
_WS = re.compile(r"\s+")


def template(text: pd.Series) -> pd.Series:
    """Szablon tekstu: małe litery, adresy -> url, nazwy -> @u, liczby -> 0."""
    t = text.fillna("").str.lower().str.replace(_URL, " url ", regex=True).str.replace(_USER, " @u ", regex=True)
    t = t.str.replace(_NUM, "0", regex=True).str.replace(_WS, " ", regex=True).str.strip()
    return pd.util.hash_pandas_object(t, index=False)


def name_is_bot(name: str) -> bool:
    n = str(name).lower().split(".bsky.social")[0]
    n2 = n.replace("robot", "")                       # "robot" w nazwie to zwykle człowiek (robot_army, EvilCorpRobot)
    return n in TECH_ACCOUNTS or n2.endswith("bot") or "_bot" in n2 or "bot_" in n2 or bool(re.search(r"bot\d+$", n2))


def _month_stats(d: pd.DataFrame, ucol: str) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    d = d[d[ucol].notna() & (d[ucol] != "[deleted]")].copy()
    d["day"] = d["created"].dt.normalize()
    d["hour"] = d["created"].dt.hour
    d["url"] = d["text"].str.contains(_URL)
    d["price"] = d["text"].str.contains(_PRICE)
    d["rt"] = d["text"].str.startswith("RT @")
    d["sig"] = template(d["text"])
    selfc = d.groupby([ucol, "sig"])["sig"].transform("size")
    d["self_tpl"] = selfc >= 3
    g = d.groupby(ucol)
    st = pd.DataFrame({"n": g.size(), "url": g["url"].sum(), "price": g["price"].sum(), "self_tpl": g["self_tpl"].sum(),
                       "price_tpl": (d["price"] & d["self_tpl"]).groupby(d[ucol]).sum(),
                       "max_daily": d.groupby([ucol, "day"]).size().groupby(level=0).max(),
                       "days": d.groupby(ucol)["day"].nunique()})
    d = d.sort_values([ucol, "created"])
    gap = d.groupby(ucol)["created"].diff().dt.total_seconds()
    gs = pd.DataFrame({"u": d[ucol], "gap": gap}).dropna().groupby("u")["gap"].agg(["sum", "count"])
    gs["sumsq"] = (pd.DataFrame({"u": d[ucol], "gap": gap}).dropna().assign(g2=lambda x: x["gap"] ** 2).groupby("u")["g2"].sum())
    st = st.join(gs.rename(columns={"sum": "gap_sum", "count": "gap_n", "sumsq": "gap_sumsq"}))
    active = st.index[st["n"] >= 20]
    hours = d[d[ucol].isin(active)].groupby([ucol, "hour"]).size().unstack(fill_value=0).reindex(columns=range(24), fill_value=0)
    nr = d[~d["rt"]]
    camp = nr.groupby("sig").agg(users=(ucol, "nunique"), posts=(ucol, "size"))
    camp = camp[(camp["users"] >= CAMPAIGN_USERS) & (camp["posts"] >= CAMPAIGN_POSTS)].reset_index()
    return st, hours, camp


def analyse(corpus: str) -> pd.DataFrame:
    pattern, ucol, make_text = CORPORA[corpus]
    files = sorted(glob.glob(pattern))
    stats, hours, camps = [], [], []
    t0 = time.time()
    by_month: dict[str, list] = {}           # miesiąc z nazwy pliku (Reddit: kilka plików na miesiąc)
    for f in files:
        m = re.search(r"(\d{4}-\d{2})\.parquet$", f)
        by_month.setdefault(m.group(1) if m else os.path.basename(f), []).append(f)
    for month in sorted(by_month):
        parts = []
        for f in by_month[month]:
            d = pd.read_parquet(f)
            d = d[[c for c in d.columns if c in (ucol, "created", "text", "title", "selftext")]]
            d["text"] = make_text(d).astype(str)
            parts.append(d[[ucol, "created", "text"]])
        d = pd.concat(parts, ignore_index=True)
        st, hr, cp = _month_stats(d, ucol)
        stats.append(st)
        hours.append(hr)
        camps.append(cp.assign(month=month))
    S = pd.concat(stats).groupby(level=0).agg({"n": "sum", "url": "sum", "price": "sum", "self_tpl": "sum", "price_tpl": "sum",
                                                "max_daily": "max", "days": "sum", "gap_sum": "sum", "gap_n": "sum",
                                                "gap_sumsq": "sum"})
    H = pd.concat(hours).groupby(level=0).sum()
    S.index.name = "account"
    S["share_template"] = S["self_tpl"] / S["n"]
    S["share_price"] = S["price"] / S["n"]
    S["share_url"] = S["url"] / S["n"]
    mean = S["gap_sum"] / S["gap_n"]
    S["gap_cv"] = np.sqrt((S["gap_sumsq"] / S["gap_n"] - mean ** 2).clip(lower=0)) / mean
    p = H.div(H.sum(axis=1), axis=0)
    ent = -(p * np.log(p.where(p > 0))).sum(axis=1) / np.log(24)
    S["hour_entropy"] = ent.reindex(S.index)
    limit = MAX_DAILY_REDDIT if corpus == "reddit" else MAX_DAILY
    per_day = S["n"] / S["days"].replace(0, np.nan)
    rules = pd.DataFrame({
        "nazwa": S.index.to_series().map(name_is_bot),
        "wolumen": (S["max_daily"] >= limit) | ((per_day >= (5 if corpus == "reddit" else 20)) & (S["n"] >= (20 if corpus == "reddit" else 50))),
        "szablon": (S["n"] >= MIN_TEMPLATE_POSTS) & (S["share_template"] >= 0.5),
        "notowania": (S["n"] >= MIN_TEMPLATE_POSTS) & (S["share_price"] >= 0.6) & (S["share_template"] >= 0.3),
        "całodobowo": (H.sum(axis=1).reindex(S.index).fillna(0) >= 100) & (S["hour_entropy"] >= 0.97) & (per_day >= 5),
        "kanał notowań": (S["n"] >= 300) & (S["share_price"] >= 0.45),
        "linki": (S["n"] >= 300) & (S["share_url"] >= 0.9),
        "regularność": (S["gap_n"] >= 50) & (S["gap_cv"] < 0.3),
    }, index=S.index)
    S["is_bot"] = rules.any(axis=1)
    S["reasons"] = rules.apply(lambda r: ", ".join(r.index[r]), axis=1)
    os.makedirs(OUT, exist_ok=True)
    S.reset_index().to_parquet(os.path.join(OUT, f"{corpus}_accounts.parquet"), index=False)
    C = pd.concat(camps, ignore_index=True)
    C.to_parquet(os.path.join(OUT, f"{corpus}_campaigns.parquet"), index=False)
    print(f"{corpus}: {len(S):,} kont, botów {S['is_bot'].sum():,} ({100 * S['is_bot'].mean():.2f}%), "
          f"ich posty {100 * S.loc[S['is_bot'], 'n'].sum() / S['n'].sum():.1f}% wszystkich; "
          f"kampanie: {len(C):,} szablonów; {time.time() - t0:.0f} s", flush=True)
    return S


def bot_mask(d: pd.DataFrame, corpus: str, text: pd.Series | None = None) -> pd.Series:
    """True dla postów od kont-botów albo z kampanii (do użycia przed oceną sentymentu)."""
    _, ucol, make_text = CORPORA[corpus]
    acc = pd.read_parquet(os.path.join(OUT, f"{corpus}_accounts.parquet"), columns=["account", "is_bot"])
    bots = set(acc.loc[acc["is_bot"], "account"])
    mask = d[ucol].isin(bots)
    camp = pd.read_parquet(os.path.join(OUT, f"{corpus}_campaigns.parquet"))
    if len(camp):
        txt = (text if text is not None else make_text(d)).astype(str)
        sig = template(txt)
        month = d["created"].dt.to_period("M").astype(str)
        key = pd.Series(list(zip(month, sig)), index=d.index)
        ckeys = set(zip(camp["month"], camp["sig"]))
        mask |= key.isin(ckeys) & ~txt.str.startswith("RT @")
    return mask


def monthly_share(corpus: str) -> pd.DataFrame:
    """Odsetek postów od kont-botów w każdym miesiącu (bez kampanii - do tego potrzebny tekst)."""
    pattern, ucol, _ = CORPORA[corpus]
    acc = pd.read_parquet(os.path.join(OUT, f"{corpus}_accounts.parquet"), columns=["account", "is_bot"])
    bots = set(acc.loc[acc["is_bot"], "account"])
    parts = []
    for f in sorted(glob.glob(pattern)):
        d = pd.read_parquet(f, columns=[ucol, "created"]).dropna(subset=["created"])
        parts.append(pd.DataFrame({"month": d["created"].dt.to_period("M").dt.to_timestamp(), "bot": d[ucol].isin(bots)})
                     .groupby("month")["bot"].agg(["size", "sum"]))
    m = pd.concat(parts).groupby(level=0).sum().rename(columns={"size": "posts", "sum": "bot_posts"})
    m["bot_share"] = m["bot_posts"] / m["posts"]
    m.to_parquet(os.path.join(OUT, f"{corpus}_monthly.parquet"))
    return m


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--corpora", nargs="+", choices=list(CORPORA), default=list(CORPORA))
    a = ap.parse_args()
    rows = []
    for c in a.corpora:
        S = analyse(c)
        reasons = S.loc[S["is_bot"], "reasons"].str.split(", ").explode().value_counts()
        rows.append({"korpus": c, "konta": len(S), "boty": int(S["is_bot"].sum()),
                     "posty botów (%)": 100 * S.loc[S["is_bot"], "n"].sum() / S["n"].sum(), **{f"reguła: {k}": v for k, v in reasons.items()}})
    path = os.path.join(OUT, "summary.csv")
    old = pd.read_csv(path) if os.path.exists(path) else pd.DataFrame()
    new = pd.DataFrame(rows)
    if len(old):
        new = pd.concat([old[~old["korpus"].isin(new["korpus"])], new], ignore_index=True)
    new.to_csv(path, index=False)
    print(new.to_string(index=False))
    for c in a.corpora:
        monthly_share(c)


if __name__ == "__main__":
    main()
