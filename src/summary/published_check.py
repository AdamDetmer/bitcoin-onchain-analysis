"""Porównanie z opublikowanymi danymi: Oliveira, Felix i Rodrigues (2026) praca magisterska z Greenwich (2026)
i Zeri (2026).

To kontrola jakości i opis, a nie test hipotezy: nie liczymy wartości p i nic nie trafia do rejestru testów (zamknięty 1.01.2027).

Zakres ustalony przed uruchomieniem (1.01.2027):
  1. Odtworzenie: symulacja historyczna (250 dni) policzona z ich danych powinna dać liczby z ich tabeli 3: 10 przekroczeń i stratę 0,0812.
     Dopiero wtedy wiemy, że dobrze rozumiemy ich wzór na stratę.
  2. Własność straty: czy ich strata (wzór 2, skrypty 09 i 10) jest najniższa dla prawdziwych VaR i ES? Symulacja: znany rozkład t(4),
     prawdziwy VaR i ES kontra ES zaniżony, zawyżony i z rozkładu normalnego. Dla porównania FZ0 używane w pracy (Patton, Ziegel i Chen, 2019).
     To samo na naszych prognozach: ES podmieniony na VaR, czyli wyraźnie za łagodny.
  3. Nasze modele w ich oknie (1.01.2024-29.12.2025, VaR i ES 1%): liczba przekroczeń i obie straty. Bez testów istotności.
  4. Dane: te same wielkości u nich i u nas (korelacja poziomów i dziennych zmian) oraz ton postów z Reddita (VADER kontra nasz model).
  5. Greenwich: czy zmienność z 7 dni, którą objaśniają, zawiera 6 dni wspólnych ze zmienną objaśniającą z poprzedniego dnia.
  6. Kalendarz zmienności (dopisane 2.01.2027): wariancja w weekend, w soboty i w kolejnych godzinach UTC z naszych cen 5-minutowych. W oknie
     Zeriego (1.01.2024-10.10.2026) porównujemy z jego liczbami: weekend 41% dni roboczych, minimum o 05:00, maksimum o 14:00.

Wnioski (po uruchomieniu): odtworzenie dokładne; ich strata nie ma minimum w prawdziwym ES, ale różnice są małe (ok. 1%), więc w praktyce porównuje
głównie VaR. Nie tłumaczy to ich wyniku, że rozkład normalny wygrywa: w symulacji z grubym ogonem przegrywa także w ich stracie.

Dane są pobierane raz, z ustalonych wersji repozytoriów, do data/raw/published (poza gitem).
Uruchomienie z katalogu głównego repo (kilka sekund):
    python -m src.summary.published_check
Wynik: data/processed/summary/published_check.json
"""
import json
import os

import numpy as np
import pandas as pd
import requests
from scipy import stats

from src.regimes.evaluation import fz0_loss

RAW = os.path.join("data", "raw", "published")
OUT = os.path.join("data", "processed", "summary", "published_check.json")
URLS = {"oliveira.csv": "https://raw.githubusercontent.com/lukmol/gamlss-btc-VaR/5f40812a657b24ca9c2fdd5cbb0a1b4d55cdfa6b/data/model_data_full.csv",
        "greenwich.csv": "https://raw.githubusercontent.com/iamjay88/BUSI1783-Reddit-Bitcoin-Sentiment/14993d5418459516766933e8235c1c9cf65433c4/data/cleaned/analysis_dataset.csv"}
ALPHA = 0.01
WINDOW = ("2024-01-01", "2025-12-29")
ZERI = ("2024-01-01", "2026-10-10")
REPORTED = {"przekroczenia": 10, "strata": 0.0812}                    # tabela 3, symulacja historyczna
H8 = "HAR + rynek + warstwy, ogon zależny od niezgody"
MODELS = ["Symulacja historyczna (500 dni)", "GARCH-t", "HAR", "HAR + rynek", H8]
PAIRS = {"price": "price", "fng": "fng_value", "funding_mean": "binance_funding_8h", "vix": "vix", "dxy": "dxy", "hashrate": "hashrate_ths",
         "active_addresses": "active_addresses", "tx_count": "tx_count", "fees_btc": "fees_btc"}


def load(name: str) -> pd.DataFrame:
    path = os.path.join(RAW, name)
    if not os.path.exists(path):
        os.makedirs(RAW, exist_ok=True)
        r = requests.get(URLS[name], timeout=60)
        r.raise_for_status()
        with open(path, "wb") as f:
            f.write(r.content)
    return pd.read_csv(path, parse_dates=["date"]).set_index("date").sort_index()


def linear_loss(r, v, e, a):
    """Strata z artykułu (wzór 2): VaR jak w regresji kwantylowej, ale ES wchodzi liniowo i tylko w dniach przekroczenia."""
    hit = (np.asarray(r) < np.asarray(v)).astype(float)
    return (v - r) * (hit - a) / a - e * hit + r * hit


def both(r: pd.Series, v: pd.Series, e: pd.Series, a: float = ALPHA) -> dict:
    return {"przekroczenia": int((r < v).sum()), "strata_artykulu": float(linear_loss(r, v, e, a).mean()),
            "fz0": float(fz0_loss(r, v, e, a).mean())}


def hist_sim(ret: pd.Series, dates, m: int = 250) -> tuple[pd.Series, pd.Series]:
    x, pos, v, e = ret.to_numpy(), ret.index.get_indexer(dates), [], []
    for i in pos:
        w = x[i - m:i]
        q = np.quantile(w, ALPHA)
        v.append(q)
        e.append(w[w <= q].mean())
    return pd.Series(v, dates), pd.Series(e, dates)


def loss_property(n: int = 4_000_000, df: float = 4.0, sd: float = 0.025, seed: int = 20270101) -> dict:
    """Średnia strata przy znanym rozkładzie. Dobra funkcja straty ma minimum w wierszu 'prawdziwe'."""
    s = sd / np.sqrt(df / (df - 2))
    q = stats.t.ppf(ALPHA, df)
    v = s * q
    e = -s * stats.t.pdf(q, df) / ALPHA * (df + q ** 2) / (df - 1)
    z = stats.norm.ppf(ALPHA)
    cases = {"prawdziwe VaR i ES": (v, e), "ES równy VaR (za łagodny)": (v, v), "ES o 30% za ostry": (v, 1.3 * e), "ES bliski zera": (v, -1e-4),
             "rozkład normalny o tej samej zmienności": (sd * z, -sd * stats.norm.pdf(z) / ALPHA)}
    r = pd.Series(s * np.random.default_rng(seed).standard_t(df, n))
    return {k: {"VaR": float(a), "ES": float(b), "strata_artykulu": float(np.mean(linear_loss(r, a, b, ALPHA))),
                "fz0": float(np.mean(fz0_loss(r, a, b, ALPHA)))} for k, (a, b) in cases.items()}


def calendar(close: pd.Series) -> dict:
    """Opis kalendarza z cen 5-minutowych (czas otwarcia świecy, UTC): ile razy mniejsza wariancja i zmienność w sobotę, godziny ciszy i ruchu."""
    r = np.log(close).diff()[close.index.to_series().diff() == pd.Timedelta("5min")]
    hour, n = (r ** 2).groupby(r.index.floor("h")).sum(), r.groupby(r.index.floor("D")).size()
    day = (r ** 2).groupby(r.index.floor("D")).sum()[n >= 260]                                # co najmniej 90% świec, jak u Zeriego
    w = day.index.dayofweek
    sat, week, work = day[w == 5], day[w < 5], hour[hour.index.dayofweek < 5]
    by_hour = hour.groupby(hour.index.hour).mean()
    return {"dni": len(day), "weekend_do_roboczych_wariancja_proc": float(100 * day[w >= 5].mean() / week.mean()),
            "sobota_ile_razy_mniejsza_wariancja_typowa": float(week.median() / sat.median()),
            "sobota_ile_razy_mniejsza_wariancja_srednia": float(week.mean() / sat.mean()),
            "sobota_ile_razy_mniejsza_zmiennosc_typowa": float(np.sqrt(week.median() / sat.median())),
            "godzina_najspokojniejsza": int(by_hour.idxmin()), "godzina_najbardziej_zmienna": int(by_hour.idxmax()),
            "max_do_min_godzin": float(by_hour.max() / by_hour.min()),
            "udzial_godzin_13_21_w_dni_robocze_proc": float(100 * work[(work.index.hour >= 13) & (work.index.hour < 21)].sum() / work.sum())}


def main() -> None:
    o, g = load("oliveira.csv"), load("greenwich.csv")
    res = {}

    days = o.loc[WINDOW[0]:WINDOW[1]].index
    v, e = hist_sim(o["ret"], days)
    res["odtworzenie_symulacji_historycznej"] = {"dni": len(days), **both(o["ret"].loc[days], v, e), "w_artykule": REPORTED}

    res["wlasnosc_straty"] = loss_property()

    f = pd.read_parquet(os.path.join("data", "processed", "risk", "var_es.parquet"))
    f["date"] = pd.to_datetime(f["date"])
    rows = {}
    for m in MODELS:
        d = f[f["model"] == m].set_index("date").loc[WINDOW[0]:WINDOW[1]]
        r, vv, ee = d["r"] / 100, d["VaR0.01"] / 100, d["ES0.01"] / 100
        rows[m] = {"dni": len(d), **both(r, vv, ee), "ES_podmieniony_na_VaR": both(r, vv, vv)}
    res["nasze_modele_w_ich_oknie"] = rows

    p = pd.read_parquet(os.path.join("data", "processed", "sentiment_panel.parquet"))
    p["date"] = pd.to_datetime(p["date"])
    p = p.set_index("date")
    cmp = {}
    for a, b in PAIRS.items():
        x = pd.concat([o[a], p[b]], axis=1, keys=["oni", "my"], sort=True).loc["2018-02-01":].dropna()
        dx = x.diff().dropna()
        lag = {k: float(dx["oni"].corr(dx["my"].shift(k), method="spearman")) for k in (-1, 0, 1)}
        cmp[a] = {"dni": len(x), "korelacja_poziomow": float(x["oni"].corr(x["my"], method="spearman")), "korelacja_zmian": lag[0],
                  "zmiany_przesuniete_o_-1": lag[-1], "zmiany_przesuniete_o_+1": lag[1],
                  "mediana_roznicy_proc": float((x["my"] / x["oni"].replace(0, np.nan) - 1).abs().median() * 100)}
    res["zgodnosc_danych"] = cmp

    x = pd.concat([g["sentiment_mean"], p["snt_reddit"]], axis=1, keys=["vader", "nasz"], sort=True).dropna()
    w = x.rolling(7).mean().dropna()
    res["ton_reddita"] = {"dni": len(x), "korelacja_dzienna": float(x["vader"].corr(x["nasz"], method="spearman")),
                          "korelacja_srednich_7_dni": float(w["vader"].corr(w["nasz"], method="spearman")),
                          "korelacja_zmian": float(x["vader"].diff().corr(x["nasz"].diff(), method="spearman")),
                          "liczba_postow_korelacja": float(g["post_volume"].corr(p["reddit_bitcoin_posts"].reindex(g.index), method="spearman"))}
    roll = g["return"].rolling(7).std()
    k = pd.concat([roll, g["volatility"]], axis=1).dropna()
    res["greenwich_zmiennosc"] = {"to_srednia_ruchoma_7_dni_z_dniem_t": bool(np.allclose(k.iloc[:, 0], k.iloc[:, 1], atol=1e-6)),
                                  "korelacja_z_dniem_poprzednim": float(g["volatility"].corr(g["volatility_lag1"]))}

    c = pd.read_parquet(os.path.join("data", "raw", "market", "btc_5m.parquet"), columns=["ts", "close"])
    c = c.assign(ts=pd.to_datetime(c["ts"])).set_index("ts")["close"].sort_index()
    res["kalendarz"] = {"okno Zeriego": calendar(c.loc[ZERI[0]:ZERI[1]]), "przed ETF": calendar(c.loc["2021-01-01":"2024-01-10"]),
                        "po ETF": calendar(c.loc["2024-01-11":]), "test 2025-2026": calendar(c.loc["2025-01-01":])}

    with open(OUT, "w", encoding="utf-8") as fh:
        json.dump(res, fh, ensure_ascii=False, indent=2)
    print(json.dumps(res, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
