"""Kontrola danych wejściowych H8 i H5: każda miara porównana z innym źródłem albo policzona od nowa z surowych plików.

Uzupełnia src.summary.independent_check, który powtarza obliczenia, ale czyta ten sam panel. To kontrola jakości, a nie test hipotezy,
więc nie trafia do rejestru testów. Skrypt nie importuje niczego z projektu.

Reguły ustalone przed uruchomieniem (30.12.2026):
  rodzaj "to samo"  - ponowne pobranie albo własne przeliczenie: OK, gdy co najmniej 99% wspólnych dni różni się o mniej niż 0,05 odchylenia
                      standardowego miary;
  rodzaj "inne"     - inne źródło: OK, gdy korelacja rangowa dziennych zmian jest dodatnia i największa bez przesunięcia (k = 0).
  k = +1 (nasza miara pasuje do obcej z JUTRA) oznaczałoby zaglądanie w przyszłość, k = -1 niepotrzebne opóźnienie.
Miary, które nie spełniają reguły, trzeba wyjaśnić ręcznie; dopiero potem ewentualna poprawka danych i przeliczenie.

Po pierwszym uruchomieniu (30.12.2026) poprawione dwa fałszywe alarmy: VIX porównujemy tylko w dni sesji (Cboe podaje kurs także w święta), a powtórzoną
wartość CFTC z V 2018 przypisujemy do pierwszego raportu. Zostaje jeden: top_pos_ls ma do porównania tylko 173 dni innego kontraktu z 2026 r.; zgodność
z surowymi plikami Binance jest pełna.

Uruchomienie z katalogu głównego repo (ok. 2-3 min, pobrane dane zostają w pamięci podręcznej):
    python -m src.summary.input_check
Wynik: data/processed/summary/input_check.csv i .json (największe różnice)
"""
import glob
import io
import json
import os
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd
import requests
from scipy.stats import norm

RAW, OUT = os.path.join("data", "raw"), os.path.join("data", "processed", "summary")
CACHE = os.path.join(OUT, "input_check")
MKT = os.path.join(RAW, "market")
START = pd.Timestamp("2018-02-01")
SEED = 20261230                                                       # osobny generator w każdej próbce: wynik nie zależy od kolejności wątków


def get(url: str, **params) -> requests.Response:
    for i in range(6):
        try:
            r = requests.get(url, params=params or None, timeout=60)
            if r.status_code == 200:
                return r
            code = r.status_code
        except requests.RequestException as e:
            code = type(e).__name__                                  # bez adresu: mógłby zawierać klucz
        time.sleep(30 if code == 429 else 3 * (i + 1))
    raise RuntimeError(f"{url.split('/')[2]}: {code}")


def day(x, unit=None) -> pd.DatetimeIndex:
    return pd.DatetimeIndex(pd.to_datetime(x, unit=unit)).tz_localize(None).normalize()


# --- pobieranie ---------------------------------------------------------------------------------------

def bitstamp_hourly() -> pd.DataFrame:
    t, rows = int(pd.Timestamp("2017-08-01").timestamp()), []
    while t < time.time() - 3600:
        x = get("https://www.bitstamp.net/api/v2/ohlc/btcusd/", step=3600, limit=1000, start=t).json()["data"]["ohlc"]
        if not x:
            break
        rows += x
        t = int(x[-1]["timestamp"]) + 3600
    d = pd.DataFrame(rows).astype(float).drop_duplicates("timestamp")
    d["ts"] = pd.to_datetime(d["timestamp"], unit="s")
    return d.drop(columns="timestamp").sort_values("ts")


def fear_greed() -> pd.DataFrame:
    d = pd.DataFrame(get("https://api.alternative.me/fng/", limit=0).json()["data"])
    return pd.DataFrame({"date": day(d["timestamp"].astype(int), "s"), "v": d["value"].astype(float)})


def coinmetrics() -> pd.DataFrame:
    p = get("https://community-api.coinmetrics.io/v4/timeseries/asset-metrics", assets="btc", metrics="FlowInExNtv,FlowOutExNtv", frequency="1d",
            start_time="2017-06-01", page_size=10000).json()["data"]
    d = pd.DataFrame(p)
    return pd.DataFrame({"date": day(d["time"]), "v": d["FlowInExNtv"].astype(float) - d["FlowOutExNtv"].astype(float)})


def deribit_funding() -> pd.DataFrame:
    rows = []
    for a in pd.date_range("2019-04-28", pd.Timestamp.now(), freq="25D"):
        x = get("https://www.deribit.com/api/v2/public/get_funding_rate_history", instrument_name="BTC-PERPETUAL",
                start_timestamp=int(a.timestamp() * 1000), end_timestamp=int((a + pd.Timedelta(days=25)).timestamp() * 1000)).json()["result"]
        rows += [(i["timestamp"], i["interest_8h"]) for i in x]
    d = pd.DataFrame(rows, columns=["ts", "v"]).drop_duplicates("ts")
    return d.groupby(day(d["ts"], "ms"))["v"].mean().rename_axis("date").reset_index()


def deribit_dvol() -> pd.DataFrame:
    rows, end = [], int(time.time() * 1000)
    while end:
        x = get("https://www.deribit.com/api/v2/public/get_volatility_index_data", currency="BTC", resolution="1D",
                start_timestamp=int(pd.Timestamp("2021-03-01").timestamp() * 1000), end_timestamp=end).json()["result"]
        rows += x["data"]
        end = x.get("continuation")
    d = pd.DataFrame(rows, columns=["ts", "o", "h", "l", "v"]).drop_duplicates("ts").sort_values("ts")
    return pd.DataFrame({"date": day(d["ts"], "ms"), "v": d["v"]})


def cftc() -> pd.DataFrame:
    x = get("https://publicreporting.cftc.gov/resource/gpe5-46if.json", **{"$where": "cftc_contract_market_code='133741'", "$limit": 5000}).json()
    d = pd.DataFrame(x)
    f = lambda c: pd.to_numeric(d[c])
    return pd.DataFrame({"date": day(d["report_date_as_yyyy_mm_dd"]),
                         "v": 100 * (f("asset_mgr_positions_long") - f("asset_mgr_positions_short")) / f("open_interest_all")}).sort_values("date")


def ecb() -> pd.DataFrame:
    d = pd.read_csv(io.StringIO(get("https://data-api.ecb.europa.eu/service/data/EXR/D.KRW+USD.EUR.SP00.A", startPeriod="2017-08-01", format="csvdata").text))
    d = d.pivot_table(index="TIME_PERIOD", columns="CURRENCY", values="OBS_VALUE")
    return pd.DataFrame({"date": day(d.index), "krw": (d["KRW"] / d["USD"]).values, "eurusd": d["USD"].values})


def bithumb() -> pd.DataFrame:
    d = pd.DataFrame(get("https://api.bithumb.com/public/candlestick/BTC_KRW/24h").json()["data"], columns=["ts", "o", "c", "h", "l", "vol"])
    if len(d) < 1500:                                                 # stare API skraca historię: nowe, stronicowane wstecz
        rows, to = [], None
        while True:
            x = get("https://api.bithumb.com/v1/candles/days", market="KRW-BTC", count=200, **({"to": to} if to else {})).json()
            if not x:
                break
            rows += x
            to = x[-1]["candle_date_time_kst"].replace("T", " ")
            if pd.Timestamp(to) < pd.Timestamp("2017-10-01"):
                break
            time.sleep(0.15)
        k = pd.DataFrame(rows).drop_duplicates("candle_date_time_kst")
        return pd.DataFrame({"date": day(k["candle_date_time_kst"]), "c": k["trade_price"].astype(float)}).sort_values("date")
    kst = pd.to_datetime(d["ts"], unit="ms") + pd.Timedelta(hours=9)
    return pd.DataFrame({"date": day(kst), "c": d["c"].astype(float)}).sort_values("date")


def cboe() -> pd.DataFrame:
    d = pd.read_csv(io.StringIO(get("https://cdn.cboe.com/api/global/us_indices/daily_prices/VIX_History.csv").text))
    return pd.DataFrame({"date": day(d["DATE"]), "v": np.log(d["CLOSE"])})


def treasury() -> pd.DataFrame:
    u = "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/{0}/all?type=daily_treasury_yield_curve&field_tdr_date_value={0}&page&_format=csv"
    d = pd.concat(pd.read_csv(io.StringIO(get(u.format(y)).text)) for y in range(2017, 2027))
    return pd.DataFrame({"date": day(d["Date"]), "v": d["10 Yr"].astype(float)}).sort_values("date")


def fred(series: str):
    def f() -> pd.DataFrame:
        key = os.environ.get("FRED_API_KEY") or next(z.split("=", 1)[1].strip().strip("'\"") for z in open(".env", encoding="utf-8") if z.startswith("FRED_API_KEY"))
        x = get("https://api.stlouisfed.org/fred/series/observations", series_id=series, api_key=key, file_type="json", observation_start="2017-06-01").json()
        d = pd.DataFrame(x["observations"])
        return pd.DataFrame({"date": day(d["date"]), "v": np.log(pd.to_numeric(d["value"], errors="coerce"))}).dropna()
    return f


def farside() -> pd.DataFrame:
    """Tabela Farside pobrana ponownie (zapasowe DefiLlama przestało działać przed 30.12.2026)."""
    d = pd.read_html(io.StringIO(get("https://farside.co.uk/bitcoin-etf-flow-all-data/").text), attrs={"class": "etf"})[0]
    d.columns = [str(c).strip() for c in d.columns]
    when = pd.to_datetime(d["Date"], format="%d %b %Y", errors="coerce")
    x = d["Total"].astype(str).str.replace(",", "").str.replace(r"^\((.*)\)$", r"-\1", regex=True)
    return pd.DataFrame({"date": when, "v": pd.to_numeric(x, errors="coerce")}).dropna()


def binance_metrics() -> pd.DataFrame:
    """60 losowych dni surowych plików Binance, średnia logarytmów liczona od nowa."""
    days = pd.DatetimeIndex(np.random.default_rng(SEED).choice(pd.date_range("2020-09-02", "2026-12-15"), 60, replace=False))

    def one(d):
        try:
            z = zipfile.ZipFile(io.BytesIO(get(f"https://data.binance.vision/data/futures/um/daily/metrics/BTCUSDT/BTCUSDT-metrics-{d:%Y-%m-%d}.zip").content))
        except RuntimeError:
            return None
        x = pd.read_csv(z.open(z.namelist()[0]))
        g = lambda c: float(np.exp(np.log(pd.to_numeric(x[c], errors="coerce").where(lambda s: s > 0)).mean()))
        return {"date": d, "top": g("sum_toptrader_long_short_ratio"), "all": g("count_long_short_ratio")}
    with ThreadPoolExecutor(6) as ex:
        return pd.DataFrame([r for r in ex.map(one, days) if r])


def bitfinex_margin() -> pd.DataFrame:
    """20 losowych dni: ostatnia wartość przed północą UTC."""
    rows = []
    for d in pd.DatetimeIndex(np.random.default_rng(SEED).choice(pd.date_range("2018-02-01", "2026-12-10"), 20, replace=False)):
        end, v = int((d + pd.Timedelta(days=1)).timestamp() * 1000) - 1, {}
        for side in ("long", "short"):
            x = get(f"https://api-pub.bitfinex.com/v2/stats1/pos.size:1m:tBTCUSD:{side}/hist", end=end, limit=1, sort=-1).json()
            v[side] = x[0][1] if x else np.nan
            time.sleep(4)                                             # limit ok. 30 zapytań na minutę
        rows.append({"date": d, "v": v["long"] / (v["long"] + v["short"])})
    return pd.DataFrame(rows)


SOURCES = {"bitstamp": bitstamp_hourly, "fng": fear_greed, "coinmetrics": coinmetrics, "funding": deribit_funding, "dvol": deribit_dvol, "cftc": cftc,
           "ecb": ecb, "bithumb": bithumb, "cboe": cboe, "treasury": treasury, "sp500": fred("SP500"), "usd": fred("DTWEXBGS"), "farside": farside,
           "binance": binance_metrics, "bitfinex": bitfinex_margin}


def load(name: str) -> pd.DataFrame | None:
    path = os.path.join(CACHE, f"{name}.parquet")
    if not os.path.exists(path):
        try:
            SOURCES[name]().reset_index(drop=True).to_parquet(path, index=False)
        except Exception as e:                                        # noqa: BLE001 - brak jednego źródła nie zatrzymuje reszty
            print(f"{name}: nie pobrano ({type(e).__name__}: {str(e)[:80]})")
            return None
    return pd.read_parquet(path)


# --- własne przeliczenia z surowych plików ------------------------------------------------------------

def tone() -> pd.Series:
    """Ton postów od nowa: średnia (poz. - neg.) na dzień i korpus, standaryzacja na własnej przeszłości, średnia korpusów."""
    num, cnt = {}, {}
    for f in glob.glob(os.path.join("data", "processed", "nlp", "twitter_nobots", "*.parquet")):
        d = pd.read_parquet(f, columns=["created", "corpus", "p_neg", "p_pos"])
        c = str(d["corpus"].iloc[0]) if len(d) else ""
        if c not in ("tweets", "reddit", "bluesky"):
            continue
        g = (d["p_pos"] - d["p_neg"]).astype(float).groupby(d["created"].dt.floor("D")).agg(["sum", "size"])
        num[f], cnt[f] = g["sum"].rename(c), g["size"].rename(c)
    Z = []
    for c in ("tweets", "reddit", "bluesky"):
        s = pd.concat([v for v in num.values() if v.name == c]).groupby(level=0).sum()
        n = pd.concat([v for v in cnt.values() if v.name == c]).groupby(level=0).sum()
        x = (s / n)[n >= 20]
        if c == "bluesky":
            x = x[x.index >= "2023-02-01"]
        v, z = x.to_numpy(), np.full(len(x), np.nan)
        for t in range(60, len(v)):
            z[t] = np.clip((v[t] - v[:t].mean()) / v[:t].std(ddof=1), -4, 4)
        Z.append(pd.Series(z, x.index))
    return pd.concat(Z, axis=1).mean(axis=1)


def options() -> pd.DataFrame:
    """Put/call i skośność 25 delta z surowych transakcji dla 80 losowych dni."""
    rows = []
    for f in np.random.default_rng(SEED).choice(sorted(f for f in glob.glob(os.path.join(MKT, "deribit_trades", "*.parquet")) if os.path.basename(f) >= "2018-02-01"), 80, replace=False):
        x = pd.read_parquet(f)
        part = x["instrument_name"].str.split("-", expand=True)
        K, cp = part[2].astype(float), part[3]
        T = (pd.to_datetime(part[1], format="%d%b%y") + pd.Timedelta(hours=8) - pd.to_datetime(x["timestamp"], unit="ms")).dt.total_seconds() / 86400
        live = T > 0
        a = x["amount"].where(live, 0)
        r = {"date": pd.Timestamp(os.path.basename(f)[:10]), "pc": np.log(a[cp == "P"].sum() / a[cp == "C"].sum())}
        sd = x["iv"] / 100 * np.sqrt(T.clip(lower=1e-9) / 365)
        nd = norm.cdf(np.log(x["index_price"] / K) / sd + sd / 2)
        ad = np.where(cp == "C", nd, 1 - nd)
        m = T.between(14, 60) & x["iv"].between(5, 400) & (ad >= 0.15) & (ad <= 0.35)
        iv = {k: (np.average(x["iv"][m & (cp == k)], weights=x["amount"][m & (cp == k)]) if (m & (cp == k)).sum() >= 5 else np.nan) for k in "PC"}
        rows.append(r | {"skew": iv["P"] - iv["C"]})
    return pd.DataFrame(rows).set_index("date")


# --- porównanie ---------------------------------------------------------------------------------------

def compare(name: str, ours: pd.Series, other: pd.Series, kind: str, what: str, change: bool = True) -> dict:
    a, b = ours.dropna().astype(float), other.dropna().astype(float)
    a, b = a[a.index >= START], b[~b.index.duplicated(keep="last")].sort_index()
    J = pd.concat([a.rename("a"), b.rename("b")], axis=1, join="inner")
    d = (J["a"] - J["b"]).abs() / a.std()
    row = {"miara": name, "porownanie": what, "rodzaj": kind, "dni": len(J), "korelacja_poziomow": J["a"].corr(J["b"], method="spearman"),
           "zgodne_dni_pct": 100 * (d < 0.05).mean(), "najwieksza_roznica_sd": d.max()}
    if kind == "inne":
        # zmiany liczone na wspólnym kalendarzu dziennym; k = +1: nasza zmiana z dnia t i obca z dnia t+1
        cal = pd.date_range(J.index.min(), J.index.max())
        x, y = a.reindex(cal), b.reindex(cal)
        if change:
            x, y = x.diff(), y.diff()
        for k in (-1, 0, 1):
            row[f"zmiany_k{k:+d}"] = x.corr(y.shift(-k), method="spearman")
        c = [row["zmiany_k-1"], row["zmiany_k+0"], row["zmiany_k+1"]]
        row["ok"] = bool(c[1] > 0 and c[1] == max(c))
    else:
        row["ok"] = bool(row["zgodne_dni_pct"] >= 99)
    row["przyklady"] = {f"{t:%Y-%m-%d}": [round(float(J.loc[t, "a"]), 5), round(float(J.loc[t, "b"]), 5)] for t in d.sort_values(ascending=False).index[:5]}
    return row


def main() -> None:
    os.makedirs(CACHE, exist_ok=True)
    t0 = time.time()
    with ThreadPoolExecutor(len(SOURCES)) as ex:
        S = dict(zip(SOURCES, ex.map(load, SOURCES)))
    print(f"pobieranie: {time.time() - t0:.0f} s")
    p = pd.read_parquet(os.path.join("data", "processed", "sentiment_panel.parquet")).set_index("date")
    s = lambda n, c="v": S[n].set_index("date")[c]
    rows, note = [], {}

    def add(name, fn, *a, **k):
        try:
            rows.append(compare(name, p[name], fn(), *a, **k))
        except Exception as e:                                        # noqa: BLE001
            print(f"{name}: pominięte ({type(e).__name__}: {str(e)[:100]})")

    H = S["bitstamp"].set_index("ts")
    H["r"] = np.log(H["close"]).diff()
    D = H.groupby(H.index.floor("D")).agg(close=("close", "last"), high=("high", "max"), low=("low", "min"), n=("close", "size"), rv=("r", lambda x: np.sqrt((x ** 2).sum())))
    D = D[D["n"] == 24]
    B = pd.read_parquet(os.path.join(MKT, "btc_price_hourly.parquet")).set_index("ts")
    add("log_return", lambda: np.log(D["close"]).diff().where(D.index.to_series().diff() == pd.Timedelta(days=1)), "inne", "Bitstamp", change=False)
    add("rv", lambda: D["rv"], "inne", "Bitstamp, świece godzinowe")
    add("range_vol", lambda: np.log(D["high"] / D["low"]), "inne", "Bitstamp")
    add("total_volume", lambda: B["volume_usdt"].groupby(B.index.floor("D")).sum(), "inne", "obrót na Binance")
    add("dvol_combined", lambda: s("dvol"), "to samo", "Deribit, pobrane ponownie")
    iv = pd.read_parquet(os.path.join(MKT, "deribit_iv30_reconstructed.parquet")).set_index("date")["iv30_atm"]
    add("dvol_combined", lambda: iv, "inne", "zmienność z transakcji opcjami")
    add("vix_log", lambda: s("cboe")[s("cboe").index.isin(s("sp500").index)], "to samo", "Cboe, dni sesji w USA")
    add("us10y", lambda: s("treasury"), "inne", "Departament Skarbu USA")
    add("sp500_ret", lambda: s("sp500").diff(), "inne", "FRED", change=False)
    add("dxy_ret", lambda: s("usd").diff(), "inne", "FRED, szeroki indeks dolara", change=False)

    P = pd.read_parquet(os.path.join(MKT, "positioning_multi.parquet"))
    perp = pd.read_parquet(os.path.join(MKT, "positioning_btcusd_perp.parquet")).set_index("date")["top_pos_ls"]
    bf = pd.read_parquet(os.path.join(MKT, "binance_futures_daily.parquet")).set_index("date")["binance_funding_8h"]
    add("fng_value", lambda: s("fng"), "to samo", "alternative.me, pobrane ponownie")
    add("all_acc_ls", lambda: s("binance", "all"), "to samo", "Binance, 60 losowych dni")
    add("all_acc_ls", lambda: np.exp(P["okx_all_acc"]), "inne", "OKX")
    add("top_pos_ls", lambda: s("binance", "top"), "to samo", "Binance, 60 losowych dni")
    add("top_pos_ls", lambda: perp, "inne", "Binance, kontrakt rozliczany w BTC")
    add("margin_long_share", lambda: s("bitfinex"), "to samo", "Bitfinex, 20 losowych dni")
    add("funding_8h_mean", lambda: s("funding"), "to samo", "Deribit, pobrane ponownie")
    add("binance_funding_8h", lambda: s("funding"), "inne", "Deribit")

    def kimchi():
        k = s("bithumb", "c")                                         # doba koreańska kończy się o 15:00 UTC
        usd = B["close"][B.index.hour == 14]
        usd.index = usd.index.normalize()
        fx = s("ecb", "krw").reindex(pd.date_range(k.index.min(), k.index.max())).ffill(limit=5)
        return 100 * (k / (usd * fx) - 1)
    add("kimchi_premium_pct", kimchi, "inne", "Bithumb i kurs EBC")
    add("snt_social", tone, "to samo", "policzone od nowa z ocen postów")

    add("ex_netflow_btc", lambda: s("coinmetrics"), "to samo", "Coin Metrics, pobrane ponownie")
    bg = pd.read_parquet(os.path.join(MKT, "bgeometrics_cdd_daily.parquet")).set_index("date")["cdd_bg"]
    bq = pd.read_parquet(os.path.join(MKT, "bigquery_onchain_daily.parquet")).set_index("date")["cdd"]
    rows.append(compare("cdd", bq, bg, "inne", "BGeometrics"))
    C = pd.read_parquet(os.path.join(MKT, "bigquery_age_cube.parquet"))
    old = C["pasmo"].astype(str).isin(["155-365d", "1-2l", "2-5l", "5l+"])
    add("lth_spent_share", lambda: C[old].groupby("date")["btc"].sum() / C.groupby("date")["btc"].sum(), "inne", "osobne zapytanie o wiek monet")

    def premium():
        x = pd.concat([H["close"], B["close"].rename("b")], axis=1, join="inner")
        return (100 * (x["close"] / x["b"] - 1)).groupby(x.index.floor("D")).mean()
    add("coinbase_premium_pct", premium, "inne", "Bitstamp zamiast Coinbase")
    g = pd.read_parquet(os.path.join(MKT, "gbtc_premium_daily.parquet")).set_index("date")

    def gbtc():
        ny = H.index.tz_localize("UTC").tz_convert("America/New_York")
        c = H["close"][ny.hour == 15]
        c.index = day(c.index)
        x = 100 * (g["gbtc_close"] / (g["gbtc_btc_per_share"] * c) - 1)
        return x[x.index < "2024-01-11"]
    add("gbtc_premium_pct", gbtc, "inne", "cena BTC z Bitstampa")
    add("etf_flow_total_musd", lambda: s("farside"), "to samo", "Farside, pobrane ponownie")
    O = options()
    add("pc_ratio_log", lambda: O["pc"], "to samo", "transakcje Deribit, 80 losowych dni")
    add("skew_25d", lambda: O["skew"], "to samo", "transakcje Deribit, 80 losowych dni")

    # CFTC: wartość z panelu musi odpowiadać raportowi opublikowanemu wcześniej (stan z wtorku, najwcześniej w piątek)
    w, c = s("cftc"), p["cot_assetmgr_net_pct"].dropna()
    pos = {}
    for t, v in w.items():
        pos.setdefault(round(v, 6), t)                                # dwa pierwsze raporty z V 2018 mają tę samą wartość 0: liczy się pierwszy
    lag = pd.Series({t: (t - pos[round(v, 6)]).days if round(v, 6) in pos else np.nan for t, v in c[c.diff() != 0].items()})
    note["cftc"] = {"zmian": len(lag), "bez_odpowiednika": int(lag.isna().sum()), "min_dni": float(lag.min()), "mediana_dni": float(lag.median()), "max_dni": float(lag.max())}
    rows.append({"miara": "cot_assetmgr_net_pct", "porownanie": "CFTC, pobrane ponownie", "rodzaj": "to samo", "dni": len(lag),
                 "zgodne_dni_pct": 100 * lag.notna().mean(), "ok": bool(lag.notna().mean() >= 0.99 and lag.min() >= 3), "przyklady": {}})

    R = pd.DataFrame(rows)
    note["przyklady"] = {f"{r['miara']} | {r['porownanie']}": r["przyklady"] for r in rows}
    R.drop(columns="przyklady").to_csv(os.path.join(OUT, "input_check.csv"), index=False)
    json.dump(note, open(os.path.join(OUT, "input_check.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    with pd.option_context("display.width", 230, "display.max_columns", 20, "display.max_rows", 60):
        print(R.drop(columns="przyklady").round(3).to_string(index=False))
    print("CFTC:", note["cftc"])
    print("do wyjaśnienia:", R.loc[~R["ok"], ["miara", "porownanie"]].agg(" | ".join, axis=1).tolist(), f"({time.time() - t0:.0f} s)")


if __name__ == "__main__":
    main()
