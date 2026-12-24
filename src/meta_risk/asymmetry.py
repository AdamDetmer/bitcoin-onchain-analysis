"""H3 (część 3): asymetria reakcji BTC na zdarzenia.

Pytania:
  1. Czy BTC reaguje silniej na złe (jastrzębie) niż na dobre (gołębie) zaskoczenia makro i FOMC?
  2. Czy reakcja zależy od stanu rynku (bessa vs hossa BTC, wysoki vs niski VIX) i od epoki (przed/po ETF)?
  3. Czy na rynku krypto złe zdarzenia (upadki, włamania, spadki ceny) mają inną reakcję niż dobre?

Miara zaskoczenia: zmiana rentowności 2-letnich obligacji USA (Departament Skarbu USA, szereg DGS2) w dniu publikacji, w punktach
bazowych. Kalendarz makro nie ma prognoz konsensusu, a dzienna zmiana DGS2 jest standardową rynkową miarą
zaskoczenia polityką pieniężną (Kuttner 2001; Gürkaynak, Sack, Swanson 2005 - tam w oknach śróddziennych).
Wzrost rentowności = zaskoczenie jastrzębie (złe dla aktywów ryzykownych), spadek = gołębie.
Kontrola zgodności: znak zaskoczenia z danych (odczyt minus średnia 6 poprzednich) dla CPI, PCE, NFP, PKB.

Wymaga: python -m src.meta_risk.event_shock oraz python -m src.meta_risk.social_shock
Uruchomienie z katalogu głównego repo:
    python -m src.meta_risk.asymmetry
"""
from __future__ import annotations

import io
import json
import os
from typing import Any

import numpy as np
import pandas as pd
import requests
from scipy.stats import mannwhitneyu, ttest_1samp
from statsmodels.regression.linear_model import OLS

MACRO_5M = os.path.join("data", "processed", "events", "macro_5m.parquet")
SOCIAL_5M = os.path.join("data", "processed", "events", "social_5m.parquet")
CRYPTO_5M = os.path.join("data", "processed", "events", "crypto_events_5m.parquet")
MACRO_DAILY = os.path.join("data", "raw", "market", "macro_daily.parquet")
BTC_DAILY = os.path.join("data", "raw", "market", "btc_price_daily.parquet")
DGS2_PATH = os.path.join("data", "raw", "market", "dgs2_daily.parquet")
OUT_EVENTS = os.path.join("data", "processed", "events", "asymmetry_macro.parquet")
OUT_JSON = os.path.join("data", "processed", "events", "h3_asymmetry.json")

TREASURY_URL = "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv"
ETF_START = pd.Timestamp("2024-01-11")
NEUTRAL_BP = 1.0          # |zmiana DGS2| < 1 pb = brak wyraźnego zaskoczenia
NEG_CRYPTO = {"collapse", "hack", "macro_shock"}
POS_CRYPTO = {"adoption", "halving"}


def load_dgs2(refresh: bool = False) -> pd.Series:
    """Rentowność 2-letnich obligacji USA (par yield, Departament Skarbu USA; ten sam szereg co FRED DGS2)."""
    if refresh or not os.path.exists(DGS2_PATH):
        parts = []
        for year in range(2017, pd.Timestamp.today().year + 1):
            resp = requests.get(f"{TREASURY_URL}/{year}/all", timeout=120, params={
                "type": "daily_treasury_yield_curve", "field_tdr_date_value": str(year), "page": "", "_format": "csv"})
            resp.raise_for_status()
            df = pd.read_csv(io.StringIO(resp.text))
            parts.append(pd.DataFrame({"date": pd.to_datetime(df["Date"], format="%m/%d/%Y"),
                                       "dgs2": pd.to_numeric(df["2 Yr"], errors="coerce")}))
        df = pd.concat(parts).dropna().sort_values("date").drop_duplicates("date")
        df.to_parquet(DGS2_PATH, index=False)
        print(f"Rentowność 2Y: {len(df)} sesji {df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}")
    df = pd.read_parquet(DGS2_PATH)
    return df.set_index("date")["dgs2"]


def build_macro_table() -> pd.DataFrame:
    es = pd.read_parquet(MACRO_5M)
    es["date"] = pd.to_datetime(es["event_time"]).dt.normalize()
    # zwroty skumulowane od chwili publikacji
    es["ret_15m"] = es["w0_15m_ret"]
    es["ret_1h"] = (1 + es["w0_15m_ret"]) * (1 + es["w15m_1h_ret"]) - 1
    es["ret_4h"] = (1 + es["ret_1h"]) * (1 + es["w1h_4h_ret"]) - 1
    es["ctrl_ret_1h"] = (1 + es["ctrl_w0_15m_ret"]) * (1 + es["ctrl_w15m_1h_ret"]) - 1
    es["ctrl_ret_4h"] = (1 + es["ctrl_ret_1h"]) * (1 + es["ctrl_w1h_4h_ret"]) - 1

    y = load_dgs2()
    dy = (y.diff() * 100).rename("d2y_bp")          # pb, względem poprzedniej sesji
    es = es.merge(dy, left_on="date", right_index=True, how="left")
    es["signal"] = np.select([es["d2y_bp"] >= NEUTRAL_BP, es["d2y_bp"] <= -NEUTRAL_BP],
                             ["jastrzębie", "gołębie"], default="neutralne")
    es.loc[es["d2y_bp"].isna(), "signal"] = "brak danych"
    # znak zaskoczenia z danych: wyższy odczyt (inflacja, zatrudnienie, PKB) = jastrzębie
    es["data_sign"] = np.sign(pd.to_numeric(es["surprise"], errors="coerce"))

    # stan rynku dzień przed publikacją
    md = pd.read_parquet(MACRO_DAILY)[["date", "vix"]]
    md["date"] = pd.to_datetime(md["date"])
    md["vix_prev"] = md["vix"].shift(1)
    md["vix_med_1y"] = md["vix"].shift(1).rolling(365, min_periods=200).median()
    es = es.drop(columns=[c for c in ("vix_prev",) if c in es.columns]).merge(
        md[["date", "vix_prev", "vix_med_1y"]], on="date", how="left")
    es["high_vix"] = (es["vix_prev"] > es["vix_med_1y"]).astype(int)

    b = pd.read_parquet(BTC_DAILY)
    dcol = "date" if "date" in b.columns else b.columns[0]
    ccol = "close" if "close" in b.columns else "price"
    ccol = "price" if "price" in b.columns else ccol
    b = b[[dcol, ccol]].rename(columns={dcol: "date", ccol: "close"})
    b["date"] = pd.to_datetime(b["date"]).dt.tz_localize(None).dt.normalize()
    b = b.drop_duplicates("date").set_index("date").sort_index()
    ma200 = b["close"].rolling(200, min_periods=150).mean()
    bear = (b["close"] < ma200).shift(1)            # stan z poprzedniego dnia
    es["bear"] = es["date"].map(bear).astype(float)
    es["post_etf"] = (es["date"] >= ETF_START).astype(int)
    return es


def _ttest_p(x: pd.Series) -> float:
    x = x.dropna()
    return float(ttest_1samp(x, 0.0).pvalue) if len(x) >= 5 else float("nan")


def group_table(es: pd.DataFrame) -> list[dict[str, Any]]:
    rows = []
    for sig in ("jastrzębie", "neutralne", "gołębie"):
        s = es[es["signal"] == sig]
        if s.empty:
            continue
        rows.append({
            "signal": sig, "n": int(len(s)),
            "d2y_mean_bp": float(s["d2y_bp"].mean()),
            "ret_15m_mean_pct": float(s["ret_15m"].mean() * 100), "p_ret_15m": _ttest_p(s["ret_15m"]),
            "ret_1h_mean_pct": float(s["ret_1h"].mean() * 100), "p_ret_1h": _ttest_p(s["ret_1h"]),
            "ret_4h_mean_pct": float(s["ret_4h"].mean() * 100), "p_ret_4h": _ttest_p(s["ret_4h"]),
            "abn_ret_4h_mean_pct": float((s["ret_4h"] - s["ctrl_ret_4h"]).mean() * 100),
            "p_abn_ret_4h": _ttest_p(s["ret_4h"] - s["ctrl_ret_4h"]),
            "abs_15m_med_pct": float(s["w0_15m_abs"].median() * 100),
            "rv15_ratio_med": float(s["w0_15m_rv_ratio"].median()),
            "rv1h_ratio_med": float(s["w15m_1h_rv_ratio"].median()),
            "share_down_1h": float((s["ret_1h"] < 0).mean()),
        })
    return rows


def _ols(y: pd.Series, X: pd.DataFrame):
    d = pd.concat([y.rename("y"), X], axis=1).dropna()
    return OLS(d["y"], d[X.columns]).fit(cov_type="HC3"), int(len(d))


def regressions(es: pd.DataFrame) -> dict[str, Any]:
    e = es[es["d2y_bp"].notna()].copy()
    types = pd.get_dummies(e["event_type"], prefix="t", drop_first=True).astype(float)
    pos = e["d2y_bp"].clip(lower=0) / 10      # na 10 pb
    neg = e["d2y_bp"].clip(upper=0) / 10
    out: dict[str, Any] = {}

    # (a) kierunek: zwrot (%) na dodatnią i ujemną część zaskoczenia
    for h in ("ret_15m", "ret_1h", "ret_4h"):
        X = pd.concat([pd.Series(1.0, index=e.index, name="const"), pos.rename("hawk_10bp"),
                       neg.rename("dove_10bp"), types], axis=1)
        f, n = _ols(e[h] * 100, X)
        w = f.t_test("hawk_10bp - dove_10bp = 0")
        out[f"dir_{h}"] = {"n": n, "b_hawk": float(f.params["hawk_10bp"]), "p_hawk": float(f.pvalues["hawk_10bp"]),
                           "b_dove": float(f.params["dove_10bp"]), "p_dove": float(f.pvalues["dove_10bp"]),
                           "p_equal": float(np.atleast_1d(w.pvalue).ravel()[0]), "r2": float(f.rsquared)}

    # placebo: ta sama regresja dla okna PRZED publikacją [-15m, 0] i dla kontroli -7d [0, +1h]
    for name, col in (("placebo_pre15", e["pre_15m_ret"]), ("placebo_ctrl_1h", e["ctrl_ret_1h"])):
        X = pd.concat([pd.Series(1.0, index=e.index, name="const"), pos.rename("hawk_10bp"),
                       neg.rename("dove_10bp"), types], axis=1)
        f, n = _ols(col * 100, X)
        out[name] = {"n": n, "b_hawk": float(f.params["hawk_10bp"]), "p_hawk": float(f.pvalues["hawk_10bp"]),
                     "b_dove": float(f.params["dove_10bp"]), "p_dove": float(f.pvalues["dove_10bp"])}

    # (b) siła reakcji: log RV [0, +15m] / tło na |zaskoczenie| po stronie jastrzębiej i gołębiej
    X = pd.concat([pd.Series(1.0, index=e.index, name="const"), pos.rename("hawk_10bp"),
                   (-neg).rename("dove_abs_10bp"), types], axis=1)
    f, n = _ols(np.log(e["w0_15m_rv_ratio"].clip(lower=1e-3)), X)
    w = f.t_test("hawk_10bp - dove_abs_10bp = 0")
    out["vol_rv15"] = {"n": n, "b_hawk": float(f.params["hawk_10bp"]), "p_hawk": float(f.pvalues["hawk_10bp"]),
                       "b_dove_abs": float(f.params["dove_abs_10bp"]), "p_dove_abs": float(f.pvalues["dove_abs_10bp"]),
                       "p_equal": float(np.atleast_1d(w.pvalue).ravel()[0])}

    # (c) zależność od stanu: interakcje zaskoczenia z bessą, wysokim VIX i epoką ETF (zwrot 1h)
    d2 = e["d2y_bp"] / 10
    for state in ("bear", "high_vix", "post_etf"):
        X = pd.concat([pd.Series(1.0, index=e.index, name="const"), d2.rename("d2y_10bp"),
                       e[state].rename(state), (d2 * e[state]).rename(f"d2y_x_{state}"), types], axis=1)
        f, n = _ols(e["ret_1h"] * 100, X)
        out[f"state_{state}"] = {"n": n, "b_d2y": float(f.params["d2y_10bp"]), "p_d2y": float(f.pvalues["d2y_10bp"]),
                                 "b_inter": float(f.params[f"d2y_x_{state}"]),
                                 "p_inter": float(f.pvalues[f"d2y_x_{state}"]),
                                 "b_state": float(f.params[state]), "p_state": float(f.pvalues[state]),
                                 "n_state1": int(e[state].sum())}
    return out


def state_table(es: pd.DataFrame) -> list[dict[str, Any]]:
    """Tabela 2x2: jastrzębie/gołębie x stan rynku (bessa/hossa, VIX, epoka ETF)."""
    rows = []
    e = es[es["signal"].isin(["jastrzębie", "gołębie"])]
    for state, labels in (("bear", ("hossa BTC", "bessa BTC")), ("high_vix", ("niski VIX", "wysoki VIX")),
                          ("post_etf", ("przed ETF", "po ETF"))):
        for v, lbl in ((0, labels[0]), (1, labels[1])):
            for sig in ("jastrzębie", "gołębie"):
                s = e[(e[state] == v) & (e["signal"] == sig)]
                if len(s) < 3:
                    continue
                rows.append({"state": state, "regime": lbl, "signal": sig, "n": int(len(s)),
                             "ret_1h_mean_pct": float(s["ret_1h"].mean() * 100),
                             "ret_4h_mean_pct": float(s["ret_4h"].mean() * 100),
                             "rv15_ratio_med": float(s["w0_15m_rv_ratio"].median())})
    return rows


def crypto_asymmetry() -> dict[str, Any]:
    res: dict[str, Any] = {}
    soc = pd.read_parquet(SOCIAL_5M)
    p = soc[(soc["family"] == "btc_price") & (soc["direction"] != 0)]
    up, dn = p[p["direction"] > 0], p[p["direction"] < 0]
    if len(up) >= 10 and len(dn) >= 10:
        res["price_reports"] = {
            "n_up": int(len(up)), "n_down": int(len(dn)),
            "pre60_abs_up_pct": float(up["pre_60m_ret"].abs().median() * 100),
            "pre60_abs_down_pct": float(dn["pre_60m_ret"].abs().median() * 100),
            "rv_post15_up": float(up["w0_15m_rv_ratio"].median()),
            "rv_post15_down": float(dn["w0_15m_rv_ratio"].median()),
            "p_rv_post15": float(mannwhitneyu(dn["w0_15m_rv_ratio"], up["w0_15m_rv_ratio"]).pvalue),
            "rv_1h_4h_up": float(up["w1h_4h_rv_ratio"].median()),
            "rv_1h_4h_down": float(dn["w1h_4h_rv_ratio"].median()),
            "p_rv_1h_4h": float(mannwhitneyu(dn["w1h_4h_rv_ratio"], up["w1h_4h_rv_ratio"]).pvalue),
            "cont_60m_up_pct": float(up["post_60m_ret"].mean() * 100),
            "cont_60m_down_pct": float(-dn["post_60m_ret"].mean() * 100),
            "cont_4h_up_pct": float(up["w1h_4h_ret"].mean() * 100),
            "cont_4h_down_pct": float(-dn["w1h_4h_ret"].mean() * 100),
            "p_cont_60m": float(mannwhitneyu(-dn["post_60m_ret"].dropna(), up["post_60m_ret"].dropna()).pvalue),
        }
    ce = pd.read_parquet(CRYPTO_5M)
    neg, pos = ce[ce["category"].isin(NEG_CRYPTO)], ce[ce["category"].isin(POS_CRYPTO)]
    if len(neg) >= 5 and len(pos) >= 5:
        res["crypto_calendar"] = {
            "n_neg": int(len(neg)), "n_pos": int(len(pos)),
            "abs_24h_neg_pct": float(neg["abs_ret_24h"].median() * 100),
            "abs_24h_pos_pct": float(pos["abs_ret_24h"].median() * 100),
            "ret_24h_neg_pct": float(neg["ret_24h"].median() * 100),
            "ret_24h_pos_pct": float(pos["ret_24h"].median() * 100),
            "rv_ctrl_neg": float(neg["rv_ratio_vs_ctrl7d"].median()),
            "rv_ctrl_pos": float(pos["rv_ratio_vs_ctrl7d"].median()),
            "p_abs_24h": float(mannwhitneyu(neg["abs_ret_24h"], pos["abs_ret_24h"]).pvalue),
            "p_rv": float(mannwhitneyu(neg["rv_ratio_vs_ctrl7d"], pos["rv_ratio_vs_ctrl7d"]).pvalue),
        }
    return res


def main() -> None:
    es = build_macro_table()
    es.drop(columns=[c for c in es.columns if c.startswith("prof_")]).to_parquet(OUT_EVENTS, index=False)
    known = es[es["data_sign"].notna() & es["signal"].isin(["jastrzębie", "gołębie"])]
    agree = float(((known["signal"] == "jastrzębie") == (known["data_sign"] > 0)).mean()) if len(known) else np.nan
    payload = {
        "n_events": int(len(es)), "n_with_d2y": int(es["d2y_bp"].notna().sum()),
        "signal_counts": es["signal"].value_counts().to_dict(),
        "agree_market_vs_data_sign": agree, "n_agree_base": int(len(known)),
        "groups": group_table(es),
        "regressions": regressions(es),
        "states": state_table(es),
        "crypto": crypto_asymmetry(),
    }
    with open(OUT_JSON, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2, ensure_ascii=False)
    print(json.dumps(payload, indent=1, ensure_ascii=False))


if __name__ == "__main__":
    main()
