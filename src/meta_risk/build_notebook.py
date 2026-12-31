"""Buduje notebook 07: H3 - reakcja rynku BTC na zdarzenia (makro, FOMC, influencerzy, krypto, Telegram, Bluesky).

Wymaga: python -m src.meta_risk.event_shock, python -m src.meta_risk.social_shock
python -m src.meta_risk.asymmetry, python -m src.events.kalshi (pobranie), python -m src.events.kalshi_test
Uruchomienie z katalogu głównego repo:
    python -m src.meta_risk.build_notebook
"""
from __future__ import annotations

import asyncio
import os
import sys

import nbformat as nbf
from nbclient import NotebookClient
from nbconvert import HTMLExporter

NB_PATH = os.path.join("notebooks", "praca_07_zdarzenia.ipynb")
MD, CODE = nbf.v4.new_markdown_cell, nbf.v4.new_code_cell

CELLS = [
    MD("""# H3: jak rynek BTC reaguje na zdarzenia w mikrostrukturze 5-minutowej?

**Hipoteza H3:** nieoczekiwane informacje (publikacje makro, decyzje FOMC, komunikaty spółek i zdarzenia kryzysowe w ekosystemie krypto) wywołują krótkotrwałe skoki zmienności i wolumenu na rynku Bitcoina, które szybko wygasają i różnią się w zależności od źródła zdarzenia.

**Metodologia i kontrola bez przecieku:**
- Dane cenowe: 5-minutowe świece Binance Spot (`data/raw/market/btc_5m.parquet`, 2017–2026).
- **Okno kontrolne w tym samym czasie lokalnym ET (`America/New_York`) 7 dni wcześniej** — uwzględnia zmiany czasu DST i oddziela faktyczny szok od stałego rytmu otwarcia sesji w USA.
- **Test placebo:** 599 losowych dni roboczych bez publikacji makro/FOMC w oknie ±1 dnia, dokładnie o `08:30 ET` i `14:00 ET`.
- **Przedziały ufności (95% CI):** nieparametryczny bootstrap (2000 losowań); test różnic jednostronnym testem Manna-Whitneya.

Kod: `src/meta_risk/event_shock.py`."""),
    CODE("""import json
import os
from pathlib import Path
import warnings
warnings.filterwarnings("ignore")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

root = Path.cwd()
while not (root / "src").exists() and root != root.parent:
    root = root.parent
os.chdir(root)

BLUE, ORANGE, AQUA, RED, YELLOW = "#2a78d6", "#eb6834", "#1baf7a", "#c8384a", "#e7b13c"
INK, INK2, GRID, MUTED = "#0b0b0b", "#52514e", "#e1e0d9", "#9b9a93"
plt.rcParams.update({
    "figure.dpi": 110, "figure.facecolor": "#fcfcfb", "axes.facecolor": "#fcfcfb",
    "axes.edgecolor": "#c3c2b7", "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
    "axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 11, "axes.titleweight": "bold",
    "axes.titlelocation": "left", "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "font.size": 9.5, "lines.linewidth": 1.2, "legend.frameon": False, "axes.axisbelow": True,
})
pd.set_option("display.float_format", lambda v: f"{v:,.3f}")

macro_df = pd.read_parquet("data/processed/events/macro_5m.parquet")
placebo_df = pd.read_parquet("data/processed/events/placebo_5m.parquet")
inf_df = pd.read_parquet("data/processed/events/influencers_5m.parquet")
ce_df = pd.read_parquet("data/processed/events/crypto_events_5m.parquet")
with open("data/processed/events/h3_metrics.json", encoding="utf-8") as fh:
    H3 = json.load(fh)

print(f"Wczytano: makro/FOMC={len(macro_df)}, placebo={len(placebo_df)}, influencerzy={len(inf_df)}, crypto_events={len(ce_df)}")"""),
    MD("""## 1. Publikacje makro i FOMC — skok zmienności, czas zaniku i test placebo

Zestawienie mediany reakcji w pierwszych 15 minutach `[0, +15m]` z **95% przedziałem ufności z bootstrapu** względem kontroli `-7d` w tym samym czasie lokalnym ET oraz próby placebo."""),
    CODE("""m_tab = pd.DataFrame(H3["macro_summary"])
m_show = pd.DataFrame({
    "zdarzenie": m_tab["type"],
    "N": m_tab["n"],
    "pre-drift 15m (%)": m_tab["pre_15m_abs_pct"],
    "impuls 15m (%)": m_tab["imp_15m_med"],
    "95% CI impuls (%)": [f"[{lo:.3f}, {hi:.3f}]" for lo, hi in zip(m_tab["imp_15m_ci_lo"], m_tab["imp_15m_ci_hi"])],
    "kontrola -7d ET (%)": m_tab["ctrl_15m_med"],
    "placebo (%)": m_tab["placebo_15m_med"],
    "skok RV 15m": [f"{v:.2f}x [{lo:.2f}, {hi:.2f}]" for v, lo, hi in zip(m_tab["rv_ratio_med"], m_tab["rv_ratio_ci_lo"], m_tab["rv_ratio_ci_hi"])],
    "skok wolumenu 15m": m_tab["qvol_ratio_med"],
    "p vs placebo": m_tab["p_vs_placebo"],
    "zanik (min)": m_tab["half_life_min"],
}).set_index("zdarzenie")
display(m_show)"""),
    CODE("""fig, axes = plt.subplots(1, 2, figsize=(12, 4.2))
ks = list(range(-12, 24))
mins = [k * 5 for k in ks]
for label, t, col in [("CPI (08:30 ET)", "cpi", RED), ("FOMC (14:00 ET)", "fomc", BLUE), ("NFP (08:30 ET)", "nfp", ORANGE), ("GDP (08:30 ET)", "gdp", MUTED)]:
    sub = macro_df[macro_df["event_type"] == t]
    if not sub.empty:
        axes[0].plot(mins, [sub[f"prof_{k}"].median() * 100 for k in ks], marker="o", ms=3, color=col, label=f"{label} (n={len(sub)})")
axes[0].axvline(0, color=INK, ls="--", lw=1.0)
axes[0].set_title("Krzywa zaniku szoku 5m wokół publikacji")
axes[0].set_xlabel("Minuty względem publikacji (t = 0)")
axes[0].set_ylabel("Mediana |zwrot 5m| (%)")
axes[0].legend(loc="upper right", fontsize=8)

x = np.arange(len(m_tab))
w = 0.26
axes[1].bar(x - w, m_tab["imp_15m_med"], width=w, color=RED, label="zdarzenie [0, +15m]")
axes[1].bar(x, m_tab["ctrl_15m_med"], width=w, color=BLUE, label="kontrola -7d (ten sam czas ET)")
axes[1].bar(x + w, m_tab["placebo_15m_med"], width=w, color=MUTED, label="placebo (dni bez publikacji)")
axes[1].set_xticks(x); axes[1].set_xticklabels(m_tab["type"])
axes[1].set_title("Impuls 15m vs kontrola ET i test placebo")
axes[1].set_ylabel("Mediana |zwrot 15m| (%)")
axes[1].legend(loc="upper right", fontsize=8)
fig.tight_layout(); plt.show()

oos = H3["oos_metrics"]
print(f"EventShockPredictor OOS ({oos['test_start'][:10]} -> {oos['test_end'][:10]}, n={oos['n_test']}): "
      f"log(RV_1h) R2 = {oos['log_post_rv_1h_r2']:.4f}, big_shock_1h ROC-AUC = {oos['big_shock_1h_auc']:.4f}")"""),
    MD("""## 2. Wpływowi uczestnicy rynku (`Strategy 8-K`, `Elon Musk`, `Donald Trump`)

Dla wszystkich wpisów z `btc=True` w `data/raw/events/influencers.parquet` badamy pięć kolejnych okien na 5-minutowych świecach Binance: `[-15m, 0]`, `[0, +15m]`, `[+15m, +1h]`, `[+1h, +4h]` oraz `[+4h, +24h]`, porównując je z kontrolą `-7d` w tym samym czasie lokalnym ET."""),
    CODE("""inf_tab = pd.DataFrame(H3["influencers_summary"])
inf_show = pd.DataFrame({
    "grupa": inf_tab["group"],
    "N": inf_tab["n"],
    "okno": inf_tab["window"],
    "med. zwrot (%)": inf_tab["ret_med_pct"],
    "med. |zwrot| (%)": inf_tab["abs_med_pct"],
    "95% CI |zwrot| (%)": [f"[{lo:.3f}, {hi:.3f}]" for lo, hi in zip(inf_tab["abs_ci_lo"], inf_tab["abs_ci_hi"])],
    "kontrola -7d ET (%)": inf_tab["ctrl_abs_med_pct"],
    "skok RV": [f"{v:.2f}x [{lo:.2f}, {hi:.2f}]" for v, lo, hi in zip(inf_tab["rv_ratio_med"], inf_tab["rv_ci_lo"], inf_tab["rv_ci_hi"])],
    "kontrola RV": inf_tab["ctrl_rv_ratio_med"],
    "p vs -7d ET": inf_tab["p_vs_ctrl7d"],
})
display(inf_show)"""),
    CODE("""fig, ax = plt.subplots(figsize=(10.5, 4.0))
wins = ["[-15m, 0]", "[0, +15m]", "[+15m, +1h]", "[+1h, +4h]", "[+4h, +24h]"]
for grp, lbl, col in [("strategy_8k", "Strategy 8-K (SEC, btc=True)", BLUE),
                      ("musk", "Elon Musk (btc=True)", ORANGE),
                      ("trump", "Donald Trump (btc=True)", AQUA)]:
    sub = inf_tab[inf_tab["group"] == grp].set_index("window").reindex(wins)
    if not sub.empty:
        ax.plot(wins, sub["rv_ratio_med"], marker="o", color=col, lw=1.8, label=f"{lbl} (n={int(sub['n'].iloc[0])})")
ax.axhline(1.0, color=INK2, ls=":", lw=1.0, label="tło [-60m, -15m]")
ax.set_title("Stosunek zmienności do tła przed i po publikacji wpisu / raportu 8-K")
ax.set_ylabel("Mediana RV / tło")
ax.legend(loc="upper left", fontsize=8.5)
fig.tight_layout(); plt.show()"""),
    MD("""## 3. Kalendarz zdarzeń krypto (`crypto_events.parquet`)

Zdarzenia z bazy historycznej (`btc_relevant = 1`) mają wyłącznie datę dzienną (bez minuty), dlatego mierzymy reakcję w oknach `[0, +24h]` oraz `[0, +48h]` względem poprzedniej doby oraz dnia kontrolnego `-7d`."""),
    CODE("""ce_sum = ce_df.groupby("category").agg(
    N=("ret_24h", "size"),
    med_zwrot_24h_pct=("ret_24h", lambda s: s.median() * 100),
    med_abs_24h_pct=("abs_ret_24h", lambda s: s.median() * 100),
    med_abs_48h_pct=("abs_ret_48h", lambda s: s.median() * 100),
    rv_vs_poprz_24h=("rv_ratio_vs_prev24h", "median"),
    rv_vs_kontrola_7d=("rv_ratio_vs_ctrl7d", "median"),
).sort_values("rv_vs_kontrola_7d", ascending=False)
display(ce_sum)"""),
    MD("""## 4. Wpisy kanałów informacyjnych: Telegram i Bluesky

Dwa archiwa z oficjalnych, bezpłatnych API: **Telegram** (7 kanałów od 2017 r., 267 tys. wiadomości) i **Bluesky** (10 kont od 2023 r., 287 tys. wpisów). Każdy wpis ma czas publikacji co do sekundy, więc można zbadać reakcję w oknach 5-minutowych. Rodziny zdarzeń:

- **relacja ceny BTC**: nagłówki typu *„Bitcoin falls under $81,000”* (Watcher Guru, Walter Bloomberg, Reuters, CNBC);
- **wiadomość o BTC** (ETF, regulacje, spółki) i **wiadomość makro** (Fed, cła, rentowności) bez relacji ceny, także ich podzbiór z 10% największym zasięgiem (wyświetlenia lub polubienia w danym kanale i miesiącu);
- **włamania i upadłości** w ekosystemie krypto;
- **Whale Alert**: przelewy BTC ≥ 50 mln USD z nieznanego portfela **na giełdę** (potencjalna sprzedaż) i **z giełdy** na nieznany portfel.

**Kontrola:** to samo okno 7 dni wcześniej w tym samym czasie ET. **Test asymetrii:** zmienność po wpisie `[0, +15m]` vs przed wpisem `[-15m, 0]`. Wykluczone są wpisy w oknie `[-30m, +60m]` wokół publikacji makro i FOMC (np. Walter Bloomberg podaje CPI o 08:30:00, a szok wywołuje publikacja, nie wpis). W każdej rodzinie zostaje pierwszy wpis z serii (odstęp ≥ 60 minut), także między platformami. Portale z artykułami (Cointelegraph, Decrypt) są pominięte, bo czas ich wpisu nie wyznacza chwili informacji.

Kod: `src/meta_risk/social_shock.py`."""),
    CODE("""soc = pd.read_parquet("data/processed/events/social_5m.parquet")
soc_prof = pd.read_parquet("data/processed/events/social_profiles.parquet")
with open("data/processed/events/social_metrics.json", encoding="utf-8") as fh:
    SOC = json.load(fh)
cnt = pd.DataFrame({"wpisy": SOC["counts_raw"], "w oknie makro (wykluczone)": SOC["counts_macro_blackout"],
                    "po deklasteryzacji": SOC["counts_declustered"], "z pełnymi oknami 5m": SOC["counts_with_windows"]}).fillna(0).astype(int)
display(cnt)"""),
    CODE("""st = pd.DataFrame(SOC["summary"])
show = pd.DataFrame({
    "rodzina": st["label"], "N": st["n"], "od": st["first"],
    "RV [-15m,0]": [f"{v:.2f}x (k {c:.2f})" for v, c in zip(st["rv_pre15"], st["ctrl_rv_pre15"])],
    "p przed": st["p_pre15_vs_ctrl"],
    "RV [0,+15m]": [f"{v:.2f}x (k {c:.2f})" for v, c in zip(st["rv_post15"], st["ctrl_rv_post15"])],
    "p po": st["p_post15_vs_ctrl"],
    "|zwrot| 60m przed (%)": [f"{v:.2f} (k {c:.2f})" for v, c in zip(st["abs_pre60_pct"], st["ctrl_abs_pre60_pct"])],
    "|zwrot| 60m po (%)": [f"{v:.2f} (k {c:.2f})" for v, c in zip(st["abs_post60_pct"], st["ctrl_abs_post60_pct"])],
    "asymetria po−przed (vs k)": st["asym_minus_ctrl"],
}).set_index("rodzina")
display(show.style.format({"p przed": "{:.3g}", "p po": "{:.3g}", "asymetria po−przed (vs k)": "{:+.3f}"}))
print("RV = mediana zmienności 5m względem tła [-60m, -15m]; k = kontrola -7 dni o tej samej porze ET; p = test Wilcoxona par (zdarzenie > kontrola).")"""),
    CODE("""fams = [("btc_price", "Relacja ceny BTC"), ("btc_news", "Wiadomość o BTC"),
        ("macro_news", "Wiadomość makro"), ("whale_to_ex", "Wieloryb → giełda (≥ 50 mln USD)")]
ks = list(range(-12, 24)); mins = [k * 5 for k in ks]
fig, axes = plt.subplots(2, 2, figsize=(12, 6.4), sharex=True, sharey=True)
for ax, (fam, title) in zip(axes.ravel(), fams):
    r = soc_prof.loc[fam]
    ax.plot(mins, [r[f"prof_{k}"] * 100 for k in ks], color=BLUE, lw=2, marker="o", ms=3, label="wokół wpisu")
    ax.plot(mins, [r[f"ctrl_prof_{k}"] * 100 for k in ks], color=INK2, lw=1.5, ls="--", label="kontrola −7 dni")
    ax.axvline(0, color=INK, lw=0.8, ls=":")
    n = int((soc["family"] == fam).sum())
    ax.set_title(f"{title} (n = {n})")
axes[0, 0].legend(loc="upper right", fontsize=8.5)
for ax in axes[1]: ax.set_xlabel("Minuty względem wpisu (t = 0)")
for ax in axes[:, 0]: ax.set_ylabel("Mediana |zwrot 5m| (%)")
fig.tight_layout(); plt.show()"""),
    MD("""**Jak czytać wykres:** niebieska linia to mediana absolutnego zwrotu 5-minutowego wokół wpisu, przerywana szara to ten sam czas tydzień wcześniej. Przy **relacjach ceny** zwroty są wysokie *przed* wpisem i opadają zaraz po nim: kanał opisuje ruch, który już się wydarzył. Przy pozostałych rodzinach linie prawie się pokrywają, czyli przeciętny wpis nie zmienia zmienności w skali 5 minut."""),
    CODE("""d = SOC["directional"]
pr = d["price_reports"]
print(f"Relacje ceny z kierunkiem (n = {pr['n']}: {pr['n_up']} wzrostów, {pr['n_down']} spadków):")
print(f"  kierunek wpisu zgodny z ruchem 60 min PRZED wpisem: {pr['agree_pre60']:.1%} (mediana ruchu w kierunku wpisu {pr['signed_pre60_pct']:+.2f}%)")
print(f"  kierunek wpisu zgodny z ruchem 60 min PO wpisie:    {pr['agree_post60']:.1%} (mediana {pr['signed_post60_pct']:+.3f}%, p = {pr['p_signed_post60']:.2f})")
print(f"  ruch w kierunku wpisu w oknie [+1h, +4h]: {pr['signed_4h_pct']:+.3f}% (p = {pr['p_signed_4h']:.2f})")
rows = []
for fam, lbl in [("whale_to_ex", "wieloryb → giełda"), ("whale_from_ex", "giełda → wieloryb")]:
    w = d[fam]
    for key, win in [("0_60m", "[0, +1h]"), ("1h_4h", "[+1h, +4h]"), ("4h_24h", "[+4h, +24h]")]:
        rows.append({"kierunek": lbl, "N": w["n"], "okno": win, "śr. zwrot (%)": w[f"ret_{key}_mean_pct"],
                     "kontrola −7d (%)": w[f"ctrl_{key}_mean_pct"], "różnica (pp)": w[f"diff_{key}_mean_pct"], "p (Wilcoxon)": w[f"p_{key}"]})
display(pd.DataFrame(rows).set_index(["kierunek", "okno"]))
print(f"Różnica wpłaty na giełdę vs wypłaty z giełdy: p = {d['to_vs_from_post_60m_ret_p']:.2f} / {d['to_vs_from_w1h_4h_ret_p']:.2f} / {d['to_vs_from_w4h_24h_ret_p']:.2f} (Mann-Whitney)")"""),
    MD("""### Czy liczba wpisów pomaga prognozować zmienność godzinową?

Regresja `log RV(h+1)` na HAR (zmienność z ostatniej godziny, doby i tygodnia), porze dnia i dniu tygodnia oraz **nietypowej intensywności wpisów** w godzinie `h` (odchylenie `log(1 + liczba)` od średniej z 30 dni; usuwa wzrost liczby kanałów w czasie). Błędy HAC (24 opóźnienia), dane od 09.2021. Regresja odwrotna sprawdza, czy zmienność w godzinie `h` zapowiada liczbę wpisów w godzinie `h+1`. Ocena poza próbą: trening do 2024 r., test 2025–2026, test Diebolda-Mariano."""),
    CODE("""hr = SOC["hourly"]
names = {"n_btc_price": "relacje ceny", "n_btc_news": "wiadomości o BTC", "n_macro_news": "wiadomości makro",
         "n_hack": "włamania", "usd_whale_to_ex": "USD wieloryb → giełda", "usd_whale_from_ex": "USD giełda → wieloryb"}
fw = pd.DataFrame([{"sygnał": names[k], "wpisy(h) → RV(h+1): t": v["t"], "p": v["p"],
                    "RV(h) → wpisy(h+1): t": hr["reverse"].get(k, {}).get("t", np.nan),
                    "p ": hr["reverse"].get(k, {}).get("p", np.nan)} for k, v in hr["forward"].items()]).set_index("sygnał")
display(fw.style.format("{:.3g}", na_rep="–"))
o = hr["oos"]
print(f"Poza próbą (2025–2026, n = {o['HAR + pora dnia']['n_test']} godzin):")
for k, v in o.items():
    print(f"  {k:<22} MSE(log RV) = {v['mse_log']:.4f}   QLIKE = {v['qlike']:.4f}")
print(f"  zysk MSE {hr['oos_mse_gain_pct']:+.2f}% (DM p = {hr['oos_mse_dm_p_one_sided']:.2f}), zysk QLIKE {hr['oos_qlike_gain_pct']:+.2f}% (DM p = {hr['oos_qlike_dm_p_one_sided']:.2f})")"""),
    MD("""## 5. Asymetria reakcji: złe vs dobre wiadomości i stan rynku

Kalendarz makro nie ma prognoz konsensusu, więc **kierunek zaskoczenia mierzymy reakcją rynku obligacji**: zmianą rentowności 2-letnich obligacji USA w dniu publikacji (Departament Skarbu USA, szereg DGS2). Wzrost o ≥ 1 pb oznacza zaskoczenie **jastrzębie** (wyższe stopy, złe dla aktywów ryzykownych), spadek o ≥ 1 pb **gołębie**. To standardowa miara zaskoczenia polityką pieniężną (Kuttner 2001; Gürkaynak, Sack i Swanson 2005).

Sprawdzamy trzy rzeczy:
1. czy zwrot BTC reaguje silniej na zaskoczenie jastrzębie niż gołębie (osobne nachylenia, test równości, błędy HC3);
2. czy skok zmienności jest większy po złych wiadomościach;
3. czy reakcja zależy od stanu rynku: bessa BTC (cena poniżej średniej 200-dniowej), wysoki VIX, epoka po ETF.

**Placebo:** ta sama regresja dla okna 15 minut *przed* publikacją i dla okna kontrolnego tydzień wcześniej powinna dać zero.

Kod: `src/meta_risk/asymmetry.py`."""),
    CODE("""with open("data/processed/events/h3_asymmetry.json", encoding="utf-8") as fh:
    ASY = json.load(fh)
g = pd.DataFrame(ASY["groups"]).set_index("signal")
display(pd.DataFrame({
    "N": g["n"], "śr. zmiana 2Y (pb)": g["d2y_mean_bp"],
    "zwrot 15m (%)": g["ret_15m_mean_pct"], "p 15m": g["p_ret_15m"],
    "zwrot 1h (%)": g["ret_1h_mean_pct"], "p 1h": g["p_ret_1h"],
    "zwrot 4h vs kontrola (pp)": g["abn_ret_4h_mean_pct"], "p 4h": g["p_abn_ret_4h"],
    "skok RV 15m": g["rv15_ratio_med"], "odsetek spadków 1h": g["share_down_1h"],
}).style.format("{:.3g}"))
R = ASY["regressions"]
rows = []
for key, lbl in [("dir_ret_15m", "zwrot [0, +15m] (%)"), ("dir_ret_1h", "zwrot [0, +1h] (%)"), ("dir_ret_4h", "zwrot [0, +4h] (%)"),
                 ("placebo_pre15", "PLACEBO: zwrot [-15m, 0] (%)"), ("placebo_ctrl_1h", "PLACEBO: kontrola -7d [0, +1h] (%)")]:
    r = R[key]
    rows.append({"zmienna objaśniana": lbl, "na +10 pb (jastrzębie)": r["b_hawk"], "p": r["p_hawk"],
                 "na -10 pb (gołębie)": -r["b_dove"], "p ": r["p_dove"], "p równości": r.get("p_equal", np.nan)})
v = R["vol_rv15"]
rows.append({"zmienna objaśniana": "log skoku RV [0, +15m]", "na +10 pb (jastrzębie)": v["b_hawk"], "p": v["p_hawk"],
             "na -10 pb (gołębie)": v["b_dove_abs"], "p ": v["p_dove_abs"], "p równości": v["p_equal"]})
display(pd.DataFrame(rows).set_index("zmienna objaśniana").style.format("{:.3g}", na_rep="–"))
print(f"Zgodność znaku zaskoczenia rynkowego (2Y) i z danych (odczyt minus średnia 6 poprzednich): {ASY['agree_market_vs_data_sign']:.0%} (n = {ASY['n_agree_base']}); "
      "bez konsensusu proxy z danych jest słabe, dlatego główną miarą jest reakcja obligacji.")"""),
    MD("""**Jak czytać tabelę regresji:** kolumna „na +10 pb” to zmiana zwrotu BTC (w punktach procentowych), gdy rentowność 2Y rośnie o 10 pb. Kolumna „na −10 pb” to zmiana zwrotu, gdy rentowność spada o 10 pb. Przy symetrycznej reakcji obie liczby miałyby tę samą wartość z przeciwnym znakiem (jastrzębia ujemna, gołębia dodatnia). Wiersze PLACEBO powinny być bliskie zera."""),
    CODE("""st = pd.DataFrame(ASY["states"])
fig, axes = plt.subplots(1, 3, figsize=(12.5, 3.8), sharey=True)
for ax, (state, title) in zip(axes, [("bear", "Stan BTC (średnia 200 dni)"), ("high_vix", "VIX vs mediana z roku"), ("post_etf", "Epoka ETF (od 11.01.2024)")]):
    s = st[st["state"] == state]
    regimes = list(dict.fromkeys(s["regime"]))
    x = np.arange(len(regimes)); w = 0.36
    for off, sig, col in [(-w / 2, "jastrzębie", ORANGE), (w / 2, "gołębie", BLUE)]:
        vals = [s[(s["regime"] == r) & (s["signal"] == sig)]["ret_1h_mean_pct"].iloc[0] for r in regimes]
        ns = [int(s[(s["regime"] == r) & (s["signal"] == sig)]["n"].iloc[0]) for r in regimes]
        bars = ax.bar(x + off, vals, width=w - 0.04, color=col, label=f"zaskoczenie {sig}")
        for b_, v_, n_ in zip(bars, vals, ns):
            ax.annotate(f"{v_:+.2f}%\\nn={n_}", (b_.get_x() + b_.get_width() / 2, v_), ha="center",
                        va="bottom" if v_ >= 0 else "top", fontsize=7.5, color=INK2, xytext=(0, 2 if v_ >= 0 else -2), textcoords="offset points")
    ax.axhline(0, color=INK2, lw=0.8)
    ax.set_xticks(x); ax.set_xticklabels(regimes); ax.set_title(title)
    ax.set_ylim(-0.75, 0.65)
axes[0].set_ylabel("Średni zwrot BTC [0, +1h] (%)")
axes[0].legend(loc="lower left", fontsize=8)
fig.tight_layout(); plt.show()
for state, lbl in [("bear", "bessa BTC"), ("high_vix", "wysoki VIX"), ("post_etf", "po ETF")]:
    r = R[f"state_{state}"]
    print(f"{lbl:<11}: reakcja na +10 pb poza stanem {r['b_d2y']:+.2f} pp, dodatkowo w stanie {r['b_inter']:+.2f} pp (p = {r['p_inter']:.3f})")"""),
    CODE("""C = ASY["crypto"]
pr, cc = C["price_reports"], C["crypto_calendar"]
display(pd.DataFrame([
    {"porównanie": "relacje ceny: spadek vs wzrost", "N (złe / dobre)": f"{pr['n_down']} / {pr['n_up']}",
     "miara": "skok RV [0, +15m]", "złe": pr["rv_post15_down"], "dobre": pr["rv_post15_up"], "p": pr["p_rv_post15"]},
    {"porównanie": "relacje ceny: spadek vs wzrost", "N (złe / dobre)": f"{pr['n_down']} / {pr['n_up']}",
     "miara": "kontynuacja 60m w kierunku wpisu (%)", "złe": pr["cont_60m_down_pct"], "dobre": pr["cont_60m_up_pct"], "p": pr["p_cont_60m"]},
    {"porównanie": "kalendarz krypto: upadki/włamania vs adopcja/halving", "N (złe / dobre)": f"{cc['n_neg']} / {cc['n_pos']}",
     "miara": "mediana |zwrot 24h| (%)", "złe": cc["abs_24h_neg_pct"], "dobre": cc["abs_24h_pos_pct"], "p": cc["p_abs_24h"]},
    {"porównanie": "kalendarz krypto: upadki/włamania vs adopcja/halving", "N (złe / dobre)": f"{cc['n_neg']} / {cc['n_pos']}",
     "miara": "RV 24h vs kontrola -7d", "złe": cc["rv_ctrl_neg"], "dobre": cc["rv_ctrl_pos"], "p": cc["p_rv"]},
]).set_index(["porównanie", "miara"]).style.format({"złe": "{:.3f}", "dobre": "{:.3f}", "p": "{:.2f}"}))"""),
    MD("""## 6. Zaskoczenie znane przed publikacją: rynek zakładów Kalshi

Zmiana rentowności z sekcji 5 obejmuje cały dzień, więc zawiera też to, co stało się po publikacji. Kalshi to regulowany rynek w USA, na którym gra się o konkretny odczyt (np. „CPI powyżej 0,3%”). Z cen kontraktów **sprzed publikacji** odtwarzamy oczekiwany odczyt, a zaskoczenie to różnica między odczytem a oczekiwaniem.

**Test główny (ustalony przed obejrzeniem danych):** zwrot BTC w 15 minut po CPI na zaskoczeniu CPI. **Placebo:** 15 minut przed publikacją.

Kod: `src/events/kalshi.py`, `src/events/kalshi_test.py`."""),
    CODE("""with open("data/processed/events/kalshi_test.json", encoding="utf-8") as fh:
    KAL = json.load(fh)
E = pd.read_parquet("data/processed/events/kalshi_events.parquet"); c = E[E["typ"] == "CPI"].dropna(subset=["zaskoczenie", "ret_15m"])
fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=True)
for ax, col, ttl in ((axes[0], "ret_15m", "15 minut PO publikacji CPI"), (axes[1], "pre_15m_ret", "Placebo: 15 minut PRZED publikacją")):
    b = np.polyfit(c["zaskoczenie"], 100 * c[col], 1); x = np.linspace(c["zaskoczenie"].min(), c["zaskoczenie"].max(), 20)
    ax.scatter(c["zaskoczenie"], 100 * c[col], s=34, color=BLUE, alpha=0.75, edgecolor="white", linewidth=0.6); ax.plot(x, np.polyval(b, x), color=ORANGE, lw=2)
    ax.axhline(0, color=INK2, lw=0.8); ax.axvline(0, color=INK2, lw=0.8); ax.set_title(ttl); ax.set_xlabel("zaskoczenie CPI (pkt %, w prawo = inflacja wyższa od oczekiwań)")
axes[0].set_ylabel("Zwrot BTC (%)"); fig.tight_layout(); plt.show()
K = pd.DataFrame(KAL["tests"]); K["wynik"] = [f"{b:+.2f} (p {p:.3f})" for b, p in zip(K["beta"], K["p_dwustronne"])]
print("Zmiana zwrotu BTC (pkt %) na jedno odchylenie standardowe zaskoczenia; wiersz „siła reakcji”: zmiana log skoku zmienności:")
display(K.pivot_table(index="cel", columns="typ", values="wynik", aggfunc="first", sort=False).fillna("–")); display(K.groupby("typ", sort=False)["n"].max().rename("liczba publikacji").to_frame().T)
print("Ile zmienności 15-minutowej reakcji na CPI wyjaśnia każda miara zaskoczenia (R², te same dni):"); pd.Series({k: v["r2"] for k, v in KAL["porownanie_miar_cpi"].items()}).round(2).rename("R²").to_frame()"""),
    MD("""## 7. Fed: komunikat o 14:00 a konferencja prasowa o 14:30

O 14:00 ET Fed ogłasza decyzję, a o 14:30 zaczyna się konferencja prasowa. Od 2019 r. odbywa się po każdym zaplanowanym posiedzeniu, więc można rozdzielić oba szoki. Sprawdzamy też, czy pierwszy ruch się utrzymuje, czy odwraca. To opis poza listą testów głównych; reguły zapisano przed uruchomieniem.

Kod: `src/meta_risk/fomc_presser.py`."""),
    CODE("""import json
FP = json.load(open("data/processed/events/fomc_presser.json", encoding="utf-8"))
display(pd.DataFrame({k.replace("_", " "): FP[k] for k in ("komunikat_14:00-14:30", "konferencja_14:30-15:30")}).T.rename(columns={"n": "posiedzeń", "mediana_pct": "typowy ruch (%)", "kontrola_pct": "tydzień wcześniej (%)", "p_wilcoxon": "p"}).style.format({"posiedzeń": "{:.0f}", "typowy ruch (%)": "{:.2f}", "tydzień wcześniej (%)": "{:.2f}", "p": "{:.1e}"}))
o = FP["odwrocenie_po_komunikacie"]
print(f"Komunikat a konferencja: korelacja kierunków {o['korelacja']:+.2f} (p = {o['p_permutacyjne']:.2f}), ten sam kierunek w {o['ten_sam_kierunek_pct']:.0f}% posiedzeń")
pd.DataFrame(FP["kontynuacja_15_240"]).rename(columns={"korelacja": "korelacja 0-15 min z 15-240 min", "p_permutacyjne": "p", "ten_sam_kierunek_pct": "ten sam kierunek (%)", "p_holm": "p po korekcie"}).style.format(precision=2).hide(axis="index")"""),
    MD("""## 8. W ile sekund Bitcoin reaguje na CPI, NFP i Fed?

Świece jednosekundowe z Binance wokół 285 publikacji (2018–2026), z kontrolą o tej samej porze tydzień wcześniej. Pierwsze trzy wykresy pokazują, **jaka część ruchu z 15 minut jest już za nami po danej liczbie sekund** (100% = cały ruch). Czwarty pokazuje, jak często pierwszy skok ceny przychodzi w ciągu 5 sekund.

To opis poza listą testów głównych. Reguły zapisano przed uruchomieniem, a rozbicie na lata dodano po obejrzeniu wyników. Różnic poniżej 1–2 sekund nie interpretujemy, bo zegary giełdy i serwisów danych nie są zsynchronizowane. Kod: `src/market/btc_1s_events.py`, `src/meta_risk/reaction_speed.py`."""),
    CODE("""RS = json.load(open("data/processed/events/reaction_speed.json", encoding="utf-8")); RP = pd.read_parquet("data/processed/events/reaction_speed_path.parquet")
ERA = {"2018–2019": "#b9b8b0", "2020 – przed ETF-ami": "#7fb0ea", "po ETF-ach": "#0d3a73"}
fig, axs = plt.subplots(2, 2, figsize=(11, 7)); axs = axs.ravel()
for ax, pub in zip(axs, ("CPI", "NFP", "FOMC")):
    for era, col in ERA.items():
        d = RP[(RP["publikacja"] == pub) & (RP["okres"] == era)]; ax.plot(d["s"], 100 * d["udzial"], color=col, lw=2, label=era)
    ax.set_xscale("log"); ax.set_xticks([1, 5, 10, 60, 300, 900], ["1 s", "5 s", "10 s", "1 min", "5 min", "15 min"]); ax.minorticks_off(); ax.axhline(0, color=MUTED, lw=0.8); ax.axhline(100, color=MUTED, lw=0.8)
    ax.set_ylim(-40, 135); ax.set_title(f"{pub}: część 15-minutowego ruchu (%)"); ax.set_xlabel("czas od publikacji")
axs[0].legend(loc="upper left")
Y = pd.DataFrame(RS["lata_po_fakcie"]).pivot(index="rok", columns="grupa", values="skok_do_5s_pct"); ax = axs[3]
ax.plot(Y.index, Y["CPI i NFP"], color=BLUE, lw=2, marker="o", ms=6, label="CPI i NFP (22–24 rocznie)"); ax.plot(Y.index, Y["FOMC"], color=ORANGE, lw=2, marker="s", ms=6, label="FOMC (8–9 rocznie)")
ax.axvline(2024.03, color=INK, lw=1, ls="--"); ax.text(2024.1, 6, "start ETF-ów", fontsize=9, color=INK); ax.set_ylim(-3, 105); ax.set_title("Pierwszy skok w ciągu 5 sekund (% publikacji)"); ax.legend(loc="upper left"); ax.set_xticks(range(2018, 2027))
plt.tight_layout(); plt.show()
RT = pd.DataFrame(RS["wyniki"]); pct = lambda r, k: f"{100 * r[k]:.0f} ({100 * r[k + '_ci'][0]:.0f}–{100 * r[k + '_ci'][1]:.0f})"
display(pd.DataFrame({"publikacja": RT["publikacja"], "okres": RT["okres"], "n": RT["n"], "typowy ruch 15 min (%)": RT["typowy_ruch_15m_pct"].round(2), "ruch po 10 s, % (przedział 90%)": RT.apply(pct, axis=1, k="udzial_10s"), "ruch po 1 min, %": RT.apply(pct, axis=1, k="udzial_60s"),
    "skok do 5 s (%)": RT["skok_do_5s_pct"].round(0).astype(int), "tydzień wcześniej (%)": RT["skok_do_5s_kontrola_pct"].round(0).astype(int), "transakcji więcej (razy)": RT["transakcje_x"].round(1)}).style.format(precision=2).hide(axis="index"))
for r in RS["roznice_po_ETF"]: print(f"{r['publikacja']}: ruch po 10 s, po ETF-ach minus 2020–przed ETF-ami: {100 * r['roznica_udzialu_10s']:+.0f} pp (przedział 90%: {100 * r['ci'][0]:+.0f} do {100 * r['ci'][1]:+.0f})")"""),
    MD("""**Jak czytać:** do 2020 r. Bitcoin prawie nie reagował w pierwszych sekundach. Dziś pierwszy skok po CPI i NFP przychodzi w ciągu 5 sekund w ponad 90% przypadków, a po 10 sekundach za nami jest ok. 30–45% ruchu z kwadransa. Szara linia dla Fed jest bardzo niepewna (16 posiedzeń, ruchy ok. 0,1%) i miejscami wychodzi poza wykres.

**Przełom nastąpił w 2022 r., a nie po wejściu ETF-ów.** Odsetek szybkich skoków po CPI i NFP wzrósł z 25% w 2021 r. do 79% w 2022 r., gdy inflacja i stopy stały się najważniejszym tematem na rynkach. Po ETF-ach doszło tylko do 92–96%. Reguła zapisana przed uruchomieniem pozwala mówić o szybszej reakcji po ETF-ach tylko dla Fed, ale tu posiedzeń jest mało (31 i 24), a wyniki z roku na rok mocno skaczą."""),
    MD("""## 9. Czy coś dzieje się przed zapowiedzianymi wydarzeniami?

Sprawdzamy trzy popularne tezy: że Bitcoin rośnie w dobie przed decyzją Fed (tak zachowywały się akcje w USA, Lucca i Moench, 2015), że cena „przecieka” w ostatnim kwadransie przed danymi oraz że wygasanie opcji na Deribit porusza rynkiem. Porównujemy zawsze z tym samym czasem tydzień wcześniej.

To opis poza listą testów głównych; reguły zapisano przed uruchomieniem. Kod: `src/meta_risk/scheduled_events.py`."""),
    CODE("""SE = json.load(open("data/processed/events/scheduled_events.json", encoding="utf-8")); SP = pd.read_parquet("data/processed/events/scheduled_events_path.parquet")
fig, axs = plt.subplots(1, 2, figsize=(12, 4.6), gridspec_kw={"wspace": 0.5}); ax = axs[0]; p = SP[SP["publikacja"] == "FOMC"]
ax.plot(p["h"], p["zdarzenie"], color=BLUE, lw=2, label="przed decyzją Fed"); ax.plot(p["h"], p["kontrola"], color=MUTED, lw=2, label="tydzień wcześniej"); ax.axvline(0, color=INK, lw=1, ls="--"); ax.axhline(0, color=MUTED, lw=0.8)
ax.set_xticks([-24, -18, -12, -6, 0], ["-24 h", "-18 h", "-12 h", "-6 h", "decyzja"]); ax.set_title("Średnia zmiana ceny BTC wokół planowych decyzji Fed (%)"); ax.legend(loc="upper left")
ax = axs[1]; w = pd.DataFrame(SE["wygasanie"]).query("okno_h == '0 do 24'").iloc[::-1].reset_index(drop=True)
for y, r in w.iterrows():
    ax.plot(r["ci"], [y, y], color=BLUE if r["wygasanie"] == "kwartalne" else ORANGE, lw=2); ax.plot(r["ile_razy"], y, "o" if r["wygasanie"] == "kwartalne" else "s", color=BLUE if r["wygasanie"] == "kwartalne" else ORANGE, ms=7)
ax.axvline(1, color=INK, lw=1, ls="--"); ax.set_yticks(range(len(w)), [f"{r['wygasanie']}\\n{r['okres']} ({r['n']})" for _, r in w.iterrows()], fontsize=8.5); ax.grid(axis="y", visible=False); ax.set_xlabel("ile razy większa niż tydzień wcześniej (1 = tyle samo)"); ax.set_title("Zmienność w dobie po wygaśnięciu opcji")
plt.show()
r2 = lambda c: f"{c[0]:+.2f} do {c[1]:+.2f}"
A = pd.DataFrame(SE["dryf"]); display(pd.DataFrame({"publikacja": A["publikacja"], "okres": A["okres"], "n": A["n"], "zwrot w dobie przed (%)": A["sredni_zwrot_pct"], "tydzień wcześniej (%)": A["tydzien_wczesniej_pct"], "różnica (pp)": A["roznica_pp"], "przedział 90%": A["roznica_ci"].map(r2)}).style.format(precision=2).hide(axis="index"))
B = pd.DataFrame(SE["przeciek_15min"]); print("Ostatni kwadrans przed publikacją a ruch po niej (korelacja; przeciek = przedział powyżej zera):"); display(pd.DataFrame({"publikacja": B["publikacja"], "okres": B["okres"], "n": B["n"], "korelacja": B["korelacja"], "przedział 90%": B["ci"].map(r2)}).style.format(precision=2).hide(axis="index"))"""),
    MD("""**Jak czytać:** przed decyzjami Fed Bitcoin rósł średnio o 0,7% w ciągu doby, ale tydzień wcześniej o tej samej porze też rósł, o 0,3%. Różnica mieści się w granicach przypadku, więc **nie możemy napisać, że Bitcoin rośnie przed Fed**. W żadnej grupie ostatni kwadrans nie zapowiada kierunku ruchu po danych. Zmienność po wygaśnięciu opcji jest zwykła: kreski na prawym wykresie prawie wszędzie przecinają 1. Wyjątek (kwartalne, 2018–2019) opiera się na ośmiu datach."""),
    MD("""## 10. Czy słowa w komunikacie Fed mówią coś ponad samą decyzję?

Porównujemy każdy komunikat z poprzednim. **Nowość** to odsetek zmienionego słownictwa (odległość kosinusowa TF-IDF), a **zmiana tonu** to różnica między liczbą słów „jastrzębich” (podwyżki, zacieśnianie) i „gołębich” (cięcia, wsparcie). Pytamy, czy większa zmiana tekstu daje większy ruch Bitcoina i czy ton mówi, w którą stronę. Zmiana rentowności obligacji 2-letnich jest kontrolą. To opis poza listą testów głównych. Kod: `src/meta_risk/fomc_diff_and_reversion.py`."""),
    CODE("""FD = json.load(open("data/processed/events/fomc_diff_and_reversion.json", encoding="utf-8")); t = pd.DataFrame(FD["regressions"]).iloc[[0, 1, 3, 4, 6, 7, 8, 9]]
t["pytanie"] = ["nowość a zmienność po komunikacie", "nowość a wielkość ruchu po komunikacie", "nowość a zmienność w czasie konferencji", "ton a kierunek, 30 minut", "ton a kierunek, godzina", "ton a kierunek, 4 godziny", "kontrola: zmiana rentowności 2-letnich a kierunek, 30 minut", "placebo: ton a ruch PRZED komunikatem"]
print(f"{FD['n_fomc_regular_btc']} planowych decyzji, {t['p'].min():.2f} to najmniejsze p w tabeli")
t[["pytanie", "n", "t", "p"]].style.format({"t": "{:+.2f}", "p": "{:.2f}"}).hide(axis="index")"""),
    MD("""**Jak czytać:** żaden związek nie jest istotny. Zmiana słów w komunikacie nie mówi, jak ruszy się Bitcoin. Zmiana rentowności obligacji tego dnia też nie tłumaczy kierunku (p = 0,62). Słownik jest prosty, a posiedzeń niewiele, więc słaby związek mógłby umknąć."""),
    MD("""## 11. Które dane z USA ruszają Bitcoina poza CPI, NFP i Fed?

Dokładamy ceny producentów (PPI), inflację PCE, sprzedaż detaliczną, wolne miejsca pracy (JOLTS), cotygodniowe wnioski o zasiłek oraz aukcje obligacji 10- i 30-letnich. Zmienność w pierwszych 15 minutach dzielimy przez zwykłą o tej samej godzinie (20 poprzednich dni roboczych bez publikacji): **1 = nic się nie dzieje**. Pomijamy publikacje, które wypadły razem z inną.

To opis poza listą testów głównych; reguły zapisano przed uruchomieniem, a rozbicie na lata (wykres po prawej) dodano po obejrzeniu wyników. Kreski to przedziały 99%, bo porównujemy 11 rodzajów zdarzeń. Kod: `src/meta_risk/other_releases.py`."""),
    CODE("""OR = json.load(open("data/processed/events/other_releases.json", encoding="utf-8")); W = OR["wyniki"][::-1]
fig, axs = plt.subplots(1, 2, figsize=(12, 5), sharey=True, gridspec_kw={"wspace": 0.06}); ax = axs[0]
for y, o in enumerate(W):
    c = BLUE if o["rusza"] else MUTED; ax.plot(o["zmiennosc_ci"], [y, y], color=c, lw=2); ax.plot(o["zmiennosc_x"], y, "o", color=c, ms=7)
ax.axvline(1, color=INK, lw=1, ls="--"); ax.set_yticks(range(len(W)), [f"{o['rodzaj']} ({o['n']})" for o in W]); ax.set_title("Cały okres (niebieskie = na pewno powyżej 1)"); ax.set_xlabel("ile razy większa zmienność niż zwykle"); ax.grid(axis="y", visible=False)
ax = axs[1]
for (k, c, m) in (("2018–2021", "#b9b8b0", "o"), ("2022 – przed ETF-ami", ORANGE, "s"), ("po ETF-ach", "#0d3a73", "D")):
    ax.plot([o["lata_po_fakcie"][k]["zmiennosc_x"] for o in W], range(len(W)), m, color=c, ms=7, label=k)
ax.axvline(1, color=INK, lw=1, ls="--"); ax.set_title("W trzech okresach"); ax.set_xlabel("ile razy większa zmienność niż zwykle"); ax.legend(loc="lower right"); ax.grid(axis="y", visible=False)
plt.show()
f = lambda v: f"{v['zmiennosc_x']:.2f} ({v['ci'][0]:.2f}–{v['ci'][1]:.2f})"
display(pd.DataFrame([{"publikacja": o["rodzaj"], "n": o["n"], "zmienność (razy)": o["zmiennosc_x"], "od": o["zmiennosc_ci"][0], "do": o["zmiennosc_ci"][1], "typowy ruch 15 min (%)": o["ruch_pct"]} | {k: f(v) for k, v in o["lata_po_fakcie"].items()} for o in W[::-1]]).style.format(precision=2).hide(axis="index"))
a = OR["aukcje_popyt"]; print(f"Aukcje: popyt a zwrot BTC w godzinę, korelacja {a['korelacja']:+.2f} (przedział 90%: {a['ci'][0]:+.2f} do {a['ci'][1]:+.2f}), {a['n']} aukcji")"""),
    MD("""**Jak czytać:** w latach 2018–2021 Bitcoin reagował tylko na decyzje Fed (1,6 raza), a na dane gospodarcze wcale, nawet na CPI. Od 2022 r. wyraźnie reaguje na CPI i NFP, a po ETF-ach także na PPI. PCE i sprzedaż detaliczna działają słabiej i mniej pewnie. Aukcje obligacji i JOLTS go nie ruszają, a słaby popyt na aukcji nie zapowiada kierunku ceny."""),
    MD("""## 12. Czy Bitcoina ruszają ogłoszenia Binance?

Największa giełda ogłasza na Telegramie, jakie monety doda, a jakie usunie. Dla Bitcoina to może być sygnał nastroju, a dla samej usuwanej monety zła wiadomość, więc służy ona jako sprawdzian, czy metoda działa. Kod: `src/meta_risk/binance_announcements.py`; opis poza listą testów głównych."""),
    CODE("""BA = json.load(open("data/processed/events/binance_announcements.json", encoding="utf-8")); DP = pd.read_parquet("data/processed/events/binance_delisting_path.parquet"); u = BA["usuwane_monety_minus_btc"]
fig, ax = plt.subplots(figsize=(9, 3.8)); ax.fill_between(DP["minuta"], DP["q25"], DP["q75"], color=BLUE, alpha=0.15, lw=0, label="połowa ogłoszeń"); ax.plot(DP["minuta"], DP["mediana"], color=BLUE, lw=2, label="mediana")
ax.axvline(0, color=INK, lw=1, ls="--"); ax.axhline(0, color=MUTED, lw=0.8); ax.set_title(f"Cena usuwanej monety względem BTC (%), {u['ogloszen']} ogłoszenia"); ax.set_xlabel("minuty od wpisu na Telegramie"); ax.legend(loc="upper right"); plt.show()
pd.DataFrame([{"ogłoszenie": {"nowa": "nowa moneta", "usuwana": "usunięcie monety"}[o["rodzaj"]], "n": o["n"], "zmienność BTC (razy)": o["zmiennosc_x"], "od": o["zmiennosc_ci"][0], "do": o["zmiennosc_ci"][1], "zwrot BTC 15 min (%)": o["zwrot_15m"], "zwrot BTC 1 h (%)": o["zwrot_1h"]} for o in BA["btc"]]).style.format(precision=2).hide(axis="index")"""),
    MD("""**Jak czytać:** usuwana moneta traci dużo, ale spadek zaczyna się kilka minut **przed** wpisem, bo tekst pojawia się wcześniej na stronie giełdy. Bitcoin nie reaguje wyraźnie na żadne z tych ogłoszeń (przedziały obejmują 1). Pierwsza wersja porównania pokazywała wpływ usuwania monet na BTC, ale był to błąd tła: w weekendy, gdy Binance nic nie ogłasza, rynek jest spokojniejszy."""),
    MD("""## 13. Wnioski

_WNIOSKI_"""),
]


def build(conclusions: str | None = None) -> None:
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    os.makedirs(os.path.dirname(NB_PATH), exist_ok=True)
    nb = nbf.v4.new_notebook()
    cells = [c.copy() for c in CELLS]
    if conclusions:
        cells[-1] = MD("## 10. Wnioski\n\n" + conclusions)
    nb["cells"] = cells
    nb["metadata"]["kernelspec"] = {"display_name": "Python 3", "language": "python", "name": "python3"}
    NotebookClient(nb, timeout=900, kernel_name="python3", resources={"metadata": {"path": "."}}).execute()
    nbf.write(nb, NB_PATH)
    html, _ = HTMLExporter().from_notebook_node(nb)
    with open(NB_PATH.replace(".ipynb", ".html"), "w", encoding="utf-8") as fh:
        fh.write(html)
    print(f"Zapisano {NB_PATH} i .html")


if __name__ == "__main__":
    try:
        from src.meta_risk.event_conclusions import TEXT
    except ImportError:
        TEXT = None
    build(TEXT)
