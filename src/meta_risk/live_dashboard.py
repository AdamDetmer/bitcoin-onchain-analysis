"""Generator zunifikowanego dashboardu HTML (reports/live_dashboard.html).

Łączy w jednym, samowystarczalnym pliku HTML (osadzone wykresy base64, brak zależności CDN):
  1. Wyniki Out-of-Sample pakietu `src/meta_risk` (CQR 90%, Breakout AUC, RegimeTailAllocator),
  2. Wyniki mikrostruktury 5-min `Event-Shock & Decay` (CPI / FOMC / NFP / GDP + EventShockPredictor),
  3. Benchmark własnych modeli sentymentu krypto (`CryptoRoBERTa-FT`, `CryptoTFIDF` vs bazowe),
  4. Bieżący odczyt rynku z `models/meta_risk/bundle.joblib`, klastry X z `x_stream.jsonl`
     oraz status audytora `LiveShadowJudge`.

Uruchomienie z katalogu głównego repo:
    python -m src.meta_risk.live_dashboard
"""
from __future__ import annotations

import base64
import html
import json
import os
from datetime import datetime, timezone
from typing import Any

import joblib
import numpy as np

from src.meta_risk.features import X_STREAM_PATH, cluster_x_events, load_leak_free_dataset
from src.meta_risk.models import compute_weights
from src.meta_risk.shadow_judge import SHADOW_DB_PATH, LiveShadowJudge

META_METRICS = os.path.join("reports", "meta_risk_metrics.json")
SHOCK_METRICS = os.path.join("reports", "event_shock_metrics.json")
NLP_METRICS = os.path.join("reports", "custom_crypto_nlp_metrics.json")
BUNDLE_PATH = os.path.join("models", "meta_risk", "bundle.joblib")
FIG_META = os.path.join("reports", "figures", "meta_risk_evaluation.png")
FIG_SHOCK = os.path.join("reports", "figures", "event_shock_decay.png")
OUT_HTML = os.path.join("reports", "live_dashboard.html")


def _read_json(path: str, default: Any) -> Any:
    if not os.path.exists(path):
        return default
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def _img_b64(path: str) -> str:
    if not os.path.exists(path):
        return ""
    with open(path, "rb") as fh:
        return "data:image/png;base64," + base64.b64encode(fh.read()).decode("ascii")


def _latest_market_snapshot() -> dict[str, Any]:
    if not os.path.exists(BUNDLE_PATH):
        return {}
    bundle = joblib.load(BUNDLE_PATH)
    df, _ = load_leak_free_dataset()
    fcols = bundle["feature_cols"]
    last = df.iloc[[-1]]
    pred_rv, pred_med = bundle["cqr"].predict_raw(last[fcols])
    rad = float(bundle["last_cqr_scale"]) * max(float(pred_rv[0]), 1e-4)
    p_brk = float(bundle["breakout"].predict_proba(last[fcols])[0])
    tail = df.iloc[-min(168, len(df)):]
    p_stress = float(bundle["hmm"].filter_states(tail)["p_stress"][-1])
    w = float(compute_weights(
        close=last["Close"].values,
        sma_168=last["sma_168h"].values,
        sma_720=last["sma_720h"].values,
        pred_rv=pred_rv,
        p_stress=np.array([p_stress]),
        target_rv=float(bundle["target_rv"]),
        cfg=bundle["allocator_config"],
    )[0])
    return {
        "timestamp": str(last["timestamp"].iloc[0]),
        "price": float(last["Close"].iloc[0]),
        "pred_rv_24h": float(pred_rv[0]),
        "q_low": float(pred_med[0] - rad),
        "q_high": float(pred_med[0] + rad),
        "p_breakout": p_brk,
        "p_stress": p_stress,
        "weight": w,
        "dvol": float(last["dvol_close"].iloc[0]) if "dvol_close" in last else None,
        "div_rozrzut": float(last["div_rozrzut"].iloc[0]) if "div_rozrzut" in last else None,
    }


def _recent_x_clusters(limit: int = 12) -> list[dict[str, Any]]:
    if not os.path.exists(X_STREAM_PATH):
        return []
    raw = []
    with open(X_STREAM_PATH, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                try:
                    raw.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
    clusters = cluster_x_events(raw)
    return list(reversed(clusters[-limit:]))


def build_dashboard(out_html: str = OUT_HTML) -> str:
    meta = _read_json(META_METRICS, {})
    shock = _read_json(SHOCK_METRICS, {})
    nlp = _read_json(NLP_METRICS, [])
    snap = _latest_market_snapshot()
    judge = LiveShadowJudge(db_path=SHADOW_DB_PATH).summary() if os.path.exists(SHADOW_DB_PATH) else {"total_predictions": 0, "settled": 0}
    clusters = _recent_x_clusters()

    te = meta.get("test", {})
    va = meta.get("val", {})
    tp = te.get("portfolio", {})
    vp = va.get("portfolio", {})
    sh_oos = shock.get("oos_metrics", {})

    fig_meta_uri = _img_b64(FIG_META)
    fig_shock_uri = _img_b64(FIG_SHOCK)

    def fmt_pct(v: Any, signed: bool = False) -> str:
        if v is None:
            return "n/a"
        return f"{float(v)*100:+.2f}%" if signed else f"{float(v)*100:.2f}%"

    nlp_rows = "".join(
        f"<tr><td><strong>{html.escape(r['model'])}</strong></td>"
        f"<td>{r['accuracy_3cls']*100:.2f}%</td>"
        f"<td>{r['f1_macro_3cls']:.4f}</td>"
        f"<td><strong>{r['auc_bull_vs_bear']:.4f}</strong></td>"
        f"<td>{r['accuracy_bull_vs_bear']*100:.2f}%</td></tr>"
        for r in nlp
    ) or "<tr><td colspan='5'>Brak uruchomionego benchmarku NLP (python -m src.sentiment.custom_crypto train)</td></tr>"

    shock_rows = "".join(
        f"<tr><td><strong>{html.escape(r['type'])}</strong></td>"
        f"<td>{r['n']}</td>"
        f"<td>{r['impulse_15m_pct']:.3f}% (ctrl {r['ctrl_impulse_15m_pct']:.3f}%)</td>"
        f"<td><strong>{r['vol_ratio_15m']:.2f}x</strong></td>"
        f"<td>{r['qvol_ratio_15m']:.2f}x</td>"
        f"<td>{r['half_life_min']:.0f} min</td></tr>"
        for r in shock.get("summary", [])
    ) or "<tr><td colspan='6'>Brak danych Event Study (python -m src.meta_risk.event_shock)</td></tr>"

    x_rows = "".join(
        f"<tr><td>{html.escape(str(c['first_seen']))}</td>"
        f"<td>{html.escape(', '.join('@'+a for a in c['accounts']))} ({c['source_count']}x)</td>"
        f"<td>{html.escape(c['priority'])}</td>"
        f"<td>{html.escape(c['lead_text'][:140])}</td></tr>"
        for c in clusters
    ) or "<tr><td colspan='4'>Strumień X jest pusty — uruchom python -m src.events.x_scraper watch lub serve-webhook</td></tr>"

    snap_cards = ""
    if snap:
        snap_cards = f"""
        <div class="grid">
          <div class="card"><div class="lbl">Ostatnia świeca 1H</div><div class="val">${snap['price']:,.2f}</div><div class="sub">{html.escape(snap['timestamp'])}</div></div>
          <div class="card"><div class="lbl">Pasmo CQR 90% (24h)</div><div class="val">{fmt_pct(snap['q_low'], True)} / {fmt_pct(snap['q_high'], True)}</div><div class="sub">Prognoza RV_24h: {fmt_pct(snap['pred_rv_24h'])}</div></div>
          <div class="card"><div class="lbl">P(Ekspansja zmienności)</div><div class="val">{snap['p_breakout']*100:.1f}%</div><div class="sub">P(Stres HMM): {snap['p_stress']*100:.1f}%</div></div>
          <div class="card"><div class="lbl">Zalecana alokacja BTC</div><div class="val">{snap['weight']*100:.1f}%</div><div class="sub">DVOL: {snap['dvol']:.1f} | Shadow logów: {judge.get('total_predictions', 0)}</div></div>
        </div>
        """

    doc = f"""<!doctype html>
<html lang="pl">
<head>
<meta charset="utf-8" />
<title>BTC Live Intelligence &amp; Meta-Risk Dashboard</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background:#0d1117; color:#e6edf3; margin:0; padding:24px; line-height:1.5; }}
  h1, h2 {{ color:#f0f6fc; margin-top:28px; }}
  .muted {{ color:#8b949e; font-size:0.9rem; }}
  .grid {{ display:grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap:14px; margin:16px 0 24px; }}
  .card {{ background:#161b22; border:1px solid #30363d; border-radius:10px; padding:14px 16px; }}
  .lbl {{ color:#8b949e; font-size:0.8rem; text-transform:uppercase; letter-spacing:.04em; }}
  .val {{ font-size:1.35rem; font-weight:700; margin:4px 0; color:#58a6ff; }}
  .sub {{ font-size:0.82rem; color:#8b949e; }}
  table {{ width:100%; border-collapse:collapse; background:#161b22; border:1px solid #30363d; border-radius:8px; overflow:hidden; margin-bottom:20px; }}
  th, td {{ padding:9px 12px; border-bottom:1px solid #21262d; text-align:left; font-size:0.9rem; }}
  th {{ background:#1f242c; color:#c9d1d9; }}
  img {{ max-width:100%; border:1px solid #30363d; border-radius:10px; background:#fff; margin-top:8px; }}
  .two {{ display:grid; grid-template-columns: repeat(auto-fit, minmax(460px, 1fr)); gap:18px; }}
</style>
</head>
<body>
  <h1>BTC Live Intelligence &amp; Meta-Risk Dashboard</h1>
  <div class="muted">Wygenerowano: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')} | Potok bez przecieku (D-1 zamknięty dzień + walk-forward 720h)</div>

  {snap_cards}

  <h2>1. Wyniki Walk-Forward OOS (`src/meta_risk`)</h2>
  <table>
    <tr><th>Metryka</th><th>Val (rynek spadkowy {fmt_pct(vp.get('bh_return'), True)})</th><th>Test OOS ({te.get('start','')[:10]} → {te.get('end','')[:10]})</th></tr>
    <tr><td>ConformalRiskPredictor — log(RV_24h) R²</td><td><strong>{va.get('log_rv_r2', 0):.4f}</strong></td><td><strong>{te.get('log_rv_r2', 0):.4f}</strong></td></tr>
    <tr><td>Pokrycie pasma CQR 90% (średnia szerokość)</td><td>{fmt_pct(va.get('cqr_90_coverage'))} ({fmt_pct(va.get('cqr_mean_width'))})</td><td><strong>{fmt_pct(te.get('cqr_90_coverage'))}</strong> ({fmt_pct(te.get('cqr_mean_width'))})</td></tr>
    <tr><td>VolatilityBreakoutClassifier — ROC-AUC (Lift Top20/Bot20)</td><td>{va.get('breakout_auc', 0):.4f} ({va.get('breakout_top_bot_lift', 0):.2f}x)</td><td><strong>{te.get('breakout_auc', 0):.4f}</strong> (<strong>{te.get('breakout_top_bot_lift', 0):.2f}x</strong>)</td></tr>
    <tr><td>RegimeTailAllocator Zwrot Netto vs Buy &amp; Hold</td><td><strong>{fmt_pct(vp.get('net_return'), True)}</strong> vs {fmt_pct(vp.get('bh_return'), True)}</td><td><strong>{fmt_pct(tp.get('net_return'), True)}</strong> vs {fmt_pct(tp.get('bh_return'), True)}</td></tr>
    <tr><td>Max Drawdown: Allocator vs Buy &amp; Hold</td><td><strong>{fmt_pct(vp.get('max_drawdown'))}</strong> vs {fmt_pct(vp.get('bh_max_drawdown'))}</td><td><strong>{fmt_pct(tp.get('max_drawdown'))}</strong> vs {fmt_pct(tp.get('bh_max_drawdown'))}</td></tr>
    <tr><td>Sharpe / Sortino / Calmar (Allocator)</td><td>{vp.get('sharpe', 0):.2f} / {vp.get('sortino', 0):.2f} / {vp.get('calmar', 0):.2f}</td><td><strong>{tp.get('sharpe', 0):.2f}</strong> / <strong>{tp.get('sortino', 0):.2f}</strong> / <strong>{tp.get('calmar', 0):.2f}</strong></td></tr>
  </table>

  <h2>2. Własny model sentymentu krypto (rozłączny test 30 000 tekstów StockTwits)</h2>
  <table>
    <tr><th>Model</th><th>Dokładność (3 kl.)</th><th>F1 makro</th><th>AUC bull vs bear</th><th>Dokładność bull vs bear</th></tr>
    {nlp_rows}
  </table>

  <h2>3. Mikrostruktura 5-min Event-Shock &amp; Decay (OOS R² = {sh_oos.get('log_post_rv_1h_r2', 0):.4f}, AUC = {sh_oos.get('big_shock_1h_auc', 0):.4f})</h2>
  <table>
    <tr><th>Zdarzenie</th><th>N</th><th>Impuls 15m (vs kontrola)</th><th>Skok RV 15m</th><th>Skok wolumenu 15m</th><th>Czas zaniku</th></tr>
    {shock_rows}
  </table>

  <h2>4. Ostatnie sklastrowane zdarzenia X (`x_stream.jsonl`)</h2>
  <table>
    <tr><th>Pierwsze wykrycie (UTC)</th><th>Konta (klaster)</th><th>Priorytet</th><th>Treść</th></tr>
    {x_rows}
  </table>

  <div class="two">
    <div><h2>Wykres Meta-Risk OOS</h2>{f'<img src="{fig_meta_uri}" />' if fig_meta_uri else '<p class="muted">Brak wykresu</p>'}</div>
    <div><h2>Wykres Event-Shock 5m</h2>{f'<img src="{fig_shock_uri}" />' if fig_shock_uri else '<p class="muted">Brak wykresu</p>'}</div>
  </div>
</body>
</html>
"""
    os.makedirs(os.path.dirname(out_html), exist_ok=True)
    with open(out_html, "w", encoding="utf-8") as fh:
        fh.write(doc)
    print(f"Zapisano dashboard HTML -> {out_html}")
    return out_html


if __name__ == "__main__":
    build_dashboard()
