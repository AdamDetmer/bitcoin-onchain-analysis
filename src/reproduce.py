"""Odtworzenie wyników pracy jednym poleceniem (pomysł IV-51). Uruchamiać z katalogu głównego repo.

    python -m src.reproduce --freeze            # sumy SHA-256 danych surowych i panelu -> thesis/raport/sumy_danych.csv
    python -m src.reproduce --check             # czy dane są dokładnie te same co przy zamrożeniu
    python -m src.reproduce --list              # etapy i polecenia
    python -m src.reproduce --run [--from 3] [--to 5] [--jobs 6] [--gpu]

Etapy idą po kolei, bo każdy czyta wyniki poprzednich; w etapie polecenia też idą po kolei (każde samo używa wielu rdzeni). Etap z błędem
zatrzymuje całość, a wznowienie to --from. Zadania na kartę graficzną (cache w data/processed) domyślnie pomijane: --gpu.
Pobieranie danych to osobne polecenia (src.update_data); do odtworzenia pracy służą dane zamrożone, bo źródła zmieniają historię.
"""
from __future__ import annotations

import argparse
import csv
import glob
import hashlib
import os
import subprocess
import sys
import time

SUMS = os.path.join("thesis", "raport", "sumy_danych.csv")
FROZEN = ["data/raw/market/*.parquet", "data/raw/sentiment/*.parquet", "data/raw/events/*.parquet", "data/processed/sentiment_panel.parquet"]
J = "{jobs}"
# etap: (nazwa, [polecenia CPU], [polecenia GPU])
STAGES = [
    ("dane poprawione, panel i kontrola przecieków", ["src.market.corrections", "src.sentiment.panel", "src.sentiment.point_in_time"], ["src.sentiment.nlp score --model twitter --bot-filter"]),
    ("reżimy", ["src.regimes.run", f"src.regimes.oos --jobs {J}", "src.regimes.tension", "src.regimes.robust_top"], []),
    ("turniej zmienności", ["src.forecast.run --jobs 4"], ["src.forecast.deep", "src.forecast.finetune --final", "src.forecast.foundation", "src.forecast.chronos_placebo"]),
    ("VaR i ES", [f"src.risk.var_es --jobs {J}", "src.risk.var_es --multi", "src.risk.long_eval"], []),
    ("H8: anatomia, placebo, odporność", ["src.risk.anatomy", f"src.risk.placebo --jobs {J}", "src.risk.spec_curve", "src.risk.eval_tools", "src.risk.multi_horizon", "src.risk.tail_control", "src.risk.stronger_base", "src.risk.robust_layers", "src.risk.sequential", f"src.risk.seed_check --part xgb --jobs {J}", f"src.risk.seed_check --part forest --jobs {J}"], ["src.risk.seed_check --part lstm"]),
    ("H8: rywale i inne źródła", [f"src.risk.option_tail --jobs {J}", "src.risk.option_parts", "src.risk.literature", "src.risk.garch_midas", "src.risk.conformal", "src.risk.council", "src.risk.eth_replication", "src.risk.eth_decomposition", "src.risk.positioning",
                                  "src.risk.stress_models", "src.risk.robust_checks", f"src.risk.tail_shape --jobs {J}", "src.risk.meta_label", "src.risk.polymarket_test", "src.risk.crash", "src.risk.foundation_var --evaluate", "src.risk.entropy_pooling", "src.risk.put_hedge", "src.risk.sol_replication --placebo 200", "src.risk.leakage_ablation"],
     ["src.risk.foundation_var --model chronos", "src.risk.foundation_var --model timesfm"]),
    ("H8: co niesie efekt", [f"src.risk.premium_parts --jobs {J}", f"src.risk.cdd_clean --jobs {J}", f"src.risk.cdd_bands --jobs {J}", f"src.risk.swap_placebo --col cdd --jobs {J}", f"src.risk.swap_placebo --col coinbase_premium_pct --jobs {J}", f"src.risk.stablecoin_parts --jobs {J}", f"src.risk.swap_placebo --col coinbase_premium_pct --szereg usdc --jobs {J}", f"src.risk.xper --jobs {J}"], []),
    ("H8: miara, godzina doby, nowe dane", [f"src.risk.measure_checks --jobs {J}", f"src.risk.measure_checks --hours --jobs {J}", f"src.risk.new_measures --jobs {J}", f"src.risk.gamma_exposure --jobs {J}", f"src.risk.engagement --jobs {J}", f"src.risk.memecoins --jobs {J}", "src.risk.leverage", "src.risk.small_signals", "src.risk.lth_proxy", "src.live.h8v2",
                                             f"src.risk.hours_options --jobs {J}", f"src.risk.model_variants --jobs {J}", f"src.risk.positioning_okx --jobs {J}", f"src.risk.intraday_windows --jobs {J}", "src.risk.price_source --jobs 4", "src.risk.midnight --jobs 5", "src.risk.flow_vintage", "src.risk.premium_gaps", "src.risk.when_wins", "src.risk.portfolio_weight", f"src.risk.positioning_audit --jobs {J}", "src.risk.positioning_gap", "src.risk.binance_versions", "src.risk.crises", "src.risk.publication_lags", f"src.risk.price_recheck --jobs {J}", "src.live.bayes", f"src.risk.coin_panel --power --reps 100 --jobs {J}", f"src.risk.coin_panel --run --jobs {J}"], []),
    ("makro, ETF-y, teksty, zdarzenia", ["src.macro.run", "src.macro.tail_dependence", "src.etf.analysis", "src.etf.transfer_entropy", "src.textinfo.analysis", "src.textinfo.x_attention", "src.textinfo.farcaster_test", "src.text.ai_share", "src.llm.emotions --evaluate", "src.text.post_vectors", "src.text.text_iv", "src.text.narratives", "src.regimes.side_checks", "src.meta_risk.event_shock", "src.meta_risk.social_shock", "src.meta_risk.asymmetry", "src.meta_risk.fomc_presser", "src.meta_risk.fomc_diff_and_reversion", "src.events.kalshi_test", "src.events.liquidity", "src.meta_risk.llm_direction", "src.meta_risk.who_first", "src.meta_risk.reaction_speed", "src.meta_risk.scheduled_events", "src.meta_risk.other_releases", "src.meta_risk.binance_announcements", "src.divergence.ccm_test", "src.divergence.wavelets", "src.llm.cutoffs"],
     ["src.text.ai_share --score", "src.text.farcaster --score", "src.meta_risk.llm_direction --score", "src.llm.cutoffs --score"]),
    ("rejestr testów i raport", ["src.summary.text_numbers", "src.summary.test_registry", "src.summary.null_strength", "src.summary.published_check", "src.summary.market_state", f"src.summary.fragile_calm --jobs {J}", "src.summary.stress_breadth", "src.summary.negative_results", "src.summary.export_latex", "src.summary.compute_cost --measure", "src.summary.time_machine", "src.summary.test_map", "src.summary.report", "src.summary.number_check"], []),
]


def files() -> list[str]:
    return sorted({f.replace("\\", "/") for p in FROZEN for f in glob.glob(p)})


def sha(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while b := f.read(2 ** 20):
            h.update(b)
    return h.hexdigest()


def freeze() -> None:
    with open(SUMS, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["plik", "bajty", "sha256"])
        w.writerows([p, os.path.getsize(p), sha(p)] for p in files())
    print(f"{len(files())} plików -> {SUMS}")


def check() -> int:
    old = {r["plik"]: r["sha256"] for r in csv.DictReader(open(SUMS, encoding="utf-8"))}
    bad = [p for p, s in old.items() if not os.path.exists(p) or sha(p) != s]
    print(f"zgodne: {len(old) - len(bad)} z {len(old)}" + ("; inne lub brakujące: " + ", ".join(bad) if bad else ""))
    return len(bad)


def module_file(cmd: str) -> bool:
    p = cmd.split()[0].replace(".", os.sep)
    return os.path.exists(p + ".py")


def run(a) -> int:
    env = os.environ | {"PYTHONIOENCODING": "utf-8", "OMP_NUM_THREADS": "1"}
    for i, (name, cpu, gpu) in enumerate(STAGES, 1):
        if not a.start <= i <= a.to:
            continue
        for c in (gpu if a.gpu else []) + cpu:
            c, t0 = c.format(jobs=a.jobs), time.time()
            print(f"[{i}/{len(STAGES)} {name}] {c}", flush=True)
            if (code := subprocess.run([sys.executable, "-W", "ignore", "-m", *c.split()], env=env).returncode):
                print(f"BŁĄD (kod {code}); po poprawce: --run --from {i}")
                return code
            print(f"   {time.time() - t0:.0f} s", flush=True)
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    for k in ("freeze", "check", "list", "run", "gpu"):
        ap.add_argument(f"--{k}", action="store_true")
    ap.add_argument("--from", dest="start", type=int, default=1)
    ap.add_argument("--to", type=int, default=len(STAGES))
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    if a.freeze:
        freeze()
    elif a.check:
        sys.exit(1 if check() else 0)
    elif a.run:
        sys.exit(run(a))
    else:
        for i, (n, c, g) in enumerate(STAGES, 1):
            print(f"{i}. {n}\n   " + "\n   ".join([x.format(jobs=a.jobs) + ("" if module_file(x) else "   <- BRAK MODUŁU") for x in c] + [x + "   [GPU]" + ("" if module_file(x) else "   <- BRAK MODUŁU") for x in g]))
