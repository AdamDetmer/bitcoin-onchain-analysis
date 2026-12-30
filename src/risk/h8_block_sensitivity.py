"""Block-length and quarter-deletion sensitivity for the post-ETF H8 forecast comparison.

This is an exploratory diagnostic on the already generated one-day VaR/ES forecasts. It does
not refit models, change the preregistered primary test, or replace the global 92-test registry.

Run from the repository root:
    python -m src.risk.h8_block_sensitivity --bootstrap 5000

Outputs:
    data/processed/risk/h8_block_sensitivity.json
    thesis/raport/h8_block_sensitivity.md
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

from src.regimes.evaluation import fz0_loss


ROOT = Path(__file__).resolve().parents[2]
DEFAULT_INPUT = ROOT / "data" / "processed" / "risk" / "var_es.parquet"
DEFAULT_JSON = ROOT / "data" / "processed" / "risk" / "h8_block_sensitivity.json"
DEFAULT_REPORT = ROOT / "thesis" / "raport" / "h8_block_sensitivity.md"
ETF_DATE = pd.Timestamp("2024-01-11")
H8 = "HAR + rynek + warstwy, ogon zależny od niezgody"
REFERENCE = "HAR + rynek"
LEVELS = (0.01, 0.025, 0.05)
DEFAULT_BLOCKS = (1, 5, 10, 20, 30, 60)


def normalized_daily_difference(h8_losses: np.ndarray, reference_losses: np.ndarray) -> np.ndarray:
    """Daily paired FZ0 difference, scaled by the reference mean at each tail level.

    The full-period mean exactly equals the average relative FZ0-loss change reported for H8.
    A negative value means that H8 has lower loss.
    """
    h8 = np.asarray(h8_losses, dtype=float)
    ref = np.asarray(reference_losses, dtype=float)
    if h8.ndim != 2 or h8.shape != ref.shape or h8.shape[1] != len(LEVELS):
        raise ValueError(f"Oczekiwano dwóch macierzy n×{len(LEVELS)} o tych samych wymiarach")
    if h8.shape[0] < 2 or not np.isfinite(h8).all() or not np.isfinite(ref).all():
        raise ValueError("Straty muszą zawierać co najmniej dwa kompletne dni")
    baseline = ref.mean(axis=0)
    if not np.isfinite(baseline).all() or np.any(np.abs(baseline) < 1e-12):
        raise ValueError("Średnia strata modelu odniesienia musi być różna od zera")
    return ((h8 - ref) / baseline[None, :]).mean(axis=1)


def circular_block_indices(n: int, n_boot: int, block_length: int, seed: int = 0) -> np.ndarray:
    """Return circular moving-block bootstrap indices with fixed block length."""
    if n < 2 or n_boot < 1 or not 1 <= block_length <= n:
        raise ValueError("Wymagane: n ≥ 2, n_boot ≥ 1 i 1 ≤ block_length ≤ n")
    rng = np.random.default_rng(seed)
    blocks_needed = int(np.ceil(n / block_length))
    starts = rng.integers(0, n, size=(n_boot, blocks_needed))
    offsets = np.arange(block_length)
    blocks = (starts[:, :, None] + offsets[None, None, :]) % n
    return blocks.reshape(n_boot, -1)[:, :n]


def _quarter_effects(
    dates: pd.DatetimeIndex,
    h8_losses: np.ndarray,
    reference_losses: np.ndarray,
) -> list[dict[str, object]]:
    quarter = dates.to_period("Q")
    out: list[dict[str, object]] = []
    for q in quarter.unique().sort_values():
        keep = quarter != q
        d = normalized_daily_difference(h8_losses[keep], reference_losses[keep])
        out.append({"quarter_removed": str(q), "days_left": int(keep.sum()), "effect_pct": float(100 * d.mean())})
    return out


def analyze_arrays(
    dates: pd.DatetimeIndex,
    h8_losses: np.ndarray,
    reference_losses: np.ndarray,
    block_lengths: tuple[int, ...] = DEFAULT_BLOCKS,
    n_boot: int = 5000,
    seed: int = 20261230,
) -> dict[str, object]:
    dates = pd.DatetimeIndex(dates)
    h8 = np.asarray(h8_losses, dtype=float)
    ref = np.asarray(reference_losses, dtype=float)
    if len(dates) != len(h8) or len(dates) != len(ref):
        raise ValueError("Liczba dat i dni strat musi być zgodna")
    if dates.has_duplicates or not dates.is_monotonic_increasing:
        raise ValueError("Daty muszą być unikalne i rosnące")
    if len(dates) > 1 and not np.all((dates[1:] - dates[:-1]) == pd.Timedelta(days=1)):
        raise ValueError("Blokowy bootstrap wymaga pełnego szeregu dziennego bez luk w datach")
    if not block_lengths or len(set(block_lengths)) != len(block_lengths):
        raise ValueError("Długości bloków muszą być niepuste i unikalne")

    daily = normalized_daily_difference(h8, ref)
    observed = float(daily.mean())
    block_results = []
    for block in block_lengths:
        idx = circular_block_indices(len(daily), n_boot, block, seed + block)
        boot = daily[idx].mean(axis=1)
        null_boot = (daily - observed)[idx].mean(axis=1)
        p_left = (1 + int((null_boot <= observed).sum())) / (n_boot + 1)
        ci_lo, ci_hi = np.quantile(boot, [0.025, 0.975])
        block_results.append({
            "block_days": int(block),
            "effect_pct": float(100 * observed),
            "ci95_low_pct": float(100 * ci_lo),
            "ci95_high_pct": float(100 * ci_hi),
            "p_centered_left": float(p_left),
            "bootstrap_share_improved": float((boot < 0).mean()),
        })

    quarters = _quarter_effects(dates, h8, ref)
    quarter_values = np.array([float(row["effect_pct"]) for row in quarters])
    return {
        "period_start": str(dates.min().date()),
        "period_end": str(dates.max().date()),
        "n_days": int(len(dates)),
        "effect_pct": float(100 * observed),
        "block_sensitivity": block_results,
        "leave_one_quarter_out": quarters,
        "quarter_summary": {
            "n_quarters": len(quarters),
            "n_non_improving": int((quarter_values >= 0).sum()),
            "worst_effect_pct": float(quarter_values.max()),
            "best_effect_pct": float(quarter_values.min()),
            "sign_survives_every_deletion": bool((quarter_values < 0).all()),
        },
        "interpretation": (
            "To eksploracyjna analiza stałych prognoz. Wartości p z bootstrapu blokowego nie są "
            "poprawione za wielokrotne porównania i nie zastępują testu z prerejestracji ani globalnego rejestru."
        ),
    }


def load_loss_arrays(path: Path = DEFAULT_INPUT) -> tuple[pd.DatetimeIndex, np.ndarray, np.ndarray]:
    cols = ["date", "model", "r"] + [f"{kind}{level:g}" for level in LEVELS for kind in ("VaR", "ES")]
    frame = pd.read_parquet(path, columns=cols)
    frame["date"] = pd.to_datetime(frame["date"])
    selected = frame[(frame["date"] >= ETF_DATE) & frame["model"].isin([H8, REFERENCE])]
    models = {name: group.set_index("date").sort_index() for name, group in selected.groupby("model")}
    if set(models) != {H8, REFERENCE}:
        raise ValueError("Brak prognoz H8 lub modelu HAR + rynek")
    dates = models[H8].index.intersection(models[REFERENCE].index).sort_values()
    if len(dates) < 2:
        raise ValueError("Za mało wspólnych dni po wejściu ETF-ów")
    h8_losses, ref_losses = [], []
    for level in LEVELS:
        h, r = models[H8].loc[dates], models[REFERENCE].loc[dates]
        if not np.allclose(h["r"].to_numpy(), r["r"].to_numpy(), equal_nan=True):
            raise ValueError("Model H8 i model odniesienia mają różne zwroty celu")
        h8_losses.append(fz0_loss(h["r"], h[f"VaR{level:g}"], h[f"ES{level:g}"], level).to_numpy())
        ref_losses.append(fz0_loss(r["r"], r[f"VaR{level:g}"], r[f"ES{level:g}"], level).to_numpy())
    return dates, np.column_stack(h8_losses), np.column_stack(ref_losses)


def _pct(value: float) -> str:
    return f"{value:+.2f}%".replace(".", ",").replace("-", "−")


def _p(value: float) -> str:
    return "<0,001" if value < 0.001 else f"{value:.3f}".replace(".", ",")


def render_report(result: dict[str, object]) -> str:
    blocks = result["block_sensitivity"]
    quarters = result["leave_one_quarter_out"]
    summary = result["quarter_summary"]
    lines = [
        "# H8: wrażliwość na bloki i kwartały",
        "",
        "To diagnostyka eksploracyjna na zapisanych prognozach po ETF-ach. Modele nie są tu ponownie uczone.",
        f"Okres: {result['period_start']} – {result['period_end']}; dni: {result['n_days']}; zmiana łącznej straty H8: **{_pct(float(result['effect_pct']))}**.",
        "Wartości ujemne oznaczają niższą stratę H8.",
        "",
        "## Blokowy bootstrap kołowy",
        "",
        "| Długość bloku | Efekt | 95% przedział | Jednostronne p z wycentrowanego bootstrapu | Próbki z poprawą |",
        "|---:|---:|---:|---:|---:|",
    ]
    for row in blocks:
        block_days = int(row["block_days"])
        block_label = "1 dzień" if block_days == 1 else f"{block_days} dni"
        share_improved = f"{100 * float(row['bootstrap_share_improved']):.1f}%".replace(".", ",")
        lines.append(
            f"| {block_label} | {_pct(float(row['effect_pct']))} | "
            f"[{_pct(float(row['ci95_low_pct']))}; {_pct(float(row['ci95_high_pct']))}] | "
            f"{_p(float(row['p_centered_left']))} | {share_improved} |"
        )
    lines.extend([
        "",
        "Odsetek próbek z poprawą to odsetek bootstrapowych średnich poniżej zera, a nie prawdopodobieństwo, że H8 jest lepszy.",
        "Wartości p pokazują wrażliwość na zależność czasową dla kilku bloków; nie są poprawione za wybór długości bloku.",
        "To nie jest niezależna replikacja: używa tych samych prognoz i okresu co test główny.",
        "Nie zastępują globalnej poprawki BH/BY ani testu głównego z prerejestracji.",
        "",
        "## Usunięcie jednego kwartału",
        "",
        "| Usunięty kwartał | Dni pozostałe | Efekt H8 |",
        "|---|---:|---:|",
    ])
    for row in quarters:
        lines.append(f"| {row['quarter_removed']} | {row['days_left']} | {_pct(float(row['effect_pct']))} |")
    lines.extend([
        "",
        f"Po usunięciu dowolnego pojedynczego kwartału znak poprawy "
        f"{'pozostaje' if summary['sign_survives_every_deletion'] else 'nie zawsze pozostaje'} "
        f"({summary['n_non_improving']} z {summary['n_quarters']} usunięć daje efekt ≥ 0).",
        "Ostatni kwartał w tabeli jest niepełny i kończy się 21.12.2026.",
        "",
        f"Ograniczenie: {result['interpretation']}",
        "",
    ])
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--json", type=Path, default=DEFAULT_JSON)
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    parser.add_argument("--bootstrap", type=int, default=5000)
    parser.add_argument("--blocks", default=",".join(map(str, DEFAULT_BLOCKS)))
    parser.add_argument("--seed", type=int, default=20261230)
    args = parser.parse_args(argv)
    try:
        blocks = tuple(int(value) for value in args.blocks.split(","))
        dates, h8_losses, ref_losses = load_loss_arrays(args.input)
        result = analyze_arrays(dates, h8_losses, ref_losses, blocks, args.bootstrap, args.seed)
    except (OSError, ValueError, KeyError) as exc:
        parser.error(str(exc))
    args.json.parent.mkdir(parents=True, exist_ok=True)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.json.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    args.report.write_text(render_report(result), encoding="utf-8", newline="\n")
    print(f"H8 {result['period_start']}–{result['period_end']}: {float(result['effect_pct']):+.3f}%")
    print(f"Kwartały: znak utrzymuje się po każdym usunięciu = {result['quarter_summary']['sign_survives_every_deletion']}")
    print(f"Zapisano {args.report} i {args.json}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
