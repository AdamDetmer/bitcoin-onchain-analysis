"""In-memory future-poison check of the existing project H8 forecasting step.

This adapter is a separate process because src/summary/raw_to_h8.py must not import src.
It runs only the two registered comparison models and never writes project data.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.forecast.features import build
from src.forecast.models import OLS
from src.risk import var_es


PANEL_PATH = ROOT / "data" / "processed" / "sentiment_panel.parquet"
FIELDS = ["sigma"] + [f"VaR{q:g}" for q in (0.01, 0.025, 0.05)] + [f"ES{q:g}" for q in (0.01, 0.025, 0.05)]


def _poison(panel: pd.DataFrame, cutoff: pd.Timestamp, salt: int) -> pd.DataFrame:
    out = panel.copy()
    dates = pd.to_datetime(out["date"]).dt.normalize()
    mask = dates > pd.Timestamp(cutoff).normalize()
    ramp = np.arange(int(mask.sum()), dtype=float)
    for j, column in enumerate(out.select_dtypes(include=[np.number]).columns, start=1):
        out[column] = pd.to_numeric(out[column], errors="coerce").astype(float)
        out.loc[mask, column] = 1_000_000.0 + salt * 1000.0 + j * 100.0 + ramp
    return out


def _one_prediction(panel: pd.DataFrame, target: pd.Timestamp) -> dict[str, float]:
    x, groups, targets = build(panel)
    indexed = panel.sort_values("date").set_index("date")
    returns = (100.0 * indexed["log_return"]).loc[x.index.min():]
    next_returns = returns.shift(-1).reindex(x.index)
    start = target.replace(day=1)
    end = start + pd.offsets.MonthBegin(1)

    original_specs = var_es._vol_specs

    def only_h8_comparators(spec_groups):
        return {
            "HAR + rynek": lambda: OLS(spec_groups["har"] + spec_groups["rynek"]),
            "HAR + rynek + warstwy": lambda: OLS(spec_groups["har"] + spec_groups["rynek"] + var_es.CORE),
        }

    var_es._vol_specs = only_h8_comparators
    try:
        frames = var_es._vol_step(x, groups, targets["y1"], next_returns, start, end)
    finally:
        var_es._vol_specs = original_specs

    wanted = target.normalize()
    rows = []
    for frame in frames:
        row = frame.loc[pd.to_datetime(frame["date"]) == wanted]
        if not row.empty:
            name = str(row.iloc[0]["model"])
            if name in {"HAR + rynek", "HAR + rynek + warstwy, ogon zależny od niezgody"}:
                rows.append(row)
    if len(rows) != 2:
        raise ValueError(f"src.risk.var_es zwrócił {len(rows)} zamiast 2 modeli dla {wanted.date()}")
    result: dict[str, float] = {}
    for row in rows:
        model = str(row.iloc[0]["model"])
        prefix = "baseline" if model == "HAR + rynek" else "h8"
        result[f"{prefix}_sigma"] = float(row.iloc[0]["sigma"])
        for field in FIELDS[1:]:
            result[f"{prefix}_{'var' if field.startswith('VaR') else 'es'}_{field[3:] if field.startswith('VaR') else field[2:]}"] = float(row.iloc[0][field])
    return result


def run(dates: list[pd.Timestamp], seed: int) -> dict[str, object]:
    panel = pd.read_parquet(PANEL_PATH).sort_values("date").reset_index(drop=True)
    cases = []
    identical_count = 0
    for i, cutoff in enumerate(dates, start=1):
        cutoff = pd.Timestamp(cutoff).normalize()
        target = cutoff + pd.Timedelta(days=1)
        clean = _one_prediction(panel, target)
        poisoned = _one_prediction(_poison(panel, cutoff, seed + i), target)
        keys = sorted(clean)
        delta = np.asarray([clean[k] - poisoned[k] for k in keys], dtype=float)
        identical = bool(np.array_equal(np.asarray([clean[k] for k in keys]), np.asarray([poisoned[k] for k in keys])))
        identical_count += int(identical)
        cases.append({"date_t": str(cutoff.date()), "target_t_plus_1": str(target.date()),
                      "identical": identical, "max_abs_difference": float(np.max(np.abs(delta)))})
    return {"seed": seed, "identical_count": identical_count, "all_identical": identical_count == len(cases), "cases": cases}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dates", required=True, help="comma-separated dates T")
    parser.add_argument("--seed", type=int, default=20261230)
    args = parser.parse_args()
    dates = [pd.Timestamp(item) for item in args.dates.split(",") if item]
    print(json.dumps(run(dates, args.seed), ensure_ascii=False, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
