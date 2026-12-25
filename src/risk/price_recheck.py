"""H4 i H5 na dawnych (z błędami Yahoo) i na poprawionych cenach (dopełnienie src.risk.price_source, 24.12.2026). Bez nowych reguł.

    python -m src.risk.price_recheck      (CPU, ok. 1 min)
Wynik: data/processed/risk/price_recheck.json
"""
import json
import os

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

from src.risk.price_source import yahoo_raw

OUT = os.path.join("data", "processed", "risk", "price_recheck.json")


def h5(panel: pd.DataFrame) -> dict:
    """Dokładnie jak src.regimes.run.run_tvtp: te same dni i zmienna div_rozrzut bez kontroli."""
    from src.divergence.index import build_index, future_targets
    from src.regimes.markov import tvtp_test
    from src.regimes.run import DIVS, LAYERS, START_H5
    idx, ft, r = build_index(panel).set_index("date"), future_targets(panel).set_index("date"), 100 * panel.set_index("date")["log_return"]
    ft["vol7"] = np.log(np.sqrt((r ** 2).rolling(7).mean()))
    d = pd.concat([r.rename("r"), idx[LAYERS + DIVS], ft[["vol7", "ret_past30"]]], axis=1).loc[START_H5:].dropna()
    o = tvtp_test(d["r"] - d["r"].mean(), d["div_rozrzut"], model="garch", dist="t", mean=False)
    return {"LR": float(o["LR"]), "p": float(o["p"]), "nobs": int(o["full"].nobs)}


def h4(panel: pd.DataFrame) -> dict:
    from src.divergence.index import build_index, future_targets
    from src.risk.positioning import h4 as f
    return f(build_index(panel).set_index("date"), future_targets(panel).set_index("date"), pd.Timestamp("2018-01-01"))


def main() -> None:
    new = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").set_index("date")
    old, y = new.copy(), yahoo_raw()
    old[["log_return", "range_vol"]] = y.reindex(old.index)
    old, new = old.reset_index(), new.reset_index()
    H = Parallel(n_jobs=4)([delayed(h5)(old), delayed(h5)(new), delayed(h4)(old), delayed(h4)(new)])
    out = {"h5": {"Yahoo": H[0], "poprawiona": H[1]}, "h4": {"Yahoo": H[2], "poprawiona": H[3]}}
    print(json.dumps(out, ensure_ascii=False, indent=1))
    json.dump(out, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
