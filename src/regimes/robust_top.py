"""Odporność H5: czy niezgoda zmienia przejścia reżimów także bez pozycji największych traderów Binance?

Miara top_pos_ls (od 01.2021) niesie dużą część sygnału niezgody (notebook 09). Ten sam test LR co w H5 (dzienny MS(2)-GARCH-t
z przejściami zależnymi od rozrzutu) liczymy z indeksem pełnym i bez niej, na próbie od 02.2018 i od 2021 r. Sprawdzenie odporności,
nie nowy test główny.

    python -m src.regimes.robust_top
Wynik: data/processed/regimes/robust_top.json
"""
import json
import os
import warnings

import pandas as pd
from joblib import Parallel, delayed

from src.regimes.markov import tvtp_test
from src.regimes.run import OUT, START_H5, load
from src.risk.robust_layers import core_without

warnings.filterwarnings("ignore")


def _one(name: str, start: str, r: pd.Series, z: pd.Series) -> dict:
    d = pd.concat([r.rename("r"), z.rename("z")], axis=1).loc[start:].dropna()
    o = tvtp_test(d["r"] - d["r"].mean(), d["z"], model="garch", dist="t", mean=False)
    return {"wariant": name, "od": start, "LR": float(o["LR"]), "p": float(o["p"]), "n": len(d)}


def main() -> None:
    panel, idx, _, r = load()
    bez = core_without(panel, "wieloryby", "top_pos_ls")
    if not isinstance(bez.index, pd.DatetimeIndex):
        bez.index = pd.to_datetime(panel["date"].values)
    jobs = [(n, s, r, z) for n, z in (("pełny", idx["div_rozrzut"]), ("bez top_pos_ls", bez["div_rozrzut"])) for s in (str(START_H5)[:10], "2021-01-01")]
    out = Parallel(n_jobs=4)(delayed(_one)(*j) for j in jobs)
    json.dump({"tests": out}, open(os.path.join(OUT, "robust_top.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    for o in out:
        print(f"{o['wariant']:16s} od {o['od']}: LR {o['LR']:.2f}, p {o['p']:.4f}, n {o['n']}")


if __name__ == "__main__":
    main()
