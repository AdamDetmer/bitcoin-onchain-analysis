"""Farcaster: czy tłum krypto-natywny mówi coś więcej niż nasze posty? (pomysł IV-33)

Farcaster to serwis społecznościowy, z którego korzystają głównie osoby związane z krypto. Wpisów o bitcoinie jest dość dopiero od wiosny 2024 r.
(ponad 20 dziennie), a zbiór kończy się w 10.2025. Próba jest więc krótka i cała po wejściu ETF-ów; H8 nie da się na niej uczciwie sprawdzić.

USTALONE PRZED URUCHOMIENIEM (24.12.2026, przed policzeniem tonu); regresje dzienne z kontrolami z src.textinfo.analysis (HAR, DVOL, zwrot 30 dni,
Fear & Greed), HAC, dwustronnie, p < 0,05 po korekcie Holma na dwa testy główne:
  główny 1 (H1): ton Farcastera (średnia 7 dni) zapowiada zwrot w kolejnych 7 dniach;
  główny 2 (H2): liczba wpisów o bitcoinie (log, średnia 7 dni) zapowiada zmienność w kolejnych 7 dniach;
  pomocniczo:    ton a zmienność, liczba wpisów a zwrot, horyzont 30 dni, te same regresje dla naszych postów (snt_social) na tych samych dniach,
                 korelacje tonu z snt_social i Fear & Greed.
Liczymy tylko dni z co najmniej 20 wpisami. Zmienne standaryzujemy na próbie, bo na z-score z 365 poprzednich dni zbiór jest za krótki. Serwis w tym
czasie szybko rósł i malał, dlatego do regresji z liczbą wpisów dodajemy trend liniowy.

    python -m src.textinfo.farcaster_test      (ok. 10 s; wymaga src.text.farcaster --score)
Wynik: data/processed/textinfo/farcaster.json
"""
import json
import os

import numpy as np
import pandas as pd

from src.textinfo.analysis import CTRL, OUT, frame, ols

MIN_POSTS = 20


def main() -> None:
    D, F = frame(), pd.read_parquet("data/processed/nlp/farcaster_daily.parquet")
    F = F[F["wpisy"] >= MIN_POSTS].asfreq("D")
    m7 = lambda s: s.rolling(7, min_periods=3).mean().reindex(D.index)
    z = lambda s: (s - s.mean()) / s.std()
    D["fc_ton"], D["fc_wpisy"] = z(m7(F["ton"])), z(m7(np.log(F["wpisy"])))
    D = D.dropna(subset=["fc_ton"]).copy()
    D["trend"] = np.linspace(-1, 1, len(D))
    D["snt_social"] = z(D["snt_social"])
    rows = []
    for c, name, extra in (("fc_ton", "ton Farcastera", []), ("fc_wpisy", "liczba wpisów na Farcasterze", ["trend"]), ("snt_social", "nasze posty (te same dni)", [])):
        for h in (7, 30):
            for y, cel in ((f"ret_fwd{h}", "zwrot"), (f"rv_fwd{h}", "zmienność")):
                f, n = ols(D, y, [c] + CTRL + extra, h)
                rows.append({"miara": name, "cel": cel, "h": h, "test": {("fc_ton", "zwrot", 7): "główny H1", ("fc_wpisy", "zmienność", 7): "główny H2"}.get((c, cel, h), ""),
                             "beta": float(f.params[c]), "t": float(f.tvalues[c]), "p": float(f.pvalues[c]), "n": n})
    main_ = sorted((r for r in rows if r["test"]), key=lambda r: r["p"])
    main_[0]["p_holm"] = min(1.0, 2 * main_[0]["p"])
    main_[1]["p_holm"] = max(main_[0]["p_holm"], main_[1]["p"])
    kor = D[["fc_ton", "fc_wpisy", "snt_social", "fng"]].corr(method="spearman")["fc_ton"].drop("fc_ton").round(3).to_dict()
    print(pd.DataFrame(rows).round(3).to_string()); print("korelacje tonu (Spearman):", kor)
    json.dump({"tests": rows, "korelacje_tonu": kor, "od": f"{D.index.min():%Y-%m-%d}", "do": f"{D.index.max():%Y-%m-%d}", "wpisy": int(F["wpisy"].sum())},
              open(os.path.join(OUT, "farcaster.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
