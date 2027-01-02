"""Kontrola placebo: czy Chronos-2 naprawdę korzysta z treści zmiennych rynku i warstw.

Powód: Zeri (2026) pokazał, że w danych godzinowych Chronos-2 poprawia się tak samo po dodaniu zmienności implikowanej i po dodaniu
losowego szeregu. W danych dziennych u niego tego nie widać. My piszemy (notebook 04), że zmienne rynku i warstw poprawiają prognozy
Chronos-2 bez uczenia przy 1 i 7 dniach, a takiej kontroli nie mieliśmy.

To sprawdzenie istniejącego wyniku, a nie nowa hipoteza: nie liczymy wartości p i nic nie trafia do rejestru (zamknięty 1.01.2027).

USTALONE PRZED URUCHOMIENIEM (2.01.2027). Wejścia, kalibracja i okres testu jak w src.forecast.deep (zmienne COV, kontekst 1024 dni,
kalibracja na 2024 r., test 2025-2026, QLIKE, h = 1, 7, 30). Zmiana błędu zawsze względem wersji "sama zmienność". Wersje:
  prawdziwe    - 7 zmiennych COV,
  losowe       - 7 niezależnych błądzeń losowych (20 zestawów),
  przesunięte  - prawdziwe zmienne przesunięte razem w kółko o 365 dni lub więcej (20 zestawów): ta sama dynamika, zły czas,
  z dniem tygodnia - "sama zmienność" i "prawdziwe" z sobotą i niedzielą jako zmiennymi znanymi z góry, jak w TimesFM (pomocniczo).
Odczyt dla każdego h osobno, tylko gdy prawdziwe zmienne zmniejszają błąd:
  "treść"     - prawdziwe lepsze od co najmniej 19 z 20 zestawów w OBU rodzajach placebo,
  "artefakt"  - mediana placebo w którymkolwiek rodzaju daje co najmniej połowę poprawy,
  "niejasne"  - pozostałe przypadki. Gdy prawdziwe zmienne nie zmniejszają błędu: "brak poprawy".
Najpierw kontrola: wersje bez placebo muszą odtworzyć zapisane prognozy z turnieju (różnica zmiany błędu do 0,5 pkt proc.).

Uruchomienie z katalogu głównego repo (GPU, ok. minuty na wersję; przerwany przebieg wznawia się):
    python -m src.forecast.chronos_placebo
Wynik: data/processed/forecast/chronos_placebo.json
"""
import json
import os
import time

import numpy as np
import pandas as pd

from src.forecast.deep import CHRONOS_MODEL, CONTEXT, COV, DEV
from src.forecast.features import HORIZONS
from src.forecast.finetune import H, KNOWN, calibrate, load_series
from src.forecast.run import OUT, TEST_START, TRAIN_END, VAL_START
from src.regimes.evaluation import qlike

PATH = os.path.join(OUT, "chronos_placebo.json")
PARTS = os.path.join(OUT, "chronos_placebo_parts.json")
N_SETS, MIN_SHIFT, SEED, TOL = 20, 365, 20270102, 0.5
BASE, REAL = "sama zmienność", "prawdziwe"


def random_walks(cov: pd.DataFrame, i: int) -> pd.DataFrame:
    z = np.random.default_rng([SEED, 1, i]).standard_normal(cov.shape)
    return pd.DataFrame(z.cumsum(axis=0), cov.index, cov.columns)


def shifted(cov: pd.DataFrame, i: int) -> pd.DataFrame:
    k = int(np.random.default_rng([SEED, 2, i]).integers(MIN_SHIFT, len(cov) - MIN_SHIFT + 1))
    return pd.DataFrame(np.roll(cov.to_numpy(), k, axis=0), cov.index, cov.columns)


def make_inputs(lv, cov, known, dates) -> list:
    """Historia do dnia d włącznie; cov = None oznacza brak zmiennych, known = None brak dnia tygodnia."""
    f32, out = (lambda s: np.asarray(s, dtype=np.float32)), []
    for d in dates:
        t = lv.loc[:d].iloc[-CONTEXT:]
        item, past = {"target": f32(t)}, {}
        if cov is not None:
            past.update({k: f32(cov[k].reindex(t.index)) for k in cov.columns})
        if known is not None:
            past.update({k: f32(known[k].reindex(t.index)) for k in KNOWN})
            fut = known.loc[d + pd.Timedelta(days=1):].iloc[:H]
            item["future_covariates"] = {k: f32(fut[k]) for k in KNOWN}
        if past:
            item["past_covariates"] = past
        out.append(item)
    return out


def score(paths: np.ndarray, dates, T) -> dict:
    """Średni QLIKE w teście dla każdego horyzontu, po kalibracji na 2024 r. (jak w src.forecast.deep)."""
    raw = pd.DataFrame({f"r{h}": np.log(np.exp(paths[:, :h]).mean(axis=1)) for h in HORIZONS}, index=pd.DatetimeIndex(dates))
    cal = calibrate(raw, T, lambda h: (raw.index < TEST_START) & (raw.index <= TRAIN_END - pd.Timedelta(days=h)))
    res = {}
    for h in HORIZONS:
        y = T[f"y{h}"].reindex(raw.index)
        te = (raw.index >= TEST_START) & y.notna().to_numpy()
        res[str(h)] = float(qlike(np.exp(y[te]), np.exp(raw[f"r{h}"][te]) * cal[h][1]).mean())
    return res


def read(real: float, sets: dict) -> str:
    """Odczyt według reguły z opisu; zmiany w %, ujemna = mniejszy błąd."""
    if real >= 0:
        return "brak poprawy"
    if any(np.median(v) <= real / 2 for v in sets.values()):
        return "artefakt"
    if all(np.sum(real < np.asarray(v)) >= 0.95 * len(v) for v in sets.values()):
        return "treść"
    return "niejasne"


def stored_change() -> dict:
    """Zmiana błędu zapisana w turnieju: Chronos-2 z rynkiem i warstwami wobec samej zmienności."""
    p = pd.read_parquet(os.path.join(OUT, "preds_deep.parquet"))
    p = p[p["scheme"] == "B"].assign(q=lambda d: qlike(np.exp(d["y"]), d["pred_var"]))
    m = p.groupby(["h", "model"])["q"].mean()
    return {str(h): 100 * (m[h, "Chronos-2: + rynek i warstwy"] / m[h, "Chronos-2: sama zmienność"] - 1) for h in HORIZONS}


def main() -> None:
    from chronos import Chronos2Pipeline
    lv, cov, known, T = load_series()
    dates = [d for d in T.index if d >= VAL_START and d in lv.index]
    runs = [(BASE, None, None), (REAL, cov, None), (f"{BASE}, z dniem tygodnia", None, known), (f"{REAL}, z dniem tygodnia", cov, known)]
    runs += [(f"{kind} {i}", fn(cov, i), None) for i in range(N_SETS) for kind, fn in (("losowe", random_walks), ("przesunięte", shifted))]
    done = json.load(open(PARTS, encoding="utf-8")) if os.path.exists(PARTS) else {}
    pipe, stored = None, stored_change()
    for name, c, kn in runs:
        if name in done:
            continue
        pipe = pipe or Chronos2Pipeline.from_pretrained(CHRONOS_MODEL, device_map=DEV)
        t0 = time.time()
        _, means = pipe.predict_quantiles(make_inputs(lv, c, kn, dates), prediction_length=H, quantile_levels=[0.5], batch_size=64)
        done[name] = score(np.stack([m[0].float().cpu().numpy() for m in means]), dates, T)
        with open(PARTS + ".tmp", "w", encoding="utf-8") as f:
            json.dump(done, f, ensure_ascii=False, indent=1)
        os.replace(PARTS + ".tmp", PARTS)
        print(f"  {name}: {done[name]} ({time.time() - t0:.0f} s)", flush=True)
        if name == REAL:
            for h in stored:
                diff = 100 * (done[REAL][h] / done[BASE][h] - 1) - stored[h]
                if abs(diff) > TOL:
                    raise RuntimeError(f"h = {h}: nie odtwarza turnieju (różnica {diff:+.2f} pkt proc.)")

    change = lambda name, h, base=BASE: 100 * (done[name][h] / done[base][h] - 1)
    res = {"dni_testu": int(sum(d >= TEST_START for d in dates)), "zestawow": N_SETS, "zapisane_w_turnieju": stored, "horyzonty": {}}
    for h in map(str, HORIZONS):
        sets = {k: [change(f"{k} {i}", h) for i in range(N_SETS)] for k in ("losowe", "przesunięte")}
        real = change(REAL, h)
        res["horyzonty"][h] = {
            "prawdziwe": real, "odczyt": read(real, sets), "z_dniem_tygodnia": change(f"{REAL}, z dniem tygodnia", h, f"{BASE}, z dniem tygodnia"),
            "sam_dzien_tygodnia": change(f"{BASE}, z dniem tygodnia", h),
            **{k: {"mediana": float(np.median(v)), "min": min(v), "max": max(v), "gorsze_od_prawdziwych": int(np.sum(real < np.asarray(v))),
                   "zestawy": v} for k, v in sets.items()}}
    with open(PATH, "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    for h, r in res["horyzonty"].items():
        print(h, {k: (round(v, 2) if isinstance(v, float) else v) for k, v in r.items() if not isinstance(v, dict)},
              {k: {a: round(b, 2) for a, b in r[k].items() if a != "zestawy"} for k in ("losowe", "przesunięte")})


if __name__ == "__main__":
    main()
