"""Turniej modeli: sieci LSTM i model typu foundation Chronos-2 (ten sam schemat co src.forecast.run).

LSTM (Hochreiter i Schmidhuber, 1997):
    wejście = okno 30 ostatnich dni zmiennych (standaryzowanych statystykami z próby uczącej, braki -> 0),
    jedna sieć prognozuje jednocześnie y1, y7, y30 (log średniej wariancji w kolejnych 1, 7, 30 dniach);
    obserwacje, których okno celu sięga poza koniec próby uczącej, są maskowane w funkcji straty (purging).
    Liczba epok wybierana na walidacji 2024 (wczesne zatrzymanie), potem nauka na całej próbie do 12.2024;
    prognoza = średnia z 5 sieci o różnych ziarnach losowania (mniejsza wariancja wyniku).
    Scenariusz A - uczona raz, B - ponownie co miesiąc (liczba epok z A).
    Warianty: "HAR + rynek" i "wszystko" (te same grupy zmiennych co w modelach liniowych i XGBoost).

Chronos-2 (Ansari i in., 2024; Amazon) - model wstępnie wytrenowany na wielu szeregach czasowych,
    używany bez uczenia na naszych danych (zero-shot): dostaje historię log wariancji (do 1024 dni)
    i prognozuje kolejne 30 dni. Wariant z kowariantami dostaje też przeszłe wartości zmiennych rynku
    i warstw. Rok 2024 służy tylko do kalibracji przejścia z log wariancji na wariancję (jak korekta
    smearing w pozostałych modelach). Nie ma uczenia, więc scenariusze A i B są identyczne.

Uruchomienie z katalogu głównego repo (GPU):
    python -m src.forecast.deep [--only lstm|chronos]
Wynik: data/processed/forecast/preds_deep.parquet (te same kolumny co preds.parquet)
"""
import argparse
import os
import time
import warnings

import numpy as np
import pandas as pd
import torch
from torch import nn

from src.forecast.features import HORIZONS, build
from src.forecast.run import OUT, TEST_START, TRAIN_END, VAL_START

warnings.filterwarnings("ignore")
DEV = "cuda" if torch.cuda.is_available() else "cpu"
LOOKBACK = 30
SEEDS = (0, 1, 2, 3, 4)
YCOLS = [f"y{h}" for h in HORIZONS]


# --- LSTM ---------------------------------------------------------------------------------------

class Net(nn.Module):
    def __init__(self, n_in: int, hidden: int = 32):
        super().__init__()
        self.lstm = nn.LSTM(n_in, hidden, batch_first=True)
        self.drop = nn.Dropout(0.2)
        self.head = nn.Linear(hidden, len(HORIZONS))

    def forward(self, x):
        out, _ = self.lstm(x)
        return self.head(self.drop(out[:, -1]))


def _windows(Z: np.ndarray) -> np.ndarray:
    """(T, k) -> (T, LOOKBACK, k): okno kończące się w dniu t (pierwsze dni dopełnione zerami)."""
    pad = np.vstack([np.zeros((LOOKBACK - 1, Z.shape[1])), Z])
    idx = np.arange(len(Z))[:, None] + np.arange(LOOKBACK)[None, :]
    return pad[idx].astype(np.float32)


def _mask(dates: pd.DatetimeIndex, Y: pd.DataFrame, end: pd.Timestamp) -> np.ndarray:
    """Cel h dostępny i jego okno (t+1 ... t+h) mieści się przed końcem próby `end`."""
    M = np.zeros(Y.shape, dtype=np.float32)
    for j, h in enumerate(HORIZONS):
        M[:, j] = (Y.iloc[:, j].notna() & (dates <= end - pd.Timedelta(days=h))).to_numpy()
    return M


def _train(W, Y, M, rows, seed, epochs=None, val=None, max_epochs=300, patience=25):
    """Uczy jedną sieć na wierszach `rows`. Z `val` = (wiersze, maska) wybiera najlepszą epokę."""
    torch.manual_seed(seed)
    np.random.seed(seed)
    net = Net(W.shape[2]).to(DEV)
    opt = torch.optim.AdamW(net.parameters(), lr=1e-3, weight_decay=1e-3)
    Xt = torch.tensor(W[rows], device=DEV)
    Yt = torch.tensor(np.nan_to_num(Y[rows]), device=DEV)
    Mt = torch.tensor(M[rows], device=DEV)
    if val is not None:
        Xv = torch.tensor(W[val[0]], device=DEV)
        Yv = torch.tensor(np.nan_to_num(Y[val[0]]), device=DEV)
        Mv = torch.tensor(val[1], device=DEV)
    best, best_ep, best_state, bad = np.inf, 0, None, 0
    n = len(rows)
    for ep in range(epochs or max_epochs):
        net.train()
        perm = torch.randperm(n, device=DEV)
        for i in range(0, n, 128):
            b = perm[i:i + 128]
            loss = ((net(Xt[b]) - Yt[b]) ** 2 * Mt[b]).sum() / Mt[b].sum().clamp(min=1)
            opt.zero_grad()
            loss.backward()
            nn.utils.clip_grad_norm_(net.parameters(), 1.0)
            opt.step()
        if val is not None:
            net.eval()
            with torch.no_grad():
                vl = float((((net(Xv) - Yv) ** 2) * Mv).sum() / Mv.sum())
            if vl < best - 1e-5:
                best, best_ep, bad = vl, ep + 1, 0
                best_state = {k: v.clone() for k, v in net.state_dict().items()}
            else:
                bad += 1
                if bad >= patience:
                    break
    if best_state is not None:
        net.load_state_dict(best_state)
    net.eval()
    return net, best_ep


def _predict(net, W, rows) -> np.ndarray:
    with torch.no_grad():
        return net(torch.tensor(W[rows], device=DEV)).cpu().numpy()


def lstm_variant(X: pd.DataFrame, T: pd.DataFrame, cols: list, name: str) -> list:
    dates = X.index
    Y = T[YCOLS].reindex(dates)
    Yv = Y.to_numpy(dtype=np.float32)
    out = []

    def prep(train_end):
        tr = dates <= train_end
        mu, sd = X.loc[tr, cols].mean(), X.loc[tr, cols].std().replace(0, 1).fillna(1)
        return _windows(((X[cols] - mu) / sd).fillna(0).clip(-10, 10).to_numpy())

    def frames(pred, M_train, rows_train, test_rows, scheme):
        res = []
        for j, h in enumerate(HORIZONS):
            ok = M_train[:, j] > 0
            resid = Yv[rows_train][ok, j] - pred["train"][ok, j]
            smear = float(np.mean(np.exp(resid)))
            yt = Yv[test_rows, j]
            keep = ~np.isnan(yt)
            res.append(pd.DataFrame({"date": dates[test_rows][keep], "h": h, "scheme": scheme, "model": name, "y": yt[keep],
                                     "pred_log": pred["test"][keep, j], "pred_var": np.exp(pred["test"][keep, j]) * smear}))
        return res

    # scenariusz A: wybór liczby epok na 2024, potem nauka na całej próbie do 12.2024
    W = prep(TRAIN_END)
    M_all = _mask(dates, Y, TRAIN_END)
    fit_rows = np.where(dates <= VAL_START - pd.Timedelta(days=1))[0]
    M_fit = _mask(dates, Y, VAL_START - pd.Timedelta(days=1))
    val_rows = np.where((dates >= VAL_START) & (dates <= TRAIN_END))[0]
    train_rows = np.where(dates <= TRAIN_END)[0]
    test_rows = np.where(dates >= TEST_START)[0]
    Mfit_full = M_all.copy()
    Mfit_full[fit_rows] = M_fit[fit_rows]
    epochs, ptr, pte = [], [], []
    for s in SEEDS:
        _, ep = _train(W, Yv, Mfit_full, fit_rows, s, val=(val_rows, M_all[val_rows]))
        ep = max(ep, 5)
        epochs.append(ep)
        net, _ = _train(W, Yv, M_all, train_rows, s, epochs=ep)
        ptr.append(_predict(net, W, train_rows))
        pte.append(_predict(net, W, test_rows))
    out += frames({"train": np.mean(ptr, 0), "test": np.mean(pte, 0)}, M_all[train_rows], train_rows, test_rows, "A")
    print(f"  {name} A: epoki {epochs}")

    # scenariusz B: co miesiąc na wszystkich dostępnych danych, liczba epok z A
    refits = list(pd.date_range(TEST_START, dates.max(), freq="MS"))
    ends = refits[1:] + [dates.max() + pd.Timedelta(days=1)]
    for R, Rn in zip(refits, ends):
        end = R - pd.Timedelta(days=1)
        W = prep(end)
        M = _mask(dates, Y, end)
        tr = np.where(dates <= end)[0]
        te = np.where((dates >= R) & (dates < Rn))[0]
        ptr, pte = [], []
        for s, ep in zip(SEEDS, epochs):
            net, _ = _train(W, Yv, M, tr, s, epochs=ep)
            ptr.append(_predict(net, W, tr))
            pte.append(_predict(net, W, te))
        out += frames({"train": np.mean(ptr, 0), "test": np.mean(pte, 0)}, M[tr], tr, te, "B")
    print(f"  {name} B: {len(refits)} miesięcy")
    return out


# --- Chronos-2 ----------------------------------------------------------------------------------

CHRONOS_MODEL = "amazon/chronos-2"
CONTEXT = 1024
COV = ["iv_dvol", "vix", "ret_d", "tlum", "wieloryby", "instytucje", "div_rozrzut"]


def chronos_all(X: pd.DataFrame, T: pd.DataFrame) -> list:
    from chronos import Chronos2Pipeline
    pipe = Chronos2Pipeline.from_pretrained(CHRONOS_MODEL, device_map=DEV)
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()
    lv = np.log((100 * panel["rv"]) ** 2).loc["2017-08-18":].interpolate(limit_direction="both")
    cov = X[COV].reindex(lv.index).ffill().fillna(0)
    dates = [d for d in X.index if d >= VAL_START and d in lv.index]
    out = []
    for name, use_cov in [("Chronos-2: sama zmienność", False), ("Chronos-2: + rynek i warstwy", True)]:
        t0 = time.time()
        inputs = []
        for d in dates:
            hist = lv.loc[:d].to_numpy()[-CONTEXT:]
            item = {"target": hist.astype(np.float32)}
            if use_cov:
                c = cov.loc[:d].iloc[-CONTEXT:]
                item["past_covariates"] = {k: c[k].to_numpy(dtype=np.float32) for k in COV}
            inputs.append(item)
        _, means = pipe.predict_quantiles(inputs, prediction_length=max(HORIZONS), quantile_levels=[0.5], batch_size=64)
        paths = np.stack([m[0].cpu().numpy() for m in means])                # (dni, 30) - log wariancji
        raw = pd.DataFrame({f"r{h}": np.log(np.exp(paths[:, :h]).mean(axis=1)) for h in HORIZONS}, index=pd.DatetimeIndex(dates))
        for h in HORIZONS:
            y = T[f"y{h}"].reindex(raw.index)
            cal = (raw.index < TEST_START) & (raw.index <= TRAIN_END - pd.Timedelta(days=h)) & y.notna().to_numpy()
            shift = float((y[cal] - raw[f"r{h}"][cal]).mean())
            scale = float(np.mean(np.exp(y[cal] - raw[f"r{h}"][cal])))
            te = (raw.index >= TEST_START) & y.notna().to_numpy()
            for scheme in ("A", "B"):
                out.append(pd.DataFrame({"date": raw.index[te], "h": h, "scheme": scheme, "model": name, "y": y[te].to_numpy(),
                                         "pred_log": raw[f"r{h}"][te].to_numpy() + shift,
                                         "pred_var": np.exp(raw[f"r{h}"][te].to_numpy()) * scale}))
        print(f"  {name}: {len(dates)} prognoz, {time.time() - t0:.0f} s")
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", choices=["lstm", "chronos"])
    a = ap.parse_args()
    X, groups, T = build()
    path = os.path.join(OUT, "preds_deep.parquet")
    old = pd.read_parquet(path) if os.path.exists(path) and a.only else None
    parts = []
    t0 = time.time()
    if a.only in (None, "lstm"):
        har_rynek = groups["har"] + groups["rynek"]
        everything = sum(groups.values(), [])
        parts += lstm_variant(X, T, har_rynek, "LSTM: HAR + rynek")
        parts += lstm_variant(X, T, everything, "LSTM: wszystko")
    if a.only in (None, "chronos"):
        parts += chronos_all(X, T)
    new = pd.concat(parts, ignore_index=True)
    if old is not None:
        new = pd.concat([old[~old["model"].isin(new["model"].unique())], new], ignore_index=True)
    new.to_parquet(path)
    print(f"Gotowe: {time.time() - t0:.0f} s -> {path} ({DEV})")


if __name__ == "__main__":
    main()
