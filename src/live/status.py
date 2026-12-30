"""Stan testu na żywo bez zaglądania w wyniki (pomysł VI-30).

Pokazuje tylko kompletność: ile dni ma ważną prognozę, których brakuje, które źródła zawiodły, które miary są nieświeże, czy łańcuch hashy jest cały
i ile dowodów trafiło już do bloku Bitcoina. Celowo NIE liczy strat, przekroczeń VaR ani porównań modeli: test główny liczymy raz, po 31.05.2027
(src.live.evaluate), a częste podglądanie wyniku kusi, by coś zmienić.

Czyta zatwierdzony stan repo prognoz (origin/main; wcześniej zrób tam git fetch), niczego w nim nie zmienia.

Uruchomienie z katalogu głównego repo:
    python -m src.live.status [--repo ../btc-live-forecast] [--ref origin/main]
"""
from __future__ import annotations

import argparse
import io
import os
import subprocess
import tarfile
import tempfile
from collections import Counter

import pandas as pd

from src.live.evaluate import MAIN_END, MAIN_START, V2_END, V2_START
from src.live.forecast import _ledger, verify

BLOCK, PENDING = bytes.fromhex("0588960d73d71901"), bytes.fromhex("83dfe30d2ef90c8e")      # znaczniki dowodów w formacie OpenTimestamps
STALE_DAYS = 4                                                                             # po tylu dniach miara wypada z indeksu warstwy (prerejestracja, pkt 4)
RETIRED = {"z_gbtc_premium_pct": "wygasła z założenia po starcie ETF-ów"}


def period(led: list[dict], start: str, end: str, name: str) -> None:
    last = min(pd.Timestamp(max(e["date"] for e in led)), pd.Timestamp(end))
    days = pd.date_range(start, last)
    ok = {pd.Timestamp(e["date"]) for e in led if not e["stale"]}
    miss = [d for d in days if d not in ok]
    total = len(pd.date_range(start, end))
    print(f"{name}: {len(days) - len(miss)} z {len(days)} dni ma ważną prognozę ({100 * len(days) / total:.0f}% drogi do {pd.Timestamp(end):%d.%m.%Y})"
          + (f"; braki: {', '.join(f'{d:%d.%m}' for d in miss)}" if miss else "; bez braków"))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", default=os.path.join("..", "btc-live-forecast"))
    ap.add_argument("--ref", default="origin/main")
    a = ap.parse_args()
    data = subprocess.run(["git", "-C", a.repo, "archive", "--format=tar", a.ref, "reports/live"], capture_output=True, check=True).stdout
    old = os.getcwd()
    with tempfile.TemporaryDirectory() as tmp:
        tarfile.open(fileobj=io.BytesIO(data)).extractall(tmp, filter="data")
        os.chdir(tmp)
        try:
            led = _ledger()
            verify()
            ots = os.path.join("reports", "live", "ots")
            proofs = {f: open(os.path.join(ots, f), "rb").read() for f in sorted(os.listdir(ots))}
        finally:
            os.chdir(old)
    age = (pd.Timestamp.now("UTC").tz_localize(None) - pd.Timestamp(led[-1]["run_utc"])).total_seconds() / 3600
    print(f"Ostatnia prognoza: na {led[-1]['date']}, zapisana {led[-1]['run_utc']} UTC ({age:.0f} h temu)" + ("  <-- UWAGA: ponad 26 h" if age > 26 else ""))
    period(led, MAIN_START, MAIN_END, "Test główny H8")
    period(led, V2_START, V2_END, "Test H8 v2")
    late = [e["date"] for e in led if e["stale"]]
    print(f"Zapisane po terminie (nie liczą się): {', '.join(late) or 'brak'}")
    main_led = [e for e in led if e["date"] >= MAIN_START]
    bad = Counter(s for e in main_led for s in e.get("failed_sources", []))
    print("Źródła, które zawiodły (liczba dni): " + (", ".join(f"{k} {v}" for k, v in bad.most_common()) or "żadne"))
    e = main_led[-1]
    lag = {k: (pd.Timestamp(e["origin"]) - pd.Timestamp(v)).days if v != "brak" else None for k, v in e["freshness"].items()}
    old_ = {k: v for k, v in lag.items() if (v is None or v > STALE_DAYS) and k not in RETIRED}
    print(f"Miary starsze niż {STALE_DAYS} dni w ostatniej prognozie: " + (", ".join(f"{k} ({v} dni)" for k, v in old_.items()) or "żadne"))
    done, wait = [f for f, b in proofs.items() if BLOCK in b], [f for f, b in proofs.items() if BLOCK not in b and PENDING in b]
    print(f"Dowody w blockchainie Bitcoina: {len(done)} potwierdzonych, czeka {len(wait)}" + (f" ({', '.join(wait)})" if wait else ""))


if __name__ == "__main__":
    main()
