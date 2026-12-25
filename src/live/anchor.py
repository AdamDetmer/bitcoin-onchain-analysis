"""Kotwica prognoz w blockchainie Bitcoina (OpenTimestamps) - dowód czasu niezależny od GitHuba i od autora.

Po co: historię gita da się przepisać, a data commita jest dowolna. Serwery kalendarzy OpenTimestamps zbierają
hashe i co kilka godzin wpisują ich wspólny korzeń do transakcji Bitcoina. Dowód (.ots) pokazuje, że hash istniał
przed wydobyciem danego bloku. Wysyłany jest tylko 32-bajtowy hash, nigdy prognozy ani nazwa projektu.

Co kotwiczymy:
- chain_hash ostatniego wpisu ledger.jsonl (obejmuje cały łańcuch prognoz do tego dnia) -> reports/live/ots/RRRR-MM-DD.ots
- SHA-256 plików PREREJESTRACJA.md i PREREJESTRACJA_H8v2.md, każda wersja osobno (końce linii LF) -> reports/live/ots/prerejestracja_<8 znaków>.ots
Dowód jest najpierw "oczekujący"; po wejściu do bloku (zwykle kilka godzin) kolejny przebieg go uzupełnia.

Wymaga: pip install opentimestamps==0.5.0 (tylko ten moduł; reszta projektu go nie potrzebuje)
Uruchomienie z katalogu głównego repo prognoz:
    python -m src.live.anchor            # nowe dowody i uzupełnienie starych
    python -m src.live.anchor --verify   # sprawdzenie: hash z pliku, dowód i korzeń bloku (publiczne API blockstream.info)
"""
from __future__ import annotations

import argparse
import glob
import hashlib
import json
import os

import requests
from opentimestamps.calendar import RemoteCalendar
from opentimestamps.core.notary import BitcoinBlockHeaderAttestation, PendingAttestation
from opentimestamps.core.op import OpSHA256
from opentimestamps.core.serialize import StreamDeserializationContext, StreamSerializationContext
from opentimestamps.core.timestamp import DetachedTimestampFile, Timestamp

LEDGER = os.path.join("reports", "live", "ledger.jsonl")
PREREG, PREREG_V2 = "PREREJESTRACJA.md", "PREREJESTRACJA_H8v2.md"
OTS = os.path.join("reports", "live", "ots")
CALENDARS = ("https://alice.btc.calendar.opentimestamps.org", "https://bob.btc.calendar.opentimestamps.org",
             "https://finney.calendar.eternitywall.com")
BLOCKS = "https://blockstream.info/api"
TIMEOUT = 15


def _entries() -> dict[str, bytes]:
    with open(LEDGER, encoding="utf-8") as fh:
        return {e["date"]: bytes.fromhex(e["chain_hash"]) for e in map(json.loads, filter(str.strip, fh))}


def _prereg_digests() -> list[bytes]:
    return [hashlib.sha256(open(p, "rb").read().replace(b"\r\n", b"\n")).digest() for p in (PREREG, PREREG_V2) if os.path.exists(p)]


def _load(path: str) -> DetachedTimestampFile:
    with open(path, "rb") as fh:
        return DetachedTimestampFile.deserialize(StreamDeserializationContext(fh))


def _save(path: str, d: DetachedTimestampFile) -> None:
    os.makedirs(OTS, exist_ok=True)
    with open(path + ".tmp", "wb") as fh:
        d.serialize(StreamSerializationContext(fh))
    os.replace(path + ".tmp", path)


def blocks(ts: Timestamp) -> list[tuple[int, bytes]]:
    return [(a.height, msg) for msg, a in ts.all_attestations() if isinstance(a, BitcoinBlockHeaderAttestation)]


def stamp(path: str, digest: bytes) -> bool:
    """Nowy dowód; wystarczy jeden kalendarz, który odpowie."""
    ts, ok = Timestamp(digest), 0
    for url in CALENDARS:
        try:
            ts.merge(RemoteCalendar(url).submit(digest, timeout=TIMEOUT))
            ok += 1
        except Exception as e:                                   # kalendarz niedostępny - próbujemy następny
            print(f"  {url}: {type(e).__name__}")
    if ok:
        _save(path, DetachedTimestampFile(OpSHA256(), ts))
    print(f"{os.path.basename(path)}: wysłano hash do {ok} z {len(CALENDARS)} kalendarzy")
    return ok > 0


def _nodes(ts: Timestamp):
    yield ts
    for child in ts.ops.values():
        yield from _nodes(child)


def upgrade(path: str) -> None:
    """Zamienia dowód oczekujący na dowód z numerem bloku, jeżeli kalendarz już go ma."""
    d = _load(path)
    if blocks(d.timestamp):
        return
    for node in list(_nodes(d.timestamp)):
        for a in [a for a in node.attestations if isinstance(a, PendingAttestation) and a.uri in CALENDARS]:
            try:
                node.merge(RemoteCalendar(a.uri).get_timestamp(node.msg, timeout=TIMEOUT))
            except Exception:                                    # jeszcze nie w bloku
                continue
    b = blocks(d.timestamp)
    if b:
        _save(path, d)
    print(f"{os.path.basename(path)}: {'blok ' + str(min(h for h, _ in b)) if b else 'czeka na blok'}")


def verify() -> bool:
    want = {f"{day}.ots": h for day, h in _entries().items()}
    prereg = _prereg_digests()
    ok = True
    for path in sorted(glob.glob(os.path.join(OTS, "*.ots"))):
        name, d = os.path.basename(path), _load(path)
        if name.startswith("prerejestracja_"):
            note = "obecna wersja" if d.file_digest in prereg else "wcześniejsza wersja (treść w historii gita)"
        elif want.get(name) == d.file_digest:
            note = "zgodny z ledger.jsonl"
        else:
            note, ok = "NIEZGODNY z ledger.jsonl", False
        b = sorted(blocks(d.timestamp), key=lambda x: x[0])
        if not b:
            print(f"{name}: {note}; czeka na blok")
            continue
        height, root = b[0]
        block = requests.get(f"{BLOCKS}/block/{requests.get(f'{BLOCKS}/block-height/{height}', timeout=30).text}", timeout=30).json()
        good = block["merkle_root"] == root[::-1].hex()
        ok &= good
        when = __import__("datetime").datetime.fromtimestamp(block["timestamp"], __import__("datetime").timezone.utc)
        print(f"{name}: {note}; blok {height} z {when:%Y-%m-%d %H:%M} UTC, korzeń {'zgodny' if good else 'NIEZGODNY'}")
    return ok


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--verify", action="store_true")
    if ap.parse_args().verify:
        raise SystemExit(0 if verify() else 1)
    day, digest = list(_entries().items())[-1]
    for path in sorted(glob.glob(os.path.join(OTS, "*.ots"))):
        upgrade(path)
    for name, h in ((f"{day}.ots", digest), *((f"prerejestracja_{h.hex()[:8]}.ots", h) for h in _prereg_digests())):
        if not os.path.exists(os.path.join(OTS, name)):
            stamp(os.path.join(OTS, name), h)


if __name__ == "__main__":
    main()
