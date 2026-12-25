"""Dociąga nowe wpisy z Bluesky i Telegrama do archiwów H3 (pomysł 30 z drugiej listy). Krok w src.update_data, bez nasłuchu na żywo.

Oba źródła pobierają tylko to, czego brakuje. Telegram działa wyłącznie z już zapisaną sesją: gdy jej nie ma albo wygasła, krok wypisuje, co zrobić, i
kończy się bez pytania o numer telefonu i kod. Awaria jednego źródła nie blokuje drugiego. Tabel H3 nie przelicza sam, żeby zamrożone wyniki pracy nie
zmieniały się po cichu; po odświeżeniu: python -m src.meta_risk.social_shock

    python -m src.events.posts_refresh [--sprawdz]      # --sprawdz: tylko stan archiwów i sesji
"""
from __future__ import annotations

import argparse
import asyncio
import os

import pandas as pd

from src.events import bluesky_live, telegram_channels as tg


async def _authorized() -> bool:
    c = tg._client()
    await c.connect()
    try:
        return await c.is_user_authorized()
    finally:
        await c.disconnect()


def telegram_ready() -> bool:
    if not os.path.exists(tg.SESSION + ".session"):
        return False
    return asyncio.run(_authorized())


def state() -> None:
    for name, path in (("Bluesky", bluesky_live.ARCHIVE), ("Telegram", tg.ARCHIVE)):
        t = pd.read_parquet(path, columns=["time"])["time"] if os.path.exists(path) else None
        print(f"  {name}: " + ("brak archiwum" if t is None else f"{len(t):,} wpisów, ostatni {t.max():%Y-%m-%d %H:%M}"))


def main(check: bool = False) -> None:
    errors = []
    if not check:
        try:
            bluesky_live.backfill()
        except Exception as e:
            errors.append(f"Bluesky: {type(e).__name__}")
    try:
        ok = telegram_ready()
        if not ok:
            print("  Telegram pominięty: brak ważnej sesji. Zaloguj się sam: python -m src.events.telegram_channels login")
        elif check:
            print("  Telegram: sesja ważna")
        else:
            asyncio.run(tg._backfill(None, list(tg.CHANNELS)))
    except (Exception, SystemExit) as e:                       # _client() kończy program, gdy brakuje kluczy w .env
        errors.append(f"Telegram: {type(e).__name__}")
    state()
    if errors:
        raise RuntimeError("; ".join(errors))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--sprawdz", action="store_true")
    main(ap.parse_args().sprawdz)
