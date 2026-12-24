"""Publiczne kanały Telegrama z newsami krypto i makro: archiwum i nasłuch na żywo z webhookami.

Dostęp przez oficjalne API Telegrama (MTProto, biblioteka Telethon) na własnym koncie użytkownika -
darmowe i zgodne z regulaminem API Telegrama (bez scrapingu stron t.me). Telethon sam czeka przy
limitach zapytań (FloodWait), a archiwum pobieramy z przerwami (wait_time).

Jednorazowa konfiguracja (robi użytkownik):
  1. https://my.telegram.org -> "API development tools" -> utwórz aplikację (nazwa dowolna),
  2. do .env: TELEGRAM_API_ID=... i TELEGRAM_API_HASH=...,
  3. pierwsze uruchomienie w swoim terminalu: python -m src.events.telegram_channels login
     (numer telefonu + kod z Telegrama); powstaje plik sesji data/raw/events/telegram.session -
     to odpowiednik hasła: nie commitować i nikomu nie przekazywać.

Kanały (zweryfikowane: oficjalne lub powszechnie używane, liczba subskrybentów z 12.2026):
  WatcherGuru (642 tys.), whale_alert_io (295 tys.), WalterBloomberg (33 tys.), cointelegraph (325 tys.),
  binance_announcements (3 mln), wublockchainenglish (200 tys.), lookonchainchannel (20 tys.)

Wyniki:
  data/raw/events/telegram_posts.parquet     - archiwum (time = czas publikacji, UTC)
  data/raw/events/telegram_live/RRRR-MM.jsonl - wiadomości z nasłuchu na żywo
Webhooki jak w src/events/bluesky_live.py (EVENT_WEBHOOK_URLS lub X_WEBHOOK_URLS w .env).

Uruchomienie z katalogu głównego repo:
    python -m src.events.telegram_channels login
    python -m src.events.telegram_channels backfill [--since 2019-01-01]
    python -m src.events.telegram_channels live [--all-posts]
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import time

import pandas as pd

from src.events.bluesky_live import _dispatcher
from src.events.x_accounts import BTC_WORDS, EVENT_PATTERNS, MACRO_WORDS

OUT_DIR = os.path.join("data", "raw", "events")
ARCHIVE = os.path.join(OUT_DIR, "telegram_posts.parquet")
LIVE_DIR = os.path.join(OUT_DIR, "telegram_live")
SESSION = os.path.join(OUT_DIR, "telegram")             # Telethon dopisuje .session

# kanał -> (warstwa, opis, czy każda wiadomość dotyczy krypto)
CHANNELS: dict[str, tuple[str, str, bool]] = {
    "WatcherGuru":           ("rynek_news", "Watcher Guru - szybkie newsy krypto i makro", False),
    "whale_alert_io":        ("wieloryby", "Whale Alert - duże transfery on-chain", True),
    "WalterBloomberg":       ("rynek_news", "Walter Bloomberg - nagłówki makro, Fed, geopolityka", False),
    "cointelegraph":         ("rynek_news", "Cointelegraph - media krypto", True),
    "binance_announcements": ("branza", "Binance - oficjalne ogłoszenia (listingi, wstrzymania wypłat)", True),
    "wublockchainenglish":   ("rynek_news", "Wu Blockchain - newsy krypto (Azja, górnictwo)", True),
    "lookonchainchannel":    ("wieloryby", "Lookonchain - śledzenie portfeli wielorybów i funduszy", True),
}


def _env(key: str) -> str | None:
    if os.environ.get(key):
        return os.environ[key]
    if os.path.exists(".env"):
        for line in open(".env", encoding="utf-8"):
            if line.strip().startswith(key + "="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    return None


def classify(text: str, channel: str) -> dict:
    layer, _, always = CHANNELS.get(channel, ("custom", "", False))
    body = text or ""
    btc = bool(BTC_WORDS.search(body)) or (always and bool(body.strip()))
    macro = bool(MACRO_WORDS.search(body))
    tags = [k for k, p in EVENT_PATTERNS.items() if p.search(body)]
    relevant = btc or (macro and layer == "rynek_news")
    priority = "critical" if ("hack_security" in tags or ("etf" in tags and btc)) else ("high" if relevant else "normal")
    return {"layer": layer, "btc": btc, "macro": macro, "event_tags": tags, "relevant": relevant, "priority": priority}


def _client():
    from telethon import TelegramClient
    api_id, api_hash = _env("TELEGRAM_API_ID"), _env("TELEGRAM_API_HASH")
    if not api_id or not api_hash:
        raise SystemExit("Brak TELEGRAM_API_ID / TELEGRAM_API_HASH w .env (instrukcja w nagłówku pliku).")
    os.makedirs(OUT_DIR, exist_ok=True)
    return TelegramClient(SESSION, int(api_id), api_hash, flood_sleep_threshold=600)


def _row(msg, channel: str) -> dict:
    text = msg.message or ""
    return {"time": pd.Timestamp(msg.date).tz_convert(None), "channel": channel, "msg_id": msg.id, "text": text,
            "views": msg.views, "forwards": msg.forwards, "url": f"https://t.me/{channel}/{msg.id}",
            **{k: (",".join(v) if isinstance(v, list) else v) for k, v in classify(text, channel).items()}}


async def _backfill(since: str | None, channels: list[str]) -> None:
    old = pd.read_parquet(ARCHIVE) if os.path.exists(ARCHIVE) else pd.DataFrame()
    async with _client() as client:
        for ch in channels:
            last = int(old.loc[old["channel"] == ch, "msg_id"].max()) if len(old) and (old["channel"] == ch).any() else 0
            t0, rows = time.time(), []
            stop = pd.Timestamp(since) if since else None
            # od najnowszych w dół do ostatniej zapisanej wiadomości (albo daty `since`)
            async for msg in client.iter_messages(ch, min_id=last, wait_time=1):
                if stop is not None and pd.Timestamp(msg.date).tz_convert(None) < stop:
                    break
                if not msg.message:
                    continue
                rows.append(_row(msg, ch))
                if len(rows) % 5000 == 0:
                    print(f"  {ch}: {len(rows):,} wiadomości, doszło do {rows[-1]['time']:%Y-%m-%d}", flush=True)
            if rows:
                d = pd.DataFrame(rows)
                old = pd.concat([old, d], ignore_index=True).drop_duplicates(["channel", "msg_id"], keep="last")
                old.sort_values("time").to_parquet(ARCHIVE, index=False)      # zapis po każdym kanale
                print(f"  {ch}: +{len(d):,} ({d['time'].min():%Y-%m-%d} - {d['time'].max():%Y-%m-%d}), "
                      f"istotnych {int(d['relevant'].sum()):,}; {time.time() - t0:.0f} s", flush=True)
            else:
                print(f"  {ch}: brak nowych wiadomości", flush=True)
    if len(old):
        print(f"Zapisano {ARCHIVE}: {len(old):,} wiadomości z {old['channel'].nunique()} kanałów")


async def _live(all_posts: bool) -> None:
    from telethon import events, utils
    hook = _dispatcher()
    os.makedirs(LIVE_DIR, exist_ok=True)
    client = _client()
    await client.start()
    ents = {}
    for ch in CHANNELS:
        e = await client.get_entity(ch)
        ents[utils.get_peer_id(e)] = ch                  # ten sam identyfikator co event.chat_id (-100...)

    @client.on(events.NewMessage(chats=list(CHANNELS)))
    async def handler(event):
        ch = ents.get(event.chat_id, str(event.chat_id))
        r = _row(event.message, ch)
        post = {**r, "time": r["time"].strftime("%Y-%m-%dT%H:%M:%SZ"), "account": ch, "platform": "Telegram",
                "source": "telegram_live", "event_tags": r["event_tags"].split(",") if r["event_tags"] else []}
        with open(os.path.join(LIVE_DIR, f"{r['time']:%Y-%m}.jsonl"), "a", encoding="utf-8") as fh:
            fh.write(json.dumps(post, ensure_ascii=False, default=str) + "\n")
        if post["relevant"] or all_posts:
            sent = await asyncio.to_thread(hook.send_post, post)
            print(f"  {post['time']} {ch} [{post['priority']}] {post['text'][:90]!r}"
                  + (f" -> webhook {sum(s['ok'] for s in sent)}/{len(sent)}" if sent else ""), flush=True)

    print(f"Nasłuch Telegrama: {len(ents)} kanałów, webhooki: {len(hook.urls)}", flush=True)
    await client.run_until_disconnected()


async def _login() -> None:
    async with _client() as client:
        me = await client.get_me()
        print(f"Zalogowano (sesja zapisana w {SESSION}.session). Konto: {'tak' if me else 'nie'}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["login", "backfill", "live"])
    ap.add_argument("--since", help="archiwum od tej daty (RRRR-MM-DD); domyślnie cała historia kanałów")
    ap.add_argument("--channels", nargs="+", choices=list(CHANNELS))
    ap.add_argument("--all-posts", action="store_true")
    a = ap.parse_args()
    if a.cmd == "login":
        asyncio.run(_login())
    elif a.cmd == "backfill":
        asyncio.run(_backfill(a.since, a.channels or list(CHANNELS)))
    else:
        asyncio.run(_live(a.all_posts))


if __name__ == "__main__":
    main()
