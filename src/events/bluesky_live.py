"""Wpisy kluczowych kont z Bluesky: archiwum i strumień na żywo z webhookami (darmowo, oficjalne API).

Bluesky (protokół AT) udostępnia publicznie i bez opłat:
  - archiwum wpisów konta: app.bsky.feed.getAuthorFeed (public.api.bsky.app, bez logowania),
  - strumień na żywo: Jetstream (wss://jetstream*.bsky.network) - oficjalny serwis Bluesky z wpisami
    wybranych kont w czasie rzeczywistym; kursor (time_us) pozwala po przerwie dociągnąć zaległe wpisy.
Nie ma tu scrapingu ani logowania - to otwarte API protokołu.

Konta: tylko zweryfikowane domeną (np. whale-alert.io, federalreserve.gov) albo jednoznacznie prawdziwe;
na Bluesky jest dużo podróbek (np. "michaelsaylor*.bsky.social"), więc listę rozszerzać ostrożnie.
Odpowiedniki z X (src/events/x_accounts.py) są tylko częściowo: WatcherGuru, Whale Alert, Fed, media.

Wyniki:
  data/raw/events/bluesky_posts.parquet    - archiwum (time = createdAt, indexed = czas indeksowania)
  data/raw/events/bluesky_live/RRRR-MM.jsonl - wpisy ze strumienia (time = czas odebrania przez Jetstream)
  data/raw/events/bluesky_live_state.json  - kursor strumienia (wznowienie po przerwie)
Webhooki (opcjonalnie, np. Discord - darmowy): EVENT_WEBHOOK_URLS w .env (lista po przecinku; zgodnie
z src/events/x_webhooks.py także X_WEBHOOK_URLS), podpis HMAC: X_WEBHOOK_SECRET.

Uruchomienie z katalogu głównego repo:
    python -m src.events.bluesky_live backfill            # archiwum wszystkich kont
    python -m src.events.bluesky_live live [--all-posts]  # strumień na żywo (webhook tylko dla wpisów o BTC/makro)
    python -m src.events.bluesky_live test-webhook        # próbne powiadomienie
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import time
from datetime import datetime, timezone
from urllib.parse import urlencode

import pandas as pd
import requests

from src.events.x_accounts import BTC_WORDS, EVENT_PATTERNS, MACRO_WORDS

API = "https://public.api.bsky.app/xrpc/"
JETSTREAM = ["wss://jetstream2.us-east.bsky.network/subscribe", "wss://jetstream1.us-east.bsky.network/subscribe",
             "wss://jetstream1.us-west.bsky.network/subscribe"]
OUT_DIR = os.path.join("data", "raw", "events")
ARCHIVE = os.path.join(OUT_DIR, "bluesky_posts.parquet")
LIVE_DIR = os.path.join(OUT_DIR, "bluesky_live")
STATE = os.path.join(OUT_DIR, "bluesky_live_state.json")
UA = {"User-Agent": "bitcoin-thesis-research/1.0"}

# handle -> (warstwa, opis, czy każdy wpis dotyczy krypto)
ACCOUNTS: dict[str, tuple[str, str, bool]] = {
    "watcher.guru":             ("rynek_news", "Watcher Guru - szybkie newsy krypto i makro", False),
    "whale-alert.io":           ("wieloryby", "Whale Alert - duże transfery on-chain", True),
    "decrypt.co":               ("rynek_news", "Decrypt - media krypto", True),
    "coindesk.com":             ("rynek_news", "CoinDesk - media krypto", True),
    "federalreserve.gov":       ("makro_regulacje", "Rada Gubernatorów Fed", False),
    "nicktimiraos.bsky.social": ("makro_regulacje", "Nick Timiraos (WSJ) - przecieki o decyzjach Fed", False),
    "reuters.com":              ("media", "Reuters", False),
    "wsj.com":                  ("media", "Wall Street Journal", False),
    "financialtimes.com":       ("media", "Financial Times", False),
    "cnbc.com":                 ("media", "CNBC", False),
}


def classify(text: str, handle: str) -> dict:
    layer, _, always = ACCOUNTS.get(handle, ("custom", "", False))
    body = text or ""
    btc = bool(BTC_WORDS.search(body)) or (always and bool(body.strip()))
    macro = bool(MACRO_WORDS.search(body))
    tags = [k for k, p in EVENT_PATTERNS.items() if p.search(body)]
    relevant = btc or (macro and layer in {"makro_regulacje", "rynek_news"})
    priority = "critical" if ("hack_security" in tags or ("etf" in tags and btc)) else ("high" if relevant else "normal")
    return {"layer": layer, "btc": btc, "macro": macro, "event_tags": tags, "relevant": relevant, "priority": priority}


def _get(method: str, params: dict, tries: int = 6) -> dict:
    for k in range(tries):
        try:
            r = requests.get(API + method, params=params, headers=UA, timeout=30)
            if r.status_code == 200:
                return r.json()
            if r.status_code == 429 or r.status_code >= 500:          # limit zapytań: czekamy, ile każe serwer
                wait = int(r.headers.get("ratelimit-reset", 0)) - int(time.time())
                time.sleep(max(5 * (k + 1), min(wait, 300)))
                continue
            r.raise_for_status()
        except requests.RequestException:
            time.sleep(5 * (k + 1))
    raise RuntimeError(f"{method}: brak odpowiedzi po {tries} próbach")


def resolve(handles: list[str]) -> dict[str, str]:
    """handle -> DID (stały identyfikator konta)."""
    return {h: _get("com.atproto.identity.resolveHandle", {"handle": h})["did"] for h in handles}


def _url(handle: str, uri: str) -> str:
    return f"https://bsky.app/profile/{handle}/post/{uri.rsplit('/', 1)[-1]}"


def author_feed(handle: str, since: pd.Timestamp | None = None, pause: float = 0.25) -> pd.DataFrame:
    """Wszystkie własne wpisy konta (bez podań dalej), od najnowszych do `since`."""
    rows, cursor = [], None
    while True:
        p = {"actor": handle, "limit": 100, "filter": "posts_and_author_threads"}
        if cursor:
            p["cursor"] = cursor
        d = _get("app.bsky.feed.getAuthorFeed", p)
        stop = False
        for it in d.get("feed", []):
            if it.get("reason"):                                       # podanie dalej cudzego wpisu
                continue
            post = it["post"]
            if post["author"]["handle"] != handle:
                continue
            rec = post.get("record", {})
            t = pd.to_datetime(rec.get("createdAt"), utc=True, errors="coerce")
            rows.append({"time": t, "indexed": pd.to_datetime(post.get("indexedAt"), utc=True, errors="coerce"),
                         "account": handle, "text": rec.get("text", ""), "uri": post["uri"], "url": _url(handle, post["uri"]),
                         "is_reply": "reply" in rec, "likes": post.get("likeCount", 0), "reposts": post.get("repostCount", 0)})
            if since is not None and pd.notna(t) and t < since:
                stop = True
        cursor = d.get("cursor")
        if stop or not cursor or not d.get("feed"):
            break
        time.sleep(pause)
    df = pd.DataFrame(rows)
    if len(df):
        for c in ("time", "indexed"):
            df[c] = df[c].dt.tz_convert(None)
    return df


def _with_flags(df: pd.DataFrame) -> pd.DataFrame:
    flags = pd.DataFrame([classify(t, h) for t, h in zip(df["text"], df["account"])], index=df.index)
    flags["event_tags"] = flags["event_tags"].map(lambda v: ",".join(v))
    return pd.concat([df, flags], axis=1)


def backfill(handles: list[str] | None = None, full: bool = False) -> pd.DataFrame:
    """Archiwum wpisów; przy kolejnych uruchomieniach dociąga tylko nowe (chyba że full=True)."""
    old = pd.read_parquet(ARCHIVE) if os.path.exists(ARCHIVE) and not full else pd.DataFrame()
    parts = []
    for h in handles or list(ACCOUNTS):
        since = None
        if len(old) and (old["account"] == h).any():
            since = pd.Timestamp(old.loc[old["account"] == h, "time"].max(), tz="UTC") - pd.Timedelta(days=2)
        t0 = time.time()
        try:
            d = author_feed(h, since)
        except Exception as e:                                         # jedno konto nie blokuje reszty
            print(f"  {h}: błąd - {type(e).__name__}: {e}", flush=True)
            continue
        if len(d):
            d = _with_flags(d)
            parts.append(d)
            print(f"  {h}: {len(d):,} wpisów ({d['time'].min():%Y-%m-%d} - {d['time'].max():%Y-%m-%d}), "
                  f"istotnych dla BTC/makro {int(d['relevant'].sum()):,}; {time.time() - t0:.0f} s", flush=True)
    new = pd.concat([old, *parts], ignore_index=True) if parts else old
    if len(new):
        new = new.drop_duplicates("uri", keep="last").sort_values("time")
        os.makedirs(OUT_DIR, exist_ok=True)
        new.to_parquet(ARCHIVE, index=False)
        print(f"Zapisano {ARCHIVE}: {len(new):,} wpisów, {new['account'].nunique()} kont")
    return new


# --- strumień na żywo -------------------------------------------------------------------------------

def _dispatcher():
    from src.events.x_webhooks import WebhookDispatcher
    env = {}
    if os.path.exists(".env"):
        for line in open(".env", encoding="utf-8"):
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip('"').strip("'")
    get = lambda k: os.environ.get(k) or env.get(k)
    urls = (get("EVENT_WEBHOOK_URLS") or get("X_WEBHOOK_URLS") or "").split(",")
    return WebhookDispatcher(urls=[u for u in urls if u.strip()], secret=get("X_WEBHOOK_SECRET"))


def _post_payload(handle: str, text: str, uri: str, t: datetime) -> dict:
    c = classify(text, handle)
    return {"time": t.strftime("%Y-%m-%dT%H:%M:%S.%fZ"), "account": handle, "platform": "Bluesky", "source": "bluesky_jetstream",
            "text": text, "url": _url(handle, uri), "uri": uri, **c}


async def live(all_posts: bool = False) -> None:
    import websockets
    did_of = resolve(list(ACCOUNTS))
    handle_of = {d: h for h, d in did_of.items()}
    hook = _dispatcher()
    os.makedirs(LIVE_DIR, exist_ok=True)
    state = json.load(open(STATE)) if os.path.exists(STATE) else {}
    print(f"Strumień Bluesky: {len(handle_of)} kont, webhooki: {len(hook.urls)}", flush=True)
    k = 0
    while True:
        params = [("wantedCollections", "app.bsky.feed.post"), *[("wantedDids", d) for d in handle_of]]
        if state.get("cursor"):
            params.append(("cursor", str(state["cursor"] - 5_000_000)))   # 5 s zakładki na wypadek zgubionych zdarzeń
        url = JETSTREAM[k % len(JETSTREAM)] + "?" + urlencode(params)
        try:
            async with websockets.connect(url, ping_interval=30, max_size=2 ** 22) as ws:
                print(f"  połączono z {url.split('?')[0]}", flush=True)
                async for raw in ws:
                    ev = json.loads(raw)
                    state["cursor"] = ev.get("time_us", state.get("cursor"))
                    cm = ev.get("commit") or {}
                    if ev.get("kind") != "commit" or cm.get("operation") != "create" or cm.get("collection") != "app.bsky.feed.post":
                        continue
                    h = handle_of.get(ev["did"])
                    if not h:
                        continue
                    t = datetime.fromtimestamp(ev["time_us"] / 1e6, tz=timezone.utc)
                    rec = cm.get("record") or {}
                    post = _post_payload(h, rec.get("text", ""), f"at://{ev['did']}/app.bsky.feed.post/{cm['rkey']}", t)
                    post["created_at"] = rec.get("createdAt")
                    post["is_reply"] = "reply" in rec
                    with open(os.path.join(LIVE_DIR, f"{t:%Y-%m}.jsonl"), "a", encoding="utf-8") as fh:
                        fh.write(json.dumps(post, ensure_ascii=False) + "\n")
                    show = (post["relevant"] or all_posts) and not post["is_reply"]
                    sent = hook.send_post(post) if show else []
                    if show:
                        print(f"  {t:%Y-%m-%d %H:%M:%S} @{h} [{post['priority']}] {post['text'][:90]!r}"
                          + (f" -> webhook {sum(r['ok'] for r in sent)}/{len(sent)}" if sent else ""), flush=True)
                    json.dump(state, open(STATE, "w"))
        except (OSError, asyncio.TimeoutError, Exception) as e:          # zerwane połączenie: inny serwer, kursor zostaje
            print(f"  rozłączono ({type(e).__name__}: {str(e)[:120]}); ponawiam za 10 s", flush=True)
            json.dump(state, open(STATE, "w"))
            k += 1
            await asyncio.sleep(10)


def test_webhook() -> None:
    hook = _dispatcher()
    if not hook.urls:
        print("Brak EVENT_WEBHOOK_URLS (ani X_WEBHOOK_URLS) w .env - nie ma dokąd wysłać.")
        return
    post = _post_payload("whale-alert.io", "TEST: 1,000 #BTC transferred from unknown wallet to #Coinbase",
                         "at://test/app.bsky.feed.post/test", datetime.now(timezone.utc))
    print(hook.send_post(post))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["backfill", "live", "test-webhook"])
    ap.add_argument("--accounts", nargs="+", help="tylko te konta (handle)")
    ap.add_argument("--full", action="store_true", help="archiwum od nowa")
    ap.add_argument("--all-posts", action="store_true", help="webhook dla każdego wpisu, nie tylko o BTC/makro")
    a = ap.parse_args()
    if a.cmd == "backfill":
        backfill(a.accounts, a.full)
    elif a.cmd == "live":
        asyncio.run(live(a.all_posts))
    else:
        test_webhook()


if __name__ == "__main__":
    main()
