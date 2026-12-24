"""Pobieranie wpisów X wyłącznie przez oficjalne API X v2 (Bearer Token).

Brak scrapingu, ciasteczek sesyjnych ani obejść — jedynym źródłem jest oficjalne API X v2
(`X_BEARER_TOKEN` w pliku `.env`) z zapytaniami filtrowanymi do wybranych kont i słów kluczowych
BTC/krypto/makro:
    (from:KONTO1 OR from:KONTO2 ...) (bitcoin OR btc OR crypto ...)

Zawiera:
  - tryb pełnego archiwum (`/2/tweets/search/all`) oraz bieżącego odpytywania (`/2/tweets/search/recent`)
    z przyrostowym `since_id` zapisywanym w SQLite (`data/raw/events/x_state.sqlite`),
  - kalkulator szacowanego kosztu przed pobraniem (`~0,005 USD` za post) i twardy limit
    wydatków `--max-posts` (domyślnie 100 postów = maks. 0,50 USD),
  - klasyfikację BTC/makro, opcjonalną ocenę sentymentu (`src/sentiment`) i powiadomienia
    wychodzące (`src/events/x_webhooks.py`).

Historyczne wpisy wpływowych osób (Strategy 8-K, Musk, Trump) znajdują się osobno w
`data/raw/events/influencers.parquet` (`src/events/influencers.py`) i nie są tu duplikowane.

Przykłady uruchomienia z katalogu głównego repo:
    python -m src.events.x_scraper accounts
    python -m src.events.x_scraper fetch --mode recent --max-posts 100 --dry-run
    python -m src.events.x_scraper fetch --mode archive --start-time 2024-01-01T00:00:00Z --max-posts 500
    python -m src.events.x_scraper watch --interval 300 --max-posts 200 --score --only-btc-webhooks
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator

import pandas as pd
import requests

from src.events.x_accounts import AccountSpec, classify_post, resolve_accounts
from src.events.x_webhooks import WebhookDispatcher

RAW_DIR = os.path.join("data", "raw", "events")
PARQUET_PATH = os.path.join(RAW_DIR, "x_posts.parquet")
STREAM_PATH = os.path.join(RAW_DIR, "x_stream.jsonl")
STATE_DB_PATH = os.path.join(RAW_DIR, "x_state.sqlite")
ENV_PATH = ".env"

X_API_RECENT_URL = "https://api.twitter.com/2/tweets/search/recent"
X_API_ARCHIVE_URL = "https://api.twitter.com/2/tweets/search/all"
PRICE_PER_POST_USD = 0.005

DEFAULT_KEYWORDS = (
    "bitcoin",
    "btc",
    "crypto",
    "etf",
    "ibit",
    "sec",
    "fomc",
    "fed",
    "inflation",
    "stablecoin",
)

PARQUET_COLS = [
    "time", "tweet_id", "source", "account", "layer", "text", "btc", "macro",
    "event_tags", "priority", "likes", "retweets", "replies", "quotes",
    "is_retweet", "is_reply", "url", "sentiment", "p_neg", "p_neu", "p_pos", "fetched_at",
]


def read_env(env_path: str = ENV_PATH) -> dict[str, str]:
    """Wczytuje .env i łączy ze zmiennymi środowiskowymi (os.environ ma pierwszeństwo)."""
    env: dict[str, str] = {}
    if os.path.exists(env_path):
        with open(env_path, encoding="utf-8") as fh:
            for line in fh:
                s = line.strip()
                if "=" in s and not s.startswith("#"):
                    key, val = s.split("=", 1)
                    env[key.strip()] = val.strip().strip('"').strip("'")
    for k, v in os.environ.items():
        if v:
            env[k] = v
    return env


def parse_utc_naive(value: Any) -> pd.Timestamp:
    """Normalizuje znacznik czasu ISO z API X do naive UTC pd.Timestamp."""
    if value is None or value == "":
        return pd.Timestamp(datetime.now(timezone.utc).replace(tzinfo=None))
    ts = pd.to_datetime(value, errors="coerce", utc=True)
    if pd.isna(ts):
        return pd.Timestamp(datetime.now(timezone.utc).replace(tzinfo=None))
    return ts.tz_convert("UTC").tz_localize(None)


def estimate_cost_usd(max_posts: int, price_per_post: float = PRICE_PER_POST_USD) -> float:
    """Szacuje maksymalny koszt pobrania dla limitu --max-posts (ok. 0,005 USD za post)."""
    return max(0, int(max_posts)) * float(price_per_post)


def build_search_queries(
    accounts: list[AccountSpec],
    keywords: tuple[str, ...] = DEFAULT_KEYWORDS,
    max_query_len: int = 480,
) -> list[str]:
    """Dzieli listę kont na zapytania API X v2 mieszczące się w limicie długości zapytania."""
    kw_clause = "(" + " OR ".join(keywords) + ")"
    suffix = f" {kw_clause} -is:retweet"
    budget = max_query_len - len(suffix) - 2  # nawiasy grupy from:...
    if budget < 30:
        raise ValueError("Zbyt długi filtr słów kluczowych względem max_query_len.")

    queries: list[str] = []
    cur: list[str] = []
    cur_len = 0
    for spec in accounts:
        part = f"from:{spec.handle}"
        add_len = len(part) + (4 if cur else 0)  # ' OR '
        if cur and cur_len + add_len > budget:
            queries.append("(" + " OR ".join(cur) + ")" + suffix)
            cur = [part]
            cur_len = len(part)
        else:
            cur.append(part)
            cur_len += add_len
    if cur:
        queries.append("(" + " OR ".join(cur) + ")" + suffix)
    return queries


def query_key(query: str, mode: str) -> str:
    return hashlib.sha1(f"{mode}:{query}".encode("utf-8")).hexdigest()[:16]


# --- Warstwa zapisu, deduplikacji i since_id ------------------------------------------------------

class XPostStore:
    """Deduplikacja (SQLite), stan since_id, archiwum Parquet i strumień NDJSON."""

    def __init__(
        self,
        db_path: str = STATE_DB_PATH,
        parquet_path: str = PARQUET_PATH,
        stream_path: str = STREAM_PATH,
    ) -> None:
        self.db_path = db_path
        self.parquet_path = parquet_path
        self.stream_path = stream_path
        for path in (db_path, parquet_path, stream_path):
            parent = os.path.dirname(path)
            if parent:
                os.makedirs(parent, exist_ok=True)
        self._init_db()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        con = sqlite3.connect(self.db_path)
        try:
            yield con
            con.commit()
        finally:
            con.close()

    def _init_db(self) -> None:
        with self._connect() as con:
            con.execute(
                "CREATE TABLE IF NOT EXISTS seen_tweets ("
                "tweet_id TEXT PRIMARY KEY, account TEXT NOT NULL, seen_at TEXT NOT NULL)"
            )
            con.execute(
                "CREATE TABLE IF NOT EXISTS query_state ("
                "qkey TEXT PRIMARY KEY, since_id TEXT NOT NULL, updated_at TEXT NOT NULL)"
            )

    def get_since_id(self, qkey: str) -> str | None:
        with self._connect() as con:
            row = con.execute("SELECT since_id FROM query_state WHERE qkey = ?", (qkey,)).fetchone()
        return row[0] if row else None

    def update_since_id(self, qkey: str, since_id: str) -> None:
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        prev = self.get_since_id(qkey)
        if prev and int(prev) >= int(since_id):
            return
        with self._connect() as con:
            con.execute(
                "INSERT INTO query_state (qkey, since_id, updated_at) VALUES (?, ?, ?) "
                "ON CONFLICT(qkey) DO UPDATE SET since_id=excluded.since_id, updated_at=excluded.updated_at",
                (qkey, str(since_id), now),
            )

    def filter_new(self, posts: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if not posts:
            return []
        ids = [str(p["tweet_id"]) for p in posts]
        existing: set[str] = set()
        with self._connect() as con:
            for start in range(0, len(ids), 500):
                chunk = ids[start:start + 500]
                placeholders = ",".join("?" for _ in chunk)
                rows = con.execute(
                    f"SELECT tweet_id FROM seen_tweets WHERE tweet_id IN ({placeholders})", chunk
                ).fetchall()
                existing.update(r[0] for r in rows)
        seen_batch: set[str] = set()
        fresh: list[dict[str, Any]] = []
        for p in posts:
            tid = str(p["tweet_id"])
            if tid in existing or tid in seen_batch:
                continue
            seen_batch.add(tid)
            fresh.append(p)
        return fresh

    def mark_seen(self, posts: list[dict[str, Any]]) -> None:
        if not posts:
            return
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        rows = [(str(p["tweet_id"]), str(p.get("account", "")), now) for p in posts]
        with self._connect() as con:
            con.executemany(
                "INSERT OR IGNORE INTO seen_tweets (tweet_id, account, seen_at) VALUES (?, ?, ?)",
                rows,
            )

    def save_posts(self, posts: list[dict[str, Any]]) -> int:
        """Zapisuje nowe wpisy do x_stream.jsonl i x_posts.parquet."""
        if not posts:
            return 0
        now_utc = pd.Timestamp(datetime.now(timezone.utc).replace(tzinfo=None))
        rows = []
        with open(self.stream_path, "a", encoding="utf-8") as stream_fh:
            for p in posts:
                tags = p.get("event_tags") or []
                row = {
                    "time": parse_utc_naive(p.get("time")),
                    "tweet_id": str(p["tweet_id"]),
                    "source": str(p.get("source") or "x_api_v2"),
                    "account": str(p.get("account") or ""),
                    "layer": str(p.get("layer") or "custom"),
                    "text": str(p.get("text") or ""),
                    "btc": bool(p.get("btc", False)),
                    "macro": bool(p.get("macro", False)),
                    "event_tags": ",".join(tags) if isinstance(tags, list) else str(tags),
                    "priority": str(p.get("priority") or "normal"),
                    "likes": _to_num(p.get("likes")),
                    "retweets": _to_num(p.get("retweets")),
                    "replies": _to_num(p.get("replies")),
                    "quotes": _to_num(p.get("quotes")),
                    "is_retweet": bool(p.get("is_retweet", False)),
                    "is_reply": bool(p.get("is_reply", False)),
                    "url": str(p.get("url") or ""),
                    "sentiment": _to_float(p.get("sentiment")),
                    "p_neg": _to_float(p.get("p_neg")),
                    "p_neu": _to_float(p.get("p_neu")),
                    "p_pos": _to_float(p.get("p_pos")),
                    "fetched_at": now_utc,
                }
                rows.append(row)
                stream_fh.write(json.dumps({
                    **row,
                    "time": row["time"].isoformat(),
                    "fetched_at": now_utc.isoformat(),
                }, ensure_ascii=False) + "\n")

        new_df = pd.DataFrame(rows, columns=PARQUET_COLS)
        if os.path.exists(self.parquet_path):
            old_df = pd.read_parquet(self.parquet_path)
            combined = pd.concat([old_df, new_df], ignore_index=True)
        else:
            combined = new_df
        combined = combined.drop_duplicates(subset=["tweet_id"], keep="last").sort_values("time")
        tmp = f"{self.parquet_path}.{os.getpid()}.tmp.parquet"
        combined.to_parquet(tmp, index=False)
        os.replace(tmp, self.parquet_path)
        self.mark_seen(posts)
        return len(new_df)


def _to_num(v: Any) -> float | None:
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _to_float(v: Any) -> float | None:
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


# --- Opcjonalny scoring sentymentu na żywo -------------------------------------------------------

class LiveSentimentScorer:
    """Leniwie ładuje model NLP z src.sentiment (własny lub HF) do oceny nowych wpisów."""

    def __init__(self, model_key: str = "crypto_tfidf") -> None:
        self.model_key = model_key
        self._scorer = None
        self._clean_fn = None

    def _ensure_loaded(self) -> None:
        if self._scorer is not None:
            return
        from src.sentiment.nlp import Scorer, clean
        self._clean_fn = clean
        if self.model_key == "crypto_tfidf":
            from src.sentiment.custom_crypto import CryptoTfidfScorer
            self._scorer = CryptoTfidfScorer.load()
        elif self.model_key == "crypto_roberta":
            from src.sentiment.custom_crypto import CryptoRobertaScorer
            self._scorer = CryptoRobertaScorer()
        else:
            self._scorer = Scorer(self.model_key)

    def score_posts(self, posts: list[dict[str, Any]]) -> None:
        if not posts:
            return
        self._ensure_loaded()
        assert self._scorer is not None and self._clean_fn is not None
        cleaned = self._clean_fn(pd.Series([str(p.get("text") or "") for p in posts])).tolist()
        probs = self._scorer(cleaned)
        for post, row in zip(posts, probs):
            p_neg, p_neu, p_pos = float(row[0]), float(row[1]), float(row[2])
            post["p_neg"] = round(p_neg, 4)
            post["p_neu"] = round(p_neu, 4)
            post["p_pos"] = round(p_pos, 4)
            post["sentiment"] = round(p_pos - p_neg, 4)


# --- Oficjalny klient API X v2 --------------------------------------------------------------------

class OfficialXApiClient:
    """Klient oficjalnego API X v2 (Bearer Token) z kontrolą budżetu --max-posts i since_id."""

    def __init__(
        self,
        bearer_token: str,
        store: XPostStore,
        mode: str = "recent",
        timeout: int = 30,
    ) -> None:
        if not bearer_token:
            raise PermissionError("Brak klucza X_BEARER_TOKEN w .env ani w zmiennych środowiskowych.")
        if mode not in ("recent", "archive"):
            raise ValueError("Tryb musi być 'recent' albo 'archive'.")
        self.bearer_token = bearer_token
        self.store = store
        self.mode = mode
        self.endpoint = X_API_ARCHIVE_URL if mode == "archive" else X_API_RECENT_URL
        self.timeout = timeout

    def fetch_accounts(
        self,
        accounts: list[AccountSpec],
        max_posts: int = 100,
        start_time: str | None = None,
        end_time: str | None = None,
        use_since_id: bool = True,
    ) -> tuple[list[dict[str, Any]], float]:
        """Pobiera wpisy z oficjalnego API X v2 nie przekraczając twardego limitu max_posts."""
        if max_posts <= 0:
            return [], 0.0

        max_q_len = 1000 if self.mode == "archive" else 480
        queries = build_search_queries(accounts, max_query_len=max_q_len)
        headers = {"Authorization": f"Bearer {self.bearer_token}"}

        collected: list[dict[str, Any]] = []
        remaining = int(max_posts)

        for q in queries:
            if remaining <= 0:
                break
            qk = query_key(q, self.mode)
            since_id = self.store.get_since_id(qk) if (use_since_id and not start_time) else None
            next_token: str | None = None
            newest_id: str | None = None

            while remaining > 0:
                page_size = min(100, max(10, remaining))
                params: dict[str, Any] = {
                    "query": q,
                    "max_results": page_size,
                    "tweet.fields": "created_at,public_metrics,referenced_tweets,author_id",
                    "expansions": "author_id",
                    "user.fields": "username",
                }
                if since_id:
                    params["since_id"] = since_id
                if start_time:
                    params["start_time"] = start_time
                if end_time:
                    params["end_time"] = end_time
                if next_token:
                    params["next_token"] = next_token

                resp = requests.get(self.endpoint, headers=headers, params=params, timeout=self.timeout)
                if resp.status_code == 429:
                    reset = resp.headers.get("x-rate-limit-reset")
                    wait = max(5, int(reset) - int(time.time())) if reset and reset.isdigit() else 60
                    raise RuntimeError(f"Limit API X (HTTP 429), reset za ok. {wait} s.")
                resp.raise_for_status()
                payload = resp.json()

                users = {
                    u["id"]: u["username"]
                    for u in payload.get("includes", {}).get("users", [])
                    if "id" in u and "username" in u
                }
                tweets = payload.get("data", [])
                if not tweets:
                    break

                # Twarde przycięcie do remaining (nie przekraczamy budżetu --max-posts)
                tweets = tweets[:remaining]
                for tw in tweets:
                    tid = str(tw["id"])
                    if newest_id is None or int(tid) > int(newest_id):
                        newest_id = tid
                    author = users.get(tw.get("author_id", ""), "unknown")
                    metrics = tw.get("public_metrics") or {}
                    refs = tw.get("referenced_tweets") or []
                    ref_types = {r.get("type") for r in refs}
                    collected.append({
                        "tweet_id": tid,
                        "account": author,
                        "text": str(tw.get("text") or "").strip(),
                        "time": tw.get("created_at"),
                        "url": f"https://x.com/{author}/status/{tid}",
                        "likes": metrics.get("like_count"),
                        "retweets": metrics.get("retweet_count"),
                        "replies": metrics.get("reply_count"),
                        "quotes": metrics.get("quote_count"),
                        "is_retweet": "retweeted" in ref_types,
                        "is_reply": "replied_to" in ref_types,
                        "source": f"x_api_v2_{self.mode}",
                    })

                remaining -= len(tweets)
                meta = payload.get("meta") or {}
                next_token = meta.get("next_token")
                if not next_token or remaining <= 0:
                    break

            if newest_id:
                self.store.update_since_id(qk, newest_id)

        realized_cost = estimate_cost_usd(len(collected))
        return collected, realized_cost


def process_batch(
    raw_posts: list[dict[str, Any]],
    store: XPostStore,
    scorer: LiveSentimentScorer | None = None,
    dispatcher: WebhookDispatcher | None = None,
    notify: bool = True,
) -> dict[str, Any]:
    """Klasyfikuje, deduplikuje, opcjonalnie ocenia sentyment, zapisuje i wysyła webhooki."""
    fresh = store.filter_new(raw_posts)
    if not fresh:
        return {"received": len(raw_posts), "new": 0, "btc_relevant": 0, "webhooks_sent": 0}

    for post in fresh:
        cls = classify_post(str(post.get("text") or ""), str(post.get("account") or ""))
        post["layer"] = cls["layer"]
        post["btc"] = cls["btc_relevant"]
        post["macro"] = cls["macro_relevant"]
        post["event_tags"] = cls["event_tags"]
        post["priority"] = cls["priority"]

    if scorer is not None:
        scorer.score_posts(fresh)

    saved = store.save_posts(fresh)
    sent_count = 0
    if notify and dispatcher is not None and dispatcher.urls:
        for post in fresh:
            res = dispatcher.send_post({
                **post,
                "time": parse_utc_naive(post.get("time")).isoformat(),
            })
            sent_count += sum(1 for r in res if r["ok"])

    btc_hits = sum(1 for p in fresh if p.get("btc"))
    return {"received": len(raw_posts), "new": saved, "btc_relevant": btc_hits, "webhooks_sent": sent_count}


# --- CLI ------------------------------------------------------------------------------------------

def _build_dispatcher(args: argparse.Namespace, env: dict[str, str]) -> WebhookDispatcher:
    urls: list[str] = []
    if getattr(args, "webhook_url", None):
        urls.extend(args.webhook_url)
    elif env.get("X_WEBHOOK_URLS"):
        urls.extend([u.strip() for u in env["X_WEBHOOK_URLS"].split(",") if u.strip()])
    secret = getattr(args, "webhook_secret", None) or env.get("X_WEBHOOK_SECRET")
    return WebhookDispatcher(urls=urls, secret=secret, only_btc=getattr(args, "only_btc_webhooks", False))


def cmd_accounts(args: argparse.Namespace) -> None:
    specs = resolve_accounts(handles=args.accounts, include_extended=args.all_accounts, config_path=args.accounts_file)
    for s in specs:
        print(f"@{s.handle:<18} | {s.layer:<15} | {s.priority:<8} | {s.role}")


def _print_cost_plan(specs: list[AccountSpec], mode: str, max_posts: int, store: XPostStore) -> None:
    max_q_len = 1000 if mode == "archive" else 480
    queries = build_search_queries(specs, max_query_len=max_q_len)
    est = estimate_cost_usd(max_posts)
    print(f"Kalkulator kosztu API X v2 (tryb={mode}, ok. {PRICE_PER_POST_USD:.3f} USD/post):")
    print(f"  Limit twardy (--max-posts): {max_posts} postów -> maks. koszt: {est:.2f} USD")
    for idx, q in enumerate(queries, 1):
        sid = store.get_since_id(query_key(q, mode))
        print(f"  Zapytanie {idx}: {q} [since_id={sid or 'brak'}]")


def cmd_fetch(args: argparse.Namespace) -> None:
    env = read_env()
    store = XPostStore()
    specs = resolve_accounts(handles=args.accounts, include_extended=args.all_accounts, config_path=args.accounts_file)
    _print_cost_plan(specs, args.mode, args.max_posts, store)
    if args.dry_run:
        print("Tryb --dry-run: nie wysłano zapytań do API X.")
        return

    client = OfficialXApiClient(bearer_token=env.get("X_BEARER_TOKEN", ""), store=store, mode=args.mode)
    scorer = LiveSentimentScorer(args.nlp_model) if args.score else None
    dispatcher = _build_dispatcher(args, env)

    raw, cost = client.fetch_accounts(
        specs,
        max_posts=args.max_posts,
        start_time=args.start_time,
        end_time=args.end_time,
        use_since_id=not args.ignore_since_id,
    )
    summary = process_batch(raw, store=store, scorer=scorer, dispatcher=dispatcher, notify=args.notify_new)
    print(
        f"Pobrano {summary['received']} (szac. koszt {cost:.3f} USD), nowych {summary['new']}, "
        f"BTC-istotnych {summary['btc_relevant']}, wysłano webhooków {summary['webhooks_sent']}."
    )


def cmd_watch(args: argparse.Namespace) -> None:
    env = read_env()
    store = XPostStore()
    specs = resolve_accounts(handles=args.accounts, include_extended=args.all_accounts, config_path=args.accounts_file)
    _print_cost_plan(specs, "recent", args.max_posts, store)
    if args.dry_run:
        print("Tryb --dry-run: nie uruchomiono pętli zapytań do API X.")
        return

    client = OfficialXApiClient(bearer_token=env.get("X_BEARER_TOKEN", ""), store=store, mode="recent")
    scorer = LiveSentimentScorer(args.nlp_model) if args.score else None
    dispatcher = _build_dispatcher(args, env)
    remaining_budget = int(args.max_posts)

    print(f"Start monitoringu API X v2 dla {len(specs)} kont co {args.interval}s (budżet sesji={remaining_budget} postów)...")
    while remaining_budget > 0:
        try:
            batch_cap = min(args.per_poll_max, remaining_budget)
            raw, _ = client.fetch_accounts(specs, max_posts=batch_cap, use_since_id=True)
            remaining_budget -= len(raw)
            summary = process_batch(raw, store=store, scorer=scorer, dispatcher=dispatcher, notify=True)
            now_str = datetime.now(timezone.utc).strftime("%H:%M:%S")
            print(
                f"[{now_str} UTC] pobrano={summary['received']} nowe={summary['new']} "
                f"pozostały_budżet={remaining_budget} (~{estimate_cost_usd(remaining_budget):.2f} USD)"
            )
            if remaining_budget <= 0:
                print("Osiągnięto twardy limit wydatków --max-posts. Zatrzymuję.")
                break
        except KeyboardInterrupt:
            print("Zatrzymano monitoring.")
            break
        except Exception as exc:
            print(f"[watch] błąd: {type(exc).__name__}: {exc}")
        time.sleep(max(15, args.interval))


def _add_common_flags(p: argparse.ArgumentParser) -> None:
    p.add_argument("--accounts", nargs="+", help="Lista kont (bez @) zamiast domyślnych")
    p.add_argument("--all-accounts", action="store_true", help="Dołącz dodatkowe konta analityczne")
    p.add_argument("--accounts-file", help="Ścieżka do pliku JSON z własną listą kont")


def _add_pipeline_flags(p: argparse.ArgumentParser) -> None:
    p.add_argument("--max-posts", type=int, default=100, help="Twardy limit pobranych postów (0.005 USD/post)")
    p.add_argument("--dry-run", action="store_true", help="Pokaż zapytania i koszt bez wywołania API X")
    p.add_argument("--score", action="store_true", help="Licz sentyment nowych wpisów (src/sentiment)")
    p.add_argument(
        "--nlp-model",
        default="crypto_tfidf",
        choices=["crypto_tfidf", "crypto_roberta", "twitter", "cryptobert", "finbert"],
    )
    p.add_argument("--webhook-url", action="append", help="Docelowy URL webhooka (można podać wielokrotnie)")
    p.add_argument("--webhook-secret", help="Sekret HMAC-SHA256 dla webhooków wychodzących")
    p.add_argument("--only-btc-webhooks", action="store_true", help="Wysyłaj webhook tylko dla wpisów o BTC")


def main() -> None:
    ap = argparse.ArgumentParser(description="Oficjalne API X v2 (Bearer Token) dla kluczowych kont BTC")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_acc = sub.add_parser("accounts", help="Pokaż listę monitorowanych kont")
    _add_common_flags(p_acc)

    p_fetch = sub.add_parser("fetch", help="Jednorazowe pobranie (recent lub pełne archiwum)")
    _add_common_flags(p_fetch)
    _add_pipeline_flags(p_fetch)
    p_fetch.add_argument("--mode", default="recent", choices=["recent", "archive"])
    p_fetch.add_argument("--start-time", help="Początek ISO UTC np. 2024-01-01T00:00:00Z")
    p_fetch.add_argument("--end-time", help="Koniec ISO UTC np. 2025-01-01T00:00:00Z")
    p_fetch.add_argument("--ignore-since-id", action="store_true", help="Pomiń zapisane since_id")
    p_fetch.add_argument("--notify-new", action="store_true", help="Wyślij webhooki wychodzące")

    p_watch = sub.add_parser("watch", help="Bieżący monitoring przyrostowy z since_id")
    _add_common_flags(p_watch)
    _add_pipeline_flags(p_watch)
    p_watch.add_argument("--interval", type=int, default=300, help="Interwał odpytywania (s)")
    p_watch.add_argument("--per-poll-max", type=int, default=50, help="Maks. postów na pojedynczy cykl")

    args = ap.parse_args()
    if args.cmd == "accounts":
        cmd_accounts(args)
    elif args.cmd == "fetch":
        cmd_fetch(args)
    elif args.cmd == "watch":
        cmd_watch(args)


if __name__ == "__main__":
    main()
