"""Posty o Bitcoinie z Bluesky (oficjalne API AT Protocol), od 2023 roku.

Wyszukiwarka Bluesky wymaga zalogowania, więc skrypt potrzebuje Twojego konta
i HASŁA APLIKACJI (nie zwykłego hasła). Dane logowania czyta z pliku .env w katalogu
głównym repo (plik jest w .gitignore, więc nie trafi do repozytorium):

    BLUESKY_HANDLE=twoja-nazwa.bsky.social
    BLUESKY_APP_PASSWORD=xxxx-xxxx-xxxx-xxxx

Hasło aplikacji: Bluesky -> Ustawienia -> Prywatność i bezpieczeństwo -> Hasła aplikacji
-> Dodaj. Można je w każdej chwili usunąć i wtedy przestaje działać.

Pobieramy dzień po dniu, cache miesięczny, przerwane pobieranie wznawia się
od brakującego miesiąca.

Uruchomienie z katalogu głównego repo:
    python -m src.text.bluesky
    python -m src.text.bluesky --start 2024-01 --end 2024-01
"""
import argparse
import os
import time
from datetime import date, datetime

import pandas as pd
import requests

PDS = "https://bsky.social/xrpc"
ENV_PATH = ".env"
OUT_DIR = os.path.join("data", "raw", "text", "bluesky")
QUERY = "bitcoin"
PAUSE_S = 0.3


def _read_env() -> dict:
    if not os.path.exists(ENV_PATH):
        raise FileNotFoundError("Brak pliku .env - instrukcja w opisie skryptu (python -m src.text.bluesky --help)")
    env = {}
    with open(ENV_PATH, encoding="utf-8") as f:
        for line in f:
            if "=" in line and not line.strip().startswith("#"):
                key, value = line.split("=", 1)
                env[key.strip()] = value.strip().strip('"').strip("'")
    missing = [k for k in ("BLUESKY_HANDLE", "BLUESKY_APP_PASSWORD") if not env.get(k)]
    if missing:
        raise KeyError(f"W .env brakuje: {', '.join(missing)}")
    return env


class Session:
    def __init__(self):
        env = _read_env()
        self.handle, self.password = env["BLUESKY_HANDLE"].lstrip("@"), env["BLUESKY_APP_PASSWORD"]
        if "." not in self.handle:                 # sama nazwa -> pełny handle
            self.handle += ".bsky.social"
        self.token = None
        self.login()

    def login(self) -> None:
        resp = requests.post(f"{PDS}/com.atproto.server.createSession",
                             json={"identifier": self.handle, "password": self.password}, timeout=60)
        if resp.status_code == 401:
            raise PermissionError("Bluesky odrzucił logowanie - sprawdź nazwę i hasło aplikacji w .env")
        resp.raise_for_status()
        self.token = resp.json()["accessJwt"]

    def get(self, method: str, params: dict) -> dict:
        for attempt in range(1, 8):
            try:
                resp = requests.get(f"{PDS}/{method}", params=params, timeout=60,
                                    headers={"Authorization": f"Bearer {self.token}"})
            except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
                time.sleep(30 * attempt)
                continue
            if resp.status_code in (400, 401) and "ExpiredToken" in resp.text:
                self.login()                       # token ważny ok. 2 h
                continue
            if resp.status_code == 429 or resp.status_code >= 500:
                reset = resp.headers.get("ratelimit-reset")
                wait = max(5, int(reset) - int(time.time())) if reset else 30 * attempt
                time.sleep(min(wait, 300))
                continue
            resp.raise_for_status()
            time.sleep(PAUSE_S)
            return resp.json()
        raise RuntimeError(f"Bluesky: nie udało się wykonać {method}")


def fetch_day(s: Session, day: pd.Timestamp) -> list[dict]:
    params = {"q": QUERY, "sort": "latest", "limit": 100,
              "since": f"{day:%Y-%m-%d}T00:00:00Z", "until": f"{day + pd.Timedelta(days=1):%Y-%m-%d}T00:00:00Z"}
    rows, cursor = [], None
    while True:
        if cursor:
            params["cursor"] = cursor
        res = s.get("app.bsky.feed.searchPosts", params)
        for p in res.get("posts", []):
            rec = p.get("record", {})
            rows.append({
                "uri": p["uri"], "created": rec.get("createdAt"), "author": p.get("author", {}).get("handle"),
                "text": rec.get("text", ""), "langs": ",".join(rec.get("langs") or []),
                "likes": p.get("likeCount"), "reposts": p.get("repostCount"), "replies": p.get("replyCount"),
            })
        cursor = res.get("cursor")
        if not cursor or not res.get("posts"):
            return rows


def fetch_bluesky(start: str, end: str) -> None:
    os.makedirs(OUT_DIR, exist_ok=True)
    s = Session()
    current = pd.Period(date.today(), freq="M")
    for month in pd.period_range(start, end, freq="M"):
        path = os.path.join(OUT_DIR, f"{month}.parquet")
        if os.path.exists(path) and month < current:
            continue
        rows = []
        for day in pd.date_range(month.start_time, min(month.end_time, pd.Timestamp.today()).normalize(), freq="D"):
            rows.extend(fetch_day(s, day))
        df = pd.DataFrame(rows, columns=["uri", "created", "author", "text", "langs", "likes", "reposts", "replies"])
        df["created"] = parse_created(df["created"], df["uri"])
        df = df.drop_duplicates("uri")
        df.to_parquet(path, index=False)
        print(f"Bluesky {month}: {len(df)} postów")


_TID_ALPHABET = "234567abcdefghijklmnopqrstuvwxyz"


def tid_time(uri: str) -> pd.Timestamp:
    """Czas utworzenia rekordu z identyfikatora TID w adresie posta (at://.../app.bsky.feed.post/<TID>):
    13 znaków base32, pierwsze 53 bity = mikrosekundy od 1970-01-01 UTC."""
    try:
        rkey = str(uri).rsplit("/", 1)[-1]
        v = 0
        for ch in rkey:
            v = v * 32 + _TID_ALPHABET.index(ch)
        return pd.Timestamp(v >> 10, unit="us")
    except (ValueError, OverflowError):
        return pd.NaT


def parse_created(created: pd.Series, uri: pd.Series) -> pd.Series:
    """createdAt w różnych wariantach ISO 8601 (Z / +00:00, różna liczba cyfr ułamka). Bez format="ISO8601"
    pandas ustalał format z pierwszego wpisu i ok. 28% dat zamieniał na NaT; braki uzupełniamy z TID."""
    t = pd.to_datetime(created, errors="coerce", utc=True, format="ISO8601").dt.tz_localize(None)
    miss = t.isna()
    if miss.any():
        t[miss] = uri[miss].map(tid_time)
    return t


def repair_dates() -> None:
    """Jednorazowa naprawa zapisanych plików: brakujące daty z TID w adresie posta."""
    import glob
    for f in sorted(glob.glob(os.path.join(OUT_DIR, "*.parquet"))):
        df = pd.read_parquet(f)
        miss = df["created"].isna()
        if miss.any():
            df.loc[miss, "created"] = df.loc[miss, "uri"].map(tid_time)
            df.to_parquet(f, index=False)
            print(f"{os.path.basename(f)}: uzupełniono {miss.sum()} dat, nadal brak {df['created'].isna().sum()}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Bluesky: posty o Bitcoinie (wymaga .env z hasłem aplikacji)")
    parser.add_argument("--start", default="2023-02", help="pierwszy miesiąc, RRRR-MM")
    parser.add_argument("--end", default=f"{datetime.now():%Y-%m}", help="ostatni miesiąc, RRRR-MM")
    args = parser.parse_args()
    fetch_bluesky(args.start, args.end)


if __name__ == "__main__":
    main()
