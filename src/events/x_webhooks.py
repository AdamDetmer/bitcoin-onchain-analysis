"""Powiadomienia wychodzące (webhooki) o nowych wpisach z oficjalnego API X v2.

Obsługuje wysyłkę do jednego lub wielu odbiorników (WebhookDispatcher):
  - Discord (discord.com/api/webhooks/...): czytelny embed z warstwą rynku, tagami i sentymentem,
  - Telegram (telegram://<BOT_TOKEN>@<CHAT_ID>): powiadomienie przez Bot API,
  - dowolny własny endpoint HTTP JSON: podpis HMAC-SHA256 w nagłówku X-Signature-256
    (opcjonalnie przez zmienną X_WEBHOOK_SECRET).
"""
from __future__ import annotations

import hashlib
import hmac
import json
import re
import time
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

import requests

_TELEGRAM_RE = re.compile(r"^telegram://([^@]+)@(.+)$")
_PRIORITY_COLORS = {
    "critical": 0xE74C3C,
    "high": 0xF39C12,
    "normal": 0x3498DB,
}


def sign_payload(raw_body: bytes, secret: str) -> str:
    """Wyznacza podpis HMAC-SHA256 ładunku JSON."""
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def _format_discord(post: dict[str, Any]) -> dict[str, Any]:
    tags = post.get("event_tags") or []
    tags_str = ", ".join(tags) if isinstance(tags, list) else str(tags)
    sentiment = post.get("sentiment")
    sent_str = f"{sentiment:+.3f}" if isinstance(sentiment, (int, float)) else "n/a"
    priority = str(post.get("priority") or "normal")
    fields = [
        {"name": "Warstwa", "value": str(post.get("layer") or "custom"), "inline": True},
        {"name": "BTC", "value": "tak" if post.get("btc") else "nie", "inline": True},
        {"name": "Sentyment", "value": sent_str, "inline": True},
    ]
    if tags_str:
        fields.append({"name": "Tagi", "value": tags_str, "inline": False})
    return {
        "username": "BTC X Monitor",
        "embeds": [{
            "title": f"@{post.get('account', '?')} [{priority.upper()}]",
            "url": post.get("url") or None,
            "description": str(post.get("text") or "")[:3900],
            "color": _PRIORITY_COLORS.get(priority, 0x3498DB),
            "fields": fields,
            "footer": {"text": f"źródło: {post.get('source', 'x_api_v2')} | czas UTC: {post.get('time', '')}"},
        }],
    }


def _format_telegram(chat_id: str, post: dict[str, Any]) -> dict[str, Any]:
    tags = post.get("event_tags") or []
    tags_str = ", ".join(tags) if isinstance(tags, list) else str(tags)
    sentiment = post.get("sentiment")
    sent_str = f" | sent={sentiment:+.2f}" if isinstance(sentiment, (int, float)) else ""
    lines = [
        f"@{post.get('account', '?')} [{post.get('layer', 'x')}{sent_str}]",
        str(post.get("text") or "")[:3200],
    ]
    if tags_str:
        lines.append(f"Tagi: {tags_str}")
    if post.get("url"):
        lines.append(str(post["url"]))
    return {"chat_id": chat_id, "text": "\n".join(lines), "disable_web_page_preview": True}


class WebhookDispatcher:
    """Wysyła nowe wpisy X do jednego lub wielu webhooków (Discord / Telegram / HTTP JSON)."""

    def __init__(
        self,
        urls: list[str] | None = None,
        secret: str | None = None,
        timeout: int = 15,
        only_btc: bool = False,
    ) -> None:
        self.urls = [u.strip() for u in (urls or []) if u and u.strip()]
        self.secret = secret
        self.timeout = timeout
        self.only_btc = only_btc

    def send_post(self, post: dict[str, Any]) -> list[dict[str, Any]]:
        if not self.urls:
            return []
        if self.only_btc and not post.get("btc"):
            return []
        results = []
        for target in self.urls:
            ok, status, err = self._deliver(target, post)
            results.append({"target": _redact_target(target), "ok": ok, "status": status, "error": err})
        return results

    def _deliver(self, target: str, post: dict[str, Any]) -> tuple[bool, int | None, str | None]:
        tg = _TELEGRAM_RE.match(target)
        if tg:
            token, chat_id = tg.groups()
            url = f"https://api.telegram.org/bot{token}/sendMessage"
            payload = _format_telegram(chat_id, post)
        elif "discord.com/api/webhooks/" in target or "discordapp.com/api/webhooks/" in target:
            url = target
            payload = _format_discord(post)
        else:
            url = target
            payload = {
                "event": "x_post",
                "dispatched_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "post": post,
            }

        body = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
        headers = {"Content-Type": "application/json; charset=utf-8", "User-Agent": "bitcoin-onchain-x-monitor/1.0"}
        if self.secret and not tg and "discord.com/api/webhooks/" not in target:
            headers["X-Signature-256"] = sign_payload(body, self.secret)

        last_err: str | None = None
        last_status: int | None = None
        for attempt in range(1, 4):
            try:
                resp = requests.post(url, data=body, headers=headers, timeout=self.timeout)
                last_status = resp.status_code
                if 200 <= resp.status_code < 300:
                    return True, resp.status_code, None
                if resp.status_code == 429 or resp.status_code >= 500:
                    retry_after = resp.headers.get("Retry-After")
                    wait = float(retry_after) if retry_after and retry_after.isdigit() else 1.5 * attempt
                    time.sleep(min(wait, 15.0))
                    last_err = f"HTTP {resp.status_code}: {resp.text[:200]}"
                    continue
                return False, resp.status_code, f"HTTP {resp.status_code}: {resp.text[:200]}"
            except requests.RequestException as exc:
                last_err = f"{type(exc).__name__}: {exc}"
                time.sleep(1.5 * attempt)
        return False, last_status, last_err


def _redact_target(target: str) -> str:
    if target.startswith("telegram://"):
        return "telegram://***"
    parsed = urlparse(target)
    return f"{parsed.scheme}://{parsed.netloc}/..." if parsed.netloc else target[:40]
