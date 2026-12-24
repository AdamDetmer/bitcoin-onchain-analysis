"""Testy jednostkowe dla src/events/x_accounts.py, x_webhooks.py i x_scraper.py (oficjalne API X v2)."""
from __future__ import annotations

import json
import os
import tempfile
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
from unittest.mock import MagicMock, patch

import pandas as pd

from src.events.x_accounts import CORE_ACCOUNTS, classify_post, resolve_accounts
from src.events.x_scraper import (
    OfficialXApiClient,
    XPostStore,
    build_search_queries,
    estimate_cost_usd,
    process_batch,
)
from src.events.x_webhooks import WebhookDispatcher, sign_payload


class TestAccountsAndQueryBuilder(unittest.TestCase):
    def test_core_accounts_and_query_chunking(self) -> None:
        handles = {a.handle.lower() for a in CORE_ACCOUNTS}
        expected = {
            "elonmusk", "saylor", "realdonaldtrump", "cz_binance", "brian_armstrong",
            "cathiedwood", "secgov", "federalreserve", "strategy", "blackrock",
            "watcherguru", "tier10k", "deitaone", "whale_alert",
        }
        self.assertTrue(expected.issubset(handles))
        queries = build_search_queries(resolve_accounts(), max_query_len=280)
        self.assertGreaterEqual(len(queries), 2)
        for q in queries:
            self.assertLessEqual(len(q), 280)
            self.assertIn("from:", q)
            self.assertIn("bitcoin", q)

    def test_cost_calculator_and_classifier(self) -> None:
        self.assertAlmostEqual(estimate_cost_usd(200), 1.0, places=6)
        self.assertAlmostEqual(estimate_cost_usd(0), 0.0, places=6)
        c1 = classify_post("Strategy acquired 10,000 BTC for $950M via 8-K", "saylor")
        self.assertTrue(c1["btc_relevant"])
        self.assertIn("treasury_buy", c1["event_tags"])
        self.assertEqual(c1["priority"], "critical")


class TestOfficialXApiV2(unittest.TestCase):
    def test_api_v2_since_id_hard_budget_and_store(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = XPostStore(
                db_path=os.path.join(tmp, "state.sqlite"),
                parquet_path=os.path.join(tmp, "x_posts.parquet"),
                stream_path=os.path.join(tmp, "x_stream.jsonl"),
            )
            client = OfficialXApiClient(bearer_token="test-bearer", store=store, mode="archive")

            page1 = MagicMock(status_code=200)
            page1.json.return_value = {
                "data": [
                    {
                        "id": "2002",
                        "author_id": "u1",
                        "text": "Strategy bought 5,000 BTC",
                        "created_at": "2026-12-16T10:00:00Z",
                        "public_metrics": {"like_count": 500, "retweet_count": 100, "reply_count": 20, "quote_count": 10},
                    },
                    {
                        "id": "2001",
                        "author_id": "u2",
                        "text": "SEC approves spot Bitcoin ETF update",
                        "created_at": "2026-12-16T09:00:00Z",
                        "public_metrics": {"like_count": 200, "retweet_count": 50, "reply_count": 5, "quote_count": 2},
                    },
                ],
                "includes": {"users": [{"id": "u1", "username": "saylor"}, {"id": "u2", "username": "WatcherGuru"}]},
                "meta": {"next_token": "tok_next"},
            }
            page2 = MagicMock(status_code=200)
            page2.json.return_value = {
                "data": [
                    {
                        "id": "2000",
                        "author_id": "u1",
                        "text": "Older post beyond budget",
                        "created_at": "2026-12-15T09:00:00Z",
                        "public_metrics": {},
                    }
                ],
                "includes": {"users": [{"id": "u1", "username": "saylor"}]},
                "meta": {},
            }

            with patch("src.events.x_scraper.requests.get", side_effect=[page1, page2]) as mock_get:
                # Twardy limit max_posts=2 zatrzymuje się po pierwszej stronie bez pobierania page2
                posts, cost = client.fetch_accounts(resolve_accounts(["saylor", "WatcherGuru"]), max_posts=2)
                self.assertEqual(mock_get.call_count, 1)
                self.assertEqual(len(posts), 2)
                self.assertAlmostEqual(cost, 0.01, places=6)

                # Kolejne wywołanie powinno przekazać since_id=2002
                empty_resp = MagicMock(status_code=200)
                empty_resp.json.return_value = {"data": [], "meta": {}}
                with patch("src.events.x_scraper.requests.get", return_value=empty_resp) as mock_get2:
                    client.fetch_accounts(resolve_accounts(["saylor", "WatcherGuru"]), max_posts=10)
                    called_params = mock_get2.call_args.kwargs["params"]
                    self.assertEqual(called_params["since_id"], "2002")

            res = process_batch(posts, store=store, notify=False)
            self.assertEqual(res["new"], 2)
            self.assertEqual(res["btc_relevant"], 2)
            df = pd.read_parquet(store.parquet_path)
            self.assertEqual(len(df), 2)

            # Powtórzenie nie duplikuje
            res2 = process_batch(posts, store=store, notify=False)
            self.assertEqual(res2["new"], 0)


class TestOutgoingWebhooks(unittest.TestCase):
    def test_outgoing_json_webhook_hmac(self) -> None:
        received: list[tuple[bytes, str]] = []

        class SinkReq(BaseHTTPRequestHandler):
            def log_message(self, *args):
                return

            def do_POST(self):
                ln = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(ln)
                received.append((raw, self.headers.get("X-Signature-256", "")))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"ok":true}')

        srv = ThreadingHTTPServer(("127.0.0.1", 0), SinkReq)
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            disp = WebhookDispatcher(urls=[f"http://127.0.0.1:{port}/ingest"], secret="sec", only_btc=True)
            out = disp.send_post({
                "account": "whale_alert",
                "text": "3,000 BTC transferred to Coinbase",
                "btc": True,
                "layer": "wieloryby",
                "priority": "high",
                "time": "2026-12-16T18:00:00",
            })
            self.assertTrue(out[0]["ok"])
            self.assertEqual(len(received), 1)
            raw, sig = received[0]
            self.assertEqual(sig, sign_payload(raw, "sec"))
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
