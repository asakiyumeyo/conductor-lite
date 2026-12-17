"""Isolated loopback integration tests for the portable monitor."""

import http.client
import json
import os
import secrets
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from socketserver import TCPServer
from unittest.mock import patch

from conductor_lite import hub


def snapshot(**changes):
    data = {
        "site": "desk",
        "backend": "local",
        "slots": 2,
        "paused": False,
        "hold": "none",
        "free_mb": 123,
        "sampled": time.time(),
        "counts": {
            "queued": 0,
            "submitting": 0,
            "pending": 0,
            "running": 1,
            "succeeded": 0,
            "failed": 0,
            "unknown": 0,
        },
        "recent": [{"id": "job_1", "state": "running", "native": "123"}],
    }
    data.update(changes)
    return data


class HubTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.token = self.root / ".lite" / "token"
        self.token.parent.mkdir()
        self.key = secrets.token_hex(32)
        self.token.write_text(self.key + "\n")
        self.auth = {"Authorization": "Bearer " + self.key}
        self.html = "<title>测试</title>"
        self.start()

    def listen(self, server):
        thread = threading.Thread(
            target=server.serve_forever, args=(0.01,), daemon=True
        )
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        return server.server_address[1]

    def start(self):
        self.server = hub._Hub(self.root, 0, 90, self.html)
        self.port = self.listen(self.server)
        self.url = f"http://127.0.0.1:{self.port}"

    def request(
        self, method="GET", path="/api/sites", body=None, headers=None, extra=()
    ):
        with closing(
            http.client.HTTPConnection("127.0.0.1", self.port, timeout=4)
        ) as conn:
            conn.putrequest(method, path)
            fields = self.auth.copy() if headers is None else headers.copy()
            if body is not None:
                fields.setdefault("Content-Length", str(len(body)))
                fields.setdefault("Content-Type", "application/json")
            for name, value in [*fields.items(), *extra]:
                conn.putheader(name, value)
            conn.endheaders(body)
            with conn.getresponse() as response:
                return response.status, response.headers, response.read()

    def report(self, data, **kwargs):
        body = data if isinstance(data, bytes) else json.dumps(data).encode()
        return self.request("POST", "/api/report", body, **kwargs)[0]

    def sites(self):
        code, headers, body = self.request()
        self.assertEqual(code, 200)
        self.assertEqual(headers.get_content_type(), "application/json")
        self.assertNotIn(self.key.encode(), body)
        return json.loads(body)

    def test_public_home_and_authenticated_read_only_api(self):
        self.assertEqual(self.server.server_address, ("127.0.0.1", self.port))
        code, headers, page = self.request(path="/", headers={})
        self.assertEqual((code, page.decode()), (200, self.html))
        self.assertEqual(headers["Cache-Control"], "no-store")
        self.assertIsNone(headers["Access-Control-Allow-Origin"])
        policy = headers["Content-Security-Policy"].split("; ")
        for rule in (
            "default-src 'none'",
            "script-src 'unsafe-inline'",
            "style-src 'unsafe-inline'",
            "connect-src 'self'",
        ):
            self.assertIn(rule, policy)
        for headers in (
            {},
            {"Authorization": "Bearer wrong"},
            {"Authorization": self.key},
        ):
            self.assertEqual(self.request(headers=headers)[0], 401)
            self.assertEqual(self.report(snapshot(), headers=headers), 401)
        self.assertEqual(self.request(extra=self.auth.items())[0], 401)
        self.assertEqual(self.request(path="/api/sites?token=bad")[0], 404)
        self.assertEqual(self.request("POST", "/api/pause", b"{}")[0], 404)
        self.assertEqual(self.request("POST", "/api/sites", b"{}")[0], 404)
        self.assertEqual(self.sites()["sites"], [])

    def test_key_rotation_and_invalid_key_fail_closed(self):
        self.token.write_text(secrets.token_hex(32))
        self.assertEqual(self.request()[0], 401)
        hub.push(self.root, self.url, snapshot())
        self.token.write_text("weak")
        self.assertEqual(self.request()[0], 503)
        with self.assertRaises(ValueError):
            hub.push(self.root, self.url, snapshot())
        with self.assertRaises(ValueError):
            hub._Hub(self.root, 0, 90, self.html)
        self.token.unlink()
        self.assertEqual(self.request()[0], 503)

    def test_push_persistence_and_no_proxy(self):
        data = snapshot()
        with patch.dict(
            os.environ,
            {"http_proxy": "http://127.0.0.1:0", "no_proxy": "", "NO_PROXY": ""},
        ):
            hub.push(self.root, f"http://localhost:{self.port}/", data)
        hub.push(self.root, self.url, snapshot(site="batch", backend="slurm"))
        self.server.shutdown()
        self.server.server_close()
        self.start()
        result = self.sites()
        self.assertEqual(set(result), {"now", "stale_after", "sites"})
        self.assertEqual(result["stale_after"], 90)
        self.assertEqual([s["site"] for s in result["sites"]], ["batch", "desk"])
        current = result["sites"][1]
        self.assertFalse(current.pop("stale"))
        self.assertLessEqual(current.pop("received"), result["now"])
        self.assertEqual(current, data)
        self.assertFalse((self.token.parent / "queue.db").exists())
        self.assertEqual(self.report(data), 409)

    def test_clock_skew_delayed_and_replayed_samples(self):
        now = time.time()
        with patch.object(hub, "time", wraps=time) as clock:
            clock.time.return_value = now
            for delta in (-121, 31):
                self.assertEqual(self.report(snapshot(sampled=now + delta)), 400)
            self.assertEqual(self.report(snapshot(sampled=now + 15)), 204)
            self.assertEqual(self.report(snapshot(site="slow", sampled=now - 25)), 204)
            self.assertEqual(
                self.report(snapshot(site="delay", sampled=now - 100)), 204
            )
            clock.time.return_value += 25
            for delta in (14, 15):
                self.assertEqual(
                    self.report(snapshot(sampled=now + delta, paused=True)), 409
                )
            delay, desk, slow = self.sites()["sites"]
            self.assertTrue(delay["stale"])
            self.assertFalse(slow["stale"])
            self.assertFalse(desk["paused"])
            self.assertEqual(desk["received"], now)
            clock.time.return_value = now + 91
            self.assertTrue(all(s["stale"] for s in self.sites()["sites"]))
            self.assertEqual(self.report(snapshot(sampled=now + 91)), 204)
            self.assertFalse(self.sites()["sites"][1]["stale"])

    def test_simultaneous_writes_keep_latest(self):
        now = time.time()
        samples = [snapshot(sampled=now - i, free_mb=i) for i in (4, 0, 1, 3, 2)]
        with ThreadPoolExecutor(max_workers=5) as pool:
            results = list(pool.map(self.report, samples))
        self.assertEqual(results[1], 204)
        self.assertLessEqual(set(results), {204, 409})
        self.assertEqual([s["free_mb"] for s in self.sites()["sites"]], [0])

    def test_strict_schema_both_directions(self):
        counts = snapshot()["counts"]
        job = snapshot()["recent"][0]
        invalid = [
            [],
            {},
            snapshot(site="../bad"),
            snapshot(backend="other"),
            snapshot(error="detail"),
            snapshot(sampled=True),
            snapshot(sampled=float("nan")),
            snapshot(sampled=float("inf")),
            snapshot(counts={}),
            snapshot(counts=dict(counts, pending=True)),
            snapshot(counts=dict(counts, extra=1)),
            snapshot(counts=dict(counts, queued=-1)),
            snapshot(slots=0),
            snapshot(slots=1025),
            snapshot(free_mb=1.5),
            snapshot(paused=1),
            snapshot(hold="message"),
            snapshot(recent=[dict(job, argv=[])]),
            snapshot(recent=[dict(job, state=[])]),
            snapshot(recent=[dict(job, id="<bad>")]),
            snapshot(recent=[dict(job, native="text")]),
            snapshot(recent=[job, job]),
            snapshot(recent=[dict(job, id=str(i)) for i in range(13)]),
        ]
        for i, data in enumerate(invalid):
            with self.subTest(case=i):
                with self.assertRaises(ValueError):
                    hub.push(self.root, self.url, data)
                self.assertEqual(self.report(data), 400)
        self.assertEqual(self.sites()["sites"], [])

    def test_twelve_recent_jobs_and_utf8_content_type(self):
        jobs = [{"id": f"q-{n}", "state": "queued", "native": ""} for n in range(12)]
        counts = dict(snapshot()["counts"], queued=len(jobs), running=0)
        data = snapshot(recent=jobs, counts=counts)
        headers = {**self.auth, "Content-Type": "application/json; charset=UTF-8"}
        self.assertEqual(self.report(data, headers=headers), 204)
        self.assertEqual(self.sites()["sites"][0]["recent"], jobs)

    def test_json_and_request_framing(self):
        body = json.dumps(snapshot()).encode()
        for raw in (
            b"\xff",
            b"{",
            b"[" * 2000 + b"]" * 2000,
            body.replace(b'"running": 1', b'"running": 0, "running": 1'),
        ):
            self.assertEqual(self.report(raw), 400)
        self.assertEqual(self.request("POST", "/api/report")[0], 411)
        self.assertEqual(
            self.report(body, headers={**self.auth, "Content-Type": "text/plain"}), 415
        )
        for extra in [
            ("Content-Length", str(len(body))),
            ("Transfer-Encoding", "chunked"),
            ("Content-Encoding", "gzip"),
        ]:
            self.assertEqual(self.report(body, extra=[extra]), 400)
        self.assertEqual(
            self.report(b"", headers={**self.auth, "Content-Length": "20000"}), 413
        )
        self.assertEqual(self.sites()["sites"], [])

    def test_rate_and_site_limits(self):
        with (
            patch.object(hub, "time", wraps=time) as clock,
            patch.object(hub, "_MAX_SITES", 1),
        ):
            clock.monotonic.return_value = 0
            self.server.reports = hub._Rate(2)
            now = time.time()
            self.assertEqual(self.report(snapshot(sampled=now - 2)), 204)
            self.assertEqual(self.report(snapshot(sampled=now - 1)), 204)
            self.assertEqual(self.report(snapshot(sampled=now)), 429)
            clock.monotonic.return_value = 1
            self.assertEqual(self.report(snapshot(site="second")), 429)
            self.assertEqual(self.report(snapshot()), 204)
            self.server.requests = hub._Rate(1)
            self.assertEqual(self.request(headers={})[0], 401)
            self.assertEqual(self.request(headers={})[0], 429)

    def test_origin_only(self):
        for url in (self.url, "https://hub.example", "https://[::1]:443/"):
            self.assertIsNone(hub.validate_url(url))
        for url in (
            "",
            "file:///bad",
            "http://localhost",
            "http://hub.example:80",
            "http://127.1:88",
            "http://localhost.example:80",
            "http://localhost:0",
            "https://hub.example:65536",
            "https://user@hub.example",
            "https://bad..name",
            "https://[::1]bad",
            "https://hub.example/p",
            "https://hub.example?",
            "https://hub.example#",
            " https://hub.example",
            "https://hub.example\n",
            "https://hub.example\\bad",
            "https://%00",
            "https://hub.example:",
        ):
            with self.subTest(url=url), self.assertRaises(ValueError):
                hub.validate_url(url)

    def test_push_never_follows_redirects(self):
        requests = []

        class Redirect(BaseHTTPRequestHandler):
            def do_POST(handler):
                requests.append(handler.path)
                handler.rfile.read(int(handler.headers["Content-Length"]))
                handler.send_response(307)
                handler.send_header("Location", self.url + "/api/report")
                handler.end_headers()

            def log_message(handler, *args):
                pass

        port = self.listen(TCPServer(("127.0.0.1", 0), Redirect))
        with self.assertRaisesRegex(RuntimeError, "307"):
            hub.push(self.root, f"http://127.0.0.1:{port}", snapshot())
        self.assertEqual(requests, ["/api/report"])
        self.assertEqual(self.sites()["sites"], [])


if __name__ == "__main__":
    unittest.main()
