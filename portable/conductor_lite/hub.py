"""Read-only dashboard and authenticated snapshot exchange for Conductor Lite."""

import hmac
import http.client
import ipaddress
import json
import re
import sqlite3
import threading
import time
from collections import deque
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from socketserver import TCPServer

_LOOPBACK = "127.0.0.1"
_MAX_BODY = 16 * 1024
_MAX_SITES = 256
_SKEW = 30  # seconds of clock error allowed at the reporting site
_TIMEOUT = 3
_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,47}")
_STATES = {
    "queued",
    "submitting",
    "pending",
    "running",
    "succeeded",
    "failed",
    "unknown",
}
_FIELDS = {
    "site",
    "backend",
    "counts",
    "slots",
    "paused",
    "hold",
    "free_mb",
    "sampled",
    "recent",
}
_HOLDS = ("disk", "probe", "unknown", "paused", "full", "offline", "none", "resource")
_CSP = (
    "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; "
    "connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
)


def _origin(url: str) -> tuple[str, str, int]:
    # Parse exactly the grammar we will pass to http.client. No userinfo,
    # escaping, URL cleanup, relative paths, queries or fragments.
    match = isinstance(url, str) and re.fullmatch(
        r"(https?)://(\[[A-Fa-f0-9:.]{2,45}\]|[A-Za-z0-9.-]{1,253})(?::([0-9]{1,5}))?/?",
        url,
    )
    if not match:
        raise ValueError("expected a hub origin")
    scheme, host, port = match.groups()
    host = host.lower()
    if scheme == "http":
        if host not in (_LOOPBACK, "localhost") or not port:
            raise ValueError("HTTP requires a loopback origin with an explicit port")
        host = _LOOPBACK  # never resolve localhost through DNS for plaintext
    elif host.startswith("["):
        host = str(ipaddress.IPv6Address(host[1:-1]))
    elif re.fullmatch(r"[0-9.]+", host):
        host = str(ipaddress.IPv4Address(host))
    elif not all(
        re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
        for label in host.split(".")
    ):
        raise ValueError("invalid hub hostname")
    number = int(port or 443)
    if not 1 <= number <= 65535:
        raise ValueError("invalid hub port")
    return scheme, host, number


def validate_url(url: str) -> None:
    """Validate a configured origin without connecting or resolving a name."""
    _origin(url)


def _token(directory: Path) -> bytes:
    with (directory / ".lite" / "token").open("rb") as stream:
        raw = stream.read(4099)
    if not re.fullmatch(rb"[!-~]{32,4096}(?:\r?\n)?", raw):
        raise ValueError("invalid hub key")
    return raw.rstrip(b"\r\n")


def _integer(value, minimum=0):
    return type(value) is int and minimum <= value <= 2**53 - 1


def _identifier(value):
    return type(value) is str and _ID.fullmatch(value)


def _validate(data: dict) -> None:
    if type(data) is not dict or data.keys() - {"host"} != _FIELDS:
        raise ValueError("invalid snapshot fields")
    host = data.get("host")
    if host is not None and (
        data["backend"] != "local"
        or type(host) is not dict
        or host.keys() != {"cpu", "ram"}
        or not all(type(v) in (int, float) and 0 <= v <= 100 for v in host.values())
    ):
        raise ValueError("invalid host measurements")
    counts, sampled, recent = data["counts"], data["sampled"], data["recent"]
    if not (
        _identifier(data["site"])
        and data["backend"] in ("local", "slurm")
        and type(counts) is dict
        and counts.keys() == _STATES
        and all(_integer(n) for n in counts.values())
        and _integer(data["slots"], 1)
        and data["slots"] <= 1024
        and type(data["paused"]) is bool
        and data["hold"] in _HOLDS
        and _integer(data["free_mb"])
        and type(sampled) in (int, float)
        and 0 < sampled < 2**53
        and type(recent) is list
        and len(recent) <= 12
    ):
        raise ValueError("invalid snapshot values")
    seen = set()
    for job in recent:
        if not (
            type(job) is dict
            and job.keys() == {"id", "state", "native"}
            and _identifier(job["id"])
            and job["id"] not in seen
            and type(job["state"]) is str
            and job["state"] in _STATES
            and type(job["native"]) is str
            and re.fullmatch(r"[0-9]{0,32}", job["native"])
        ):
            raise ValueError("invalid recent job")
        seen.add(job["id"])


def _unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate JSON member")
    return obj


def _encode(data) -> bytes:
    return json.dumps(data, separators=(",", ":"), allow_nan=False).encode("ascii")


def push(directory: Path, url: str, snapshot: dict) -> None:
    """Send one validated report directly. Never follow redirects or use proxies."""
    scheme, host, port = _origin(url)
    _validate(snapshot)
    body = _encode(snapshot)
    if len(body) > _MAX_BODY:
        raise ValueError("snapshot too large")
    headers = {
        "Authorization": "Bearer " + _token(directory).decode("ascii"),
        "Content-Type": "application/json",
    }
    client = (
        http.client.HTTPSConnection if scheme == "https" else http.client.HTTPConnection
    )
    try:
        with closing(client(host, port, timeout=_TIMEOUT)) as conn:
            conn.request("POST", "/api/report", body, headers)
            with conn.getresponse() as response:
                if not 200 <= response.status < 300:
                    raise RuntimeError(f"hub rejected report (HTTP {response.status})")
    except (OSError, http.client.HTTPException):
        raise RuntimeError("hub connection failed") from None


class _Store:
    """Use short transactions and a separate connection for each operation."""

    def __init__(self, directory, stale):
        self.path = directory / ".lite" / "hub.db"
        self.stale = stale
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS snapshots (
                site TEXT PRIMARY KEY, sampled REAL NOT NULL,
                received REAL NOT NULL, payload TEXT NOT NULL)""")

    def report(self, data):
        with closing(sqlite3.connect(self.path, timeout=1)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            now = time.time()
            sampled = data["sampled"]
            if not -_SKEW <= now - sampled <= self.stale + _SKEW:
                return 400
            previous = db.execute(
                "SELECT sampled FROM snapshots WHERE site=?", (data["site"],)
            ).fetchone()
            # Replays must never renew the receipt time, even after a restart.
            if previous:
                if sampled <= previous[0]:
                    return 409
            elif (
                db.execute("SELECT count(*) FROM snapshots").fetchone()[0] >= _MAX_SITES
            ):
                return 429
            db.execute(
                "INSERT OR REPLACE INTO snapshots VALUES (?, ?, ?, ?)",
                (data["site"], sampled, now, _encode(data).decode("ascii")),
            )
            return 204

    def sites(self):
        with closing(sqlite3.connect(self.path, timeout=1)) as db:
            rows = db.execute(
                "SELECT payload, received FROM snapshots ORDER BY site"
            ).fetchall()
        now = time.time()
        sites = []
        for payload, received in rows:
            data = json.loads(payload)
            # A fast site cannot extend freshness. Allow a slow clock up to
            # the skew budget, but count any additional transport delay.
            age = max(now - received, now - data["sampled"] - _SKEW)
            data.update(
                received=received, stale=age > self.stale or received > now + _SKEW
            )
            sites.append(data)
        return {"sites": sites, "stale_after": self.stale, "now": now}


class _Rate:
    """Sliding one-second window shared across the loopback listener."""

    def __init__(self, limit):
        self.limit = limit
        self.lock = threading.Lock()
        self.times = deque()

    def allow(self):
        with self.lock:
            now = time.monotonic()
            while self.times and self.times[0] <= now - 1:
                self.times.popleft()
            if len(self.times) >= self.limit:
                return False
            self.times.append(now)
            return True


class _Handler(BaseHTTPRequestHandler):
    timeout = _TIMEOUT
    server_version = "ConductorLite"
    sys_version = ""

    def handle(self):
        try:
            super().handle()
        except ConnectionError:
            # A disconnected peer cannot receive an error response.
            pass

    def log_message(self, *args):
        # Request targets and malformed headers may contain credentials.
        pass

    def _reply(self, status, body=b"", content_type="application/json"):
        self.close_connection = True
        self.send_response(status)
        self.send_header("Connection", "close")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Security-Policy", _CSP)
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        if status == 401:
            self.send_header("WWW-Authenticate", "Bearer")
        if status == 429:
            self.send_header("Retry-After", "1")
        if status != 204:
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def send_error(self, code, message=None, explain=None):
        self._reply(code)

    def _authorized(self):
        values = self.headers.get_all("Authorization", [])
        if len(values) != 1:
            return False
        scheme, _, key = values[0].partition(" ")
        if scheme.lower() != "bearer" or not key.isascii():
            return False
        try:
            expected = _token(self.server.directory)
        except OSError:
            raise ValueError("hub key unavailable") from None
        return hmac.compare_digest(key.encode("ascii"), expected)

    def _report(self):
        if "Transfer-Encoding" in self.headers or "Content-Encoding" in self.headers:
            return 400
        lengths = self.headers.get_all("Content-Length", [])
        if not lengths:
            return 411
        if len(lengths) != 1 or not re.fullmatch(r"[0-9]{1,10}", lengths[0]):
            return 400
        length = int(lengths[0])
        if length > _MAX_BODY:
            return 413
        types = self.headers.get_all("Content-Type", [])
        if len(types) != 1 or not re.fullmatch(
            r'application/json(?:[ \t]*;[ \t]*charset=(?:utf-8|"utf-8"))?',
            types[0],
            re.ASCII | re.IGNORECASE,
        ):
            return 415
        body = self.rfile.read(length)
        if len(body) != length:
            return 400
        try:
            data = json.loads(body.decode("utf-8"), object_pairs_hook=_unique)
            _validate(data)
        except (ValueError, RecursionError):
            return 400
        return self.server.store.report(data)

    def _dispatch(self):
        if not self.server.requests.allow():
            return self._reply(429)
        if self.command == "GET" and self.path == "/":
            return self._reply(200, self.server.html, "text/html; charset=utf-8")
        if (self.command, self.path) not in (
            ("GET", "/api/sites"),
            ("POST", "/api/report"),
        ):
            return self._reply(404)
        try:
            if not self._authorized():
                return self._reply(401)
            if self.command == "GET":
                return self._reply(200, _encode(self.server.store.sites()))
            return self._reply(self._report() if self.server.reports.allow() else 429)
        except (sqlite3.Error, ValueError):
            self._reply(503)

    do_GET = do_POST = _dispatch


class _Hub(ThreadingHTTPServer):
    def server_bind(self):
        # HTTPServer normally performs a reverse DNS lookup during bind.
        TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address

    def __init__(self, directory, port, stale, html):
        if type(port) is not int or not 0 <= port <= 65535 or not _integer(stale, 1):
            raise ValueError("invalid hub port or stale interval")
        _token(directory)
        self.directory = directory
        self.html = html.encode("utf-8")
        self.store = _Store(directory, stale)
        self.requests = _Rate(120)
        self.reports = _Rate(30)
        self.workers = threading.BoundedSemaphore(16)
        super().__init__((_LOOPBACK, port), _Handler)

    def process_request(self, request, client_address):
        if not self.workers.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except Exception:
            self.workers.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.workers.release()


def serve(directory: Path, port: int, stale: int) -> None:
    from .dashboard import HTML

    with _Hub(directory, port, stale, HTML) as server:
        server.serve_forever()
