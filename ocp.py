#!/usr/bin/env python3
"""ocp - tiny authenticated OpenCode free-tier relay and quota pool.

Run on the machine whose egress IP should own the free quota, or run one
coordinator that forwards across local + remote `--relay` lanes and cools down
rate-limited sources automatically. Point OpenCode's `opencode` provider at
this relay with `settings.baseURL` = `https://<host>/v1` and
`settings.apiKey` = the bearer token.
"""
from __future__ import annotations

import argparse
import hmac
import http.client
import ipaddress
import json
import os
import re
import secrets
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import timezone
from email.utils import parsedate_to_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

__version__ = "0.1.0"
DEFAULT_UPSTREAM = "https://opencode.ai/inference/openai/v1"
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8787
DEFAULT_TIMEOUT = 600.0
DEFAULT_CLIENT_TIMEOUT = 30.0
DEFAULT_MAX_BODY = 32 * 1024 * 1024
DEFAULT_MAX_CONNECTIONS = 128
MAX_ERROR_BODY = 1024 * 1024
MAX_TRAILER_BYTES = 8192
MAX_DRAIN_BODY = 64 * 1024
DRAIN_TIMEOUT = 1.0
MIN_TOKEN_LENGTH = 16
DOWN_COOLDOWN = 15.0
DEFAULT_RATE_COOLDOWN = 60.0
MAX_COOLDOWN = 15 * 60.0

HOP_BY_HOP = frozenset({
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
})
DROP_REQUEST_HEADERS = frozenset({
    "host",
    "content-length",
    "expect",
    "authorization",
    "x-ocp-token",
    "x-api-key",
    "api-key",
    "cookie",
    "forwarded",
    "via",
    "x-real-ip",
    "true-client-ip",
    "cdn-loop",
    "x-original-url",
    "x-rewrite-url",
    "x-http-method-override",
})
DROP_REQUEST_PREFIXES = ("cf-", "x-forwarded-")
_SAFE_PATH_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789/._~-"
)
_HEX_BYTES = re.compile(rb"[0-9A-Fa-f]+")


class RequestError(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.message = message


@dataclass(frozen=True)
class Endpoint:
    scheme: str
    host: str
    port: int
    base_path: str


def _is_loopback(hostname: str) -> bool:
    if hostname.rstrip(".").lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(hostname).is_loopback
    except ValueError:
        return False


def _parse_http_url(url: str) -> tuple[str, str, str, int, str]:
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError(f"invalid URL: {url!r}")
    if parts.scheme == "http" and not _is_loopback(parts.hostname):
        raise ValueError(f"http is only allowed for loopback URLs: {url!r}")
    if parts.username is not None or parts.password is not None:
        raise ValueError("URL must not include credentials")
    if parts.query or parts.fragment:
        raise ValueError("URL must not include a query or fragment")
    try:
        port = parts.port
    except ValueError:
        raise ValueError(f"invalid port in {url!r}") from None
    if port is None:
        port = 443 if parts.scheme == "https" else 80
    return parts.scheme, parts.hostname, parts.path, port, url


def parse_upstream(url: str) -> Endpoint:
    scheme, hostname, path, port, _ = _parse_http_url(url)
    base_path = path.rstrip("/")
    if base_path and not base_path.startswith("/"):
        base_path = "/" + base_path
    return Endpoint(scheme, hostname, port, base_path)


def relay_api_base(url: str) -> Endpoint:
    scheme, hostname, path, port, original = _parse_http_url(url)
    if path.rstrip("/") not in ("", "/v1"):
        raise ValueError(f"relay {original!r} must be an origin, optionally ending in /v1")
    return Endpoint(scheme, hostname, port, "/v1")


def validate_token(label: str, token: str) -> None:
    if len(token) < MIN_TOKEN_LENGTH:
        raise ValueError(f"{label} must be at least {MIN_TOKEN_LENGTH} characters")
    if any(ord(ch) < 0x21 or ord(ch) > 0x7E for ch in token):
        raise ValueError(f"{label} must be printable ASCII without spaces")


@dataclass(frozen=True)
class Config:
    upstream: str = DEFAULT_UPSTREAM
    token: str = ""
    timeout: float = DEFAULT_TIMEOUT
    client_timeout: float = DEFAULT_CLIENT_TIMEOUT
    max_body: int = DEFAULT_MAX_BODY
    max_connections: int = DEFAULT_MAX_CONNECTIONS
    quiet: bool = False
    relays: tuple[str, ...] = ()
    relay_token: str | None = None
    no_local: bool = False
    upstream_endpoint: Endpoint = field(init=False)
    relay_endpoints: tuple[Endpoint, ...] = field(init=False)

    def __post_init__(self) -> None:
        if self.timeout <= 0:
            raise ValueError("timeout must be greater than 0")
        if self.client_timeout <= 0:
            raise ValueError("client-timeout must be greater than 0")
        if self.max_body <= 0:
            raise ValueError("max-body must be greater than 0")
        if self.max_connections <= 0:
            raise ValueError("max-connections must be greater than 0")
        validate_token("token", self.token)
        if self.relay_token is not None:
            validate_token("relay token", self.relay_token)
        if self.relays and self.relay_token is None:
            raise ValueError("relay token is required when relays are configured")
        if self.no_local and not self.relays:
            raise ValueError("at least one --relay is required with --no-local")
        object.__setattr__(self, "upstream_endpoint", parse_upstream(self.upstream))
        object.__setattr__(
            self,
            "relay_endpoints",
            tuple(relay_api_base(url) for url in self.relays),
        )


def clamp_cooldown(seconds: float) -> float:
    return min(MAX_COOLDOWN, max(1.0, seconds))


def retry_after(headers) -> float:
    raw = headers.get("Retry-After") if headers else None
    if not raw:
        return DEFAULT_RATE_COOLDOWN
    try:
        return clamp_cooldown(float(raw))
    except ValueError:
        try:
            parsed = parsedate_to_datetime(raw)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return clamp_cooldown(parsed.timestamp() - time.time())
        except (TypeError, ValueError, OverflowError, OSError):
            return DEFAULT_RATE_COOLDOWN


@dataclass
class Lane:
    name: str
    endpoint: Endpoint
    token: str | None = None
    until: float = 0.0
    reason: str = ""


class Pool:
    def __init__(self, lanes: list[Lane]) -> None:
        if not lanes:
            raise ValueError("at least one lane is required")
        self.lanes = lanes
        self.lock = threading.Lock()
        self.next = 0

    @classmethod
    def from_config(cls, config: Config) -> "Pool":
        lanes = [] if config.no_local else [Lane("local", config.upstream_endpoint)]
        for index, endpoint in enumerate(config.relay_endpoints, 1):
            lanes.append(Lane(f"relay-{index}", endpoint, token=config.relay_token))
        return cls(lanes)

    def candidates(self) -> tuple[list[Lane], int, int]:
        now = time.monotonic()
        with self.lock:
            count = len(self.lanes)
            start = self.next
            self.next = (self.next + 1) % count
            rotated = [self.lanes[(start + i) % count] for i in range(count)]
            ready = [lane for lane in rotated if lane.until <= now]
            if ready:
                return ready, 0, 0
            seconds = max(1, int(min(lane.until for lane in rotated) - now + 0.999))
            status = 429 if all(lane.reason == "rate" for lane in rotated) else 503
            return [], status, seconds

    def cool(self, lane: Lane, reason: str, seconds: float) -> None:
        with self.lock:
            until = time.monotonic() + seconds
            if until >= lane.until:
                lane.reason = reason
                lane.until = until

    def status(self) -> list[dict]:
        now = time.monotonic()
        with self.lock:
            return [
                {
                    "name": lane.name,
                    "cooldown": round(max(0.0, lane.until - now), 1),
                    "reason": lane.reason if lane.until > now else "",
                }
                for lane in self.lanes
            ]


class OcpHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def version_string(self) -> str:
        return "ocp"

    def setup(self) -> None:
        self.timeout = self.server.config.client_timeout
        super().setup()

    def log_message(self, format: str, *args: object) -> None:
        pass

    def do_GET(self) -> None:
        self._handle()

    def do_HEAD(self) -> None:
        self._handle()

    def do_POST(self) -> None:
        self._handle()

    def do_PUT(self) -> None:
        self._handle()

    def do_PATCH(self) -> None:
        self._handle()

    def do_DELETE(self) -> None:
        self._handle()

    def do_OPTIONS(self) -> None:
        self._handle()

    def _reject(
        self,
        started: float,
        cfg: Config,
        status: int,
        payload: dict,
        extra_headers: dict[str, str] | None = None,
        *,
        drain: bool = True,
    ) -> None:
        self.close_connection = True
        if drain:
            try:
                self.connection.settimeout(DRAIN_TIMEOUT)
                self._drain_body(cfg.max_body)
            except OSError:
                pass
        self._json(status, payload, extra_headers=extra_headers)
        self._access(started, status, cfg)

    def _handle(self) -> None:
        started = time.monotonic()
        cfg: Config = self.server.config
        parts = urlsplit(self.path)
        path = parts.path

        if path == "/health":
            if self.command not in ("GET", "HEAD"):
                self._reject(
                    started,
                    cfg,
                    405,
                    {"error": {"type": "invalid_request_error", "message": "method not allowed"}},
                    extra_headers={"Allow": "GET, HEAD"},
                )
                return
            payload: dict = {"ok": True}
            if self._authorized(cfg.token):
                payload["lanes"] = self.server.pool.status()
            self._json(200, payload)
            self._access(started, 200, cfg)
            return

        if not (path == "/v1" or path.startswith("/v1/")):
            self._reject(
                started,
                cfg,
                404,
                {"error": {"type": "not_found_error", "message": "not found"}},
            )
            return

        if not self._authorized(cfg.token):
            self._reject(
                started,
                cfg,
                401,
                {"error": {"type": "authentication_error", "message": "invalid or missing ocp token"}},
                extra_headers={"WWW-Authenticate": "Bearer"},
            )
            return

        if self._unsafe_path(path) or self._unsafe_query(parts.query):
            self._reject(
                started,
                cfg,
                400,
                {"error": {"type": "invalid_request_error", "message": "invalid request path"}},
            )
            return

        try:
            body = self._read_body(cfg.max_body)
        except RequestError as exc:
            self._reject(
                started,
                cfg,
                exc.status,
                {"error": {"type": "invalid_request_error", "message": exc.message}},
                drain=exc.status == 413 and not self.headers.get_all("Transfer-Encoding"),
            )
            return

        status = self._proxy(cfg, path, parts.query, body)
        self._access(started, status, cfg)

    @staticmethod
    def _unsafe_path(path: str) -> bool:
        if ".." in path or "\\" in path:
            return True
        return any(ch not in _SAFE_PATH_CHARS for ch in path)

    @staticmethod
    def _unsafe_query(query: str) -> bool:
        return any(ord(ch) <= 32 or ord(ch) == 127 for ch in query)

    def _authorized(self, token: str) -> bool:
        supplied: list[bytes] = []
        auth = self.headers.get("Authorization", "")
        scheme, _, value = auth.partition(" ")
        if scheme.lower() == "bearer":
            supplied.append(value.encode("utf-8"))
        relay_auth = self.headers.get("X-OCP-Token")
        if relay_auth is not None:
            supplied.append(relay_auth.encode("utf-8"))
        expected = token.encode("utf-8")
        return any(hmac.compare_digest(candidate, expected) for candidate in supplied)

    def _drain_body(self, max_body: int) -> None:
        transfer_values = self.headers.get_all("Transfer-Encoding") or []
        length_values = self.headers.get_all("Content-Length") or []
        if transfer_values and length_values:
            return
        if transfer_values:
            encodings = [
                part.strip().lower()
                for value in transfer_values
                for part in value.split(",")
                if part.strip()
            ]
            if encodings == ["chunked"]:
                try:
                    self._read_chunked(min(max_body, MAX_DRAIN_BODY))
                except RequestError:
                    pass
            return
        if len(length_values) != 1:
            return
        raw_length = length_values[0].strip()
        if not raw_length.isascii() or not raw_length.isdigit():
            return
        length = int(raw_length)
        if 0 < length <= min(max_body, MAX_DRAIN_BODY):
            self.rfile.read(length)

    def _read_body(self, max_body: int) -> bytes | None:
        transfer_values = self.headers.get_all("Transfer-Encoding") or []
        length_values = self.headers.get_all("Content-Length") or []
        if transfer_values and length_values:
            raise RequestError(400, "conflicting Transfer-Encoding and Content-Length")
        if transfer_values:
            encodings = [
                part.strip().lower()
                for value in transfer_values
                for part in value.split(",")
                if part.strip()
            ]
            if encodings != ["chunked"]:
                raise RequestError(400, "unsupported Transfer-Encoding")
            return self._read_chunked(max_body)
        if not length_values:
            return None
        if len(length_values) > 1:
            raise RequestError(400, "multiple Content-Length headers")
        raw_length = length_values[0].strip()
        if not raw_length.isascii() or not raw_length.isdigit():
            raise RequestError(400, "invalid Content-Length")
        length = int(raw_length)
        if length > max_body:
            raise RequestError(413, f"request body too large (max {max_body} bytes)")
        data = self.rfile.read(length)
        if len(data) != length:
            raise RequestError(400, "truncated request body")
        return data

    def _read_chunked(self, max_body: int) -> bytes:
        parts: list[bytes] = []
        total = 0
        while True:
            line = self.rfile.readline(65537)
            if not line or len(line) > 65536:
                raise RequestError(400, "invalid chunked body")
            size_text = line.split(b";", 1)[0].strip()
            if not size_text or not _HEX_BYTES.fullmatch(size_text):
                raise RequestError(400, "invalid chunk size")
            size = int(size_text, 16)
            if size == 0:
                trailer_bytes = 0
                while True:
                    trailer = self.rfile.readline(65537)
                    if trailer in (b"\r\n", b"\n"):
                        break
                    if not trailer:
                        raise RequestError(400, "truncated chunked body")
                    if len(trailer) > 65536:
                        raise RequestError(400, "invalid chunked trailer")
                    trailer_bytes += len(trailer)
                    if trailer_bytes > MAX_TRAILER_BYTES:
                        raise RequestError(400, "chunked trailers too large")
                return b"".join(parts)
            if total + size > max_body:
                raise RequestError(413, f"request body too large (max {max_body} bytes)")
            chunk = self.rfile.read(size)
            if len(chunk) != size:
                raise RequestError(400, "truncated chunked body")
            if self.rfile.read(2) != b"\r\n":
                raise RequestError(400, "invalid chunk terminator")
            parts.append(chunk)
            total += size

    def _upstream_headers(self) -> dict[str, str]:
        connection_tokens = {
            token.strip().lower()
            for token in self.headers.get("Connection", "").split(",")
            if token.strip()
        }
        headers: dict[str, str] = {}
        for key, value in self.headers.items():
            lower = key.lower()
            if lower in HOP_BY_HOP or lower in connection_tokens:
                continue
            if lower in DROP_REQUEST_HEADERS or lower.startswith(DROP_REQUEST_PREFIXES):
                continue
            headers[key] = value
        headers["Connection"] = "close"
        return headers

    @staticmethod
    def _lane_target(endpoint: Endpoint, path: str, query: str) -> str:
        target = endpoint.base_path + path[3:]
        if not target.startswith("/"):
            target = "/" + target
        if query:
            target += "?" + query
        return target

    @staticmethod
    def _error_body(error_type: str, message: str) -> bytes:
        return json.dumps(
            {"error": {"type": error_type, "message": message}},
            separators=(",", ":"),
        ).encode("utf-8")

    def _proxy(self, cfg: Config, path: str, query: str, body: bytes | None) -> int:
        pool: Pool = self.server.pool
        lanes, wait_status, wait_seconds = pool.candidates()
        if not lanes:
            self._json(
                wait_status,
                {
                    "error": {
                        "type": "rate_limit_error" if wait_status == 429 else "server_error",
                        "message": "all lanes are cooling down",
                    }
                },
                extra_headers={"Retry-After": str(wait_seconds)},
            )
            return wait_status

        headers = self._upstream_headers()
        last: tuple[int, str, list[tuple[str, str]], bytes] | None = None
        last_retry_seconds = 0.0

        for lane in lanes:
            lane_headers = dict(headers)
            if lane.token:
                lane_headers["X-OCP-Token"] = lane.token
            target = self._lane_target(lane.endpoint, path, query)
            connection_class = (
                http.client.HTTPSConnection if lane.endpoint.scheme == "https" else http.client.HTTPConnection
            )
            connection = connection_class(lane.endpoint.host, lane.endpoint.port, timeout=cfg.timeout)
            try:
                try:
                    connection.request(self.command, target, body=body, headers=lane_headers)
                    response = connection.getresponse()
                except TimeoutError:
                    pool.cool(lane, "down", DOWN_COOLDOWN)
                    last = (
                        504,
                        "Gateway Timeout",
                        [("Content-Type", "application/json")],
                        self._error_body("timeout_error", f"upstream timed out after {cfg.timeout:g}s"),
                    )
                    continue
                except (OSError, http.client.HTTPException, ValueError):
                    pool.cool(lane, "down", DOWN_COOLDOWN)
                    last = (
                        502,
                        "Bad Gateway",
                        [("Content-Type", "application/json")],
                        self._error_body("upstream_error", "upstream request failed"),
                    )
                    continue

                status = response.status
                if 200 <= status < 300:
                    return self._relay_response(response)

                raw_headers = response.getheaders()
                rate_seconds = retry_after(response.headers) if status == 429 else 0.0
                try:
                    err_body = response.read(MAX_ERROR_BODY)
                except (OSError, http.client.HTTPException):
                    err_body = b""
                finally:
                    response.close()

                if status == 429:
                    pool.cool(lane, "rate", rate_seconds)
                    last = (status, response.reason, raw_headers, err_body)
                    last_retry_seconds = rate_seconds
                    continue
                if status >= 500:
                    pool.cool(lane, "down", DOWN_COOLDOWN)
                    last = (status, response.reason, raw_headers, err_body)
                    continue
                return self._send_buffered(status, response.reason, raw_headers, err_body)
            finally:
                connection.close()

        assert last is not None
        status, reason, raw_headers, payload = last
        extra = (
            {"Retry-After": str(max(1, int(last_retry_seconds)))}
            if status == 429
            else None
        )
        return self._send_buffered(status, reason, raw_headers, payload, extra)

    def _relay_response(self, response: http.client.HTTPResponse) -> int:
        status = response.status
        is_head = self.command == "HEAD"
        no_body = is_head or status in (204, 304) or 100 <= status < 200
        raw_headers = response.getheaders()
        connection_tokens: set[str] = set()
        for key, value in raw_headers:
            if key.lower() == "connection":
                connection_tokens.update(
                    token.strip().lower() for token in value.split(",") if token.strip()
                )

        head_length: str | None = None
        if is_head and not (status in (204, 304) or 100 <= status < 200):
            for key, value in raw_headers:
                if key.lower() == "content-length":
                    candidate = value.strip()
                    if candidate.isascii() and candidate.isdigit():
                        head_length = candidate
                    break

        upstream_chunked = response.chunked
        upstream_length = None if upstream_chunked else response.length

        chunked_out = False
        try:
            self.send_response_only(status, response.reason)
            for key, value in raw_headers:
                lower = key.lower()
                if lower in HOP_BY_HOP or lower in connection_tokens:
                    continue
                if lower in ("content-length", "server"):
                    continue
                self.send_header(key, value)

            if is_head:
                if head_length is not None:
                    self.send_header("Content-Length", head_length)
            elif not no_body:
                if upstream_chunked or upstream_length is None:
                    if self.request_version == "HTTP/1.1":
                        self.send_header("Transfer-Encoding", "chunked")
                        chunked_out = True
                    else:
                        self.send_header("Connection", "close")
                        self.close_connection = True
                else:
                    self.send_header("Content-Length", str(upstream_length))
            self.end_headers()
        except (OSError, http.client.HTTPException):
            self.close_connection = True
            return status

        if no_body:
            return status

        try:
            while True:
                chunk = response.read1(65536)
                if not chunk:
                    break
                if chunked_out:
                    self.wfile.write(f"{len(chunk):x}\r\n".encode("ascii"))
                    self.wfile.write(chunk)
                    self.wfile.write(b"\r\n")
                else:
                    self.wfile.write(chunk)
                self.wfile.flush()
            if chunked_out:
                self.wfile.write(b"0\r\n\r\n")
                self.wfile.flush()
        except (OSError, http.client.HTTPException):
            self.close_connection = True
        return status

    def _send_buffered(
        self,
        status: int,
        reason: str,
        raw_headers: list[tuple[str, str]],
        body: bytes,
        extra_headers: dict[str, str] | None = None,
    ) -> int:
        extra = extra_headers or {}
        extra_keys = {key.lower() for key in extra}
        connection_tokens: set[str] = set()
        for key, value in raw_headers:
            if key.lower() == "connection":
                connection_tokens.update(
                    token.strip().lower() for token in value.split(",") if token.strip()
                )
        no_body = self.command == "HEAD" or status in (204, 304) or 100 <= status < 200
        is_informational = 100 <= status < 200 or status in (204, 304)
        try:
            self.send_response_only(status, reason)
            for key, value in raw_headers:
                lower = key.lower()
                if lower in HOP_BY_HOP or lower in connection_tokens:
                    continue
                if lower in ("content-length", "server", "date") or lower in extra_keys:
                    continue
                self.send_header(key, value)
            for key, value in extra.items():
                self.send_header(key, value)
            if not is_informational:
                self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if not no_body and body:
                self.wfile.write(body)
        except (OSError, http.client.HTTPException):
            self.close_connection = True
        return status

    def _json(
        self,
        status: int,
        payload: dict,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            for key, value in (extra_headers or {}).items():
                self.send_header(key, value)
            if self.close_connection:
                self.send_header("Connection", "close")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(data)
        except (OSError, http.client.HTTPException):
            self.close_connection = True

    @staticmethod
    def _log_safe(value: str) -> str:
        return value.encode("unicode_escape").decode("ascii")

    def _access(self, started: float, status: int, cfg: Config) -> None:
        if cfg.quiet:
            return
        elapsed = time.monotonic() - started
        path = self._log_safe(urlsplit(self.path).path)
        command = self._log_safe(self.command)
        sys.stderr.write(
            f"{time.strftime('%Y-%m-%dT%H:%M:%S')} {self.client_address[0]} "
            f"{command} {path} -> {status} {elapsed:.2f}s\n"
        )
        sys.stderr.flush()


class OcpServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128

    def __init__(self, address: tuple[str, int], config: Config) -> None:
        self.config = config
        self.pool = Pool.from_config(config)
        self._slots = threading.BoundedSemaphore(config.max_connections)
        super().__init__(address, OcpHandler)

    def process_request(self, request, client_address) -> None:
        if not self._slots.acquire(blocking=False):
            body = b'{"error":{"type":"server_error","message":"too many connections"}}'
            response = (
                b"HTTP/1.1 503 Service Unavailable\r\n"
                b"Content-Type: application/json\r\n"
                b"Content-Length: " + str(len(body)).encode("ascii") + b"\r\n"
                b"Connection: close\r\n\r\n" + body
            )
            try:
                request.sendall(response)
            except OSError:
                pass
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except Exception:
            self._slots.release()
            raise

    def process_request_thread(self, request, client_address) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._slots.release()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Tiny authenticated OpenCode free-tier relay and per-IP quota pool.",
    )
    parser.add_argument("--host", default=os.environ.get("OCP_HOST", DEFAULT_HOST),
                        help=f"listen address (default: {DEFAULT_HOST}; env OCP_HOST)")
    parser.add_argument("--port", type=int, default=os.environ.get("OCP_PORT", str(DEFAULT_PORT)),
                        help=f"listen port (default: {DEFAULT_PORT}; env OCP_PORT)")
    parser.add_argument("--upstream", default=os.environ.get("OCP_UPSTREAM", DEFAULT_UPSTREAM),
                        help=f"upstream API base (default: {DEFAULT_UPSTREAM}; env OCP_UPSTREAM)")
    parser.add_argument("--token", default=os.environ.get("OCP_TOKEN", ""),
                        help="bearer token required by clients; generated if unset (env OCP_TOKEN)")
    parser.add_argument("--relay", action="append", default=[], metavar="URL",
                        help="remote ocp relay URL to add as a quota lane (repeatable)")
    parser.add_argument("--relay-token", default=os.environ.get("OCP_RELAY_TOKEN") or None,
                        help="token used to authenticate to --relay lanes (env OCP_RELAY_TOKEN)")
    parser.add_argument("--no-local", action="store_true",
                        help="do not add this machine's upstream IP as a lane; use only --relay lanes")
    parser.add_argument("--timeout", type=float, default=os.environ.get("OCP_TIMEOUT", str(DEFAULT_TIMEOUT)),
                        help=f"upstream socket timeout in seconds (default: {DEFAULT_TIMEOUT:g}; env OCP_TIMEOUT)")
    parser.add_argument("--client-timeout", type=float,
                        default=os.environ.get("OCP_CLIENT_TIMEOUT", str(DEFAULT_CLIENT_TIMEOUT)),
                        help=f"client socket timeout in seconds (default: {DEFAULT_CLIENT_TIMEOUT:g}; env OCP_CLIENT_TIMEOUT)")
    parser.add_argument("--max-body", type=int,
                        default=os.environ.get("OCP_MAX_BODY", str(DEFAULT_MAX_BODY)),
                        help=f"maximum request body in bytes (default: {DEFAULT_MAX_BODY}; env OCP_MAX_BODY)")
    parser.add_argument("--max-connections", type=int,
                        default=os.environ.get("OCP_MAX_CONNECTIONS", str(DEFAULT_MAX_CONNECTIONS)),
                        help=f"maximum concurrent connections (default: {DEFAULT_MAX_CONNECTIONS}; env OCP_MAX_CONNECTIONS)")
    parser.add_argument("--quiet", action="store_true", help="do not log requests")
    parser.add_argument("--version", action="version", version=f"ocp {__version__}")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    generated = not args.token
    token = secrets.token_urlsafe(32) if generated else args.token
    try:
        config = Config(
            upstream=args.upstream,
            token=token,
            timeout=args.timeout,
            client_timeout=args.client_timeout,
            max_body=args.max_body,
            max_connections=args.max_connections,
            quiet=args.quiet,
            relays=tuple(args.relay),
            relay_token=args.relay_token,
            no_local=args.no_local,
        )
        server = OcpServer((args.host, args.port), config)
    except (ValueError, OSError) as exc:
        print(f"ocp: {exc}", file=sys.stderr)
        return 2

    host, port = server.server_address[:2]
    shown_host = f"[{host}]" if ":" in str(host) else host
    if generated:
        print(f"ocp: OCP_TOKEN not set; generated token: {config.token}", file=sys.stderr, flush=True)
    if not config.quiet:
        if config.no_local:
            targets = f"{len(config.relays)} relay(s) (no local lane)"
        elif config.relays:
            targets = f"{config.upstream} + {len(config.relays)} relay(s)"
        else:
            targets = config.upstream
        print(
            f"ocp {__version__} listening on http://{shown_host}:{port} -> {targets} (token required)",
            file=sys.stderr,
            flush=True,
        )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
