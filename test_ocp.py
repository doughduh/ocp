#!/usr/bin/env python3
"""Tests for ocp."""
from __future__ import annotations

import http.client
import io
import json
import os
import socket
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

import ocp

TOKEN = "test-token-0123456789abcdef"
RELAY_TOKEN = "relay-token-0123456789"


class UpstreamHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: object) -> None:
        pass

    def _handle(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        request = {
            "method": self.command,
            "path": self.path,
            "headers": {key.lower(): value for key, value in self.headers.items()},
            "body": body,
        }
        self.server.requests.append(request)
        try:
            self.server.respond(self, request)
        except (BrokenPipeError, ConnectionResetError):
            pass

    do_GET = do_HEAD = do_POST = do_PUT = do_PATCH = do_DELETE = do_OPTIONS = _handle


class MockUpstream(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, respond):
        self.respond = respond
        self.requests: list[dict] = []
        super().__init__(("127.0.0.1", 0), UpstreamHandler)


def reply(status: int = 200, body: bytes = b'{"ok":true}', headers: dict[str, str] | None = None):
    def respond(handler: UpstreamHandler, request: dict) -> None:
        handler.send_response(status)
        for key, value in (headers or {"Content-Type": "application/json"}).items():
            handler.send_header(key, value)
        if status not in (204, 304) and handler.command != "HEAD":
            handler.send_header("Content-Length", str(len(body)))
        handler.end_headers()
        if status not in (204, 304) and handler.command != "HEAD":
            handler.wfile.write(body)
    return respond


class OcpTestCase(unittest.TestCase):
    ocp_server: ocp.OcpServer
    upstream: MockUpstream

    def serve_mock(self, respond) -> MockUpstream:
        server = MockUpstream(respond)
        threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
        ).start()
        self.addCleanup(lambda s=server: (s.shutdown(), s.server_close()))
        return server

    def serve_ocp(self, config: ocp.Config) -> ocp.OcpServer:
        server = ocp.OcpServer(("127.0.0.1", 0), config)
        threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
        ).start()
        self.addCleanup(lambda s=server: (s.shutdown(), s.server_close()))
        return server

    def start(
        self,
        respond,
        *,
        timeout: float = 5.0,
        client_timeout: float = ocp.DEFAULT_CLIENT_TIMEOUT,
        max_body: int = ocp.DEFAULT_MAX_BODY,
        max_connections: int = ocp.DEFAULT_MAX_CONNECTIONS,
        relays: tuple[str, ...] = (),
        relay_token: str | None = None,
        no_local: bool = False,
    ) -> None:
        self.upstream = self.serve_mock(respond)
        self.start_ocp(
            timeout=timeout,
            client_timeout=client_timeout,
            max_body=max_body,
            max_connections=max_connections,
            relays=relays,
            relay_token=relay_token,
            no_local=no_local,
        )

    def start_ocp(
        self,
        *,
        timeout: float = 5.0,
        client_timeout: float = ocp.DEFAULT_CLIENT_TIMEOUT,
        max_body: int = ocp.DEFAULT_MAX_BODY,
        max_connections: int = ocp.DEFAULT_MAX_CONNECTIONS,
        token: str = TOKEN,
        relays: tuple[str, ...] = (),
        relay_token: str | None = None,
        no_local: bool = False,
    ) -> None:
        port = self.upstream.server_address[1]
        config = ocp.Config(
            upstream=f"http://127.0.0.1:{port}/inference/openai/v1/",
            token=token,
            timeout=timeout,
            client_timeout=client_timeout,
            max_body=max_body,
            max_connections=max_connections,
            quiet=True,
            relays=relays,
            relay_token=relay_token,
            no_local=no_local,
        )
        self.ocp_server = self.serve_ocp(config)

    def request(
        self,
        method: str,
        path: str,
        *,
        headers: dict[str, str] | None = None,
        body: bytes | None = None,
        token: str | None = TOKEN,
    ) -> tuple[int, dict[str, str], bytes]:
        host, port = self.ocp_server.server_address[:2]
        connection = http.client.HTTPConnection(host, port, timeout=5)
        all_headers = dict(headers or {})
        if token is not None:
            all_headers.setdefault("Authorization", f"Bearer {token}")
        connection.request(method, path, body=body, headers=all_headers)
        response = connection.getresponse()
        data = response.read()
        result = (
            response.status,
            {key.lower(): value for key, value in response.getheaders()},
            data,
        )
        connection.close()
        return result

    def test_health_is_public_and_get_head_only(self) -> None:
        self.start(reply())
        status, headers, body = self.request("GET", "/health", token=None)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"ok": True})
        self.assertIn("no-store", headers["cache-control"])
        self.assertEqual(headers["server"], "ocp")

        status, _, body = self.request("GET", "/health")
        self.assertEqual(status, 200)
        health = json.loads(body)
        self.assertTrue(health["ok"])
        self.assertEqual(health["lanes"], [{"name": "local", "cooldown": 0.0, "reason": ""}])

        status, headers, body = self.request("HEAD", "/health", token=None)
        self.assertEqual(status, 200)
        self.assertEqual(body, b"")

        status, headers, body = self.request("POST", "/health", token=None, body=b"{}")
        self.assertEqual(status, 405)
        self.assertEqual(headers["allow"], "GET, HEAD")
        self.assertIn("error", json.loads(body))

    def test_unknown_path_is_404(self) -> None:
        self.start(reply())
        status, _, body = self.request("GET", "/v2/models", token=None)
        self.assertEqual(status, 404)
        self.assertEqual(json.loads(body)["error"]["type"], "not_found_error")
        self.assertEqual(self.upstream.requests, [])

    def test_authentication_is_required_for_v1(self) -> None:
        self.start(reply())
        status, headers, body = self.request("GET", "/v1/models", token=None)
        self.assertEqual(status, 401)
        self.assertEqual(headers["www-authenticate"], "Bearer")
        self.assertEqual(json.loads(body)["error"]["type"], "authentication_error")

        status, _, _ = self.request("GET", "/v1/models", token="wrong-token-0123456789")
        self.assertEqual(status, 401)

        status, _, _ = self.request(
            "GET",
            "/v1/models",
            token=None,
            headers={"Authorization": f"Basic {TOKEN}"},
        )
        self.assertEqual(status, 401)
        self.assertEqual(self.upstream.requests, [])

    def test_error_response_after_body_does_not_reset_connection(self) -> None:
        self.start(reply())
        status, _, body = self.request(
            "POST",
            "/v1/chat/completions",
            token="wrong-token-0123456789",
            body=b"x" * 1000,
        )
        self.assertEqual(status, 401)
        self.assertEqual(json.loads(body)["error"]["type"], "authentication_error")

    def test_x_ocp_token_auth_accepted(self) -> None:
        self.start(reply(200, b'{"data":[]}'))
        status, _, body = self.request(
            "GET",
            "/v1/models",
            token=None,
            headers={"X-OCP-Token": TOKEN},
        )
        self.assertEqual(status, 200)
        self.assertEqual(body, b'{"data":[]}')
        self.assertNotIn("x-ocp-token", self.upstream.requests[-1]["headers"])

    def test_forwards_get_path_query_and_sanitizes_headers(self) -> None:
        self.start(reply(200, b'{"data":[]}'))
        status, headers, body = self.request(
            "GET",
            "/v1/models?limit=5",
            headers={
                "Authorization": f"Bearer {TOKEN}",
                "X-Api-Key": "upstream-secret",
                "CF-Connecting-IP": "203.0.113.9",
                "X-Forwarded-For": "203.0.113.9",
                "X-Real-IP": "203.0.113.9",
                "Forwarded": "for=203.0.113.9",
                "Via": "1.1 proxy",
                "X-Original-URL": "/admin",
                "X-Rewrite-URL": "/admin",
                "X-HTTP-Method-Override": "DELETE",
                "X-Custom": "keep-me",
                "Connection": "X-Hop",
                "X-Hop": "drop-me",
                "Expect": "100-continue",
            },
        )
        self.assertEqual(status, 200)
        self.assertEqual(body, b'{"data":[]}')
        self.assertEqual(headers["content-type"], "application/json")
        self.assertNotIn("server", headers)

        request = self.upstream.requests[-1]
        self.assertEqual(request["method"], "GET")
        self.assertEqual(request["path"], "/inference/openai/v1/models?limit=5")
        up_headers = request["headers"]
        self.assertNotIn("authorization", up_headers)
        self.assertNotIn("x-api-key", up_headers)
        self.assertNotIn("cf-connecting-ip", up_headers)
        self.assertNotIn("x-forwarded-for", up_headers)
        self.assertNotIn("x-real-ip", up_headers)
        self.assertNotIn("forwarded", up_headers)
        self.assertNotIn("via", up_headers)
        self.assertNotIn("x-original-url", up_headers)
        self.assertNotIn("x-rewrite-url", up_headers)
        self.assertNotIn("x-http-method-override", up_headers)
        self.assertNotIn("x-hop", up_headers)
        self.assertNotIn("expect", up_headers)
        self.assertEqual(up_headers["x-custom"], "keep-me")
        self.assertEqual(up_headers["connection"], "close")
        self.assertEqual(up_headers["host"], f"127.0.0.1:{self.upstream.server_address[1]}")

    def test_forwards_post_body(self) -> None:
        def respond(handler: UpstreamHandler, request: dict) -> None:
            reply(200, json.dumps({"echo": request["body"].decode()}).encode())(handler, request)

        self.start(respond)
        payload = b'{"model":"big-pickle","messages":[]}'
        status, headers, body = self.request(
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=payload,
        )
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"echo": payload.decode()})
        request = self.upstream.requests[-1]
        self.assertEqual(request["method"], "POST")
        self.assertEqual(request["path"], "/inference/openai/v1/chat/completions")
        self.assertEqual(request["body"], payload)
        self.assertEqual(request["headers"]["content-type"], "application/json")
        self.assertEqual(request["headers"]["content-length"], str(len(payload)))

    def test_preserves_429_and_retry_after(self) -> None:
        error = b'{"type":"error","error":{"type":"FreeUsageLimitError"}}'
        self.start(reply(429, error, {"Content-Type": "application/json", "Retry-After": "42"}))
        status, headers, body = self.request("POST", "/v1/chat/completions", body=b"{}")
        self.assertEqual(status, 429)
        self.assertEqual(headers["retry-after"], "42")
        self.assertEqual(body, error)

    def test_429_without_retry_after_uses_default(self) -> None:
        error = b'{"type":"error","error":{"type":"FreeUsageLimitError"}}'
        self.start(reply(429, error, {"Content-Type": "application/json"}))
        status, headers, body = self.request("POST", "/v1/chat/completions", body=b"{}")
        self.assertEqual(status, 429)
        self.assertEqual(headers["retry-after"], str(int(ocp.DEFAULT_RATE_COOLDOWN)))
        self.assertEqual(body, error)

    def test_streams_chunked_response(self) -> None:
        release = threading.Event()
        self.addCleanup(release.set)

        def respond(handler: UpstreamHandler, request: dict) -> None:
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Transfer-Encoding", "chunked")
            handler.end_headers()
            handler.wfile.write(b"5\r\nhello\r\n")
            handler.wfile.flush()
            release.wait(5)
            handler.wfile.write(b"6\r\n world\r\n0\r\n\r\n")
            handler.wfile.flush()

        self.start(respond)
        host, port = self.ocp_server.server_address[:2]
        connection = http.client.HTTPConnection(host, port, timeout=2)
        self.addCleanup(connection.close)
        connection.request(
            "POST",
            "/v1/chat/completions",
            body=b"{}",
            headers={"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"},
        )
        response = connection.getresponse()
        self.assertEqual(response.status, 200)
        self.assertEqual(response.getheader("transfer-encoding"), "chunked")
        first = response.read1(65536)
        self.assertEqual(first, b"hello")
        release.set()
        rest = response.read()
        self.assertEqual(rest, b" world")

    def test_reframes_chunked_response_with_stale_content_length(self) -> None:
        def respond(handler: UpstreamHandler, request: dict) -> None:
            handler.send_response(200)
            handler.send_header("Content-Type", "text/plain")
            handler.send_header("Content-Length", "999")
            handler.send_header("Transfer-Encoding", "chunked")
            handler.end_headers()
            handler.wfile.write(b"5\r\nhello\r\n0\r\n\r\n")
            handler.wfile.flush()

        self.start(respond)
        status, headers, body = self.request("GET", "/v1/models")
        self.assertEqual(status, 200)
        self.assertEqual(body, b"hello")
        self.assertEqual(headers["transfer-encoding"], "chunked")
        self.assertNotIn("content-length", headers)

    def test_passes_head_without_body(self) -> None:
        def respond(handler: UpstreamHandler, request: dict) -> None:
            handler.send_response(200)
            handler.send_header("Content-Length", "5")
            handler.send_header("X-Test", "yes")
            handler.end_headers()

        self.start(respond)
        status, headers, body = self.request("HEAD", "/v1/models")
        self.assertEqual(status, 200)
        self.assertEqual(headers["content-length"], "5")
        self.assertEqual(headers["x-test"], "yes")
        self.assertEqual(body, b"")

    def test_strips_content_length_from_204(self) -> None:
        def respond(handler: UpstreamHandler, request: dict) -> None:
            handler.send_response(204)
            handler.send_header("Content-Length", "0")
            handler.send_header("X-Test", "yes")
            handler.end_headers()

        self.start(respond)
        status, headers, body = self.request("DELETE", "/v1/files/1")
        self.assertEqual(status, 204)
        self.assertEqual(body, b"")
        self.assertEqual(headers["x-test"], "yes")
        self.assertNotIn("content-length", headers)

    def test_accepts_chunked_request_body(self) -> None:
        self.start(reply(200, b'{"ok":true}'))
        host, port = self.ocp_server.server_address[:2]
        raw = (
            f"POST /v1/chat/completions HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            f"Authorization: Bearer {TOKEN}\r\n"
            "Content-Type: application/json\r\n"
            "Transfer-Encoding: chunked\r\n"
            "Connection: close\r\n\r\n"
            "5\r\nhello\r\n"
            "6\r\n world\r\n"
            "0\r\n\r\n"
        ).encode()
        with socket.create_connection((host, port), timeout=5) as sock:
            sock.sendall(raw)
            data = b""
            while chunk := sock.recv(65536):
                data += chunk
        self.assertTrue(data.startswith(b"HTTP/1.1 200"))
        self.assertEqual(self.upstream.requests[-1]["body"], b"hello world")

    def test_rejects_oversized_body(self) -> None:
        self.start(reply(), max_body=10)
        status, _, body = self.request("POST", "/v1/chat/completions", body=b"x" * 11)
        self.assertEqual(status, 413)
        self.assertEqual(self.upstream.requests, [])
        self.assertIn("too large", json.loads(body)["error"]["message"])

        host, port = self.ocp_server.server_address[:2]
        raw = (
            f"POST /v1/chat/completions HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            f"Authorization: Bearer {TOKEN}\r\n"
            "Transfer-Encoding: chunked\r\n"
            "Connection: close\r\n\r\n"
            "b\r\n01234567890\r\n0\r\n\r\n"
        ).encode()
        with socket.create_connection((host, port), timeout=5) as sock:
            sock.sendall(raw)
            data = b""
            while chunk := sock.recv(65536):
                data += chunk
        self.assertTrue(data.startswith(b"HTTP/1.1 413"))
        self.assertEqual(self.upstream.requests, [])

    def test_rejects_bad_framing(self) -> None:
        self.start(reply())
        host, port = self.ocp_server.server_address[:2]
        for headers in (
            "Content-Length: -1\r\n",
            "Content-Length: +1\r\n",
            "Content-Length: 1_0\r\n",
            "Content-Length: nope\r\n",
            "Content-Length: 3\r\nContent-Length: 3\r\n",
            "Content-Length: 3\r\nTransfer-Encoding: chunked\r\n",
            "Transfer-Encoding: gzip\r\n",
        ):
            raw = (
                f"POST /v1/chat/completions HTTP/1.1\r\n"
                f"Host: {host}:{port}\r\n"
                f"Authorization: Bearer {TOKEN}\r\n"
                f"{headers}"
                "Connection: close\r\n\r\n"
            ).encode()
            with socket.create_connection((host, port), timeout=5) as sock:
                sock.sendall(raw)
                data = b""
                while chunk := sock.recv(65536):
                    data += chunk
            self.assertTrue(data.startswith(b"HTTP/1.1 400"), headers)
        self.assertEqual(self.upstream.requests, [])

    def test_rejects_bad_chunk_sizes(self) -> None:
        self.start(reply())
        host, port = self.ocp_server.server_address[:2]
        for chunk_line in ("+5", "1_0", "0x5", " 5x"):
            raw = (
                f"POST /v1/chat/completions HTTP/1.1\r\n"
                f"Host: {host}:{port}\r\n"
                f"Authorization: Bearer {TOKEN}\r\n"
                "Transfer-Encoding: chunked\r\n"
                "Connection: close\r\n\r\n"
                f"{chunk_line}\r\nhello\r\n0\r\n\r\n"
            ).encode()
            with socket.create_connection((host, port), timeout=5) as sock:
                sock.sendall(raw)
                data = b""
                while chunk := sock.recv(65536):
                    data += chunk
            self.assertTrue(data.startswith(b"HTTP/1.1 400"), chunk_line)
        self.assertEqual(self.upstream.requests, [])

    def test_rejects_unsafe_paths(self) -> None:
        self.start(reply())
        for path in (
            "/v1/..%2fsecret",
            "/v1/%2e%2e/secret",
            "/v1/../secret",
            "/v1/foo\\bar",
            "/v1/%252e%252e%252fsecret",
            "/v1/%00x",
            "/v1/%2fsecret",
            "/v1/foo%20bar",
        ):
            status, _, _ = self.request("GET", path)
            self.assertEqual(status, 400, path)
        self.assertEqual(self.upstream.requests, [])

    def test_client_timeout_closes_slow_connection(self) -> None:
        self.start(reply(), client_timeout=0.2)
        host, port = self.ocp_server.server_address[:2]
        with socket.create_connection((host, port), timeout=5) as sock:
            sock.sendall(b"GET /health HTTP/1.1\r\n")
            sock.settimeout(2)
            started = time.monotonic()
            data = sock.recv(1)
            elapsed = time.monotonic() - started
        self.assertEqual(data, b"")
        self.assertLess(elapsed, 1.5)

    def test_max_connections_returns_503(self) -> None:
        self.start(reply(), max_connections=1, client_timeout=2.0)
        host, port = self.ocp_server.server_address[:2]
        holder = socket.create_connection((host, port), timeout=5)
        self.addCleanup(holder.close)
        holder.sendall(b"GET /health HTTP/1.1\r\n")
        time.sleep(0.1)

        status, _, body = self.request("GET", "/health", token=None)
        self.assertEqual(status, 503)
        self.assertEqual(json.loads(body)["error"]["message"], "too many connections")

    def test_failover_from_rate_limited_local_to_relay(self) -> None:
        relay_mock = self.serve_mock(reply(200, b'{"from":"relay"}'))
        relay_url = f"http://127.0.0.1:{relay_mock.server_address[1]}"

        self.start(
            reply(
                429,
                b'{"error":{"type":"FreeUsageLimitError"}}',
                {"Content-Type": "application/json", "Retry-After": "30"},
            ),
            relays=(relay_url,),
            relay_token=RELAY_TOKEN,
        )

        status, _, body = self.request("POST", "/v1/chat/completions", body=b"{}")
        self.assertEqual(status, 200)
        self.assertEqual(body, b'{"from":"relay"}')
        self.assertEqual(len(self.upstream.requests), 1)
        self.assertEqual(len(relay_mock.requests), 1)
        relay_request = relay_mock.requests[0]
        self.assertEqual(relay_request["path"], "/v1/chat/completions")
        self.assertEqual(relay_request["headers"]["x-ocp-token"], RELAY_TOKEN)
        self.assertNotIn("authorization", relay_request["headers"])

        status, _, body = self.request("GET", "/health")
        lanes = json.loads(body)["lanes"]
        local = next(lane for lane in lanes if lane["name"] == "local")
        self.assertEqual(local["reason"], "rate")
        self.assertGreater(local["cooldown"], 0)

        status, _, body = self.request("POST", "/v1/chat/completions", body=b"{}")
        self.assertEqual(status, 200)
        self.assertEqual(len(self.upstream.requests), 1)
        self.assertEqual(len(relay_mock.requests), 2)

    def test_failover_from_5xx_local_to_relay(self) -> None:
        relay_mock = self.serve_mock(reply(200, b'{"ok":true}'))
        relay_url = f"http://127.0.0.1:{relay_mock.server_address[1]}"

        self.start(
            reply(503, b'{"error":"down"}'),
            relays=(relay_url,),
            relay_token=RELAY_TOKEN,
        )

        status, _, body = self.request("POST", "/v1/chat/completions", body=b"{}")
        self.assertEqual(status, 200)
        self.assertEqual(body, b'{"ok":true}')

        status, _, body = self.request("GET", "/health")
        local = next(lane for lane in json.loads(body)["lanes"] if lane["name"] == "local")
        self.assertEqual(local["reason"], "down")
        self.assertGreater(local["cooldown"], 0)
        self.assertEqual(len(self.upstream.requests), 1)

    def test_round_robin_across_ready_lanes(self) -> None:
        relay_mock = self.serve_mock(reply(200, b'{"from":"relay"}'))
        relay_url = f"http://127.0.0.1:{relay_mock.server_address[1]}"

        self.start(
            reply(200, b'{"from":"local"}'),
            relays=(relay_url,),
            relay_token=RELAY_TOKEN,
        )

        status, _, body = self.request("POST", "/v1/chat/completions", body=b"{}")
        self.assertEqual((status, body), (200, b'{"from":"local"}'))
        status, _, body = self.request("POST", "/v1/chat/completions", body=b"{}")
        self.assertEqual((status, body), (200, b'{"from":"relay"}'))
        self.assertEqual(len(self.upstream.requests), 1)
        self.assertEqual(len(relay_mock.requests), 1)

    def test_no_local_uses_only_relays(self) -> None:
        relay_mock = self.serve_mock(reply(200, b'{"from":"relay"}'))
        relay_url = f"http://127.0.0.1:{relay_mock.server_address[1]}"

        self.start(
            reply(200, b'{"from":"local"}'),
            relays=(relay_url,),
            relay_token=RELAY_TOKEN,
            no_local=True,
        )

        status, _, body = self.request("POST", "/v1/chat/completions", body=b"{}")
        self.assertEqual((status, body), (200, b'{"from":"relay"}'))
        self.assertEqual(self.upstream.requests, [])
        self.assertEqual(len(relay_mock.requests), 1)

        status, _, body = self.request("GET", "/health")
        self.assertEqual(json.loads(body)["lanes"], [{"name": "relay-1", "cooldown": 0.0, "reason": ""}])

    def test_models_respects_cooldowns(self) -> None:
        self.start(
            reply(
                429,
                b'{"error":{"type":"FreeUsageLimitError"}}',
                {"Content-Type": "application/json", "Retry-After": "30"},
            )
        )
        status, headers, _ = self.request("GET", "/v1/models")
        self.assertEqual(status, 429)
        self.assertEqual(headers["retry-after"], "30")

        status, headers, body = self.request("GET", "/v1/models")
        self.assertEqual(status, 429)
        self.assertEqual(json.loads(body)["error"]["message"], "all lanes are cooling down")
        self.assertGreaterEqual(int(headers["retry-after"]), 1)
        self.assertEqual(len(self.upstream.requests), 1)

    def test_all_lanes_cooling_down_returns_429(self) -> None:
        self.start(
            reply(
                429,
                b'{"error":{"type":"FreeUsageLimitError"}}',
                {"Content-Type": "application/json", "Retry-After": "30"},
            )
        )
        status, headers, body = self.request("POST", "/v1/chat/completions", body=b"{}")
        self.assertEqual(status, 429)
        self.assertEqual(headers["retry-after"], "30")
        self.assertEqual(body, b'{"error":{"type":"FreeUsageLimitError"}}')

        status, headers, body = self.request("POST", "/v1/chat/completions", body=b"{}")
        self.assertEqual(status, 429)
        self.assertEqual(json.loads(body)["error"]["message"], "all lanes are cooling down")
        self.assertGreaterEqual(int(headers["retry-after"]), 1)
        self.assertLessEqual(int(headers["retry-after"]), 30)
        self.assertEqual(len(self.upstream.requests), 1)

    def test_all_lanes_down_returns_503(self) -> None:
        self.start(reply(503, b'{"error":"down"}'))
        status, _, body = self.request("POST", "/v1/chat/completions", body=b"{}")
        self.assertEqual(status, 503)
        self.assertEqual(body, b'{"error":"down"}')

        status, headers, body = self.request("POST", "/v1/chat/completions", body=b"{}")
        self.assertEqual(status, 503)
        self.assertEqual(json.loads(body)["error"]["message"], "all lanes are cooling down")
        self.assertGreaterEqual(int(headers["retry-after"]), 1)
        self.assertEqual(len(self.upstream.requests), 1)

    def test_relay_lane_authenticates_and_strips_token(self) -> None:
        remote = self.serve_mock(reply(200, b'{"from":"remote"}'))
        relay_config = ocp.Config(
            upstream=f"http://127.0.0.1:{remote.server_address[1]}/inference/openai/v1",
            token=RELAY_TOKEN,
            quiet=True,
        )
        relay_server = self.serve_ocp(relay_config)
        relay_url = f"http://127.0.0.1:{relay_server.server_address[1]}"

        self.start(
            reply(
                429,
                b'{"error":{"type":"FreeUsageLimitError"}}',
                {"Content-Type": "application/json", "Retry-After": "30"},
            ),
            relays=(relay_url,),
            relay_token=RELAY_TOKEN,
        )

        status, _, body = self.request(
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=b'{"model":"big-pickle"}',
        )
        self.assertEqual(status, 200)
        self.assertEqual(body, b'{"from":"remote"}')
        self.assertEqual(len(remote.requests), 1)
        remote_request = remote.requests[0]
        self.assertEqual(remote_request["path"], "/inference/openai/v1/chat/completions")
        self.assertEqual(remote_request["body"], b'{"model":"big-pickle"}')
        self.assertNotIn("authorization", remote_request["headers"])
        self.assertNotIn("x-ocp-token", remote_request["headers"])

    def test_upstream_timeout_returns_504(self) -> None:
        def respond(handler: UpstreamHandler, request: dict) -> None:
            time.sleep(0.5)
            reply()(handler, request)

        self.start(respond, timeout=0.1)
        status, _, body = self.request("GET", "/v1/models")
        self.assertEqual(status, 504)
        self.assertEqual(json.loads(body)["error"]["type"], "timeout_error")

    def test_upstream_connection_error_returns_502(self) -> None:
        probe = socket.socket()
        probe.bind(("127.0.0.1", 0))
        self.addCleanup(probe.close)
        port = probe.getsockname()[1]
        config = ocp.Config(
            upstream=f"http://127.0.0.1:{port}/v1",
            token=TOKEN,
            timeout=1.0,
            quiet=True,
        )
        self.ocp_server = self.serve_ocp(config)
        status, _, body = self.request("GET", "/v1/models")
        self.assertEqual(status, 502)
        self.assertEqual(json.loads(body)["error"]["type"], "upstream_error")


class HandlerParsingTestCase(unittest.TestCase):
    def test_rejects_oversized_chunked_trailers(self) -> None:
        handler = object.__new__(ocp.OcpHandler)
        handler.rfile = io.BytesIO(
            b"0\r\n" + (b"X-Trailer: " + b"a" * 100 + b"\r\n") * 100 + b"\r\n"
        )
        with self.assertRaises(ocp.RequestError) as ctx:
            handler._read_chunked(1024)
        self.assertEqual(ctx.exception.status, 400)
        self.assertEqual(ctx.exception.message, "chunked trailers too large")

    def test_log_safe_escapes_control_characters(self) -> None:
        self.assertEqual(ocp.OcpHandler._log_safe("/v1/\x1b[31m"), "/v1/\\x1b[31m")


class ConfigTestCase(unittest.TestCase):
    def test_parse_upstream(self) -> None:
        self.assertEqual(
            ocp.parse_upstream("https://opencode.ai/inference/openai/v1/"),
            ocp.Endpoint("https", "opencode.ai", 443, "/inference/openai/v1"),
        )
        self.assertEqual(
            ocp.parse_upstream("http://127.0.0.1:8787"),
            ocp.Endpoint("http", "127.0.0.1", 8787, ""),
        )
        self.assertEqual(
            ocp.parse_upstream("http://localhost:8787/v1"),
            ocp.Endpoint("http", "localhost", 8787, "/v1"),
        )
        for url in (
            "ftp://example.com/v1",
            "http://example.com/v1",
            "https://user:pass@example.com/v1",
            "https://example.com/v1?x=1",
            "https://example.com/v1#frag",
            "https://example.com:bad/v1",
            "not-a-url",
        ):
            with self.subTest(url=url), self.assertRaises(ValueError):
                ocp.parse_upstream(url)

    def test_relay_api_base(self) -> None:
        self.assertEqual(
            ocp.relay_api_base("https://weak.example"),
            ocp.Endpoint("https", "weak.example", 443, "/v1"),
        )
        self.assertEqual(
            ocp.relay_api_base("http://127.0.0.1:9000/v1/"),
            ocp.Endpoint("http", "127.0.0.1", 9000, "/v1"),
        )
        self.assertEqual(
            ocp.relay_api_base("http://[::1]:9000/v1"),
            ocp.Endpoint("http", "::1", 9000, "/v1"),
        )
        for url in (
            "ftp://weak.example",
            "http://weak.example",
            "https://user:pass@weak.example",
            "https://weak.example/v2",
            "https://weak.example/v1?x=1",
            "https://weak.example/v1#frag",
        ):
            with self.subTest(url=url), self.assertRaises(ValueError):
                ocp.relay_api_base(url)

    def test_config_validation(self) -> None:
        with self.assertRaises(ValueError):
            ocp.Config(token=TOKEN, timeout=0)
        with self.assertRaises(ValueError):
            ocp.Config(token=TOKEN, client_timeout=0)
        with self.assertRaises(ValueError):
            ocp.Config(token=TOKEN, max_body=0)
        with self.assertRaises(ValueError):
            ocp.Config(token=TOKEN, max_connections=0)
        with self.assertRaises(ValueError):
            ocp.Config(token="short")
        with self.assertRaises(ValueError):
            ocp.Config(token="has space 0123456789")
        with self.assertRaises(ValueError):
            ocp.Config(token="non-ascii-\u00e9-0123456789")
        with self.assertRaises(ValueError):
            ocp.Config(token=TOKEN, relays=("https://weak.example",))
        with self.assertRaises(ValueError):
            ocp.Config(token=TOKEN, relays=("https://weak.example",), relay_token="short")
        with self.assertRaises(ValueError):
            ocp.Config(token=TOKEN, no_local=True)
        config = ocp.Config(token=TOKEN)
        self.assertEqual(
            config.upstream_endpoint,
            ocp.Endpoint("https", "opencode.ai", 443, "/inference/openai/v1"),
        )
        config = ocp.Config(
            token=TOKEN,
            relays=("https://weak.example/v1",),
            relay_token=RELAY_TOKEN,
        )
        self.assertEqual(config.relay_endpoints, (ocp.Endpoint("https", "weak.example", 443, "/v1"),))

    def test_retry_after_parsing_and_clamping(self) -> None:
        self.assertEqual(ocp.retry_after({"Retry-After": "42"}), 42.0)
        self.assertEqual(ocp.retry_after({"Retry-After": "999999"}), ocp.MAX_COOLDOWN)
        self.assertEqual(ocp.retry_after({"Retry-After": "0"}), 1.0)
        self.assertEqual(
            ocp.retry_after({"Retry-After": "not a date"}),
            ocp.DEFAULT_RATE_COOLDOWN,
        )
        target = time.time() + 30
        date_header = time.strftime("%a, %d %b %Y %H:%M:%S -0000", time.gmtime(target))
        self.assertAlmostEqual(
            ocp.retry_after({"Retry-After": date_header}), 30.0, delta=2.0
        )

    def test_parse_args_flags(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=True):
            args = ocp.parse_args(["--host", "0.0.0.0", "--port", "9000", "--quiet"])
            self.assertEqual(args.host, "0.0.0.0")
            self.assertEqual(args.port, 9000)
            self.assertTrue(args.quiet)
            self.assertEqual(args.upstream, ocp.DEFAULT_UPSTREAM)
            self.assertEqual(args.client_timeout, ocp.DEFAULT_CLIENT_TIMEOUT)
            self.assertEqual(args.max_connections, ocp.DEFAULT_MAX_CONNECTIONS)

            args = ocp.parse_args([
                "--relay", "https://one.example",
                "--relay", "https://two.example/v1",
                "--relay-token", RELAY_TOKEN,
                "--client-timeout", "5",
                "--max-connections", "16",
                "--no-local",
            ])
            self.assertEqual(args.relay, ["https://one.example", "https://two.example/v1"])
            self.assertEqual(args.relay_token, RELAY_TOKEN)
            self.assertEqual(args.client_timeout, 5.0)
            self.assertEqual(args.max_connections, 16)
            self.assertTrue(args.no_local)

    def test_parse_args_env(self) -> None:
        env = {
            "OCP_HOST": "0.0.0.0",
            "OCP_PORT": "9999",
            "OCP_UPSTREAM": "https://example.com/v1",
            "OCP_TOKEN": TOKEN,
            "OCP_RELAY_TOKEN": RELAY_TOKEN,
            "OCP_TIMEOUT": "12",
            "OCP_CLIENT_TIMEOUT": "7",
            "OCP_MAX_BODY": "1234",
            "OCP_MAX_CONNECTIONS": "9",
        }
        with mock.patch.dict(os.environ, env, clear=True):
            args = ocp.parse_args([])
            self.assertEqual(args.host, "0.0.0.0")
            self.assertEqual(args.port, 9999)
            self.assertEqual(args.upstream, "https://example.com/v1")
            self.assertEqual(args.token, TOKEN)
            self.assertEqual(args.relay_token, RELAY_TOKEN)
            self.assertEqual(args.timeout, 12.0)
            self.assertEqual(args.client_timeout, 7.0)
            self.assertEqual(args.max_body, 1234)
            self.assertEqual(args.max_connections, 9)


if __name__ == "__main__":
    unittest.main()
