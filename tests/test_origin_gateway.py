"""Loopback acceptance tests for :mod:`origin_gateway`.

Every scenario drives real HTTP over loopback TCP.  A small configurable
subclass of :class:`range_origin.RangeHandler` lets a test origin record real
requests, hold a response, truncate a 206 body and then close the connection,
and swap the served version.  Threads are always joined and connections
released in ``addCleanup``.
"""
import threading
import time
import unittest
from http.client import (HTTPConnection, HTTPException, IncompleteRead)

import range_origin
from origin_gateway import OriginGateway
from range_origin import RangeOrigin, select_range
from sparse_reader import read_sparse


def wait_for(predicate, timeout=5):
    end = time.time() + timeout
    while time.time() < end:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


class FaultOrigin:
    """A live origin whose handler can be scripted per real GET request.

    ``plan`` holds actions consumed in arrival order (``"normal"`` when empty):

    * ``"normal"``       -- serve the current version normally;
    * ``"hold"``         -- set ``hold_seen`` then wait for ``release`` before
                            serving the current version;
    * ``"truncate:N"``   -- emit valid 206 headers for the requested single
                            range, write only the first ``N`` body bytes, set
                            ``prefix_sent``, wait for ``release`` and close.

    ``versions`` maps a path to ``(mime, body[, etag])``; the default ETag is
    the strong validator ``"same"``.  Each request is recorded as
    ``(method, path, headers, action)``.
    """
    def __init__(self, versions, range_window=None):
        self.range_window = range_window
        self._lock = threading.Lock()
        self.plan = []
        self.records = []
        self.release = threading.Event()
        self.prefix_sent = threading.Event()
        self.hold_seen = threading.Event()
        self._cond = self._lock
        origin = self

        self._server = RangeOrigin(("127.0.0.1", 0), {}, range_window=range_window)

        class Handler(range_origin.RangeHandler):
            def _respond(handler, send_body):
                if handler.command == "GET":
                    with origin._lock:
                        action = origin.plan.pop(0) if origin.plan else "normal"
                        origin.records.append(
                            (handler.command, handler.path,
                             dict(handler.headers), action))
                else:
                    with origin._lock:
                        origin.records.append(
                            (handler.command, handler.path,
                             dict(handler.headers), "normal"))
                    action = "normal"
                if action == "hold":
                    origin.hold_seen.set()
                    origin.release.wait(timeout=10)
                    super(Handler, handler)._respond(send_body)
                elif action.startswith("truncate"):
                    count = int(action.split(":", 1)[1]) if ":" in action else 1
                    origin._serve_truncated(handler, send_body, count)
                else:
                    super(Handler, handler)._respond(send_body)

        self._server.RequestHandlerClass = Handler
        self._install(versions)
        self._worker = threading.Thread(target=self._server.serve_forever)
        self._worker.start()

    # -- resources and control ---------------------------------------------

    def _install(self, versions):
        resources = {}
        for path, value in versions.items():
            if len(value) == 3:
                mime, body, etag = value
            else:
                mime, body = value
                etag = '"same"'
            resources[path] = (mime, body, etag)
        with self._server._lock:
            self._server.resources = resources

    def set_plan(self, plan):
        with self._lock:
            self.plan = list(plan)
            self.release.clear()
            self.prefix_sent.clear()
            self.hold_seen.clear()

    def clear_records(self):
        with self._lock:
            self.records = []

    def records_for(self, path):
        with self._lock:
            return [r for r in self.records if r[1] == path]

    def gets_for(self, path):
        with self._lock:
            return [r for r in self.records
                    if r[0] == "GET" and r[1] == path]

    def record_request(self, method, path, headers, action="normal"):
        with self._lock:
            self.records.append((method, path, dict(headers), action))

    def _serve_truncated(self, handler, send_body, count):
        with self._server._lock:
            resource = self._server.resources.get(handler.path)
        if resource is None:
            handler._send(404, b"not found\n", send_body)
            return
        mime, body, etag = resource
        try:
            selected = select_range(handler.headers.get("Range"), len(body))
        except ValueError:
            handler._send(400, b"invalid range\n", send_body)
            return
        if selected is None:
            handler._send_unsatisfiable(len(body))
            return
        start, end = selected
        part = body[start:end + 1]
        handler.send_response(206)
        handler.send_header("Content-Type", mime)
        handler.send_header("ETag", etag)
        handler.send_header("Accept-Ranges", "bytes")
        handler.send_header("Content-Range",
                            f"bytes {start}-{end}/{len(body)}")
        handler.send_header("Content-Length", str(len(part)))
        handler.end_headers()
        if send_body and part:
            handler.wfile.write(part[:count])
            handler.wfile.flush()
        self.prefix_sent.set()
        self.release.wait(timeout=10)
        handler.close_connection = True

    @property
    def address(self):
        return self._server.server_address

    def close(self):
        self.release.set()
        self._server.shutdown()
        self._worker.join(timeout=10)
        self._server.server_close()


class GatewayFixture:
    def __init__(self, primary, candidate, checks):
        self.gateway = OriginGateway(("127.0.0.1", 0), primary, candidate, checks)
        self._worker = threading.Thread(target=self.gateway.serve_forever)
        self._worker.start()

    def request(self, path, method="GET", headers=None):
        conn = self.open_connection()
        try:
            conn.request(method, path, headers=headers or {})
            response = conn.getresponse()
            return response.status, response.headers, response.read()
        finally:
            conn.close()

    def open_connection(self):
        return HTTPConnection(*self.gateway.server_address, timeout=10)

    @property
    def url(self):
        host, port = self.gateway.server_address
        return f"http://{host}:{port}"

    def close(self):
        self.gateway.shutdown()
        self._worker.join(timeout=10)
        self.gateway.server_close()


def start_fault_origin(versions, range_window=None):
    return FaultOrigin(versions, range_window=range_window)


def start_gateway(primary, candidate, checks):
    return GatewayFixture(primary, candidate, checks)


def multipart_parts(headers, body):
    content_type = headers["Content-Type"]
    boundary = content_type.split("boundary=", 1)[1].strip().strip('"')
    marker = b"--" + boundary.encode()
    assert body.endswith(marker + b"--\r\n")
    inner = body[:len(body) - len(marker) - 2 - 2]
    parts = []
    for piece in inner.split(marker + b"\r\n"):
        if not piece:
            continue
        head, _, payload = piece.partition(b"\r\n\r\n")
        assert payload.endswith(b"\r\n")
        fields = {}
        for line in head.decode("ascii").split("\r\n"):
            key, _, value = line.partition(":")
            fields[key.strip().lower()] = value.strip()
        parts.append((fields, payload[:-2]))
    return parts


class GatewayScenarioOneTest(unittest.TestCase):
    """Probe failure, retry, then one-shot flip on an already-open connection."""

    CHECK = b"OK!"
    MULTI = b"0123456789"

    def setUp(self):
        self.a = start_fault_origin({"/check": ("text/plain", self.CHECK),
                                     "/multi": ("text/plain", self.MULTI)},
                                    range_window=8)
        self.addCleanup(self.a.close)
        self.b = start_fault_origin({"/check": ("text/plain", self.CHECK),
                                     "/multi": ("text/plain", self.MULTI)},
                                    range_window=8)
        self.addCleanup(self.b.close)
        self.checks = [
            ("/check", '"same"', len(self.CHECK), 0, b"OK!"),
            ("/multi", '"same"', len(self.MULTI), 2, b"2345"),
        ]
        self.gate = start_gateway(self.a.address, self.b.address, self.checks)
        self.addCleanup(self.gate.close)

    def _b_check_gets(self):
        return len(self.b.gets_for("/check"))

    def test_flip_retry_and_connection_selection(self):
        self.b._install({"/check": ("text/plain", b"NO!"),
                         "/multi": ("text/plain", self.MULTI)})
        self.b.set_plan(["hold"])

        conn = self.gate.open_connection()
        self.addCleanup(conn.close)
        conn.request("GET", "/check")
        first = conn.getresponse()
        self.assertEqual((first.status, first.read()), (200, self.CHECK))

        outcome = {}
        promoter = threading.Thread(
            target=lambda: outcome.setdefault(
                "value", self.gate.gateway.promote()))
        promoter.start()
        self.addCleanup(promoter.join, 10)
        self.assertTrue(self.b.hold_seen.wait(timeout=10))
        conn.request("GET", "/check", headers={"Range": "bytes=1-2"})
        during = conn.getresponse()
        self.assertEqual((during.status, during.read()), (206, self.CHECK[1:3]))
        self.b.release.set()
        promoter.join(timeout=10)
        self.assertEqual(outcome["value"], "probe-failed")

        # Restore the probe bytes and retry: this call promotes.
        self.b._install({"/check": ("text/plain", self.CHECK),
                         "/multi": ("text/plain", self.MULTI)})
        self.b.set_plan([])
        a_check_gets = len(self.a.records_for("/check"))
        self.assertEqual(self.gate.gateway.promote(), "promoted")

        # The already-open client connection now selects B for its next request.
        b_before = self._b_check_gets()
        conn.request("GET", "/check")
        after = conn.getresponse()
        self.assertEqual((after.status, after.read()), (200, self.CHECK))
        self.assertEqual(len(self.a.records_for("/check")), a_check_gets)
        self.assertEqual(self._b_check_gets(), b_before + 1)

        # Repeating promote() sends no further probe.
        b_after = self._b_check_gets()
        self.assertEqual(self.gate.gateway.promote(), "already-promoted")
        self.assertEqual(self._b_check_gets(), b_after)

    def test_plain_get_head_multipart_if_range_and_sparse_via_gateway(self):
        self.assertEqual(self.gate.gateway.promote(), "promoted")

        # Plain GET is B's full representation.
        status, headers, body = self.gate.request("/multi")
        self.assertEqual((status, body), (200, self.MULTI))
        self.assertEqual(headers["ETag"], '"same"')
        self.assertEqual(headers["Accept-Ranges"], "bytes")
        self.assertEqual(headers["X-Range-Window"], "8")

        # HEAD mirrors status/headers with no body.
        status, headers, body = self.gate.request("/multi", method="HEAD")
        self.assertEqual((status, body), (200, b""))
        self.assertEqual(int(headers["Content-Length"]), len(self.MULTI))
        self.assertEqual(headers["X-Range-Window"], "8")

        # Multipart passthrough of two non-adjacent members.
        status, headers, body = self.gate.request(
            "/multi", headers={"Range": "bytes=0-1,4-5"})
        self.assertEqual(status, 206)
        self.assertTrue(headers["Content-Type"].startswith(
            "multipart/byteranges"))
        parts = multipart_parts(headers, body)
        self.assertEqual(
            [(f["content-range"], chunk) for f, chunk in parts],
            [("bytes 0-1/10", b"01"), ("bytes 4-5/10", b"45")])

        # A stale If-Range falls back to the full representation.
        status, headers, body = self.gate.request(
            "/multi", headers={"Range": "bytes=0-1", "If-Range": '"stale"'})
        self.assertEqual((status, body), (200, self.MULTI))

        # The existing sparse reader reads B's bytes through the gateway.
        b_head_before = [r for r in self.b.records_for("/multi") if r[0] == "HEAD"]
        parts = read_sparse(self.gate.url, "/multi", [(0, 1), (5, 6)],
                            max_gets=1, budget=7)
        self.assertEqual(parts, [b"01", b"56"])
        b_gets = [r[2].get("Range") for r in self.b.gets_for("/multi")]
        self.assertIn("bytes=0-6", b_gets)
        b_head_after = [r for r in self.b.records_for("/multi") if r[0] == "HEAD"]
        self.assertEqual(len(b_head_after), len(b_head_before) + 1)


class GatewayScenarioTwoTest(unittest.TestCase):
    """Transparent continuation of a pre-promotion GET truncated by A."""

    FULL = b"0123456789AB"  # 12 bytes, ETag "same"
    RANGE = "bytes=4-9"     # L=4 R=9 -> b"456789"

    def setUp(self):
        self.a = start_fault_origin(
            {"/pkg": ("application/octet-stream", self.FULL)})
        self.addCleanup(self.a.close)
        self.b = start_fault_origin(
            {"/pkg": ("application/octet-stream", self.FULL)})
        self.addCleanup(self.b.close)
        self.checks = [("/pkg", '"same"', len(self.FULL), 4, b"456789")]
        self.gate = start_gateway(self.a.address, self.b.address, self.checks)
        self.addCleanup(self.gate.close)

    def _open_download(self):
        conn = self.gate.open_connection()
        self.addCleanup(conn.close)
        holder = {}

        def fetch():
            try:
                conn.request("GET", "/pkg", headers={"Range": self.RANGE})
                response = conn.getresponse()
                holder["value"] = (response.status, response.headers,
                                   response.read())
            except Exception as exc:  # pragma: no cover - diagnostics
                holder["error"] = exc

        worker = threading.Thread(target=fetch)
        worker.start()
        self.addCleanup(worker.join, 10)
        self.assertTrue(wait_for(lambda: len(self.a.gets_for("/pkg")) >= 1))
        self.assertTrue(self.a.prefix_sent.wait(timeout=10))
        return worker, holder

    def test_unpromoted_truncation_fails_without_b_reread(self):
        self.a.set_plan(["truncate:2"])
        worker, holder = self._open_download()
        self.a.release.set()
        worker.join(timeout=10)
        self.assertFalse(worker.is_alive())
        self.assertEqual(len(self.b.gets_for("/pkg")), 0)  # no B re-read
        self.assertEqual(self.gate.gateway.old_status(), "active")
        if "value" in holder:
            status, _headers, body = holder["value"]
            self.assertEqual(status, 502)
            self.assertNotEqual(body, b"456789")

    def test_promotion_during_truncation_splices_from_b(self):
        self.a.set_plan(["truncate:2"])
        worker, holder = self._open_download()

        # Promote while A is still in flight; B passes the probe.
        self.assertEqual(self.gate.gateway.promote(), "promoted")
        self.assertEqual(self.gate.gateway.old_status(), "draining")

        # A fresh request is served from B while A drains.
        status, _headers, body = self.gate.request(
            "/pkg", headers={"Range": "bytes=0-1"})
        self.assertEqual((status, body), (206, b"01"))

        # Hold B's continuation so we can observe A fully drained first.
        self.b.set_plan(["hold"])
        self.a.release.set()
        self.assertTrue(self.b.hold_seen.wait(timeout=10))
        self.assertEqual(self.gate.gateway.old_status(), "drained")
        self.b.release.set()

        worker.join(timeout=10)
        self.assertFalse(worker.is_alive())
        self.assertNotIn("error", holder)
        status, headers, body = holder["value"]
        self.assertEqual(status, 206)
        self.assertEqual(body, b"456789")
        self.assertEqual(headers["Content-Range"], "bytes 4-9/12")
        self.assertEqual(int(headers["Content-Length"]), 6)
        self.assertEqual(headers["ETag"], '"same"')

        continuation = [r for r in self.b.gets_for("/pkg")
                        if r[2].get("If-Range") == '"same"'
                        and r[2].get("Range") == "bytes=6-9"]
        self.assertEqual(len(continuation), 1)
        print(f"scenario2 splice: A prefix=b'45' + B re-read "
              f"{continuation[0][2]['Range']} (If-Range "
              f"{continuation[0][2]['If-Range']}) -> body={body!r}; "
              f"old_status drained before B resumed")


class GatewayScenarioThreeTest(unittest.TestCase):
    """A re-read that cannot continue the same version must be refused."""

    FULL = b"0123456789AB"
    RANGE = "bytes=4-9"

    def setUp(self):
        self.a = start_fault_origin(
            {"/pkg": ("application/octet-stream", self.FULL)})
        self.addCleanup(self.a.close)
        self.b = start_fault_origin(
            {"/pkg": ("application/octet-stream", self.FULL)})
        self.addCleanup(self.b.close)
        self.checks = [("/pkg", '"same"', len(self.FULL), 4, b"456789")]
        self.gate = start_gateway(self.a.address, self.b.address, self.checks)
        self.addCleanup(self.gate.close)

    def _open_truncated_download(self):
        self.a.set_plan(["truncate:2"])
        conn = self.gate.open_connection()
        self.addCleanup(conn.close)
        holder = {}

        def fetch():
            try:
                conn.request("GET", "/pkg", headers={"Range": self.RANGE})
                response = conn.getresponse()
                holder["value"] = (response.status, response.headers,
                                   response.read())
            except Exception as exc:
                holder["error"] = exc

        worker = threading.Thread(target=fetch)
        worker.start()
        self.addCleanup(worker.join, 10)
        self.assertTrue(wait_for(lambda: len(self.a.gets_for("/pkg")) >= 1))
        self.assertTrue(self.a.prefix_sent.wait(timeout=10))
        return worker, holder

    def _assert_refused(self, holder):
        if "value" in holder:
            status, _headers, body = holder["value"]
            # Never a stitched "complete" range: either a 502 or a clearly
            # truncated body.
            self.assertFalse(status == 206 and body == b"456789")
            if status == 206:
                self.assertLess(len(body), 6)
        else:
            self.assertIsInstance(holder.get("error"),
                                  (IncompleteRead, HTTPException, OSError))

    def test_different_etag_full_200_is_refused(self):
        worker, holder = self._open_truncated_download()
        # Promote while B still matches, then swap B to another version whose
        # different ETag makes If-Range fall back to a full 200.
        self.assertEqual(self.gate.gateway.promote(), "promoted")
        self.b._install({"/pkg": ("application/octet-stream",
                                  b"ABCDEFGHIJKL", '"other"')})
        self.a.release.set()
        worker.join(timeout=10)
        self.assertFalse(worker.is_alive())
        self._assert_refused(holder)
        print(f"scenario3 wrong-ETag: client saw "
              f"{holder.get('value', (None,))[0] if 'value' in holder else holder.get('error')}")

        # An independent request afterwards still reads B normally.
        status, _headers, body = self.gate.request(
            "/pkg", headers={"Range": "bytes=0-1"})
        self.assertEqual((status, body), (206, b"AB"))

    def test_misaligned_206_is_refused_without_extra_reread(self):
        worker, holder = self._open_truncated_download()
        self.assertEqual(self.gate.gateway.promote(), "promoted")
        self.b.clear_records()  # drop promotion/fresh-GET traffic

        # From now on B answers range GETs with the same ETag but a shifted
        # Content-Range; the continuation must be rejected, and there must be
        # exactly one continuation attempt (the gateway does not keep retrying).
        b_origin = self.b

        class Shifted(range_origin.RangeHandler):
            def _respond(handler, send_body):
                b_origin.record_request(handler.command, handler.path,
                                        handler.headers, "shifted")
                if handler.command == "GET" and handler.headers.get("Range"):
                    with handler.server._lock:
                        mime, body, etag = handler.server.resources["/pkg"]
                    # Claim bytes 5-8 instead of the actual requested span.
                    part = body[5:9]
                    handler.send_response(206)
                    handler.send_header("Content-Type", mime)
                    handler.send_header("ETag", etag)
                    handler.send_header("Accept-Ranges", "bytes")
                    handler.send_header("Content-Range", "bytes 5-8/12")
                    handler.send_header("Content-Length", str(len(part)))
                    handler.end_headers()
                    if send_body:
                        handler.wfile.write(part)
                    return
                super()._respond(send_body)

        self.b._server.RequestHandlerClass = Shifted
        self.a.release.set()
        worker.join(timeout=10)
        self.assertFalse(worker.is_alive())
        self._assert_refused(holder)

        rereads = [r for r in self.b.gets_for("/pkg")
                   if r[2].get("Range") == "bytes=6-9"
                   and r[2].get("If-Range") == '"same"']
        # Exactly the one attempt; no further re-read happens.
        self.assertEqual(len(rereads), 1)
        print(f"scenario3 misaligned: continuation requests={len(rereads)}; "
              f"client saw "
              f"{holder.get('value', (None,))[0] if 'value' in holder else holder.get('error')}")

        # Restore a correct B and confirm independent reads work again.
        self.b._server.RequestHandlerClass = range_origin.RangeHandler
        self.b._install({"/pkg": ("application/octet-stream", self.FULL)})
        status, _headers, body = self.gate.request("/pkg")
        self.assertEqual((status, body), (200, self.FULL))


class GatewayValidationTest(unittest.TestCase):
    def _build(self, primary=("127.0.0.1", 1), candidate=("127.0.0.1", 2),
               checks=(("/a", '"e"', 4, 0, b"ab"),)):
        return OriginGateway(("127.0.0.1", 0), primary, candidate, checks)

    def test_invalid_checks_raise_value_error(self):
        bad_checks = [
            [],
            [("/a", '"e"', 4, 0, b"ab")] * 5,
            [("/a", '"e"', 4, 0, b"ab"), ("/a", '"e"', 4, 0, b"ab")],
            [("/a", '"e"', 0, 0, b"ab")],
            [("/a", '"e"', 4, 4, b"ab")],
            [("/a", '"e"', 4, 3, b"ab")],
            [("/a", '"e"', 4, 0, b"")],
            [("/a", '"e"', 4, 0, b"x" * (64 * 1024 + 1))],
            [("/a", 'W/"weak"', 4, 0, b"ab")],
            [("/a", '"e"', 1024 * 1024 + 1, 0, b"ab")],
            [("/a", '"e"', 4, -1, b"ab")],
            [("/a", '"e"', 4, 0, "ab")],
            [("relative", '"e"', 4, 0, b"ab")],
            [("/a", '"e"', 4, 0, b"ab", "extra")],
        ]
        for checks in bad_checks:
            with self.assertRaises(ValueError, msg=repr(checks)):
                OriginGateway(("127.0.0.1", 0), ("127.0.0.1", 1),
                              ("127.0.0.1", 2), checks)

    def test_invalid_endpoints_and_identical_origins(self):
        with self.assertRaises(ValueError):
            OriginGateway(("127.0.0.1", 0), "127.0.0.1:1", ("127.0.0.1", 2),
                          (("/a", '"e"', 4, 0, b"ab"),))
        with self.assertRaises(ValueError):
            OriginGateway(("127.0.0.1", 0), ("127.0.0.1", 0), ("127.0.0.1", 2),
                          (("/a", '"e"', 4, 0, b"ab"),))
        with self.assertRaises(ValueError):  # primary == candidate
            OriginGateway(("127.0.0.1", 0), ("127.0.0.1", 5), ("127.0.0.1", 5),
                          (("/a", '"e"', 4, 0, b"ab"),))
        with self.assertRaises(ValueError):
            OriginGateway(("127.0.0.1", 0), ("127.0.0.1", 70000),
                          ("127.0.0.1", 2), (("/a", '"e"', 4, 0, b"ab"),))


if __name__ == "__main__":
    unittest.main()
