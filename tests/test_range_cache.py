"""Loopback acceptance tests for :mod:`range_cache`.

Every scenario drives real HTTP over loopback TCP.  ``ScriptedOrigin`` is a
live origin that records real requests and can hold a fill's response body,
truncate a 206 and publish a new version mid-flight, so sharing, eviction and
failure interleavings are deterministic.  Threads are always joined and
connections released in ``addCleanup``.
"""
import threading
import time
import unittest
from http.client import HTTPConnection

import range_origin
from range_cache import RangeCache
from range_origin import RangeOrigin, select_range
from sparse_reader import read_sparse

LOCAL = {"Cache-Control": "only-if-cached"}


def wait_for(predicate, timeout=5):
    end = time.time() + timeout
    while time.time() < end:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


class ScriptedOrigin:
    """A live origin whose handler follows a per-GET plan in arrival order.

    ``plan`` actions (``"normal"`` when the plan is empty):

    * ``"normal"``          -- serve the current version normally;
    * ``"hold"``            -- emit 206 headers from the version current at
                               arrival, set ``hold_seen``, wait for ``release``
                               and then deliver the body;
    * ``"truncate:N"``      -- emit valid 206 headers, write only the first
                               ``N`` body bytes and close the connection;
    * ``"hold-truncate:N"`` -- hold like ``"hold"``, then truncate.

    Every request is recorded as ``(method, path, headers, action)``.
    """

    def __init__(self, versions, range_window=None):
        self._lock = threading.Lock()
        self.plan = []
        self.records = []
        self.release = threading.Event()
        self.hold_seen = threading.Event()
        origin = self

        self._server = RangeOrigin(("127.0.0.1", 0), versions,
                                   range_window=range_window)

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
                    if not origin._serve_held(handler, send_body):
                        super(Handler, handler)._respond(send_body)
                elif action.startswith("hold-truncate"):
                    count = int(action.split(":", 1)[1])
                    if not origin._serve_held(handler, send_body,
                                              truncate=count):
                        super(Handler, handler)._respond(send_body)
                elif action.startswith("truncate"):
                    count = int(action.split(":", 1)[1])
                    if not origin._serve_truncated(handler, send_body, count):
                        super(Handler, handler)._respond(send_body)
                else:
                    super(Handler, handler)._respond(send_body)

        self._server.RequestHandlerClass = Handler
        self._worker = threading.Thread(target=self._server.serve_forever)
        self._worker.start()

    # -- scripted responses ---------------------------------------------------

    def _range_part(self, handler):
        with self._server._lock:
            resource = self._server.resources.get(handler.path)
        if resource is None:
            return None
        mime, body, etag = resource
        try:
            selected = select_range(handler.headers.get("Range"), len(body))
        except ValueError:
            return None
        if selected is None:
            return None
        start, end = selected
        return mime, body[start:end + 1], etag, start, end, len(body)

    def _send_part_headers(self, handler, mime, part, etag, start, end, total):
        handler.send_response(206)
        handler.send_header("Content-Type", mime)
        handler.send_header("ETag", etag)
        handler.send_header("Accept-Ranges", "bytes")
        handler.send_header("Content-Range", f"bytes {start}-{end}/{total}")
        handler.send_header("Content-Length", str(len(part)))
        handler.end_headers()
        handler.wfile.flush()

    def _serve_held(self, handler, send_body, truncate=None):
        found = self._range_part(handler)
        if found is None:
            return False
        mime, part, etag, start, end, total = found
        self._send_part_headers(handler, mime, part, etag, start, end, total)
        self.hold_seen.set()
        self.release.wait(timeout=10)
        if send_body:
            piece = part if truncate is None else part[:truncate]
            if piece:
                handler.wfile.write(piece)
                handler.wfile.flush()
        if truncate is not None:
            handler.close_connection = True
        return True

    def _serve_truncated(self, handler, send_body, count):
        found = self._range_part(handler)
        if found is None:
            return False
        mime, part, etag, start, end, total = found
        self._send_part_headers(handler, mime, part, etag, start, end, total)
        if send_body and part[:count]:
            handler.wfile.write(part[:count])
            handler.wfile.flush()
        handler.close_connection = True
        return True

    # -- control and inspection -------------------------------------------------

    @property
    def address(self):
        return self._server.server_address

    def etag_for(self, path):
        with self._server._lock:
            return self._server.resources[path][2]

    def publish(self, path, mime, body, if_match):
        return self._server.publish(path, mime, body, if_match=if_match)

    def remove(self, path):
        with self._server._lock:
            del self._server.resources[path]

    def set_plan(self, plan):
        with self._lock:
            self.plan = list(plan)
            self.release.clear()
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

    def close(self):
        self.release.set()
        self._server.shutdown()
        self._worker.join(timeout=10)
        self._server.server_close()


class CacheFixture:
    def __init__(self, upstream, cache_bytes, max_age, clock=None):
        kwargs = {} if clock is None else {"clock": clock}
        self.cache = RangeCache(("127.0.0.1", 0), upstream, cache_bytes,
                                max_age, **kwargs)
        self._worker = threading.Thread(target=self.cache.serve_forever)
        self._worker.start()

    def request(self, path, method="GET", headers=None):
        conn = HTTPConnection(*self.cache.server_address, timeout=10)
        try:
            conn.request(method, path, headers=headers or {})
            response = conn.getresponse()
            return response.status, response.headers, response.read()
        finally:
            conn.close()

    def background_get(self, path, headers, cleanup):
        holder = {}

        def run():
            conn = HTTPConnection(*self.cache.server_address, timeout=10)
            try:
                conn.request("GET", path, headers=headers)
                response = conn.getresponse()
                holder["value"] = (response.status, response.headers,
                                   response.read())
            except Exception as exc:  # pragma: no cover - diagnostics
                holder["error"] = exc
            finally:
                conn.close()

        worker = threading.Thread(target=run)
        worker.start()
        cleanup(worker.join, 10)
        return worker, holder

    def info(self):
        return self.cache.cache_info()

    @property
    def url(self):
        host, port = self.cache.server_address
        return f"http://{host}:{port}"

    def close(self):
        self.cache.shutdown()
        self._worker.join(timeout=10)
        self.cache.server_close()


class CacheScenarioOneTest(unittest.TestCase):
    """Fill, only-if-cached hits/misses, staleness boundary and read_sparse."""

    def setUp(self):
        self.now = [1000.0]
        self.origin = ScriptedOrigin(
            {"/asset": ("application/octet-stream", b"0123456789")},
            range_window=3)
        self.addCleanup(self.origin.close)
        self.cache = CacheFixture(self.origin.address, 6, 30,
                                  clock=lambda: self.now[0])
        self.addCleanup(self.cache.close)

    def test_fill_local_stale_and_sparse(self):
        # Plain range read fills the cache through one upstream HEAD + GET.
        status, headers, body = self.cache.request(
            "/asset", headers={"Range": "bytes=2-4"})
        self.assertEqual((status, body), (206, b"234"))
        etag = headers["ETag"]
        self.assertEqual([r[2].get("Range") for r in self.origin.gets_for("/asset")],
                         ["bytes=2-4"])

        # A plain HEAD answers from upstream validation without a body and
        # advertises this entry's read limit.
        status, headers, body = self.cache.request("/asset", method="HEAD")
        self.assertEqual((status, body), (200, b""))
        self.assertEqual(headers["Content-Length"], "10")
        self.assertEqual(headers["X-Range-Window"], "1048576")

        # Only-if-cached reads; none of them may touch the origin.
        before = len(self.origin.records_for("/asset"))
        status, _, body = self.cache.request(
            "/asset", headers={**LOCAL, "Range": "bytes=2-4", "If-Range": etag})
        self.assertEqual((status, body), (206, b"234"))

        # Same range with a mismatched If-Range needs the full object: miss.
        status, headers, body = self.cache.request(
            "/asset", headers={**LOCAL, "Range": "bytes=2-4",
                               "If-Range": '"stale"'})
        self.assertEqual(status, 504)
        self.assertEqual(headers["X-Cache-Error"], "cache-miss")
        self.assertEqual(body, b"")

        # The same mismatch on a local HEAD needs only metadata.
        status, headers, body = self.cache.request(
            "/asset", method="HEAD",
            headers={**LOCAL, "Range": "bytes=2-4", "If-Range": '"stale"'})
        self.assertEqual((status, body), (200, b""))
        self.assertEqual(headers["Content-Length"], "10")
        self.assertEqual(headers["ETag"], etag)
        self.assertEqual(headers["X-Range-Window"], "1048576")

        # Positions 1 and 5 are not cached yet.
        status, headers, _ = self.cache.request(
            "/asset", headers={**LOCAL, "Range": "bytes=1-5"})
        self.assertEqual((status, headers["X-Cache-Error"]),
                         (504, "cache-miss"))
        local_origin_requests = len(self.origin.records_for("/asset")) - before
        self.assertEqual(local_origin_requests, 0)

        # Plain read of bytes=1-5 back-fills exactly the missing offsets.
        status, _, body = self.cache.request(
            "/asset", headers={"Range": "bytes=1-5"})
        self.assertEqual((status, body), (206, b"12345"))
        self.assertEqual([r[2].get("Range") for r in self.origin.gets_for("/asset")],
                         ["bytes=2-4", "bytes=1-1", "bytes=5-5"])

        # The same local read now succeeds, again without origin traffic.
        before = len(self.origin.records_for("/asset"))
        status, _, body = self.cache.request(
            "/asset", headers={**LOCAL, "Range": "bytes=1-5"})
        self.assertEqual((status, body), (206, b"12345"))
        self.assertEqual(len(self.origin.records_for("/asset")), before)

        # Fresh just below the max_age boundary, stale once the clock reaches
        # it; the boundary itself is already stale.
        self.now[0] = 1000.0 + 30 - 1
        status, _, body = self.cache.request(
            "/asset", headers={**LOCAL, "Range": "bytes=1-5"})
        self.assertEqual((status, body), (206, b"12345"))
        self.now[0] = 1000.0 + 30
        status, headers, body = self.cache.request(
            "/asset", headers={**LOCAL, "Range": "bytes=1-5"})
        self.assertEqual(status, 504)
        self.assertEqual(headers["X-Cache-Error"], "cache-stale")
        self.assertEqual(body, b"")
        self.assertEqual(len(self.origin.records_for("/asset")), before)

        # The existing sparse reader works through the cache entry (its HEAD
        # revalidates the record, so reads above stay the only local ones).
        parts = read_sparse(self.cache.url, "/asset", [(2, 4), (7, 9)],
                            max_gets=2, budget=16)
        self.assertEqual(parts, [b"234", b"789"])

        print(f"scenario1: local-read origin requests={local_origin_requests}; "
              f"fills={[r[2].get('Range') for r in self.origin.gets_for('/asset')]}; "
              f"stale boundary at now={self.now[0]} -> 504 cache-stale; "
              f"read_sparse={parts}")


class CacheScenarioTwoTest(unittest.TestCase):
    """A truncated fill fails the response, refetch covers only the gaps."""

    def setUp(self):
        self.origin = ScriptedOrigin(
            {"/asset": ("application/octet-stream", b"01234567")},
            range_window=2)
        self.addCleanup(self.origin.close)
        self.cache = CacheFixture(self.origin.address, 4, 300)
        self.addCleanup(self.cache.close)

    def test_truncated_fill_refetch_and_capacity(self):
        self.origin.set_plan(["normal", "truncate:1"])
        status, headers, body = self.cache.request(
            "/asset", headers={"Range": "bytes=0-7"})
        self.assertEqual(status, 502)
        self.assertEqual(headers["X-Cache-Error"], "upstream-failure")
        self.assertEqual(body, b"")
        self.assertEqual([r[2].get("Range") for r in self.origin.gets_for("/asset")],
                         ["bytes=0-1", "bytes=2-3"])

        # The completed fill stays shareable; the truncated positions miss.
        status, _, body = self.cache.request(
            "/asset", headers={**LOCAL, "Range": "bytes=0-1"})
        self.assertEqual((status, body), (206, b"01"))
        status, headers, _ = self.cache.request(
            "/asset", headers={**LOCAL, "Range": "bytes=2-3"})
        self.assertEqual((status, headers["X-Cache-Error"]),
                         (504, "cache-miss"))

        # With the origin healthy again the re-read fetches only the offsets
        # that never succeeded; fills are disjoint and within the read window.
        self.origin.set_plan([])
        self.origin.clear_records()
        status, _, body = self.cache.request(
            "/asset", headers={"Range": "bytes=0-7"})
        self.assertEqual((status, body), (206, b"01234567"))
        refetch = [r[2].get("Range") for r in self.origin.gets_for("/asset")]
        self.assertEqual(refetch, ["bytes=2-3", "bytes=4-5", "bytes=6-7"])

        # Capacity stayed at the configured 4 bytes; the 8-byte response did
        # not grow the shared allowance (the request kept its own copies).
        self.assertEqual(self.cache.info(),
                         {"resident_bytes": 4, "waiting_gets": 0})
        hits = {}
        for pos in range(8):
            status, _, body = self.cache.request(
                "/asset", headers={**LOCAL, "Range": f"bytes={pos}-{pos}"})
            if status == 206:
                hits[pos] = body
            else:
                self.assertEqual(status, 504)
        self.assertEqual(hits, {4: b"4", 5: b"5", 6: b"6", 7: b"7"})

        print(f"scenario2: refetch offsets={refetch}; "
              f"resident={self.cache.info()['resident_bytes']}/4; "
              f"locally readable positions={sorted(hits)}")


class CacheScenarioThreeTest(unittest.TestCase):
    """Shared fills, a mid-flight version change and failure propagation."""

    def setUp(self):
        self.origin = ScriptedOrigin(
            {"/asset": ("application/octet-stream", b"0123456789")},
            range_window=3)
        self.addCleanup(self.origin.close)
        self.cache = CacheFixture(self.origin.address, 8, 300)
        self.addCleanup(self.cache.close)

    def _background_get(self, path, headers):
        return self.cache.background_get(path, headers, self.addCleanup)

    def test_shared_fill_and_version_change(self):
        old_etag = self.origin.etag_for("/asset")
        self.origin.set_plan(["hold"])
        t1, h1 = self._background_get("/asset", {"Range": "bytes=2-2"})
        self.assertTrue(self.origin.hold_seen.wait(timeout=10))
        t2, h2 = self._background_get("/asset", {"Range": "bytes=2-2"})
        self.assertTrue(wait_for(
            lambda: self.cache.info()["waiting_gets"] == 1))

        # A reader of other bytes is not blocked by the pending fill.
        status, _, body = self.cache.request(
            "/asset", headers={"Range": "bytes=8-9"})
        self.assertEqual((status, body), (206, b"89"))

        # Publish an equal-length version; a plain reader already selects it
        # while the old fill is still paused.
        outcome, new_etag = self.origin.publish(
            "/asset", "application/octet-stream", b"abcdefghij",
            if_match=old_etag)
        self.assertEqual(outcome, "updated")
        status, headers, body = self.cache.request(
            "/asset", headers={"Range": "bytes=2-2"})
        self.assertEqual((status, body), (206, b"c"))
        self.assertEqual(headers["ETag"], new_etag)

        # Releasing the paused fill completes both old-version requests from
        # that single fill; the origin saw old bytes=2-2 exactly once.
        self.origin.release.set()
        t1.join(timeout=10)
        t2.join(timeout=10)
        for holder in (h1, h2):
            status, headers, body = holder["value"]
            self.assertEqual((status, body), (206, b"2"))
            self.assertEqual(headers["ETag"], old_etag)
        old_fills = [r for r in self.origin.gets_for("/asset")
                     if r[2].get("Range") == "bytes=2-2"
                     and r[2].get("If-Range") == old_etag]
        self.assertEqual(len(old_fills), 1)

        # Local reads use the latest confirmed record: the new version has
        # position 2, the withdrawn old bytes at 8-9 are gone.
        status, _, body = self.cache.request(
            "/asset", headers={**LOCAL, "Range": "bytes=2-2"})
        self.assertEqual((status, body), (206, b"c"))
        status, headers, _ = self.cache.request(
            "/asset", headers={**LOCAL, "Range": "bytes=8-9"})
        self.assertEqual((status, headers["X-Cache-Error"]),
                         (504, "cache-miss"))

        print(f"scenario3: old requests got ETag={old_etag} body=b'2' x2; "
              f"new request got ETag={new_etag} body={b'c'}; "
              f"old-version bytes=2-2 fills={len(old_fills)}; "
              f"local bytes=8-9 -> 504 cache-miss")

    def test_shared_fill_failure_propagates(self):
        self.origin.set_plan(["hold-truncate:0"])
        t1, h1 = self._background_get("/asset", {"Range": "bytes=2-2"})
        self.assertTrue(self.origin.hold_seen.wait(timeout=10))
        t2, h2 = self._background_get("/asset", {"Range": "bytes=2-2"})
        self.assertTrue(wait_for(
            lambda: self.cache.info()["waiting_gets"] == 1))
        self.origin.release.set()
        t1.join(timeout=10)
        t2.join(timeout=10)
        for holder in (h1, h2):
            status, headers, body = holder["value"]
            self.assertEqual(status, 502)
            self.assertEqual(headers["X-Cache-Error"], "upstream-failure")
            self.assertEqual(body, b"")

        # An independent request afterwards re-fills the same position.
        status, _, body = self.cache.request(
            "/asset", headers={"Range": "bytes=2-2"})
        self.assertEqual((status, body), (206, b"2"))
        print(f"scenario3b: both dependents saw 502 upstream-failure; "
              f"independent re-read -> 206 b'2'")

    def test_partial_overlap_fetches_each_offset_once(self):
        self.origin.set_plan(["hold"])
        t1, h1 = self._background_get("/asset", {"Range": "bytes=2-2"})
        self.assertTrue(self.origin.hold_seen.wait(timeout=10))
        # bytes=1-2 overlaps the in-flight fill only at position 2: the
        # request fetches position 1 itself and shares the fill for 2.
        t2, h2 = self._background_get("/asset", {"Range": "bytes=1-2"})
        self.assertTrue(wait_for(
            lambda: self.cache.info()["waiting_gets"] == 1))
        self.origin.release.set()
        t1.join(timeout=10)
        t2.join(timeout=10)
        self.assertEqual(h1["value"][0], 206)
        self.assertEqual(h1["value"][2], b"2")
        self.assertEqual(h2["value"][0], 206)
        self.assertEqual(h2["value"][2], b"12")
        ranges = sorted(r[2].get("Range")
                        for r in self.origin.gets_for("/asset"))
        self.assertEqual(ranges, ["bytes=1-1", "bytes=2-2"])
        print(f"scenario3c: overlap fills={ranges}; "
              f"downstream bytes=1-2 -> {h2['value'][2]}")


class CacheRangeSemanticsTest(unittest.TestCase):
    """400/404/416 priority, range forms and 404 withdrawal."""

    def setUp(self):
        self.origin = ScriptedOrigin(
            {"/asset": ("application/octet-stream", b"0123456789")},
            range_window=4)
        self.addCleanup(self.origin.close)
        self.cache = CacheFixture(self.origin.address, 16, 300)
        self.addCleanup(self.cache.close)

    def test_status_priority_and_range_forms(self):
        # Unknown path wins over a malformed range (404 before 400).
        status, _, _ = self.cache.request("/missing",
                                          headers={"Range": "bogus"})
        self.assertEqual(status, 404)
        # Malformed and multi-member ranges are 400.
        for header in ("items=0-1", "bytes=0-1,4-5", "bytes=-"):
            status, _, _ = self.cache.request("/asset",
                                              headers={"Range": header})
            self.assertEqual(status, 400, header)
        # Unsatisfiable range is 416 with the full length.
        status, headers, body = self.cache.request(
            "/asset", headers={"Range": "bytes=99-"})
        self.assertEqual(status, 416)
        self.assertEqual(headers["Content-Range"], "bytes */10")
        self.assertEqual(body, b"")
        # Closed, open-ended and suffix forms deliver real bytes.
        for header, part in (("bytes=2-5", b"2345"), ("bytes=7-", b"789"),
                             ("bytes=-3", b"789")):
            status, _, body = self.cache.request("/asset",
                                                 headers={"Range": header})
            self.assertEqual((status, body), (206, part))
        # A stale If-Range falls back to the full representation.
        status, headers, body = self.cache.request(
            "/asset", headers={"Range": "bytes=0-2", "If-Range": '"stale"'})
        self.assertEqual((status, body), (200, b"0123456789"))
        self.assertEqual(headers["X-Range-Window"], "1048576")

    def test_confirmed_404_withdraws_the_record(self):
        status, _, body = self.cache.request("/asset",
                                             headers={"Range": "bytes=0-1"})
        self.assertEqual((status, body), (206, b"01"))
        status, _, body = self.cache.request(
            "/asset", headers={**LOCAL, "Range": "bytes=0-1"})
        self.assertEqual((status, body), (206, b"01"))
        self.origin.remove("/asset")
        status, _, _ = self.cache.request("/asset",
                                          headers={"Range": "bytes=0-1"})
        self.assertEqual(status, 404)
        # The local record is gone: only-if-cached now misses.
        status, headers, _ = self.cache.request(
            "/asset", headers={**LOCAL, "Range": "bytes=0-1"})
        self.assertEqual((status, headers["X-Cache-Error"]),
                         (504, "cache-miss"))


class RangeCacheValidationTest(unittest.TestCase):
    def test_invalid_cache_bytes_and_max_age(self):
        for bad in (0, -1, 1048577, 1.5, "6", True, None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                RangeCache(("127.0.0.1", 0), ("127.0.0.1", 1), bad, 30)
        for bad in (0, 301, -1, 1.5, "30", False, None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                RangeCache(("127.0.0.1", 0), ("127.0.0.1", 1), 64, bad)

    def test_invalid_upstream_and_clock(self):
        for bad in ("127.0.0.1:1", ("", 1), ("h", 0), ("h", 65536),
                    ("h", "1"), ("h", 1, 2), None, 8080):
            with self.assertRaises(ValueError, msg=repr(bad)):
                RangeCache(("127.0.0.1", 0), bad, 64, 30)
        with self.assertRaises(ValueError):
            RangeCache(("127.0.0.1", 0), ("127.0.0.1", 1), 64, 30, clock=5)

    def test_valid_construction_starts_empty(self):
        cache = RangeCache(("127.0.0.1", 0), ("127.0.0.1", 1), 64, 30)
        try:
            self.assertEqual(cache.cache_info(),
                             {"resident_bytes": 0, "waiting_gets": 0})
        finally:
            cache.server_close()


if __name__ == "__main__":
    unittest.main()
