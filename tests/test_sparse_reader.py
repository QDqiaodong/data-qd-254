import threading
import unittest
from http.client import HTTPConnection

import sparse_reader
from range_origin import RangeOrigin, MAX_RANGE_WINDOW
from sparse_reader import BudgetError, OriginError, read_sparse


def multipart_parts(headers, body):
    """Split a multipart/byteranges body into ``(headers, payload)`` pairs."""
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


class ServingFixture:
    BODY = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"

    def __init__(self, range_window):
        self.server = RangeOrigin(
            ("127.0.0.1", 0),
            {"/asset": ("application/octet-stream", self.BODY),
             "/binary": ("application/octet-stream", self.binary_body)},
            range_window=range_window)
        self.worker = threading.Thread(target=self.server.serve_forever)
        self.worker.start()

    binary_body = bytes(range(256)) * 4  # CR/LF and near-boundary bytes

    def close(self):
        self.server.shutdown()
        self.worker.join(timeout=10)
        self.server.server_close()

    def request(self, path="/asset", headers=None, method="GET"):
        conn = HTTPConnection(*self.server.server_address, timeout=5)
        try:
            conn.request(method, path, headers=headers or {})
            response = conn.getresponse()
            return response.status, response.headers, response.read()
        finally:
            conn.close()

    @property
    def url(self):
        host, port = self.server.server_address
        return f"http://{host}:{port}"


class MultiRangeOriginTest(unittest.TestCase):
    def setUp(self):
        self.origin = ServingFixture(range_window=8)
        self.addCleanup(self.origin.close)

    def test_head_announces_window(self):
        status, headers, body = self.origin.request(method="HEAD")
        self.assertEqual((status, body), (200, b""))
        self.assertEqual(headers["X-Range-Window"], "8")
        self.assertEqual(headers["Content-Length"], str(len(ServingFixture.BODY)))

    def test_multiple_members_merge_sort_and_skip_unsatisfiable(self):
        status, headers, body = self.origin.request(
            headers={"Range": "bytes=9-10,6-7,7-7,999-"})
        self.assertEqual(status, 206)
        self.assertIsNone(headers.get("Content-Range"))
        self.assertTrue(headers["Content-Type"].startswith("multipart/byteranges"))
        self.assertEqual(int(headers["Content-Length"]), len(body))
        self.assertEqual(headers["ETag"], self.origin.request(method="HEAD")[1]["ETag"])
        parts = multipart_parts(headers, body)
        self.assertEqual(
            [(f["content-range"], payload) for f, payload in parts],
            [("bytes 6-7/36", b"67"), ("bytes 9-10/36", b"9A")])
        for fields, _ in parts:
            self.assertEqual(fields["content-type"], "application/octet-stream")

        # HEAD mirrors the status, range semantics and declared length.
        head_status, head_headers, head_body = self.origin.request(
            headers={"Range": "bytes=9-10,6-7,7-7,999-"}, method="HEAD")
        self.assertEqual((head_status, head_body), (206, b""))
        for key in ("Content-Type", "Content-Length", "ETag"):
            self.assertEqual(head_headers[key], headers[key])
        self.assertIsNone(head_headers.get("Content-Range"))

    def test_multipart_boundary_never_appears_in_binary_payload(self):
        binary = RangeOrigin(
            ("127.0.0.1", 0),
            {"/binary": ("application/octet-stream", ServingFixture.binary_body)},
            range_window=64)
        worker = threading.Thread(target=binary.serve_forever)
        worker.start()
        self.addCleanup(lambda: (binary.shutdown(), worker.join(timeout=10),
                                 binary.server_close()))

        conn = HTTPConnection(*binary.server_address, timeout=5)
        try:
            conn.request("GET", "/binary",
                         headers={"Range": "bytes=0-1,9-10,12-13,20-21"})
            response = conn.getresponse()
            headers, body = response.headers, response.read()
            self.assertEqual(response.status, 206)
        finally:
            conn.close()
        boundary = headers["Content-Type"].split("boundary=", 1)[1]
        self.assertNotIn(boundary.encode(), ServingFixture.binary_body)
        parts = multipart_parts(headers, body)
        expected = [(0, 1), (9, 10), (12, 13), (20, 21)]
        self.assertEqual(
            [f["content-range"].replace("bytes ", "").split("/")[0]
             for f, _ in parts],
            [f"{s}-{e}" for s, e in expected])
        for (start, end), (_, payload) in zip(expected, parts):
            self.assertEqual(payload, ServingFixture.binary_body[start:end + 1])
        self.assertEqual(int(headers["Content-Length"]), len(body))

    def test_boundary_scan_avoids_payload_collision(self):
        from range_origin import RangeHandler
        etag = '"salt-1"'
        poisoned = b"xxrange-boundary-salt-1yy"
        boundary = RangeHandler._pick_boundary(poisoned, etag)
        self.assertNotIn(boundary.encode(), poisoned)
        self.assertNotEqual(boundary, "range-boundary-salt-1")

    def test_single_merged_range_uses_plain_206(self):
        status, headers, body = self.origin.request(headers={"Range": "bytes=1-3,2-5"})
        self.assertEqual((status, body), (206, b"12345"))
        self.assertNotIn("multipart", headers["Content-Type"])
        self.assertEqual(headers["Content-Range"], "bytes 1-5/36")

    def test_window_exceeded_416(self):
        status, headers, body = self.origin.request(headers={"Range": "bytes=0-4,8-9"})
        self.assertEqual((status, body), (416, b""))
        self.assertEqual(headers["Content-Range"], "bytes */36")
        self.assertEqual(headers["X-Range-Error"], "window-exceeded")
        self.assertIsNone(headers.get("X-Range-Window"))

    def test_malformed_and_too_many_members_return_400(self):
        for header in ("bytes=0-1,", "bytes=0-1,,2-3", "bytes=abc",
                       "bytes=1-2,3-4,5-6,7-8,9-10,11-12,13-14,15-16,17-18"):
            self.assertEqual(self.origin.request(headers={"Range": header})[0], 400,
                             header)

    def test_plain_unsatisfiable_has_no_error_marker(self):
        status, headers, _ = self.origin.request(headers={"Range": "bytes=99-100"})
        self.assertEqual((status, headers["Content-Range"]), (416, "bytes */36"))
        self.assertIsNone(headers.get("X-Range-Error"))

    def test_missing_resource_and_stale_if_range_keep_priority(self):
        self.assertEqual(self.origin.request(path="/nope",
                                             headers={"Range": "bytes=0-1,2-3"})[0], 404)
        status, headers, body = self.origin.request(
            headers={"Range": "bytes=0-1,2-3", "If-Range": '"stale"'})
        self.assertEqual((status, body), (200, ServingFixture.BODY))

    def test_invalid_window_configuration(self):
        for bad in (0, MAX_RANGE_WINDOW + 1, 1.5, True, "8"):
            with self.assertRaises(ValueError):
                RangeOrigin(("127.0.0.1", 0), {}, range_window=bad)


class LegacyOriginTest(unittest.TestCase):
    def setUp(self):
        self.origin = ServingFixture(range_window=None)
        self.addCleanup(self.origin.close)

    def test_no_window_header_and_single_range_unchanged(self):
        status, headers, body = self.origin.request(method="HEAD")
        self.assertIsNone(headers.get("X-Range-Window"))
        status, headers, body = self.origin.request(headers={"Range": "bytes=2-5"})
        self.assertEqual((status, body, headers["Content-Range"]),
                         (206, b"2345", "bytes 2-5/36"))
        self.assertEqual(self.origin.request(headers={"Range": "bytes=0-1,2-3"})[0], 400)

    def test_conditional_publish_still_applies(self):
        status, etag = self.origin.server.publish(
            "/asset", "application/octet-stream", b"whatever",
            if_match=self.origin.request(method="HEAD")[1]["ETag"])
        self.assertEqual(status, "updated")
        self.assertEqual(self.origin.request()[2], b"whatever")


class _Recorder:
    """Wraps HTTPConnection to record requests against a live origin."""

    def __init__(self, address):
        self.address = address
        self.records = []
        self.lock = threading.Lock()

    def connection(self):
        return HTTPConnection(*self.address, timeout=5)

    def record(self, method, path, headers):
        with self.lock:
            self.records.append((method, path, dict(headers)))

    def gets(self):
        with self.lock:
            return [r for r in self.records if r[0] == "GET"]

    def clear(self):
        with self.lock:
            self.records.clear()


class SparseReaderTest(unittest.TestCase):
    def setUp(self):
        self.origin = ServingFixture(range_window=8)
        self.addCleanup(self.origin.close)
        self.recorder = _Recorder(self.origin.server.server_address)
        self._real_http = sparse_reader._http
        sparce = self

        def recording_http(host, port, method, path, headers):
            sparce.recorder.record(method, path, headers)
            return sparce._real_http(host, port, method, path, headers)

        sparse_reader._http = recording_http
        self.addCleanup(lambda: setattr(sparse_reader, "_http", self._real_http))

    def test_scenario_two_optimal_windows(self):
        results = read_sparse(self.origin.url, "/asset",
                              [(9, 10), (0, 1), (6, 7), (9, 10)], 2, 7)
        self.assertEqual(results, [b"9A", b"01", b"67", b"9A"])
        gets = self.recorder.gets()
        self.assertEqual(len(gets), 2)
        self.assertEqual([g[2]["Range"] for g in gets],
                         ["bytes=0-1", "bytes=6-10"])
        self.assertEqual(len(self.recorder.records), 3)  # one HEAD + two GETs
        self.assertEqual(self.recorder.records[0][0], "HEAD")

        # A single 10-byte interval exceeds the 8-byte origin window, so it is
        # split into two windows whose total span is exactly the budget of 10.
        self.recorder.clear()
        self.assertEqual(read_sparse(self.origin.url, "/asset", [(1, 10)], 2, 10),
                         [ServingFixture.BODY[1:11]])
        windows = [g[2]["Range"] for g in self.recorder.gets()]
        self.assertEqual(len(windows), 2)
        spans = [int(spec.split("=")[1].split("-")[1])
                 - int(spec.split("=")[1].split("-")[0]) + 1 for spec in windows]
        self.assertEqual(sum(spans), 10)

    def test_budget_too_small_sends_no_get(self):
        with self.assertRaises(BudgetError):
            read_sparse(self.origin.url, "/asset",
                        [(9, 10), (0, 1), (6, 7), (9, 10)], 1, 7)
        self.assertEqual(self.recorder.gets(), [])

    def test_origin_window_too_small_sends_no_get(self):
        small = ServingFixture(range_window=4)
        self.addCleanup(small.close)
        with self.assertRaises(BudgetError):
            read_sparse(small.url, "/asset",
                        [(9, 10), (0, 1), (6, 7), (9, 10)], 2, 7)
        self.assertEqual(self.recorder.gets(), [])

    def test_head_failure_and_missing_metadata_raise_origin_error(self):
        with self.assertRaises(OriginError):
            read_sparse(self.origin.url, "/missing", [(0, 1)], 1, 2)
        # A plain origin has no window header, so metadata is incomplete.
        plain = ServingFixture(range_window=None)
        self.addCleanup(plain.close)
        with self.assertRaises(OriginError):
            read_sparse(plain.url, "/asset", [(0, 1)], 1, 2)

    def test_invalid_arguments_raise_value_error(self):
        for args in (([], 1, 1), ([(0, 1)] * 9, 1, 1), ([(1, 0)], 1, 1),
                     ([(-1, 0)], 1, 1), ([(0, 1)], 0, 1), ([(0, 1)], 1, 0),
                     ([(0, 1)], 9, 1), ([(0, 1)], 1, 1024 * 1024 + 1)):
            with self.assertRaises(ValueError, msg=str(args)):
                read_sparse(self.origin.url, "/asset", *args)
        # A valid interval beyond the resource boundary is a caller error.
        with self.assertRaises(ValueError):
            read_sparse(self.origin.url, "/asset",
                        [(0, len(ServingFixture.BODY))], 1, 1)

    def test_budget_error_is_distinct_from_origin_error(self):
        self.assertTrue(issubclass(BudgetError, sparse_reader.SparseReadError))
        self.assertTrue(issubclass(OriginError, sparse_reader.SparseReadError))
        self.assertFalse(issubclass(BudgetError, OriginError))


class _FaultOrigin:
    """Loopback origin that can truncate or fail chosen GET responses.

    A plan list is consumed in arrival order; each entry is ``None`` for a
    normal response or ``"truncate"``/``"fail"``. Every request is recorded
    together with the action it received so tests can coordinate on the actual
    wire traffic.
    """

    def __init__(self, body):
        import range_origin

        self.body = body
        self.plan = []
        self.requests = []
        self.lock = threading.Lock()
        origin = self

        class Handler(range_origin.RangeHandler):
            def _respond(self, send_body):
                action = None
                if self.command == "GET":
                    with origin.lock:
                        action = origin.plan.pop(0) if origin.plan else None
                with origin.lock:
                    origin.requests.append(
                        (self.command, dict(self.headers), action))
                if action == "fail":
                    self.send_response(503)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if action == "truncate":
                    self._truncated(send_body)
                    return
                super()._respond(send_body)

            def _truncated(self, send_body):
                # Legitimate 206 headers for the requested single window, but
                # one byte short of the declared Content-Length, then close.
                with origin.server._lock:
                    mime, body, etag = origin.server.resources.get(self.path)
                start, end = range_origin.select_range(
                    self.headers.get("Range"), len(body))
                part = body[start:end + 1]
                self.send_response(206)
                self.send_header("Content-Type", mime)
                self.send_header("ETag", etag)
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Content-Range",
                                 f"bytes {start}-{end}/{len(body)}")
                self.send_header("Content-Length", str(len(part)))
                self.end_headers()
                if send_body and part:
                    self.wfile.write(part[:-1])
                    self.wfile.flush()
                self.close_connection = True

        self.server = range_origin.RangeOrigin(
            ("127.0.0.1", 0), {"/asset": ("application/octet-stream", body)},
            range_window=8)
        self.server.RequestHandlerClass = Handler
        self.worker = threading.Thread(target=self.server.serve_forever)
        self.worker.start()

    @property
    def url(self):
        host, port = self.server.server_address
        return f"http://{host}:{port}"

    def set_plan(self, plan):
        with self.lock:
            self.plan = list(plan)
            self.requests = []

    def snapshot(self):
        with self.lock:
            return list(self.requests)

    def close(self):
        self.server.shutdown()
        self.worker.join(timeout=10)
        self.server.server_close()


class FaultInjectionTest(unittest.TestCase):
    """Scenario 3: a failed GET yields an origin error, never partial data."""

    def setUp(self):
        self.body = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
        self.origin = _FaultOrigin(self.body)
        self.addCleanup(self.origin.close)
        self.reader = [(9, 10), (0, 1), (6, 7), (9, 10)]

    def gets(self):
        return [record for record in self.origin.snapshot()
                if record[0] == "GET"]

    def test_truncated_second_get_fails_then_recovers(self):
        origin = self.origin
        origin.set_plan([None, "truncate"])
        with self.assertRaises(OriginError):
            read_sparse(origin.url, "/asset", self.reader, 2, 7)
        gets = self.gets()
        self.assertEqual(len(gets), 2)
        self.assertEqual([record[1]["Range"] for record in gets],
                         ["bytes=0-1", "bytes=6-10"])
        # The truncating response is not retried; there is no third GET.
        self.assertEqual(len(self.gets()), 2)

        # With healthy responses an independent call succeeds in full.
        origin.set_plan([])
        self.assertEqual(
            read_sparse(origin.url, "/asset", self.reader, 2, 7),
            [b"9A", b"01", b"67", b"9A"])
        gets = self.gets()
        self.assertEqual(len(gets), 2)
        self.assertEqual([record[1]["Range"] for record in gets],
                         ["bytes=0-1", "bytes=6-10"])

    def test_non_206_fails_without_partial_result(self):
        origin = self.origin
        origin.set_plan(["fail"])
        with self.assertRaises(OriginError):
            read_sparse(origin.url, "/asset", [(0, 1), (6, 7)], 2, 4)
        self.assertEqual(len(self.gets()), 1)

    def test_narrower_covering_response_is_accepted(self):
        # A legitimately narrower (but covering) 206 is acceptable.
        self.assertEqual(read_sparse(self.origin.url, "/asset", [(0, 1)], 1, 2),
                         [b"01"])


class ObservationTest(unittest.TestCase):
    """Prints concise observations after the deterministic assertions pass."""

    def test_observe(self):
        multi = ServingFixture(range_window=8)
        self.addCleanup(multi.close)
        status, headers, payload = multi.request(
            headers={"Range": "bytes=9-10,6-7,7-7,999-"})
        self.assertEqual(status, 206)
        parts = multipart_parts(headers, payload)
        for fields, chunk in parts:
            print(f"multipart {fields['content-range']} payload={chunk!r} "
                  f"total={int(headers['Content-Length'])}")

        reader = [(9, 10), (0, 1), (6, 7), (9, 10)]
        recorder = _Recorder(multi.server.server_address)
        real = sparse_reader._http

        def recording(host, port, method, path, headers):
            recorder.record(method, path, headers)
            return real(host, port, method, path, headers)

        sparse_reader._http = recording
        try:
            ok = read_sparse(multi.url, "/asset", reader, 2, 7)
            print(f"read window=8 → {ok}; GETs="
                  f"{[g[2]['Range'] for g in recorder.gets()]}")
        finally:
            sparse_reader._http = real

        small = ServingFixture(range_window=4)
        self.addCleanup(small.close)
        recorder.clear()
        sparse_reader._http = recording
        try:
            try:
                read_sparse(small.url, "/asset", reader, 2, 7)
                outcome = "unexpected success"
            except BudgetError as exc:
                outcome = f"BudgetError: {exc}"
            print(f"read window=4 → {outcome}; GETs={len(recorder.gets())}")
        finally:
            sparse_reader._http = real

    def test_observe_truncation(self):
        origin = _FaultOrigin(b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")
        self.addCleanup(origin.close)
        reader = [(9, 10), (0, 1), (6, 7), (9, 10)]
        origin.set_plan([None, "truncate"])
        try:
            result = read_sparse(origin.url, "/asset", reader, 2, 7)
            outcome = f"result={result}"
        except OriginError as exc:
            outcome = f"OriginError: {exc}"
        gets = [(r[1]["Range"], r[2]) for r in origin.snapshot() if r[0] == "GET"]
        print(f"truncated → {outcome}; GETs={gets}")


if __name__ == "__main__":
    unittest.main()

