import threading
import unittest
from http.client import HTTPConnection

import range_origin
from range_origin import RangeOrigin, MAX_PATHS, MAX_BODY_SIZE


class PublishServerTest(unittest.TestCase):
    def setUp(self):
        self.server = RangeOrigin(("127.0.0.1", 0),
                                  {"/seed": ("text/plain", b"v0")})
        self.worker = threading.Thread(target=self.server.serve_forever)
        self.worker.start()

    def tearDown(self):
        self.server.shutdown()
        self.worker.join()
        self.server.server_close()

    def request(self, path, headers=None, method="GET"):
        conn = HTTPConnection(*self.server.server_address, timeout=5)
        try:
            conn.request(method, path, headers=headers or {})
            response = conn.getresponse()
            return response.status, response.headers, response.read()
        finally:
            conn.close()

    # --- publish semantics -------------------------------------------------

    def test_create_then_conditional_update(self):
        status, etag1 = self.server.publish("/new", "text/plain", b"one")
        self.assertEqual(status, "created")
        self.assertTrue(etag1.startswith('"') and etag1.endswith('"'))

        status, hdrs, body = self.request("/new")
        self.assertEqual((status, body, hdrs["ETag"]), (200, b"one", etag1))

        # None if_match cannot replace an existing resource; state untouched.
        status, current = self.server.publish("/new", "text/plain", b"two")
        self.assertEqual((status, current), ("conflict", etag1))
        self.assertEqual(self.request("/new")[2], b"one")

        # A stale ETag conflicts and never overwrites.
        status, current = self.server.publish("/new", "text/plain", b"two",
                                              if_match='"stale"')
        self.assertEqual((status, current), ("conflict", etag1))
        self.assertEqual(self.request("/new")[2], b"one")

        # The exact current ETag allows replacement and mints a new ETag.
        status, etag2 = self.server.publish("/new", "text/plain", b"two",
                                            if_match=etag1)
        self.assertEqual(status, "updated")
        self.assertNotEqual(etag2, etag1)
        status, hdrs, body = self.request("/new")
        self.assertEqual((status, body, hdrs["ETag"]), (200, b"two", etag2))

    def test_update_missing_path_returns_conflict_with_none_etag(self):
        status, etag = self.server.publish("/ghost", "text/plain", b"x",
                                           if_match='"anything"')
        self.assertEqual((status, etag), ("conflict", None))
        self.assertEqual(self.request("/ghost")[0], 404)

    def test_identical_body_still_mints_new_etag(self):
        status, etag1 = self.server.publish("/same", "application/octet-stream",
                                            b"identical")
        self.assertEqual(status, "created")
        status, etag2 = self.server.publish("/same", "application/octet-stream",
                                            b"identical", if_match=etag1)
        self.assertEqual(status, "updated")
        self.assertNotEqual(etag2, etag1)
        status, hdrs, body = self.request("/same")
        self.assertEqual((status, body, hdrs["ETag"]),
                         (200, b"identical", etag2))

    def test_distinct_paths_publish_independently(self):
        status, etag_a = self.server.publish("/a", "text/plain", b"aa")
        self.assertEqual(status, "created")
        status, etag_b = self.server.publish("/b", "text/plain", b"bb")
        self.assertEqual(status, "created")

        status, etag_a2 = self.server.publish("/a", "text/plain", b"aa2",
                                              if_match=etag_a)
        self.assertEqual(status, "updated")
        # B is unaffected and still accepts its own ETag.
        self.assertEqual(self.request("/b")[2], b"bb")
        status, etag_b2 = self.server.publish("/b", "text/plain", b"bb2",
                                              if_match=etag_b)
        self.assertEqual(status, "updated")
        self.assertEqual(self.request("/a")[2], b"aa2")
        self.assertEqual(self.request("/b")[2], b"bb2")
        self.assertNotEqual(etag_a2, etag_b2)

    def test_competing_publishers_with_same_etag_exactly_one_wins(self):
        _, etag = self.server.publish("/race", "text/plain", b"start")
        barrier = threading.Barrier(2)
        results = []
        result_lock = threading.Lock()
        errors = []

        def publisher(payload):
            try:
                barrier.wait(timeout=10)
                outcome = self.server.publish("/race", "text/plain", payload,
                                              if_match=etag)
                with result_lock:
                    results.append(outcome)
            except BaseException as exc:  # surface thread failures to the test
                errors.append(exc)

        threads = [threading.Thread(target=publisher, args=(payload,))
                   for payload in (b"winner", b"loser")]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)
            self.assertFalse(t.is_alive())
        self.assertEqual(errors, [])

        statuses = sorted(status for status, _ in results)
        self.assertEqual(statuses, ["conflict", "updated"])
        updated_etag = next(et for status, et in results if status == "updated")
        conflict_etag = next(et for status, et in results if status == "conflict")
        self.assertEqual(conflict_etag, updated_etag)
        # The stored version is exactly the winner's, never the loser's.
        status, hdrs, body = self.request("/race")
        self.assertEqual((status, hdrs["ETag"]), (200, updated_etag))
        self.assertIn(body, (b"winner", b"loser"))
        self.assertEqual(body, self.server.resources["/race"][1])
        # The old ETag is now stale and must conflict.
        self.assertEqual(self.server.publish("/race", "text/plain", b"x",
                                             if_match=etag)[0], "conflict")

    def test_validation_and_limits(self):
        with self.assertRaises(TypeError):
            self.server.publish("/bad", "text/plain", "not bytes")
        with self.assertRaises(ValueError):
            self.server.publish("/bad", "", b"x")
        with self.assertRaises(ValueError):
            self.server.publish("/bad", "text/plain", b"x" * (MAX_BODY_SIZE + 1))
        # Exactly the size limit is accepted.
        self.assertEqual(self.server.publish("/max", "text/plain",
                                             b"x" * MAX_BODY_SIZE)[0],
                         "created")

        other = RangeOrigin(("127.0.0.1", 0), {})
        other_worker = threading.Thread(target=other.serve_forever)
        other_worker.start()
        try:
            for i in range(MAX_PATHS):
                self.assertEqual(other.publish(f"/p{i}", "text/plain", b"x")[0],
                                 "created")
            with self.assertRaises(ValueError):
                other.publish("/one-too-many", "text/plain", b"x")
            # A conflict on an existing, full store is still a conflict, not an error.
            self.assertEqual(other.publish("/p0", "text/plain", b"y")[0],
                             "conflict")
        finally:
            other.shutdown()
            other_worker.join()
            other.server_close()

    # --- read/publish overlap ----------------------------------------------

    def test_inflight_read_returns_complete_old_version_after_publish(self):
        _, etag_old = self.server.publish("/doc", "text/plain", b"old-bytes")
        cases = [
            ({}, "GET"),
            ({}, "HEAD"),
            ({"Range": "bytes=2-5"}, "GET"),
            ({"Range": "bytes=2-5"}, "HEAD"),
        ]
        arrived = threading.Event()
        release = threading.Event()
        arrivals = {"n": 0}
        arrival_lock = threading.Lock()
        original_hook = range_origin.RangeHandler._snapshot_hook

        def blocking_hook(handler):
            with arrival_lock:
                arrivals["n"] += 1
                if arrivals["n"] == len(cases):
                    arrived.set()
            # Hold the request after it has snapshotted its immutable version
            # but before any response header or byte is emitted.
            self.assertTrue(release.wait(timeout=10))

        range_origin.RangeHandler._snapshot_hook = blocking_hook
        try:
            outcomes = []
            errors = []

            def reader(headers, method):
                try:
                    status, hdrs, body = self.request("/doc", headers, method)
                    outcomes.append((method, status, hdrs, body))
                except BaseException as exc:  # surface thread failures to the test
                    errors.append(exc)

            threads = [threading.Thread(target=reader, args=args) for args in cases]
            for t in threads:
                t.start()
            self.assertTrue(arrived.wait(timeout=10))

            # Every request has snapshotted the old immutable version under the
            # lock; publishing now cannot splice new headers onto old bytes.
            status, etag_new = self.server.publish(
                "/doc", "text/plain", b"brand-new-bytes", if_match=etag_old)
            self.assertEqual(status, "updated")
            release.set()
            for t in threads:
                t.join(timeout=10)
                self.assertFalse(t.is_alive())
            self.assertEqual(errors, [])
        finally:
            range_origin.RangeHandler._snapshot_hook = original_hook

        self.assertEqual(len(outcomes), 4)
        for method, status, hdrs, body in outcomes:
            self.assertEqual(hdrs["ETag"], etag_old)
            self.assertEqual(hdrs["Content-Type"], "text/plain")
            if status == 200:
                self.assertNotIn("Content-Range", hdrs)
                self.assertEqual(int(hdrs["Content-Length"]), len(b"old-bytes"))
                self.assertEqual(body, b"old-bytes" if method == "GET" else b"")
            else:
                self.assertEqual(status, 206)
                self.assertEqual(hdrs["Content-Range"], "bytes 2-5/9")
                self.assertEqual(int(hdrs["Content-Length"]), 4)
                self.assertEqual(body, b"d-by" if method == "GET" else b"")

        # After publication, fresh requests observe the new version coherently.
        for headers, method in cases:
            status, hdrs, body = self.request("/doc", headers, method)
            self.assertEqual(hdrs["ETag"], etag_new)
            if status == 200:
                self.assertEqual(int(hdrs["Content-Length"]),
                                 len(b"brand-new-bytes"))
                self.assertEqual(body,
                                 b"brand-new-bytes" if method == "GET" else b"")
            else:
                self.assertEqual(hdrs["Content-Range"], "bytes 2-5/15")
                self.assertEqual(int(hdrs["Content-Length"]), 4)
                self.assertEqual(body, b"and-" if method == "GET" else b"")

    def test_concurrent_reads_never_observe_mixed_versions(self):
        # Every response must be internally consistent with one complete,
        # actually published version: its ETag's declared total length must
        # match Content-Length / Content-Range and the returned bytes.
        _, etag_old = self.server.publish("/mix", "text/plain", b"0123456789")
        versions = {etag_old: b"0123456789"}
        versions_lock = threading.Lock()
        stop = threading.Event()
        failures = []

        def reader():
            cases = (
                ({}, "GET", None), ({}, "HEAD", None),
                ({"Range": "bytes=1-4"}, "GET", slice(1, 5)),
                ({"Range": "bytes=-3"}, "HEAD", None),
            )
            while not stop.is_set():
                for headers, method, expected_slice in cases:
                    try:
                        status, hdrs, body = self.request("/mix", headers, method)
                    except Exception as exc:  # pragma: no cover - diagnostics
                        failures.append(exc)
                        return
                    etag = hdrs["ETag"]
                    with versions_lock:
                        full = versions.get(etag)
                    if full is None:
                        failures.append(f"unknown etag {etag}")
                        return
                    total = len(full)
                    if status == 200:
                        if "Content-Range" in hdrs:
                            failures.append("Content-Range on 200")
                        if int(hdrs["Content-Length"]) != total:
                            failures.append("length/version mismatch")
                        if method == "GET" and body != full:
                            failures.append("full body mismatch")
                        if method == "HEAD" and body:
                            failures.append("HEAD returned a body")
                    elif status == 206:
                        cr = hdrs["Content-Range"]
                        declared = int(hdrs["Content-Length"])
                        if not cr.endswith(f"/{total}"):
                            failures.append(f"range total mismatch: {cr}")
                        # Content-Length describes the selected entity for both
                        # GET and HEAD; only GET actually carries the bytes.
                        if method == "GET":
                            if len(body) != declared or body != full[expected_slice]:
                                failures.append("range body mismatch")
                        elif body:
                            failures.append("HEAD returned a body")
                    else:
                        failures.append(f"unexpected status {status}")

        readers = [threading.Thread(target=reader) for _ in range(3)]
        for t in readers:
            t.start()
        etag = etag_old
        for i in range(1, 6):
            new_body = f"body-{i}-padding".encode()
            status, etag = self.server.publish("/mix", "text/plain", new_body,
                                               if_match=etag)
            self.assertEqual(status, "updated")
            with versions_lock:
                versions[etag] = new_body
        stop.set()
        for t in readers:
            t.join()
        self.assertEqual(failures, [])

        status, hdrs, body = self.request("/mix")
        self.assertEqual((status, body, hdrs["ETag"]),
                         (200, b"body-5-padding", etag))


if __name__ == "__main__":
    unittest.main()
