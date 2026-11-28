import hashlib
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from http.client import HTTPConnection

import range_origin
from range_origin import RangeOrigin
from origin_mirror import MirrorImportError, MirrorOrigin, capture
from sparse_reader import read_sparse


def sha(body):
    return hashlib.sha256(body).hexdigest()


class RunningOrigin:
    """Start a RangeOrigin/MirrorOrigin on a loopback port."""

    def __init__(self, server):
        self.server = server
        self.worker = threading.Thread(target=server.serve_forever)
        self.worker.start()

    def request(self, path, method="GET", headers=None):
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

    def close(self):
        if getattr(self, "_closed", False):
            return
        self._closed = True
        self.server.shutdown()
        self.worker.join(timeout=10)
        self.server.server_close()


def start_origin(resources, range_window=None):
    return RunningOrigin(RangeOrigin(("127.0.0.1", 0), resources,
                                     range_window=range_window))


def start_mirror(store, range_window=None):
    return RunningOrigin(MirrorOrigin(("127.0.0.1", 0), store,
                                      range_window=range_window))


def expected_entry(manifest, path):
    mime, etag, digest, size = manifest[path]
    return mime, etag, digest, size


def write_script(directory, name, source):
    path = os.path.join(directory, name)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(source)
    return path


PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

CRASH_IMPORT = r'''
import json, os, sys
sys.path.insert(0, sys.argv[1])
from origin_mirror import MirrorOrigin

store, manifest_path, payload_path, digest, code = sys.argv[2:7]
with open(manifest_path, "r", encoding="utf-8") as handle:
    manifest = json.load(handle)
with open(payload_path, "rb") as handle:
    body = handle.read()

def records():
    yield (digest, body)
    # Delivered the content record but exit before the iterator ends normally.
    os._exit(int(code))

MirrorOrigin(("127.0.0.1", 0), store).refresh(manifest, records())
sys.exit(99)
'''

OBSERVE_STORE = r'''
import json, sys
sys.path.insert(0, sys.argv[1])
from origin_mirror import MirrorOrigin

store, out_path = sys.argv[2], sys.argv[3]
mirror = MirrorOrigin(("127.0.0.1", 0), store)
paths = {path: [mime, etag, body.hex()]
         for path, (mime, body, etag) in mirror.resources.items()}
with open(out_path, "w", encoding="utf-8") as handle:
    json.dump({"digests": sorted(mirror.known_digests()), "paths": paths}, handle)
'''


class OriginMirrorTest(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.store = os.path.join(self.tempdir.name, "mirror-store")
        os.makedirs(self.store)

    # -- scenario 1: differential capture and delivery ----------------------

    def test_differential_import_serves_captured_snapshot(self):
        origin_a = start_origin({
            "/pkg": ("text/plain", b"pkg-shared"),
            "/index": ("text/plain", b"index-old"),
            "/retired": ("text/plain", b"retired-old"),
        })
        self.addCleanup(origin_a.close)
        mirror = start_mirror(self.store, range_window=16)
        self.addCleanup(mirror.close)

        manifest_a, payloads_a = capture(origin_a.server,
                                        mirror.server.known_digests())
        self.assertEqual(len(payloads_a), 3)
        mirror.server.refresh(manifest_a, payloads_a)

        origin_b = start_origin({
            "/pkg": ("application/json", b"pkg-shared"),  # same bytes, new MIME
            "/index": ("text/plain", b"index-shared-new"),
            "/extra": ("text/plain", b"index-shared-new"),  # shared content
            # /retired is absent
        })
        self.addCleanup(origin_b.close)

        manifest_b, payloads_b = capture(origin_b.server,
                                        mirror.server.known_digests())
        self.assertEqual(len(payloads_b), 1)
        self.assertEqual(payloads_b[0], (sha(b"index-shared-new"),
                                         b"index-shared-new"))

        # Publish on B after capture but before the payloads are consumed.
        status, later_etag = origin_b.server.publish(
            "/index", "text/plain", b"index-published-later",
            if_match=manifest_b["/index"][1])
        self.assertEqual(status, "updated")
        self.assertNotEqual(later_etag, manifest_b["/index"][1])

        mirror.server.refresh(manifest_b, payloads_b)

        # /pkg: new MIME and B's ETag, bytes reused without a payload record.
        mime, etag, _digest, size = expected_entry(manifest_b, "/pkg")
        status, headers, body = mirror.request("/pkg", "HEAD")
        self.assertEqual((status, body), (200, b""))
        self.assertEqual(headers["Content-Type"], mime)
        self.assertEqual(headers["ETag"], etag)
        self.assertEqual(int(headers["Content-Length"]), size)
        self.assertEqual(headers["X-Range-Window"], "16")

        # /index and /extra share one payload but each keep their own MIME/ETag.
        for path in ("/index", "/extra"):
            mime, etag, _digest, _size = expected_entry(manifest_b, path)
            status, headers, body = mirror.request(path)
            self.assertEqual((status, body), (200, b"index-shared-new"))
            self.assertEqual(headers["Content-Type"], mime)
            self.assertEqual(headers["ETag"], etag)

        status, _headers, _body = mirror.request("/retired")
        self.assertEqual(status, 404)
        self.assertEqual(mirror.server.known_digests(),
                         {sha(b"pkg-shared"), sha(b"index-shared-new")})

        # Real Range request validated by the mirror's new ETag.
        index_etag = manifest_b["/index"][1]
        status, headers, body = mirror.request(
            "/index", headers={"Range": "bytes=2-5", "If-Range": index_etag})
        self.assertEqual((status, body), (206, b"dex-"))
        self.assertEqual(headers["ETag"], index_etag)
        self.assertEqual(headers["Content-Range"],
                         f"bytes 2-5/{len(b'index-shared-new')}")
        self.assertEqual(int(headers["Content-Length"]), 4)

        # A stale If-Range falls back to the complete captured representation.
        status, headers, body = mirror.request(
            "/index", headers={"Range": "bytes=2-5", "If-Range": later_etag})
        self.assertEqual((status, body), (200, b"index-shared-new"))
        self.assertEqual(headers["ETag"], index_etag)

        # The unchanged sparse reader works against the mirrored window origin.
        parts = read_sparse(mirror.url, "/pkg", [(0, 2), (5, 8)],
                            max_gets=1, budget=9)
        self.assertEqual(parts, [b"pkg", b"hare"])

        print(f"differential payload records: {len(payloads_b)} "
              f"for {len(manifest_b)} manifest entries")

    # -- scenario 2: failure, crash and retry -------------------------------

    def _manifest_json(self, manifest):
        path = os.path.join(self.tempdir.name, "manifest.json")
        with open(path, "w", encoding="utf-8") as handle:
            json.dump({key: list(value) for key, value in manifest.items()}, handle)
        return path

    def test_bad_payload_then_interrupted_process_then_retry(self):
        origin_a = start_origin({
            "/pkg": ("text/plain", b"pkg-shared"),
            "/index": ("text/plain", b"index-old"),
            "/retired": ("text/plain", b"retired-old"),
        })
        self.addCleanup(origin_a.close)
        mirror = start_mirror(self.store, range_window=16)
        self.addCleanup(mirror.close)
        manifest_a, payloads_a = capture(origin_a.server,
                                        mirror.server.known_digests())
        mirror.server.refresh(manifest_a, payloads_a)

        old_known = mirror.server.known_digests()
        old_etags = {path: manifest_a[path][1] for path in manifest_a}
        old_body = b"index-old"

        origin_b = start_origin({
            "/pkg": ("application/json", b"pkg-shared"),
            "/index": ("text/plain", b"index-shared-new"),
            "/extra": ("text/plain", b"index-shared-new"),
        })
        self.addCleanup(origin_b.close)
        manifest_b, payloads_b = capture(origin_b.server, old_known)
        self.assertEqual(len(payloads_b), 1)
        digest, good_body = payloads_b[0]

        # Equal-length wrong bytes must be rejected without touching the copy.
        wrong = bytes([good_body[0] ^ 0xFF]) + good_body[1:]
        self.assertEqual(len(wrong), len(good_body))
        with self.assertRaises(MirrorImportError):
            mirror.server.refresh(manifest_b, [(digest, wrong)])

        for path in ("/pkg", "/index", "/retired"):
            status, headers, body = mirror.request(path)
            self.assertEqual(status, 200)
            self.assertEqual(headers["ETag"], old_etags[path])
        self.assertEqual(mirror.request("/index")[2], b"index-old")
        self.assertEqual(mirror.request("/retired")[2], b"retired-old")
        self.assertEqual(mirror.server.known_digests(), old_known)
        self.assertEqual(mirror.request("/pkg")[1]["Content-Type"], "text/plain")

        # A separate process delivers the right payload record and exits during
        # iteration, before the import can commit.
        mirror.close()
        crash_script = write_script(self.tempdir.name, "crash_import.py",
                                    CRASH_IMPORT)
        manifest_path = self._manifest_json(manifest_b)
        payload_path = os.path.join(self.tempdir.name, "payload.bin")
        with open(payload_path, "wb") as handle:
            handle.write(good_body)
        crashed = subprocess.run(
            [sys.executable, crash_script, PROJECT_DIR, self.store,
             manifest_path, payload_path, digest, "23"],
            capture_output=True, timeout=30)
        self.assertEqual(crashed.returncode, 23, crashed.stderr)

        # Reopening after the crash still serves the previous complete copy.
        reopened = start_mirror(self.store, range_window=16)
        self.addCleanup(reopened.close)
        for path in ("/pkg", "/index", "/retired"):
            status, headers, body = reopened.request(path)
            self.assertEqual(status, 200)
            self.assertEqual(headers["ETag"], old_etags[path])
        self.assertEqual(reopened.request("/index")[2], b"index-old")
        self.assertEqual(reopened.request("/retired")[2], b"retired-old")
        self.assertEqual(reopened.server.known_digests(), old_known)
        self.assertEqual(reopened.request("/extra")[0], 404)

        # Retry may deliver an already-known digest again, at most once each.
        retry_payloads = [(manifest_b["/pkg"][2], b"pkg-shared"),
                          (digest, good_body)]
        reopened.server.refresh(manifest_b, retry_payloads)

        new_etags = {path: manifest_b[path][1] for path in manifest_b}
        for path in ("/pkg", "/index", "/extra"):
            status, headers, body = reopened.request(path)
            self.assertEqual(status, 200)
            self.assertEqual(headers["Content-Length"],
                             str(manifest_b[path][3]))
            self.assertEqual(headers["ETag"], new_etags[path])
        self.assertEqual(reopened.request("/index")[2], b"index-shared-new")
        self.assertEqual(reopened.request("/extra")[2], b"index-shared-new")
        self.assertEqual(reopened.request("/retired")[0], 404)
        self.assertEqual(reopened.request("/pkg")[1]["Content-Type"],
                         "application/json")
        self.assertEqual(reopened.server.known_digests(),
                         {sha(b"pkg-shared"), sha(b"index-shared-new")})
        retried_http = {
            "/index": (reopened.request("/index")[0],
                       reopened.request("/index")[1]["ETag"],
                       reopened.request("/index")[2]),
            "/pkg": (reopened.request("/pkg")[0],
                     reopened.request("/pkg")[1]["ETag"],
                     reopened.request("/pkg")[2]),
        }

        # Reopen the committed result from yet another process and verify it.
        reopened.close()
        observe_script = write_script(self.tempdir.name, "observe_store.py",
                                      OBSERVE_STORE)
        report_path = os.path.join(self.tempdir.name, "report.json")
        observed = subprocess.run(
            [sys.executable, observe_script, PROJECT_DIR, self.store, report_path],
            capture_output=True, timeout=30)
        self.assertEqual(observed.returncode, 0, observed.stderr)
        with open(report_path, "r", encoding="utf-8") as handle:
            report = json.load(handle)
        self.assertEqual(set(report["paths"]), set(manifest_b))
        for path, (mime, etag, body) in report["paths"].items():
            self.assertEqual((mime, etag, bytes.fromhex(body)),
                             (manifest_b[path][0], manifest_b[path][1],
                              b"pkg-shared" if path == "/pkg"
                              else b"index-shared-new"))
        self.assertEqual(set(report["digests"]),
                         {sha(b"pkg-shared"), sha(b"index-shared-new")})

        final = start_mirror(self.store, range_window=16)
        self.addCleanup(final.close)
        for path in ("/pkg", "/index", "/extra"):
            status, headers, body = final.request(path)
            self.assertEqual(status, 200)
            self.assertEqual(headers["ETag"], new_etags[path])
        self.assertEqual(final.request("/retired")[0], 404)
        print("retry delivered these payload records: "
              + ", ".join(digest for digest, _ in retry_payloads))
        print("interrupted restart served old copy: "
              f"/index ETag={old_etags['/index']} body={old_body!r}")
        print("successful restart served new copy: "
              f"/index ETag={retried_http['/index'][1]} "
              f"body={retried_http['/index'][2]!r}; "
              f"/pkg ETag={retried_http['/pkg'][1]} "
              f"body={retried_http['/pkg'][2]!r}")

    # -- snapshot isolation across an in-flight Range response --------------

    def test_inflight_range_response_keeps_old_version(self):
        mirror = start_mirror(self.store)
        self.addCleanup(mirror.close)
        old_body = b"0123456789"
        old_etag = '"old-version"'
        mirror.server.refresh(
            {"/doc": ("text/plain", old_etag, sha(old_body), len(old_body))},
            [(sha(old_body), old_body)])
        self.assertEqual(mirror.request("/doc")[1]["ETag"], old_etag)

        arrived = threading.Event()
        release = threading.Event()
        self.addCleanup(release.set)
        original_hook = range_origin.RangeHandler._snapshot_hook

        def blocking_hook(handler):
            arrived.set()
            self.assertTrue(release.wait(timeout=10))

        range_origin.RangeHandler._snapshot_hook = blocking_hook
        self.addCleanup(lambda: setattr(
            range_origin.RangeHandler, "_snapshot_hook", original_hook))
        outcome = {}

        fetched = threading.Event()

        def fetch():
            outcome["result"] = mirror.request(
                "/doc", headers={"Range": "bytes=2-5", "If-Range": old_etag})
            fetched.set()

        worker = threading.Thread(target=fetch)
        worker.start()
        self.assertTrue(arrived.wait(timeout=10))
        self.assertFalse(fetched.is_set())

        new_body = b"abcdefghijklmn"
        new_etag = '"new-version"'
        mirror.server.refresh(
            {"/doc": ("text/plain", new_etag, sha(new_body), len(new_body))},
            [(sha(new_body), new_body)])

        release.set()
        worker.join(timeout=10)
        self.assertFalse(worker.is_alive())

        self.assertTrue(fetched.is_set())
        status, headers, body = outcome["result"]
        self.assertEqual((status, body), (206, b"2345"))
        self.assertEqual(headers["ETag"], old_etag)
        self.assertEqual(headers["Content-Range"], "bytes 2-5/10")
        self.assertEqual(int(headers["Content-Length"]), 4)

        status, headers, body = mirror.request("/doc")
        self.assertEqual((status, body), (200, new_body))
        self.assertEqual(headers["ETag"], new_etag)
        self.assertEqual(int(headers["Content-Length"]), 14)
        self.assertEqual(mirror.request(
            "/doc", headers={"Range": "bytes=0-3",
                             "If-Range": new_etag})[2], b"abcd")


class MirrorValidationTest(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.store = os.path.join(self.tempdir.name, "store")
        os.makedirs(self.store)
        self.mirror = MirrorOrigin(("127.0.0.1", 0), self.store)
        self.addCleanup(self.mirror.server_close)

    def manifest(self, body=b"seed", mime="text/plain", etag='"e1"', path="/a"):
        return {path: (mime, etag, sha(body), len(body))}

    def test_capture_limits_raise_value_error(self):
        origin = start_origin({f"/p{i}": ("text/plain", b"x") for i in range(17)})
        self.addCleanup(origin.close)
        with self.assertRaises(ValueError):
            capture(origin.server, set())
        with self.assertRaises(ValueError):
            capture({"/big": ("text/plain", b"x" * (1024 * 1024 + 1),
                              '"e"')}, set())
        with self.assertRaises(ValueError):
            capture({"/a": ("text/plain", b"x", '"e"')},
                    {f"{i:064x}" for i in range(17)})

    def test_empty_manifest_commits_an_empty_copy(self):
        self.mirror.refresh({}, [])
        self.assertEqual(self.mirror.known_digests(), set())
        self.assertEqual(self.mirror.resources, {})
        reopened = MirrorOrigin(("127.0.0.1", 0), self.store)
        try:
            self.assertEqual(reopened.resources, {})
        finally:
            reopened.server_close()

    def test_import_rejects_incomplete_or_inconsistent_input(self):
        body = b"correct"
        manifest = self.manifest(body)

        with self.assertRaises(MirrorImportError):  # missing payload
            self.mirror.refresh(manifest, [])
        with self.assertRaises(MirrorImportError):  # unexpected digest
            self.mirror.refresh(manifest, [("0" * 64, body)])
        with self.assertRaises(MirrorImportError):  # duplicate record
            self.mirror.refresh(manifest, [(sha(body), body)] * 2)
        with self.assertRaises(MirrorImportError):  # wrong length
            self.mirror.refresh(manifest, [(sha(body), body[:-1])])
        with self.assertRaises(MirrorImportError):  # wrong content
            self.mirror.refresh(manifest, [(sha(body), b"corrupt")])
        with self.assertRaises(MirrorImportError):  # malformed manifest entry
            self.mirror.refresh({"/a": ("text/plain", "weak", "0" * 64, 1)}, [])

        def exploding():
            yield (sha(body), b"cor")
            raise RuntimeError("channel closed")

        with self.assertRaises(MirrorImportError):  # input interrupted
            self.mirror.refresh(manifest, exploding())

        # No failed attempt committed anything.
        self.assertEqual(self.mirror.resources, {})
        self.assertEqual(self.mirror.known_digests(), set())

    def test_failed_import_preserves_previous_copy_and_retry_works(self):
        old = b"old"
        self.mirror.refresh(self.manifest(old, etag='"old"'), [(sha(old), old)])
        new = b"new!"
        new_manifest = self.manifest(new, mime="application/json", etag='"new"')
        with self.assertRaises(MirrorImportError):
            self.mirror.refresh(new_manifest, [(sha(new), b"bad")])
        self.assertEqual(self.mirror.resources["/a"][1], old)
        self.assertEqual(self.mirror.resources["/a"][2], '"old"')
        self.assertEqual(self.mirror.known_digests(), {sha(old)})

        self.mirror.refresh(new_manifest, [(sha(new), new)])
        mime, body, etag = self.mirror.resources["/a"]
        self.assertEqual((mime, body, etag), ("application/json", new, '"new"'))


if __name__ == "__main__":
    unittest.main()
