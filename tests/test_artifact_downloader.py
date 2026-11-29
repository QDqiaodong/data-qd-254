"""Loopback acceptance tests for :mod:`artifact_downloader`.

Every scenario drives real HTTP over loopback TCP through ``ScriptedOrigin``, a
live origin that records the actual requests it serves and can return a wrong
block digest or a short 206 body.  Process-exit scenarios run the downloader in
a child interpreter that calls ``os._exit`` from an ``on_checkpoint`` callback.
"""
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from artifact_downloader import DATA_NAME, DownloadError, download_artifact

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def run_child_for(origin, root, body, block_size, etag, dst, work, mode,
                  max_gets=16, budget=None):
    """Run ``CHILD`` in a fresh interpreter against ``origin``."""
    manifest = make_manifest(body, block_size, etag)
    manifest_path = os.path.join(root, "manifest.json")
    with open(manifest_path, "w", encoding="utf-8") as handle:
        json.dump(manifest, handle)
    script = os.path.join(root, "child.py")
    with open(script, "w", encoding="utf-8") as handle:
        handle.write(CHILD)
    if budget is None:
        budget = len(body)
    return subprocess.run(
        [sys.executable, script, PROJECT_DIR, origin.url, "/artifact",
         manifest_path, dst, work, str(max_gets), str(budget), mode],
        capture_output=True, timeout=60)


def sha(body):
    return hashlib.sha256(body).hexdigest()


def make_manifest(body, block_size, etag):
    blocks = [sha(body[offset:offset + block_size])
              for offset in range(0, len(body), block_size)]
    return {"etag": etag, "size": len(body), "block_size": block_size,
            "blocks": blocks}


class ScriptedOrigin:
    """A live origin with a fixed body/ETag and a per-GET action plan.

    GET actions are consumed in arrival order: ``None`` serves the real bytes,
    ``"baddigest"`` sends perfectly valid 206 headers with an equal-length but
    corrupted body and ``"truncate"`` declares the full length but closes after
    the first byte.  Every request is recorded as ``(method, headers, action)``.
    """

    def __init__(self, path, body, etag, range_window=None):
        self.path = path
        self.body = body
        self.etag = etag
        self.range_window = range_window
        self.plan = []
        self.records = []
        self.lock = threading.Lock()
        origin = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_HEAD(self):
                origin._respond(self, send_body=False)

            def do_GET(self):
                origin._respond(self, send_body=True)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.worker = threading.Thread(target=self.server.serve_forever)
        self.worker.start()

    @property
    def url(self):
        host, port = self.server.server_address
        return f"http://{host}:{port}"

    def set_version(self, body, etag):
        with self.lock:
            self.body = body
            self.etag = etag

    def set_plan(self, plan):
        with self.lock:
            self.plan = list(plan)
            self.records = []

    def snapshot(self):
        with self.lock:
            return list(self.records)

    def gets(self):
        return [record for record in self.snapshot() if record[0] == "GET"]

    def head_count(self):
        return sum(1 for record in self.snapshot() if record[0] == "HEAD")

    def close(self):
        self.server.shutdown()
        self.worker.join(timeout=10)
        self.server.server_close()

    # -- request handling ---------------------------------------------------

    def _respond(self, handler, send_body):
        with self.lock:
            if handler.path != self.path:
                self.records.append((handler.command, {}, "missing"))
                handler.send_response(404)
                handler.send_header("Content-Length", "0")
                handler.end_headers()
                return
            action = None
            if handler.command == "GET":
                action = self.plan.pop(0) if self.plan else None
            self.records.append((handler.command, dict(handler.headers), action))
            body = self.body
            etag = self.etag
            window = self.range_window

        if handler.command == "HEAD":
            handler.send_response(200)
            handler.send_header("ETag", etag)
            handler.send_header("Content-Length", str(len(body)))
            if window is not None:
                handler.send_header("X-Range-Window", str(window))
            handler.end_headers()
            return

        range_header = handler.headers.get("Range")
        if_range = handler.headers.get("If-Range")
        if if_range is not None and if_range != etag:
            range_header = None
        if range_header is None:
            handler.send_response(200)
            handler.send_header("ETag", etag)
            handler.send_header("Content-Length", str(len(body)))
            handler.end_headers()
            if send_body:
                handler.wfile.write(body)
            return
        spec = range_header[len("bytes="):]
        start_text, _, end_text = spec.partition("-")
        start, end = int(start_text), int(end_text)
        part = body[start:end + 1]
        if action == "baddigest":
            part = bytes([part[0] ^ 0xFF]) + part[1:]
        handler.send_response(206)
        handler.send_header("ETag", etag)
        handler.send_header("Content-Range", f"bytes {start}-{end}/{len(body)}")
        handler.send_header("Content-Length", str(len(body[start:end + 1])))
        handler.end_headers()
        if not send_body:
            return
        if action == "truncate":
            if part:
                handler.wfile.write(part[:-1])
                handler.wfile.flush()
            handler.close_connection = True
            return
        handler.wfile.write(part)


CHILD = r'''
import json, os, sys
sys.path.insert(0, sys.argv[1])
import artifact_downloader as ad
from artifact_downloader import download_artifact

url, path, manifest_path, dst, work_dir = sys.argv[2:7]
max_gets, budget, mode = int(sys.argv[7]), int(sys.argv[8]), sys.argv[9]
with open(manifest_path, "r", encoding="utf-8") as handle:
    manifest = json.load(handle)

if mode == "at-replace":
    real_replace = ad.os.replace

    def replace_then_exit(source, target):
        real_replace(source, target)
        if os.path.abspath(target) == os.path.abspath(dst):
            os._exit(43)

    ad.os.replace = replace_then_exit

def checkpoint(kind, index):
    if mode == "before-install" and kind == "before-install":
        os._exit(41)
    if mode == "block-ready" and kind == "block-ready":
        os._exit(42)

status, verified = download_artifact(
    url, path, manifest, dst, work_dir, max_gets=max_gets, budget=budget,
    on_checkpoint=checkpoint)
print(json.dumps([status, verified]))
'''


class DownloaderTest(unittest.TestCase):
    BODY = b"AAAABBBBCCCCDDDDEE"

    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.root = self.tempdir.name

    def work(self, name="work"):
        path = os.path.join(self.root, name)
        os.makedirs(path, exist_ok=True)
        return path

    def dst(self, name="artifact.bin"):
        return os.path.join(self.root, name)

    def start(self, body, etag, window):
        origin = ScriptedOrigin("/artifact", body, etag, range_window=window)
        self.addCleanup(origin.close)
        return origin

    def seed_prefix(self, origin, work, dst, body, block_size, etag, blocks,
                    budget, max_gets):
        """Stage the first ``blocks`` blocks and leave an old dst in place."""
        manifest = make_manifest(body, block_size, etag)
        with open(dst, "wb") as handle:
            handle.write(b"old-artifact")
        status, verified = download_artifact(
            origin.url, "/artifact", manifest, dst, work,
            max_gets=max_gets, budget=budget)
        self.assertEqual(status, "partial")
        self.assertEqual(verified, list(range(blocks)))
        return manifest

    def corrupt_block(self, work, block_size, index):
        path = os.path.join(work, DATA_NAME)
        with open(path, "r+b") as handle:
            handle.seek(index * block_size)
            handle.write(b"XXXX")
            handle.flush()
            os.fsync(handle.fileno())

    def work_size(self, work, dst):
        total = 0
        for name in os.listdir(work):
            full = os.path.join(work, name)
            if os.path.isfile(full) and full != dst:
                total += os.stat(full).st_size
        return total

    # -- scenario 1: damaged reopen, window/budget selection, splitting -----

    def test_scenario_one_budgeted_resume(self):
        body = self.BODY
        block_size = 4
        etag = '"strong-v1"'
        dst = self.dst()

        # Lossless reopen: the two remaining blocks fit one 6-byte GET, which
        # is narrower than the 10-byte window and budget, then install.
        origin10 = self.start(body, etag, window=10)
        work = self.work("lossless")
        manifest = self.seed_prefix(origin10, work, dst, body, block_size, etag,
                                    3, budget=12, max_gets=3)
        origin10.set_plan([None] * 8)
        status, verified = download_artifact(
            origin10.url, "/artifact", manifest, dst, work,
            max_gets=1, budget=10)
        self.assertEqual((status, verified), ("installed", [0, 1, 2, 3, 4]))
        with open(dst, "rb") as handle:
            self.assertEqual(handle.read(), body)
        self.assertEqual([r[1]["Range"] for r in origin10.gets()],
                         ["bytes=12-17"])
        self.assertEqual(origin10.head_count(), 1)  # one validating HEAD
        print(f"lossless reopen → GET {origin10.gets()[-1][1]['Range']}, "
              f"installed {body!r}")

        # Damaged reopen with window=budget=10: block 1 only adds 4 bytes but
        # blocks 3+4 add 6, so 12-17 is read; the old dst stays readable.
        origin10.set_plan([])
        work = self.work("damaged-10")
        manifest = self.seed_prefix(origin10, work, dst, body, block_size, etag,
                                    3, budget=12, max_gets=3)
        self.corrupt_block(work, block_size, 1)
        origin10.set_plan([None] * 8)
        status, verified = download_artifact(
            origin10.url, "/artifact", manifest, dst, work,
            max_gets=1, budget=10)
        gets = [r[1]["Range"] for r in origin10.gets()]
        self.assertEqual(gets, ["bytes=12-17"])
        self.assertEqual((status, verified), ("partial", [0, 2, 3, 4]))
        with open(dst, "rb") as handle:
            self.assertEqual(handle.read(), b"old-artifact")
        with open(os.path.join(work, DATA_NAME), "rb") as handle:
            staged = handle.read()
        self.assertEqual(staged[0:4], b"AAAA")   # block 0 still usable
        self.assertEqual(staged[4:8], b"XXXX")   # damaged block 1 not revived
        self.assertEqual(staged[8:12], b"CCCC")  # block 2 still usable
        self.assertEqual(staged[12:18], body[12:18])  # newly verified 3+4
        print(f"damaged reopen window=budget=10 → GET {gets}, "
              f"new bytes=6, old dst kept, verified={verified}")

        # Same damaged state, window=budget=12: one GET 4-15 adds 8 bytes and
        # the already-verified middle block still costs its real 4 bytes.
        origin12 = self.start(body, etag, window=12)
        work = self.work("damaged-12")
        manifest = self.seed_prefix(origin12, work, dst, body, block_size, etag,
                                    3, budget=12, max_gets=3)
        self.corrupt_block(work, block_size, 1)
        origin12.set_plan([None] * 8)
        status, verified = download_artifact(
            origin12.url, "/artifact", manifest, dst, work,
            max_gets=1, budget=12)
        gets = [r[1]["Range"] for r in origin12.gets()]
        self.assertEqual(gets, ["bytes=4-15"])
        # Blocks 1 and 3 are supplied; block 4 (16-17) is not in this window.
        self.assertEqual((status, verified), ("partial", [0, 1, 2, 3]))
        with open(dst, "rb") as handle:
            self.assertEqual(handle.read(), b"old-artifact")
        print(f"damaged reopen window=budget=12 → GET {gets}, new bytes=8 "
              f"(verified block 2 bills 4 bytes), verified={verified}")

        # A window narrower than one block: the first block needs two GETs.
        origin2 = self.start(body, etag, window=2)
        work = self.work("split")
        with open(dst, "wb") as handle:
            handle.write(b"old-artifact")
        manifest = make_manifest(body, block_size, etag)
        status, verified = download_artifact(
            origin2.url, "/artifact", manifest, dst, work,
            max_gets=2, budget=4)
        self.assertEqual((status, verified), ("partial", [0]))
        self.assertEqual([r[1]["Range"] for r in origin2.gets()],
                         ["bytes=0-1", "bytes=2-3"])
        print(f"split block 0 across window=2 → "
              f"{[r[1]['Range'] for r in origin2.gets()]}, verified={verified}")
        status, verified = download_artifact(
            origin2.url, "/artifact", manifest, dst, work,
            max_gets=16, budget=len(body))
        self.assertEqual((status, verified), ("installed", [0, 1, 2, 3, 4]))
        with open(dst, "rb") as handle:
            self.assertEqual(handle.read(), body)
        print(f"multi-GET completion → installed, "
              f"GETs={[r[1]['Range'] for r in origin2.gets()]}")

        # Budget only fits half a *missing* block; covering it fully would need
        # to cross the 4-byte hole, so this run must send zero GETs.
        small = b"AAAABBBBCCCC"
        small_etag = '"small-v1"'
        small_origin = self.start(small, small_etag, window=2)
        with open(dst, "wb") as handle:
            handle.write(b"old-artifact")
        work = self.work("deferred")
        manifest = self.seed_prefix(small_origin, work, dst, small, block_size,
                                    small_etag, 2, budget=8, max_gets=4)
        before = len(small_origin.gets())
        status, verified = download_artifact(
            small_origin.url, "/artifact", manifest, dst, work,
            max_gets=2, budget=2)
        self.assertEqual((status, verified), ("deferred", [0, 1]))
        self.assertEqual(len(small_origin.gets()), before)
        with open(dst, "rb") as handle:
            self.assertEqual(handle.read(), b"old-artifact")
        print(f"budget=2, window=2 (half of missing block 2) → {status}, "
              f"zero GETs, verified={verified}")

        # The same 2-byte window with a 6-byte budget reaches only the 2-byte
        # final block; block 3 (4 bytes) stays missing.
        with open(dst, "wb") as handle:
            handle.write(b"old-artifact")
        tail_work = self.work("tail")
        manifest = self.seed_prefix(origin2, tail_work, dst, body, block_size,
                                    etag, 3, budget=12, max_gets=6)
        status, verified = download_artifact(
            origin2.url, "/artifact", manifest, dst, tail_work,
            max_gets=1, budget=6)
        last = origin2.gets()[-1][1]["Range"]
        self.assertEqual(last, "bytes=16-17")
        self.assertEqual((status, verified), ("partial", [0, 1, 2, 4]))
        print(f"budget=6, window=2 → GET {last}, verified={verified}")

    # -- scenario 2: digest, short read, version flip, then install ---------

    def test_scenario_two_digest_short_read_and_version(self):
        body = b"AAAABBBBCCCC"
        block_size = 4
        etag = '"manifest-v1"'
        dst = self.dst()
        work = self.work()
        manifest = make_manifest(body, block_size, etag)
        with open(dst, "wb") as handle:
            handle.write(b"old-artifact")

        origin = self.start(body, etag, window=4)
        origin.set_plan([None, "baddigest"])
        with self.assertRaises(DownloadError) as caught:
            download_artifact(origin.url, "/artifact", manifest, dst, work,
                              max_gets=2, budget=8)
        self.assertEqual(caught.exception.reason, "block-digest")
        with open(dst, "rb") as handle:
            self.assertEqual(handle.read(), b"old-artifact")
        self.assertEqual([r[1]["Range"] for r in origin.gets()],
                         ["bytes=0-3", "bytes=4-7"])
        print(f"bad block digest → block-digest; GETs="
              f"{[r[1]['Range'] for r in origin.gets()]}; dst kept")

        # Resume: the verified block 0 is never requested again.  The second
        # GET is short, so block 2 must not count as progress.
        origin.set_plan([None, "truncate"])
        with self.assertRaises(DownloadError) as caught:
            download_artifact(origin.url, "/artifact", manifest, dst, work,
                              max_gets=2, budget=8)
        self.assertEqual(caught.exception.reason, "upstream")
        resumed = [r[1]["Range"] for r in origin.gets()]
        self.assertEqual(resumed, ["bytes=4-7", "bytes=8-11"])
        with open(dst, "rb") as handle:
            self.assertEqual(handle.read(), b"old-artifact")
        print(f"short 206 → upstream; resume GETs={resumed} "
              f"(block 0 never re-requested)")

        # A different origin version answers origin-version with zero GETs.
        origin.set_plan([])
        origin.set_version(body, '"other-version"')
        with self.assertRaises(DownloadError) as caught:
            download_artifact(origin.url, "/artifact", manifest, dst, work,
                              max_gets=2, budget=8)
        self.assertEqual(caught.exception.reason, "origin-version")
        self.assertEqual(origin.gets(), [])
        print(f"foreign ETag → origin-version, zero GETs")

        # Restore the manifest version on another address and finish.
        restored = self.start(body, etag, window=4)
        restored.set_plan([None, "truncate"])
        status, verified = download_artifact(
            restored.url, "/artifact", manifest, dst, work,
            max_gets=2, budget=8)
        self.assertEqual((status, verified), ("installed", [0, 1, 2]))
        resumed = [r[1]["Range"] for r in restored.gets()]
        self.assertEqual(resumed, ["bytes=8-11"])
        with open(dst, "rb") as handle:
            self.assertEqual(handle.read(), body)
        print(f"restored origin → resumed at {resumed}, installed {body!r}")

    # -- scenario 2b: foreign work identity --------------------------------

    def test_foreign_work_identity_is_rejected_and_state_kept(self):
        body = b"AAAABBBBCCCC"
        etag = '"identity-v1"'
        dst = self.dst()
        other_dst = self.dst("other.bin")
        work = self.work()
        manifest = make_manifest(body, 4, etag)
        with open(dst, "wb") as handle:
            handle.write(b"old-artifact")
        origin = self.start(body, etag, window=4)
        status, verified = download_artifact(
            origin.url, "/artifact", manifest, dst, work,
            max_gets=1, budget=4)
        self.assertEqual((status, verified), ("partial", [0]))

        with self.assertRaises(DownloadError) as caught:
            download_artifact(origin.url, "/artifact", manifest, other_dst, work,
                              max_gets=1, budget=4)
        self.assertEqual(caught.exception.reason, "work-identity")
        with open(os.path.join(work, DATA_NAME), "rb") as handle:
            self.assertEqual(handle.read(4), body[:4])
        # The original task still resumes with its staged block intact.
        status, verified = download_artifact(
            origin.url, "/artifact", manifest, dst, work,
            max_gets=2, budget=8)
        self.assertEqual((status, verified), ("installed", [0, 1, 2]))
        with open(dst, "rb") as handle:
            self.assertEqual(handle.read(), body)
        print("foreign work identity → work-identity; state and resume kept")

    # -- scenario 3: crash at block-ready and before-install -----------------

    def test_scenario_three_process_exit_then_offline_install(self):
        size = 32800
        block_size = 8192
        body = bytes((index * 37 + 11) % 256 for index in range(size))
        etag = '"large-v1"'
        self.assertGreater(size, block_size + 16 * 1024)
        manifest = make_manifest(body, block_size, etag)
        self.assertGreater(len(manifest["blocks"]), 2)

        dst = self.dst()
        work = self.work()
        with open(dst, "wb") as handle:
            handle.write(b"old-artifact")
        origin = self.start(body, etag, window=block_size)

        manifest_path = os.path.join(self.root, "manifest.json")
        with open(manifest_path, "w", encoding="utf-8") as handle:
            json.dump(manifest, handle)
        script = os.path.join(self.root, "child.py")
        with open(script, "w", encoding="utf-8") as handle:
            handle.write(CHILD)

        def run_child(mode, max_gets, budget):
            return subprocess.run(
                [sys.executable, script, PROJECT_DIR, origin.url, "/artifact",
                 manifest_path, dst, work, str(max_gets), str(budget), mode],
                capture_output=True, timeout=60)

        first = run_child("block-ready", 16, size)
        self.assertEqual(first.returncode, 42, first.stderr)
        first_gets = [r[1]["Range"] for r in origin.gets()]
        self.assertEqual(len(first_gets), 1)

        second = run_child("before-install", 16, size)
        self.assertEqual(second.returncode, 41, second.stderr)
        all_gets = [r[1]["Range"] for r in origin.gets()]
        second_gets = all_gets[len(first_gets):]
        self.assertNotIn("bytes=0-8191", second_gets)
        self.assertGreater(len(second_gets), 1)

        staged = self.work_size(work, dst)
        self.assertLessEqual(staged, size + block_size + 16 * 1024)
        with open(dst, "rb") as handle:
            self.assertEqual(handle.read(), b"old-artifact")

        # The origin is gone: installing from the verified staged data must
        # need no network at all.
        origin.close()
        status, verified = download_artifact(
            origin.url, "/artifact", manifest, dst, work,
            max_gets=1, budget=1)
        self.assertEqual((status, verified), ("installed", list(range(5))))
        with open(dst, "rb") as handle:
            self.assertEqual(handle.read(), body)
        self.assertEqual(self.work_size(work, dst), 0)
        print(f"crash at block-ready → second run GETs={second_gets} "
              f"(kept block 0); crash at before-install → staged={staged} "
              f"<= {size + block_size + 16 * 1024}, old dst intact")
        print(f"origin stopped → installed offline, dst read back "
              f"{len(body)} bytes, work cleaned")

        status, verified = download_artifact(
            origin.url, "/artifact", manifest, dst, work,
            max_gets=1, budget=1)
        self.assertEqual((status, verified), ("installed", list(range(5))))
        print("repeat call → installed with no origin and no traffic")

        # Exit exactly at the atomic replace: dst becomes the new file and the
        # reopen confirms success, then removes the stale work state.
        work = self.work("at-replace")
        with open(dst, "wb") as handle:
            handle.write(b"old-artifact")
        replaced_origin = self.start(body, etag, window=block_size)
        at_replace = run_child_for(replaced_origin, self.root, body,
                                   block_size, etag, dst, work, "at-replace")
        self.assertEqual(at_replace.returncode, 43, at_replace.stderr)
        with open(dst, "rb") as handle:
            self.assertEqual(handle.read(), body)
        self.assertGreater(self.work_size(work, dst), 0)
        replaced_origin.close()
        status, verified = download_artifact(
            replaced_origin.url, "/artifact", manifest, dst, work,
            max_gets=1, budget=1)
        self.assertEqual((status, verified), ("installed", list(range(5))))
        self.assertEqual(self.work_size(work, dst), 0)
        print("exit at atomic replace → new dst complete, reopen cleaned state")

    # -- validation and origin failures -----------------------------------

    def test_invalid_arguments_raise_value_error(self):
        work = self.work()
        dst = self.dst()
        body = b"AAAABBBB"
        manifest = make_manifest(body, 4, '"v"')
        for kwargs in ({"max_gets": 0, "budget": 1},
                       {"max_gets": 17, "budget": 1},
                       {"max_gets": 1, "budget": 0},
                       {"max_gets": 1, "budget": 1024 * 1024 + 1},
                       {"max_gets": True, "budget": 1},
                       {"max_gets": 1, "budget": 1, "on_checkpoint": 3}):
            with self.assertRaises(ValueError, msg=str(kwargs)):
                download_artifact("http://127.0.0.1:9", "/a", manifest, dst,
                                  work, **kwargs)
        bad_manifests = [
            {"etag": '"v"', "size": 8, "block_size": 4, "blocks": ["0" * 64]},
            {"etag": '"v"', "size": 0, "block_size": 4, "blocks": []},
            {"etag": 'W/"v"', "size": 8, "block_size": 4,
             "blocks": ["0" * 64] * 2},
            {"etag": '"v"', "size": 8, "block_size": 4,
             "blocks": ["0" * 64, "A" * 64]},
            {"etag": '"v"', "size": 8, "block_size": 4,
             "blocks": ["0" * 64] * 2, "extra": 1},
        ]
        for manifest in bad_manifests:
            with self.assertRaises(ValueError, msg=str(manifest)):
                download_artifact("http://127.0.0.1:9", "/a", manifest, dst,
                                  work, max_gets=1, budget=1)
        with self.assertRaises(ValueError):
            download_artifact("http://127.0.0.1:9", "a", make_manifest(body, 4, '"v"'),
                              dst, work, max_gets=1, budget=1)
        with self.assertRaises(ValueError):
            download_artifact("http://127.0.0.1:9", "/a", make_manifest(body, 4, '"v"'),
                              os.path.join(work, "inside"), work,
                              max_gets=1, budget=1)
        with self.assertRaises(ValueError):
            download_artifact("http://127.0.0.1:9", "/a", make_manifest(body, 4, '"v"'),
                              dst, os.path.join(self.root, "absent"),
                              max_gets=1, budget=1)

    def test_origin_version_and_upstream_failures(self):
        body = b"AAAABBBBCCCC"
        manifest = make_manifest(body, 4, '"v1"')
        dst = self.dst()
        with open(dst, "wb") as handle:
            handle.write(b"old-artifact")

        # A mismatched length is a version error and sends no GET.
        work = self.work("length")
        longer = self.start(body + b"X", '"v1"', window=4)
        with self.assertRaises(DownloadError) as caught:
            download_artifact(longer.url, "/artifact", manifest, dst, work,
                              max_gets=1, budget=4)
        self.assertEqual(caught.exception.reason, "origin-version")
        self.assertEqual(longer.gets(), [])
        with open(dst, "rb") as handle:
            self.assertEqual(handle.read(), b"old-artifact")

        # An unreachable origin is an upstream failure, not a version error.
        with self.assertRaises(DownloadError) as caught:
            download_artifact("http://127.0.0.1:9", "/artifact", manifest, dst,
                              self.work("down"), max_gets=1, budget=4)
        self.assertEqual(caught.exception.reason, "upstream")

        # A resource the origin does not have is a version error.
        missing = self.start(body, '"v1"', window=4)
        missing.path = "/other"
        with self.assertRaises(DownloadError) as caught:
            download_artifact(missing.url, "/artifact", manifest, dst,
                              self.work("absent"), max_gets=1, budget=4)
        self.assertEqual(caught.exception.reason, "origin-version")

        # A HEAD without a read window defaults to 1 MiB.
        work = self.work("default-window")
        origin = self.start(body, '"v1"', window=None)
        status, verified = download_artifact(
            origin.url, "/artifact", manifest, dst, work,
            max_gets=4, budget=len(body))
        self.assertEqual((status, verified), ("installed", [0, 1, 2]))
        print("no X-Range-Window → default 1 MiB read window, installed")


if __name__ == "__main__":
    unittest.main()
