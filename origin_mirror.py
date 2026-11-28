"""Differential, persistent mirroring for :mod:`range_origin`.

``capture`` snapshots an origin into a plain manifest plus the payload records
that a peer does not already have.  ``MirrorOrigin`` imports such a manifest and
serves the last successfully imported copy over the normal HTTP read contract,
including ranges and the optional read window.

Payloads are content-addressed by SHA-256, so a peer that already holds an
unchanged body only receives the bodies it is missing.  Imports are built to a
new on-disk generation and published with one atomic ``CURRENT`` replacement,
so a crash always leaves either the old or the new complete copy, never a mix.
"""
import hashlib
import json
import os
import re
import secrets
import shutil
import threading
from collections.abc import Mapping

from range_origin import RangeOrigin

MAX_ITEMS = 16
MAX_CONTENT_SIZE = 1024 * 1024  # 1 MiB
_DIGEST_RE = re.compile(r"[0-9a-f]{64}\Z")
_GENERATION_RE = re.compile(r"gen-[0-9a-f]{16}\Z")

__all__ = ["capture", "MirrorOrigin", "MirrorImportError"]


class MirrorImportError(Exception):
    """A mirror import was incomplete, inconsistent or interrupted."""


def _digest(body):
    return hashlib.sha256(body).hexdigest()


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _valid_etag(value):
    # Strong validators are opaque; only reject empty values, weak tags and
    # values that could break the HTTP header line.
    return (isinstance(value, str) and bool(value)
            and not value.startswith("W/")
            and "\r" not in value and "\n" not in value)


def _valid_mime(value):
    return (isinstance(value, str) and bool(value)
            and "\r" not in value and "\n" not in value)


def _normalize_known(known_digests):
    if isinstance(known_digests, (str, bytes)) or known_digests is None:
        raise ValueError("known_digests must be an iterable of digests")
    try:
        known = set(known_digests)
    except TypeError as exc:
        raise ValueError("known_digests must be an iterable of digests") from exc
    if any(not isinstance(item, str) for item in known):
        raise ValueError("known_digests must contain strings")
    if len(known) > MAX_ITEMS:
        raise ValueError(f"known_digests may hold at most {MAX_ITEMS} digests")
    return known


def _snapshot_origin(origin):
    """Return a shallow copy of the origin's immutable resource mapping."""
    if hasattr(origin, "resources") and hasattr(origin, "_lock"):
        with origin._lock:
            return dict(origin.resources)
    if isinstance(origin, Mapping):
        return dict(origin)
    raise ValueError(
        "origin must be a RangeOrigin/MirrorOrigin or a resources mapping")


def _source_value(value):
    if (not isinstance(value, (tuple, list)) or len(value) != 3):
        raise ValueError("each origin resource must be (mime, body, etag)")
    mime, body, etag = value
    if not _valid_mime(mime):
        raise ValueError("mime must be a non-empty single-line string")
    if not isinstance(body, bytes):
        raise ValueError("body must be bytes")
    if not _valid_etag(etag):
        raise ValueError("etag must be a strong ETag")
    return mime, body, etag


def capture(origin, known_digests):
    """Capture a complete manifest and the payloads a peer still needs.

    ``origin`` is a :class:`~range_origin.RangeOrigin` (or any object exposing
    an immutable ``resources`` mapping and its ``_lock``), or a plain resources
    mapping of ``path -> (mime, body, etag)``.  The returned ``manifest`` maps
    each source path to ``(mime, etag, digest, size)``.  ``payloads`` is a list
    of ``(digest, bytes)`` records containing exactly the manifest digests that
    are not in ``known_digests``, once each.

    The snapshot is taken before this function returns; later publishing on the
    origin cannot change the manifest or any payload bytes.
    """
    known = _normalize_known(known_digests)
    snapshot = _snapshot_origin(origin)
    if len(snapshot) > MAX_ITEMS:
        raise ValueError(f"origin has more than {MAX_ITEMS} paths")

    manifest = {}
    bodies = {}
    order = []
    for path, value in snapshot.items():
        if not isinstance(path, str) or not path:
            raise ValueError("paths must be non-empty strings")
        mime, body, etag = _source_value(value)
        if len(body) > MAX_CONTENT_SIZE:
            raise ValueError(
                f"resource {path!r} exceeds {MAX_CONTENT_SIZE} bytes")
        digest = _digest(body)
        manifest[path] = (mime, etag, digest, len(body))
        if digest not in bodies:
            bodies[digest] = body
            order.append(digest)
    payloads = [(digest, bodies[digest])
                for digest in order if digest not in known]
    return manifest, payloads


def _parse_manifest(manifest):
    if not isinstance(manifest, Mapping):
        raise MirrorImportError("manifest must be a mapping")
    if len(manifest) > MAX_ITEMS:
        raise MirrorImportError(f"manifest exceeds {MAX_ITEMS} paths")
    entries = []
    sizes = {}
    for path, entry in manifest.items():
        if not isinstance(path, str) or not path:
            raise MirrorImportError("manifest paths must be non-empty strings")
        if (not isinstance(entry, (tuple, list)) or len(entry) != 4):
            raise MirrorImportError(
                f"manifest entry for {path!r} must be (mime, etag, digest, size)")
        mime, etag, digest, size = entry
        if not _valid_mime(mime):
            raise MirrorImportError(f"invalid mime for {path!r}")
        if not _valid_etag(etag):
            raise MirrorImportError(f"invalid strong ETag for {path!r}")
        if not isinstance(digest, str) or not _DIGEST_RE.fullmatch(digest):
            raise MirrorImportError(f"invalid digest for {path!r}")
        if (not _is_int(size) or not 0 <= size <= MAX_CONTENT_SIZE):
            raise MirrorImportError(f"invalid size for {path!r}")
        previous = sizes.setdefault(digest, size)
        if previous != size:
            raise MirrorImportError(
                f"conflicting sizes declared for digest {digest}")
        entries.append((path, mime, etag, digest, size))
    return entries, sizes


def _load_generation(gen_dir):
    manifest_path = os.path.join(gen_dir, "manifest.json")
    try:
        with open(manifest_path, "rb") as handle:
            document = json.loads(handle.read().decode("utf-8"))
    except (OSError, ValueError, UnicodeDecodeError) as exc:
        raise RuntimeError(f"mirror store is corrupt: {exc}") from exc
    if (not isinstance(document, dict) or document.get("version") != 1
            or not isinstance(document.get("paths"), list)):
        raise RuntimeError("mirror store is corrupt: invalid manifest")
    resources = {}
    for item in document["paths"]:
        if (not isinstance(item, list) or len(item) != 5
                or any(not isinstance(field, str)
                       for field in (item[0], item[1], item[2], item[3]))
                or not _is_int(item[4])):
            raise RuntimeError("mirror store is corrupt: invalid entry")
        path, mime, etag, digest, size = item
        try:
            with open(os.path.join(gen_dir, "blobs", digest), "rb") as handle:
                body = handle.read()
        except OSError as exc:
            raise RuntimeError(f"mirror store is corrupt: {exc}") from exc
        if len(body) != size or _digest(body) != digest:
            raise RuntimeError(f"mirror store is corrupt: blob {digest}")
        resources[path] = (mime, body, etag)
    return resources


def _load_store(store):
    """Return ``(resources, generation_dir_or_None)`` for a store."""
    current_path = os.path.join(store, "CURRENT")
    try:
        with open(current_path, "r", encoding="ascii") as handle:
            name = handle.read().strip()
    except FileNotFoundError:
        return {}, None
    except OSError as exc:
        raise RuntimeError(f"mirror store is corrupt: {exc}") from exc
    if not _GENERATION_RE.fullmatch(name):
        raise RuntimeError("mirror store is corrupt: invalid CURRENT")
    gen_dir = os.path.join(store, name)
    if not os.path.isdir(gen_dir):
        raise RuntimeError("mirror store is corrupt: missing generation")
    return _load_generation(gen_dir), gen_dir


def _clean_store(store, keep_name):
    """Remove temporary and unreferenced generations left by a crash."""
    try:
        names = os.listdir(store)
    except OSError:
        return
    for name in names:
        path = os.path.join(store, name)
        if name.startswith(".tmp-") or name.startswith(".CURRENT-"):
            try:
                if os.path.isdir(path):
                    shutil.rmtree(path, ignore_errors=True)
                else:
                    os.unlink(path)
            except OSError:
                pass
        elif (_GENERATION_RE.fullmatch(name) and name != keep_name):
            shutil.rmtree(path, ignore_errors=True)


def _fsync_dir(path):
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_file(path, data):
    with open(path, "wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())


class MirrorOrigin(RangeOrigin):
    """An HTTP origin serving the last successfully imported mirror copy.

    ``store`` is a local directory owned exclusively by this instance.  It is
    content-addressed per generation with an atomically replaced ``CURRENT``
    marker, so reopening the directory after a crash always finds one complete
    committed copy.
    """

    def __init__(self, address, store, range_window=None):
        try:
            store = os.fspath(store)
        except TypeError as exc:
            raise ValueError("store must be a filesystem path") from exc
        if not isinstance(store, str) or not store:
            raise ValueError("store must be a non-empty filesystem path")
        store = os.path.abspath(store)
        os.makedirs(store, exist_ok=True)
        if not os.path.isdir(store):
            raise ValueError("store must be a directory")
        resources, generation_dir = _load_store(store)
        keep = os.path.basename(generation_dir) if generation_dir else None
        _clean_store(store, keep)

        super().__init__(address, {}, range_window=range_window)
        with self._lock:
            self.resources = resources
        self._store = store
        self._generation_dir = generation_dir
        self._import_lock = threading.Lock()

    def known_digests(self):
        """Return the digests referenced by the committed copy."""
        with self._lock:
            return {_digest(value[1]) for value in self.resources.values()}

    def refresh(self, manifest, payloads):
        """Atomically import a complete copy described by ``manifest``.

        ``payloads`` yields ``(digest, bytes)`` records for missing bodies and
        may also repeat already-known bodies on a retry.  The copy is committed
        only after the payload iterator ends normally; any missing body, wrong
        content, duplicate record or interrupted input raises
        :class:`MirrorImportError` and leaves the old copy untouched.
        """
        entries, sizes = _parse_manifest(manifest)

        with self._lock:
            current = dict(self.resources)
        known = {}
        for _mime, body, _etag in current.values():
            known.setdefault(_digest(body), body)

        contents = {}
        for digest, size in sizes.items():
            body = known.get(digest)
            if body is None:
                continue
            if len(body) != size:
                raise MirrorImportError(
                    f"known content for {digest} has the wrong length")
            contents[digest] = body

        seen = set()
        iterator = None
        try:
            iterator = iter(payloads)
            while True:
                try:
                    record = next(iterator)
                except StopIteration:
                    break
                if (not isinstance(record, (tuple, list))
                        or len(record) != 2):
                    raise MirrorImportError(
                        "each payload record must be (digest, bytes)")
                digest, body = record
                if not isinstance(digest, str) or digest not in sizes:
                    raise MirrorImportError(
                        "payload digest is not present in the manifest")
                if digest in seen:
                    raise MirrorImportError(
                        f"more than one payload for digest {digest}")
                seen.add(digest)
                if not isinstance(body, bytes):
                    raise MirrorImportError("payload content must be bytes")
                if len(body) != sizes[digest]:
                    raise MirrorImportError(
                        f"payload length for {digest} does not match the manifest")
                if _digest(body) != digest:
                    raise MirrorImportError(
                        f"payload content for {digest} does not match its digest")
                contents[digest] = body
        except MirrorImportError:
            raise
        except Exception as exc:
            raise MirrorImportError(f"payload input was interrupted: {exc}") from exc
        finally:
            close = getattr(iterator, "close", None)
            if close is not None:
                try:
                    close()
                except Exception:
                    pass

        missing = [digest for digest in sizes if digest not in contents]
        if missing:
            raise MirrorImportError(
                "missing payload(s) for " + ", ".join(sorted(missing)))

        resources = {}
        for path, mime, etag, digest, _size in entries:
            resources[path] = (mime, contents[digest], etag)
        self._commit(entries, resources)

    def _commit(self, entries, resources):
        with self._import_lock:
            blobs = {}
            for mime, body, etag in resources.values():
                digest = _digest(body)
                blobs.setdefault(digest, body)

            name = "gen-" + secrets.token_hex(8)
            tmp_dir = os.path.join(self._store, ".tmp-" + secrets.token_hex(8))
            blob_dir = os.path.join(tmp_dir, "blobs")
            old_dir = self._generation_dir
            gen_dir = None
            current_tmp = None
            try:
                os.makedirs(blob_dir)
                for digest, body in blobs.items():
                    target = os.path.join(blob_dir, digest)
                    linked = False
                    if old_dir is not None:
                        source = os.path.join(old_dir, "blobs", digest)
                        try:
                            os.link(source, target)
                            linked = True
                        except OSError:
                            linked = False
                    if not linked:
                        _write_file(target, body)
                document = {"version": 1,
                            "paths": [[path, mime, etag, digest, size]
                                      for path, mime, etag, digest, size in entries]}
                _write_file(os.path.join(tmp_dir, "manifest.json"),
                            json.dumps(document, separators=(",", ":"))
                            .encode("utf-8"))
                _fsync_dir(blob_dir)
                _fsync_dir(tmp_dir)

                current_tmp = os.path.join(
                    self._store, ".CURRENT-" + secrets.token_hex(8))
                _write_file(current_tmp, (name + "\n").encode("ascii"))
                gen_dir = os.path.join(self._store, name)
                os.replace(tmp_dir, gen_dir)
                os.replace(current_tmp, os.path.join(self._store, "CURRENT"))
                _fsync_dir(self._store)
            except OSError as exc:
                shutil.rmtree(tmp_dir, ignore_errors=True)
                if gen_dir is not None:
                    shutil.rmtree(gen_dir, ignore_errors=True)
                if current_tmp is not None:
                    try:
                        os.unlink(current_tmp)
                    except OSError:
                        pass
                raise MirrorImportError(f"could not persist mirror copy: {exc}") from exc

            with self._lock:
                self.resources = resources
            self._generation_dir = gen_dir
            if old_dir is not None and old_dir != gen_dir:
                shutil.rmtree(old_dir, ignore_errors=True)
