"""Crash-tolerant, budgeted artifact downloader with atomic installation.

``download_artifact`` fills a :class:`~range_origin.RangeOrigin`-style artifact
from a trusted block manifest while a previous installation stays readable.
Progress is persisted block by block inside a private ``work_dir`` so a process
that is recycled mid-download -- or a run whose GET allowance or byte budget is
exhausted -- can continue exactly where it stopped.  The finished file is
validated against the manifest and only then swapped into place with one atomic
``os.replace``.

Storage layout (everything lives inside ``work_dir``, which is bound to one
artifact path, manifest and absolute destination):

``state.json``
    Task identity plus the sorted list of verified block numbers.  It is
    fsync'ed before a block is announced through
    ``on_checkpoint("block-ready", index)``.
``data.bin``
    Verified blocks written at their final offsets.  Block ``k`` occupies
    ``[k * block_size, min((k + 1) * block_size, size))``; unwritten gaps are
    sparse.  Its logical size never exceeds ``size``.

A block is only committed after its SHA-256 matches the manifest, so every
reopen re-verifies the recorded blocks and drops short or damaged ones while
keeping the other correct blocks usable.  ``dst`` itself is verified against
the manifest when the identity matches; a complete ``dst`` short-circuits the
download without any HEAD or GET.

Only the standard library is used.
"""
import bisect
import hashlib
import json
import os
import re
import tempfile
from http.client import HTTPConnection, HTTPException, IncompleteRead
from urllib.parse import urlsplit

MAX_SIZE = 1024 * 1024            # 1 MiB
MAX_BLOCK_SIZE = 64 * 1024        # 64 KiB
MAX_BLOCKS = 16
MAX_GETS = 16
MAX_WINDOW = 1024 * 1024          # 1 MiB
TIMEOUT = 5.0

STATE_NAME = "state.json"
DATA_NAME = "data.bin"
STATE_VERSION = 1
TEMP_PREFIX = ".artifact-"

_HEX_RE = re.compile(r"[0-9a-f]{64}\Z")
__all__ = ["DownloadError", "download_artifact"]


class DownloadError(Exception):
    """A download failed; ``reason`` names the failure category.

    ``reason`` is one of ``"origin-version"``, ``"upstream"``,
    ``"block-digest"``, ``"local-io"`` or ``"work-identity"``.
    """

    def __init__(self, reason, message=None):
        self.reason = reason
        super().__init__(message or reason)


# -- argument validation -----------------------------------------------------

def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _valid_etag(value):
    return (isinstance(value, str) and len(value) >= 2
            and not value.startswith("W/")
            and value.startswith('"') and value.endswith('"')
            and "\r" not in value and "\n" not in value)


def _validate_manifest(manifest):
    if not isinstance(manifest, dict):
        raise ValueError("manifest must be a dict")
    if set(manifest) != {"etag", "size", "block_size", "blocks"}:
        raise ValueError("manifest must hold exactly etag, size, block_size, blocks")
    etag = manifest["etag"]
    if not _valid_etag(etag):
        raise ValueError("manifest etag must be a strong quoted ETag")
    size = manifest["size"]
    if not _is_int(size) or not 1 <= size <= MAX_SIZE:
        raise ValueError(f"manifest size must be an integer from 1 to {MAX_SIZE}")
    block_size = manifest["block_size"]
    if not _is_int(block_size) or not 1 <= block_size <= MAX_BLOCK_SIZE:
        raise ValueError(
            f"manifest block_size must be an integer from 1 to {MAX_BLOCK_SIZE}")
    expected_count = (size + block_size - 1) // block_size
    if expected_count > MAX_BLOCKS:
        raise ValueError(f"manifest declares more than {MAX_BLOCKS} blocks")
    blocks = manifest["blocks"]
    if not isinstance(blocks, (list, tuple)) or len(blocks) != expected_count:
        raise ValueError(f"manifest blocks must list exactly {expected_count} digests")
    checked = []
    for digest in blocks:
        if not isinstance(digest, str) or not _HEX_RE.fullmatch(digest):
            raise ValueError("each manifest block must be a SHA-256 hex digest")
        checked.append(digest)
    return etag, size, block_size, checked


def _parse_origin(address):
    if not isinstance(address, str) or not address:
        raise ValueError("origin must be a non-empty string")
    if "://" not in address:
        address = "http://" + address
    parsed = urlsplit(address)
    if parsed.scheme != "http" or not parsed.hostname:
        raise ValueError("origin must be an http://host[:port] address")
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise ValueError("origin must not carry a path, query or fragment")
    try:
        port = parsed.port or 80
    except ValueError as exc:
        raise ValueError("origin has an invalid port") from exc
    return parsed.hostname, port


def _parse_path(path):
    if (not isinstance(path, str) or not path.startswith("/")
            or "\r" in path or "\n" in path or " " in path):
        raise ValueError("path must be an absolute HTTP path starting with '/'")
    return path


def _fs_path(value, name):
    try:
        path = os.fspath(value)
    except TypeError as exc:
        raise ValueError(f"{name} must be a filesystem path") from exc
    if not isinstance(path, str) or not path:
        raise ValueError(f"{name} must be a non-empty filesystem path")
    return os.path.abspath(path)


# -- HTTP exchanges ----------------------------------------------------------

def _read_exact(response, expected):
    """Read exactly ``expected`` body bytes; ``None`` on a short/broken body."""
    chunks = []
    received = 0
    while received < expected:
        try:
            chunk = response.read(min(expected - received, 64 * 1024))
        except IncompleteRead as exc:
            if exc.partial:
                received += len(exc.partial)
            return None
        except (HTTPException, OSError):
            return None
        if not chunk:
            return None
        chunks.append(chunk)
        received += len(chunk)
    return b"".join(chunks)


def _parse_content_range(value, size):
    """Return ``(start, end)`` from a ``bytes L-R/N`` header or ``None``."""
    if not isinstance(value, str) or not value.startswith("bytes "):
        return None
    spec = value[6:].strip()
    span, sep, total = spec.partition("/")
    start_text, dash, end_text = span.partition("-")
    if (not sep or dash != "-" or not total.isdigit()
            or not start_text.isdigit() or not end_text.isdigit()):
        return None
    start, end, declared_total = int(start_text), int(end_text), int(total)
    if declared_total != size or start > end or end >= size:
        return None
    return start, end


def _head(host, port, path, etag, size):
    """Perform the single validating HEAD and return the origin read window."""
    conn = HTTPConnection(host, port, timeout=TIMEOUT)
    try:
        conn.request("HEAD", path, headers={"Accept-Encoding": "identity"})
        response = conn.getresponse()
        status = response.status
        if status == 404:
            raise DownloadError("origin-version", "HEAD returned 404")
        if status != 200:
            raise DownloadError("upstream", f"HEAD returned status {status}")
        origin_etag = response.getheader("ETag")
        declared = response.getheader("Content-Length")
        window_header = response.getheader("X-Range-Window")
        if origin_etag is None or declared is None or not declared.isdigit():
            raise DownloadError("upstream", "HEAD metadata is incomplete")
        if origin_etag != etag or int(declared) != size:
            raise DownloadError(
                "origin-version",
                "HEAD metadata does not match the trusted manifest")
        # The read window defaults to 1 MiB when the origin does not announce it.
        if window_header is None:
            return MAX_WINDOW
        if (not window_header.isdigit()
                or not 1 <= int(window_header) <= MAX_WINDOW):
            raise DownloadError("upstream", "HEAD read window is invalid")
        return int(window_header)
    except DownloadError:
        raise
    except (HTTPException, OSError) as exc:
        raise DownloadError("upstream", f"HEAD failed: {exc}") from exc
    finally:
        conn.close()


def _fetch_window(host, port, path, etag, size, start, end):
    """Fetch one closed interval; return its exact bytes or raise upstream."""
    width = end - start + 1
    conn = HTTPConnection(host, port, timeout=TIMEOUT)
    try:
        conn.request("GET", path, headers={
            "Range": f"bytes={start}-{end}",
            "If-Range": etag,
            "Accept-Encoding": "identity"})
        response = conn.getresponse()
        if response.status != 206:
            raise DownloadError(
                "upstream", f"expected 206 for {start}-{end}, got {response.status}")
        if response.getheader("ETag") != etag:
            raise DownloadError("upstream", "GET response ETag changed or missing")
        if _parse_content_range(response.getheader("Content-Range"), size) != (
                start, end):
            raise DownloadError("upstream",
                                "GET Content-Range does not match the request")
        declared = response.getheader("Content-Length")
        if declared is None or not declared.isdigit() or int(declared) != width:
            raise DownloadError("upstream", "GET Content-Length is wrong")
        body = _read_exact(response, width)
        if body is None:
            raise DownloadError("upstream", "GET body was short or interrupted")
        return body
    except DownloadError:
        raise
    except (HTTPException, OSError) as exc:
        raise DownloadError("upstream", f"GET failed: {exc}") from exc
    finally:
        conn.close()


# -- durable state -----------------------------------------------------------

def _state_identity(task):
    return {"path": task["path"], "etag": task["etag"], "size": task["size"],
            "block_size": task["block_size"], "blocks": list(task["blocks"]),
            "dst": task["dst"]}


def _read_state(work_dir):
    """Return the persisted document or ``None`` when there is no state."""
    state_path = os.path.join(work_dir, STATE_NAME)
    try:
        with open(state_path, "rb") as handle:
            raw = handle.read(64 * 1024)
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise DownloadError("local-io", f"cannot read state: {exc}") from exc
    try:
        document = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        raise DownloadError("local-io", f"state is corrupt: {exc}") from exc
    if (not isinstance(document, dict)
            or document.get("version") != STATE_VERSION
            or not isinstance(document.get("identity"), dict)
            or not isinstance(document.get("verified"), list)):
        raise DownloadError("local-io", "state is corrupt")
    return document


def _write_state(work_dir, identity, verified):
    """Atomically replace the state document and fsync it and its directory."""
    payload = json.dumps({"version": STATE_VERSION, "identity": identity,
                          "verified": sorted(verified)},
                         separators=(",", ":"), sort_keys=True).encode("utf-8")
    try:
        fd, tmp = tempfile.mkstemp(dir=work_dir, prefix=TEMP_PREFIX)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, os.path.join(work_dir, STATE_NAME))
        except BaseException:
            _unlink(tmp)
            raise
        _fsync_dir(work_dir)
    except OSError as exc:
        raise DownloadError("local-io", f"cannot persist state: {exc}") from exc


def _fsync_dir(path):
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _unlink(path):
    try:
        os.unlink(path)
    except OSError:
        pass


def _block_length(block_size, size, index):
    return min((index + 1) * block_size, size) - index * block_size


def _read_staged(handle, block_size, size, index):
    """Read block ``index`` from the data file; ``None`` if short."""
    start = index * block_size
    length = _block_length(block_size, size, index)
    try:
        handle.seek(start)
        data = handle.read(length)
    except OSError as exc:
        raise DownloadError("local-io", f"cannot read staged data: {exc}") from exc
    return data if len(data) == length else None


def _check_space(work_dir, size, block_size, dst):
    """Enforce the staging-directory logical-size ceiling before install."""
    ceiling = size + block_size + 16 * 1024
    total = 0
    try:
        names = os.listdir(work_dir)
    except OSError as exc:
        raise DownloadError("local-io", f"cannot inspect work_dir: {exc}") from exc
    for name in names:
        full = os.path.join(work_dir, name)
        try:
            if not os.path.isfile(full) or os.path.abspath(full) == dst:
                continue
            total += os.stat(full).st_size
        except OSError:
            continue
    if total > ceiling:
        raise DownloadError("local-io", "work_dir staging exceeds its size limit")


# -- interval planning -------------------------------------------------------

def _cover(segments, walls, max_gets, window):
    """Cheapest cover of required ``segments`` with at most ``max_gets`` GETs.

    ``segments`` are sorted disjoint closed intervals of selected missing
    bytes; ``walls`` are the starts of unselected missing blocks an interval
    must never contain.  Returns ``(width, count, intervals)`` minimising total
    width and then the GET count, or ``None`` when no plan exists.
    """
    if not segments:
        return None
    starts = [low for low, _high in segments]
    ends = [high for _low, high in segments]

    def next_after(pos):
        index = bisect.bisect_right(starts, pos) - 1
        if index >= 0 and pos < ends[index]:
            return pos + 1
        following = index + 1
        return starts[following] if following < len(starts) else None

    def wall_after(pos):
        index = bisect.bisect_right(walls, pos)
        return walls[index] if index < len(walls) else None

    memo = {}
    choices = {}

    def solve(pos, left):
        if pos is None:
            return (0, 0)
        if left == 0:
            return None
        key = (pos, left)
        if key in memo:
            return memo[key]
        index = bisect.bisect_right(starts, pos) - 1
        reach = pos + window - 1
        wall = wall_after(pos)
        if wall is not None:
            reach = min(reach, wall - 1)
        best = None
        best_end = None
        candidate = index
        while candidate < len(starts) and starts[candidate] <= reach:
            end = min(ends[candidate], reach)
            rest = solve(next_after(end), left - 1)
            if rest is not None:
                total = (end - pos + 1 + rest[0], 1 + rest[1])
                if best is None or total < best:
                    best = total
                    best_end = end
            candidate += 1
        memo[key] = best
        if best_end is not None:
            choices[key] = best_end
        return best

    outcome = solve(starts[0], max_gets)
    if outcome is None:
        return None
    intervals = []
    pos = starts[0]
    left = max_gets
    while pos is not None:
        end = choices[(pos, left)]
        intervals.append((pos, end))
        pos = next_after(end)
        left -= 1
    return outcome[0], outcome[1], intervals


def _plan(fresh, lengths, filled, max_gets, budget, window, size, block_size):
    """Pick the missing-block subset and intervals maximising verified bytes.

    Ties break on smaller total width, then fewer GETs, then the
    lexicographically smaller selected block list.  Returns ``None`` when no
    new block can be fetched within the allowance and budget.
    """
    fresh = list(fresh)
    suffix = [0] * (len(fresh) + 1)
    for position in range(len(fresh) - 1, -1, -1):
        suffix[position] = suffix[position + 1] + lengths[fresh[position]]

    best = [None]

    def evaluate(selected):
        selected_set = set(selected)
        gain = sum(lengths[index] for index in selected)
        if gain > budget:  # even a zero-overhead cover cannot fit
            return
        walls = [index * block_size
                 for index in fresh if index not in selected_set]
        segments = []
        for index in sorted(selected):
            low = index * block_size
            high = low + lengths[index] - 1
            if segments and low == segments[-1][1] + 1:
                segments[-1] = (segments[-1][0], high)
            else:
                segments.append((low, high))
        covered = _cover(segments, walls, max_gets, window)
        if covered is None:
            return
        width, gets, intervals = covered
        if width > budget or gets > max_gets:
            return
        key = (-gain, width, gets, tuple(sorted(selected)))
        if best[0] is None or key < best[0][0]:
            best[0] = (key, sorted(selected), intervals)

    def search(start, selected, gain):
        if selected:
            evaluate(selected)
        remaining = len(fresh)
        for position in range(start, remaining):
            index = fresh[position]
            new_gain = gain + lengths[index]
            available = new_gain + suffix[position + 1]
            if best[0] is not None and available < -best[0][0][0]:
                continue
            if new_gain > budget:
                continue
            selected.append(index)
            search(position + 1, selected, new_gain)
            selected.pop()

    search(0, [], 0)
    if best[0] is None:
        return None
    _key, selected, intervals = best[0]
    return selected, intervals


# -- block store -------------------------------------------------------------

class _Store:
    """Verified block bytes plus the durable state of one work directory."""

    def __init__(self, work_dir, identity, size, block_size, blocks, dst,
                 on_checkpoint):
        self.work_dir = work_dir
        self.identity = identity
        self.size = size
        self.block_size = block_size
        self.blocks = blocks
        self.dst = dst
        self.on_checkpoint = on_checkpoint
        self.good = {}
        self.data_path = os.path.join(work_dir, DATA_NAME)
        self._handle = None

    def open(self):
        _remove_stale_temps(self.work_dir, self.dst)
        try:
            self._handle = open(self.data_path, "r+b")
        except FileNotFoundError:
            try:
                self._handle = open(self.data_path, "w+b")
            except OSError as exc:
                raise DownloadError(
                    "local-io", f"cannot create staged data: {exc}") from exc
        except OSError as exc:
            raise DownloadError(
                "local-io", f"cannot open staged data: {exc}") from exc
        return self

    def close(self):
        if self._handle is not None:
            try:
                self._handle.close()
            except OSError:
                pass
            self._handle = None

    def load(self, verified):
        """Re-verify the recorded blocks against the manifest."""
        usable = []
        for index in verified:
            if not _is_int(index) or not 0 <= index < len(self.blocks):
                continue
            data = _read_staged(self._handle, self.block_size, self.size, index)
            if data is not None and hashlib.sha256(data).hexdigest() == \
                    self.blocks[index]:
                self.good[index] = data
                usable.append(index)
        if sorted(usable) != list(verified):
            _write_state(self.work_dir, self.identity, usable)

    def lengths(self):
        return {index: _block_length(self.block_size, self.size, index)
                for index in range(len(self.blocks))}

    def persist(self, block_index, data):
        """Durably stage one verified block, then announce it."""
        start = block_index * self.block_size
        try:
            self._handle.seek(start)
            self._handle.write(data)
            self._handle.flush()
            os.fsync(self._handle.fileno())
        except OSError as exc:
            raise DownloadError(
                "local-io", f"cannot stage block {block_index}: {exc}") from exc
        self.good[block_index] = data
        _write_state(self.work_dir, self.identity, sorted(self.good))
        if self.on_checkpoint is not None:
            self.on_checkpoint("block-ready", block_index)

    def install(self):
        """Prepare a complete candidate, then atomically replace ``dst``."""
        try:
            self._handle.seek(0)
            self._handle.truncate(self.size)
            self._handle.flush()
            os.fsync(self._handle.fileno())
        except OSError as exc:
            raise DownloadError(
                "local-io", f"cannot prepare candidate: {exc}") from exc
        self._verify_candidate()
        _check_space(self.work_dir, self.size, self.block_size, self.dst)
        self.close()
        # Record completion *before* the atomic swap: a crash between this
        # point and the replace leaves ``dst`` old but the complete candidate
        # staged, so the next call reinstalls without any origin traffic.  A
        # crash after the replace leaves the new dst and a stale state that is
        # cleaned up by the complete-dst fast path on reopen.
        _write_state(self.work_dir, self.identity, list(range(len(self.blocks))))
        if self.on_checkpoint is not None:
            self.on_checkpoint("before-install", None)
        try:
            os.replace(self.data_path, self.dst)
        except OSError as exc:
            raise DownloadError(
                "local-io", f"cannot install artifact: {exc}") from exc
        _fsync_dir(os.path.dirname(self.dst))
        _cleanup(self.work_dir, self.dst)

    def _verify_candidate(self):
        try:
            self._handle.seek(0)
            total = 0
            for index, digest in enumerate(self.blocks):
                length = _block_length(self.block_size, self.size, index)
                data = self._handle.read(length)
                if len(data) != length or \
                        hashlib.sha256(data).hexdigest() != digest:
                    raise DownloadError(
                        "local-io", "staged candidate failed verification")
                total += length
            if total != self.size:
                raise DownloadError("local-io", "candidate length is wrong")
        except DownloadError:
            raise
        except OSError as exc:
            raise DownloadError(
                "local-io", f"cannot verify candidate: {exc}") from exc


def _cleanup(work_dir, dst):
    """Remove this task's staging files and state after a successful install."""
    try:
        names = os.listdir(work_dir)
    except OSError:
        return
    for name in names:
        full = os.path.join(work_dir, name)
        if os.path.abspath(full) == dst:
            continue
        if name in (STATE_NAME, DATA_NAME) or name.startswith(TEMP_PREFIX):
            _unlink(full)


def _remove_stale_temps(work_dir, dst):
    """Drop temporary files left by a process that exited mid-write."""
    try:
        names = os.listdir(work_dir)
    except OSError:
        return
    for name in names:
        if not name.startswith(TEMP_PREFIX):
            continue
        full = os.path.join(work_dir, name)
        if os.path.abspath(full) != dst:
            _unlink(full)


def _dst_is_complete(dst, size, block_size, blocks):
    """True only when ``dst`` is a full file matching the whole manifest."""
    try:
        if not os.path.isfile(dst) or os.path.getsize(dst) != size:
            return False
        with open(dst, "rb") as handle:
            for index, digest in enumerate(blocks):
                length = _block_length(block_size, size, index)
                data = handle.read(length)
                if len(data) != length or \
                        hashlib.sha256(data).hexdigest() != digest:
                    return False
    except OSError:
        return False
    return True


# -- public entry point ------------------------------------------------------

def download_artifact(origin, path, manifest, dst, work_dir, *,
                      max_gets, budget, on_checkpoint=None):
    """Download ``path`` into ``dst``, resuming from ``work_dir``.

    Returns ``(status, verified_blocks)`` where ``status`` is ``"installed"``,
    ``"partial"`` or ``"deferred"`` and ``verified_blocks`` is the ascending
    list of manifest blocks verified and usable at return time.  Failures raise
    :class:`DownloadError` with a categorical ``reason``.
    """
    host, port = _parse_origin(origin)
    path = _parse_path(path)
    etag, size, block_size, blocks = _validate_manifest(manifest)
    dst = _fs_path(dst, "dst")
    work_dir = _fs_path(work_dir, "work_dir")
    if not _is_int(max_gets) or not 1 <= max_gets <= MAX_GETS:
        raise ValueError(f"max_gets must be an integer from 1 to {MAX_GETS}")
    if not _is_int(budget) or not 1 <= budget <= MAX_WINDOW:
        raise ValueError(f"budget must be an integer from 1 to {MAX_WINDOW}")
    if on_checkpoint is not None and not callable(on_checkpoint):
        raise ValueError("on_checkpoint must be callable or None")
    if not os.path.isdir(work_dir):
        raise ValueError("work_dir must be an existing directory")
    if os.path.commonpath([work_dir, dst]) == work_dir:
        raise ValueError("dst must live outside work_dir")

    task = {"path": path, "etag": etag, "size": size,
            "block_size": block_size, "blocks": list(blocks), "dst": dst}
    identity = _state_identity(task)

    document = _read_state(work_dir)
    if document is not None and document["identity"] != identity:
        raise DownloadError("work-identity",
                            "work_dir belongs to a different artifact task")

    if _dst_is_complete(dst, size, block_size, blocks):
        if document is not None:
            _cleanup(work_dir, dst)
        return "installed", list(range(len(blocks)))

    store = _Store(work_dir, identity, size, block_size, blocks, dst,
                   on_checkpoint).open()
    try:
        if document is None:
            _write_state(work_dir, identity, [])
            verified = []
        else:
            verified = document["verified"]
        store.load(verified)

        if len(store.good) == len(blocks):
            store.install()
            return "installed", list(range(len(blocks)))

        window = _head(host, port, path, etag, size)

        lengths = store.lengths()
        fresh = [index for index in range(len(blocks)) if index not in store.good]
        plan = _plan(fresh, lengths, store.good, max_gets, budget, window,
                     size, block_size)
        if plan is None:
            return "deferred", sorted(store.good)

        selected, intervals = plan
        _check_space(work_dir, size, block_size, dst)
        buffers = {index: bytearray(lengths[index]) for index in selected}
        filled = {index: 0 for index in selected}

        for start, end in intervals:
            body = _fetch_window(host, port, path, etag, size, start, end)
            for index in selected:
                low = max(start, index * block_size)
                high = min(end, index * block_size + lengths[index] - 1)
                if low > high:
                    continue
                base = index * block_size
                buffers[index][low - base:high - base + 1] = \
                    body[low - start:high - start + 1]
                filled[index] += high - low + 1
            for index in sorted(selected):
                if index in store.good or filled[index] != lengths[index]:
                    continue
                data = bytes(buffers[index])
                if hashlib.sha256(data).hexdigest() != blocks[index]:
                    raise DownloadError(
                        "block-digest", f"block {index} does not match its digest")
                store.persist(index, data)

        for index in selected:
            if index not in store.good:
                raise DownloadError(
                    "upstream", f"planned intervals did not cover block {index}")
        if len(store.good) == len(blocks):
            store.install()
            return "installed", list(range(len(blocks)))
        return "partial", sorted(store.good)
    finally:
        store.close()
