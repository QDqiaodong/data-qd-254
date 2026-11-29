"""Shared byte-range HTTP cache in front of a single origin.

``RangeCache`` is a stable HTTP entry point that lets several build agents
read object heads and indexes from one upstream origin without re-pulling the
same bytes.  Every plain GET/HEAD first validates the path with one full
upstream HEAD (identity encoding); the returned strong ETag, total length and
type select the version for that request.  Plain GETs then serve verified
bytes from the shared coverage of that version and fetch only the missing
positions, one closed-range upstream GET per fill, bounded by the origin read
window and the cache capacity.  Overlapping requests share in-flight fills:
no offset is ever requested by two concurrent fill GETs for the same path and
version, and a fill's success or failure is delivered to every request
waiting on it.

Requests carrying ``Cache-Control: only-if-cached`` never touch the origin.
They are answered solely from the record confirmed by the most recent
successful HEAD, and only while that confirmation is younger than ``max_age``
on the injected clock; missing bytes answer ``504 cache-miss`` and a stale
record answers ``504 cache-stale``.

The cache lives in this process only and starts empty on restart.  It starts
and stops exactly like :class:`range_origin.RangeOrigin`.  Only the standard
library is used.
"""
import threading
import time
from collections import deque
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from range_origin import MAX_BODY_SIZE, MAX_RANGE_WINDOW, select_range

UPSTREAM_TIMEOUT = 5.0
MAX_AGE_LIMIT = 300

__all__ = ["RangeCache"]


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _valid_endpoint(value):
    if (not isinstance(value, (tuple, list)) or len(value) != 2
            or not isinstance(value[0], str) or not value[0]
            or "\r" in value[0] or "\n" in value[0]
            or not _is_int(value[1]) or not 1 <= value[1] <= 65535):
        raise ValueError("upstream must be a (host, port) HTTP address")
    return (value[0], value[1])


def _strong_etag(value):
    return (isinstance(value, str) and bool(value)
            and not value.startswith("W/")
            and "\r" not in value and "\n" not in value)


def _parse_window(value):
    """Read ``X-Range-Window``; anything absent/unusable defaults to 1 MiB."""
    if value is None:
        return MAX_RANGE_WINDOW
    value = value.strip()
    if not value.isdigit():
        return MAX_RANGE_WINDOW
    window = int(value)
    return window if 1 <= window <= MAX_RANGE_WINDOW else MAX_RANGE_WINDOW


def _split_content_range(value):
    """Return ``(start, end, total)`` from ``bytes L-R/N`` or ``None``."""
    if not isinstance(value, str) or not value.startswith("bytes "):
        return None
    spec = value[6:].strip()
    span, sep, total = spec.partition("/")
    start_text, dash, end_text = span.partition("-")
    if (not sep or dash != "-" or not total.isdigit()
            or not start_text.isdigit() or not end_text.isdigit()):
        return None
    start, end, size = int(start_text), int(end_text), int(total)
    if start > end or end >= size:
        return None
    return start, end, size


def _head_version(headers):
    """Validate a 200 HEAD and return ``(etag, size, mime, window)`` or None."""
    etag = headers.get("ETag")
    if not _strong_etag(etag):
        return None
    declared = headers.get("Content-Length")
    if declared is None or not declared.isdigit():
        return None
    size = int(declared)
    if size > MAX_BODY_SIZE:
        return None
    mime = headers.get("Content-Type")
    if not mime:
        return None
    return etag, size, mime, _parse_window(headers.get("X-Range-Window"))


def _resolve_selection(etag, size, range_header, if_range):
    """Resolve Range/If-Range against a version.

    Returns ``None`` for the full representation, ``(start, end)`` for a
    satisfiable single range, ``"invalid"`` for a malformed header and
    ``"unsatisfiable"`` when no byte intersects.  A mismatched ``If-Range``
    drops the range, so the full representation is selected.
    """
    if range_header is not None and if_range is not None and if_range != etag:
        range_header = None
    if range_header is None:
        return None
    try:
        selected = select_range(range_header, size)
    except ValueError:
        return "invalid"
    if selected is None:
        return "unsatisfiable"
    return selected


def _only_if_cached(headers):
    for value in headers.get_all("Cache-Control", []):
        for token in value.split(","):
            if token.strip().lower().split("=")[0].strip() == "only-if-cached":
                return True
    return False


class _UpstreamFailure(Exception):
    """An upstream exchange failed validation or transport."""


class _Fill:
    """One in-flight upstream fill GET over ``[start, end]`` of a record."""

    __slots__ = ("start", "end", "done", "failed", "data")

    def __init__(self, start, end):
        self.start = start
        self.end = end
        self.done = False
        self.failed = False
        self.data = None


class _Segment:
    """Verified shared bytes ``[start, end]`` of one record version.

    Segments enter a global FIFO when stored; eviction and version withdrawal
    flip ``live`` off.  Only live segments count as resident capacity.
    """

    __slots__ = ("record", "start", "end", "live")

    def __init__(self, record, start, end):
        self.record = record
        self.start = start
        self.end = end
        self.live = True


class _Record:
    """One confirmed version of a path: metadata plus shared verified bytes."""

    __slots__ = ("path", "etag", "size", "mime", "window", "confirmed_at",
                 "data", "segments", "fills", "detached")

    def __init__(self, path, etag, size, mime, window, confirmed_at,
                 detached=False):
        self.path = path
        self.etag = etag
        self.size = size
        self.mime = mime
        self.window = window
        self.confirmed_at = confirmed_at
        self.data = bytearray(size)
        self.segments = []
        self.fills = []
        # Detached records were superseded by a newer HEAD observation: their
        # bytes are withdrawn from sharing and fills no longer store into them,
        # but requests that already selected the version may still finish from
        # their own and in-flight fills.
        self.detached = detached


class _Covered:
    """Sorted disjoint closed intervals of obtained positions."""

    __slots__ = ("parts",)

    def __init__(self):
        self.parts = []

    def add(self, start, end):
        parts = self.parts
        index = 0
        while index < len(parts) and parts[index][1] < start - 1:
            index += 1
        stop = index
        while stop < len(parts) and parts[stop][0] <= end + 1:
            start = min(start, parts[stop][0])
            end = max(end, parts[stop][1])
            stop += 1
        parts[index:stop] = [[start, end]]

    def covers(self, start, end):
        return any(lo <= start and end <= hi for lo, hi in self.parts)

    def lowest_missing(self, start, end):
        pos = start
        for lo, hi in self.parts:
            if hi < pos:
                continue
            if lo > pos:
                return pos
            pos = hi + 1
            if pos > end:
                return None
        return pos if pos <= end else None

    def next_covered(self, pos):
        """Lowest covered position strictly above ``pos`` (``pos`` is bare)."""
        for lo, hi in self.parts:
            if hi > pos:
                return lo
        return None


class RangeCache(ThreadingHTTPServer):
    """Shared single-upstream byte-range cache with an only-if-cached path."""

    daemon_threads = True

    def __init__(self, address, upstream, cache_bytes, max_age,
                 *, clock=time.monotonic):
        self._upstream = _valid_endpoint(upstream)
        if not _is_int(cache_bytes) or not 1 <= cache_bytes <= MAX_RANGE_WINDOW:
            raise ValueError(
                f"cache_bytes must be an integer from 1 to {MAX_RANGE_WINDOW}")
        if not _is_int(max_age) or not 1 <= max_age <= MAX_AGE_LIMIT:
            raise ValueError(
                f"max_age must be an integer from 1 to {MAX_AGE_LIMIT}")
        if not callable(clock):
            raise ValueError("clock must be a callable monotonic seconds clock")
        self._cache_bytes = cache_bytes
        self._max_age = max_age
        self._clock = clock

        self._cond = threading.Condition()
        self._records = {}    # path -> current _Record
        self._head_seq = {}   # path -> ticket of the last applied HEAD
        self._ticket = 0      # HEAD issue order, per cache instance
        self._fifo = deque()  # live and dead _Segment objects, store order
        self._resident = 0    # verified positions reusable by new requests
        self._waiting_gets = 0
        super().__init__(address, _CacheHandler)

    # -- introspection ------------------------------------------------------

    def cache_info(self):
        """Snapshot of shared capacity and blocked readers."""
        with self._cond:
            return {"resident_bytes": self._resident,
                    "waiting_gets": self._waiting_gets}

    # -- request entry point --------------------------------------------------

    def _handle(self, handler, send_body):
        handler._cache_sent = False
        try:
            self._drain_request_body(handler)
            if _only_if_cached(handler.headers):
                self._serve_local(handler, send_body)
            else:
                self._serve_online(handler, send_body)
        except _UpstreamFailure:
            self._send_cache_error(handler, 502, "upstream-failure")
        except (BrokenPipeError, ConnectionResetError):
            handler.close_connection = True
        except Exception:  # never leave a downstream request unanswered
            handler.close_connection = True
            if not handler._cache_sent:
                try:
                    self._send_cache_error(handler, 502, "upstream-failure")
                except Exception:
                    pass

    # -- online path ----------------------------------------------------------

    def _serve_online(self, handler, send_body):
        path = handler.path
        with self._cond:
            self._ticket += 1
            seq = self._ticket
        status, headers = self._upstream_head(path)
        if status == 404:
            self._apply_404(path, seq)
            self._send_plain(handler, 404, b"not found\n", send_body)
            return
        if status != 200:
            raise _UpstreamFailure(f"HEAD returned status {status}")
        version = _head_version(headers)
        if version is None:
            raise _UpstreamFailure("HEAD response failed validation")
        record = self._apply_head(path, seq, version)

        selected = _resolve_selection(
            record.etag, record.size,
            handler.headers.get("Range"), handler.headers.get("If-Range"))
        if selected == "invalid":
            self._send_plain(handler, 400, b"invalid range\n", send_body)
            return
        if selected == "unsatisfiable":
            self._send_416(handler, record.size)
            return
        if not send_body:
            self._send_success(handler, record, selected, None, False)
            return
        start, end = (0, record.size - 1) if selected is None else selected
        if end < start:
            body = b""
        else:
            obtained = self._obtain(record, start, end)
            if obtained is None:
                raise _UpstreamFailure("could not obtain the full selection")
            body = bytes(obtained)
        self._send_success(handler, record, selected, body, True)

    def _apply_head(self, path, seq, version):
        """Apply a valid 200 HEAD observation in issue order.

        Returns the record the calling request must use.  Observations made
        stale by an already-applied later HEAD never roll the record back; the
        caller then either joins the current record (same ETag) or finishes
        against a detached record for its own selected version.
        """
        etag, size, mime, window = version
        with self._cond:
            applied = self._head_seq.get(path, 0)
            current = self._records.get(path)
            if seq <= applied:
                if current is not None and current.etag == etag:
                    return current
                return _Record(path, etag, size, mime, window, self._clock(),
                               detached=True)
            self._head_seq[path] = seq
            if current is not None and current.etag == etag:
                current.confirmed_at = self._clock()
                current.window = window  # affects fills started from now on
                return current
            if current is not None:
                self._withdraw(current)
            record = _Record(path, etag, size, mime, window, self._clock())
            self._records[path] = record
            return record

    def _apply_404(self, path, seq):
        with self._cond:
            if seq <= self._head_seq.get(path, 0):
                return
            self._head_seq[path] = seq
            current = self._records.pop(path, None)
            if current is not None:
                self._withdraw(current)

    def _withdraw(self, record):
        """Pull a record's bytes out of the shared, billable coverage."""
        record.detached = True
        for seg in record.segments:
            seg.live = False
            self._resident -= seg.end - seg.start + 1
        record.segments.clear()

    # -- shared fill machinery ------------------------------------------------

    def _obtain(self, record, start, end):
        """Return a private ``bytearray`` of ``[start, end]`` or ``None``.

        Verified shared bytes are copied out first; the rest comes from fills.
        Fills this request starts run one at a time in ascending order; offsets
        already in flight are awaited (and shared) instead of re-fetched.  A
        depended fill's failure fails this request without a retry.
        """
        buf = bytearray(end - start + 1)
        tracker = _Covered()
        depends = []
        while True:
            with self._cond:
                for fill in depends:
                    if fill.failed:
                        return None
                for fill in depends:
                    data = fill.data
                    if data is None:
                        continue
                    lo, hi = max(fill.start, start), min(fill.end, end)
                    if lo <= hi and not tracker.covers(lo, hi):
                        buf[lo - start:hi - start + 1] = \
                            data[lo - fill.start:hi - fill.start + 1]
                        tracker.add(lo, hi)
                for seg in record.segments:
                    if not seg.live:
                        continue
                    lo, hi = max(seg.start, start), min(seg.end, end)
                    if lo <= hi and not tracker.covers(lo, hi):
                        buf[lo - start:hi - start + 1] = record.data[lo:hi + 1]
                        tracker.add(lo, hi)
                if tracker.covers(start, end):
                    return buf
                pos = tracker.lowest_missing(start, end)
                fill = self._find_fill(record, pos)
                if fill is not None:
                    if fill not in depends:
                        depends.append(fill)
                    self._waiting_gets += 1
                    try:
                        while not fill.done:
                            self._cond.wait()
                    finally:
                        self._waiting_gets -= 1
                    continue
                # Plan our own fill: one closed range of missing positions,
                # width capped by the current read window and the capacity.
                cap = min(record.window, self._cache_bytes)
                fill_end = min(pos + cap - 1, end)
                blocker = self._next_blocker(record, tracker, pos, fill_end)
                if blocker is not None:
                    fill_end = blocker - 1
                fill = _Fill(pos, fill_end)
                record.fills.append(fill)
                depends.append(fill)
            data = self._fetch_fill(record, fill.start, fill.end)
            with self._cond:
                fill.done = True
                if data is not None:
                    fill.data = data
                    if not record.detached:
                        self._store_segment(record, fill.start, data)
                else:
                    fill.failed = True
                record.fills.remove(fill)
                self._cond.notify_all()

    @staticmethod
    def _find_fill(record, pos):
        for fill in record.fills:
            if fill.start <= pos <= fill.end:
                return fill
        return None

    @staticmethod
    def _next_blocker(record, tracker, pos, limit):
        """Lowest already-covered or in-flight position in ``(pos, limit]``."""
        block = None
        covered = tracker.next_covered(pos)
        if covered is not None and covered <= limit:
            block = covered
        for seg in record.segments:
            if seg.live and pos < seg.start <= limit:
                block = seg.start if block is None else min(block, seg.start)
        for fill in record.fills:
            if pos < fill.start <= limit:
                block = fill.start if block is None else min(block, fill.start)
        return block

    def _store_segment(self, record, start, data):
        """Make a verified fill reusable, evicting oldest bytes only on overflow."""
        seg = _Segment(record, start, start + len(data) - 1)
        record.data[start:start + len(data)] = data
        record.segments.append(seg)
        self._fifo.append(seg)
        self._resident += len(data)
        while self._resident > self._cache_bytes:
            victim = self._fifo.popleft()
            if not victim.live:
                continue
            victim.live = False
            victim.record.segments.remove(victim)
            self._resident -= victim.end - victim.start + 1

    # -- only-if-cached path ----------------------------------------------------

    def _serve_local(self, handler, send_body):
        range_header = handler.headers.get("Range")
        if_range = handler.headers.get("If-Range")
        with self._cond:
            record = self._records.get(handler.path)
            if record is None:
                outcome = ("miss",)
            elif self._clock() - record.confirmed_at >= self._max_age:
                outcome = ("stale",)
            else:
                selected = _resolve_selection(
                    record.etag, record.size, range_header, if_range)
                if selected in ("invalid", "unsatisfiable"):
                    outcome = (selected, record)
                elif not send_body:
                    outcome = ("ok", record, selected, None)
                else:
                    start, end = ((0, record.size - 1) if selected is None
                                  else selected)
                    if end >= start and not self._coverage_contains(
                            record, start, end):
                        outcome = ("miss",)
                    else:
                        body = (bytes(record.data[start:end + 1])
                                if end >= start else b"")
                        outcome = ("ok", record, selected, body)
        kind = outcome[0]
        if kind == "miss":
            self._send_cache_error(handler, 504, "cache-miss")
        elif kind == "stale":
            self._send_cache_error(handler, 504, "cache-stale")
        elif kind == "invalid":
            self._send_plain(handler, 400, b"invalid range\n", send_body)
        elif kind == "unsatisfiable":
            self._send_416(handler, outcome[1].size)
        else:
            self._send_success(handler, outcome[1], outcome[2], outcome[3],
                               send_body)

    @staticmethod
    def _coverage_contains(record, start, end):
        pos = start
        for seg in sorted(record.segments, key=lambda s: s.start):
            if not seg.live or seg.end < pos:
                continue
            if seg.start > pos:
                return False
            pos = seg.end + 1
            if pos > end:
                return True
        return pos > end

    # -- upstream exchanges -----------------------------------------------------

    def _upstream_head(self, path):
        conn = HTTPConnection(*self._upstream, timeout=UPSTREAM_TIMEOUT)
        try:
            conn.request("HEAD", path, headers={"Accept-Encoding": "identity"})
            response = conn.getresponse()
            response.read()
            return response.status, response.headers
        except (HTTPException, OSError) as exc:
            raise _UpstreamFailure(f"HEAD {path} failed: {exc}") from exc
        finally:
            conn.close()

    def _fetch_fill(self, record, start, end):
        """One closed-range fill GET; exact bytes or ``None`` (no prefix kept)."""
        conn = HTTPConnection(*self._upstream, timeout=UPSTREAM_TIMEOUT)
        try:
            conn.request("GET", record.path, headers={
                "Range": f"bytes={start}-{end}",
                "If-Range": record.etag,
                "Accept-Encoding": "identity"})
            response = conn.getresponse()
            if response.status != 206:
                return None
            if response.getheader("ETag") != record.etag:
                return None
            if _split_content_range(response.getheader("Content-Range")) != (
                    start, end, record.size):
                return None
            if response.getheader("Content-Type") != record.mime:
                return None
            declared = response.getheader("Content-Length")
            if (declared is None or not declared.isdigit()
                    or int(declared) != end - start + 1):
                return None
            try:
                body = response.read()
            except (HTTPException, OSError):
                return None
            if len(body) != end - start + 1:
                return None
            return body
        except (HTTPException, OSError):
            return None
        finally:
            conn.close()

    # -- downstream responses ---------------------------------------------------

    def _send_plain(self, handler, code, body, send_body):
        if handler._cache_sent:
            handler.close_connection = True
            return
        handler.send_response(code)
        handler.send_header("Content-Length", str(len(body)))
        handler.end_headers()
        handler._cache_sent = True
        if send_body and body:
            handler.wfile.write(body)

    def _send_416(self, handler, size):
        if handler._cache_sent:
            handler.close_connection = True
            return
        handler.send_response(416)
        handler.send_header("Content-Range", f"bytes */{size}")
        handler.send_header("Content-Length", "0")
        handler.end_headers()
        handler._cache_sent = True

    def _send_cache_error(self, handler, code, error):
        if handler._cache_sent:
            handler.close_connection = True
            return
        handler.send_response(code)
        handler.send_header("X-Cache-Error", error)
        handler.send_header("Content-Length", "0")
        handler.end_headers()
        handler._cache_sent = True

    def _send_success(self, handler, record, selected, body, send_body):
        if handler._cache_sent:
            handler.close_connection = True
            return
        if selected is None:
            handler.send_response(200)
            handler.send_header("Content-Type", record.mime)
            handler.send_header("ETag", record.etag)
            handler.send_header("Accept-Ranges", "bytes")
            handler.send_header("X-Range-Window", str(MAX_RANGE_WINDOW))
            handler.send_header("Content-Length", str(record.size))
        else:
            start, end = selected
            handler.send_response(206)
            handler.send_header("Content-Type", record.mime)
            handler.send_header("ETag", record.etag)
            handler.send_header("Accept-Ranges", "bytes")
            handler.send_header("Content-Range",
                                f"bytes {start}-{end}/{record.size}")
            handler.send_header("Content-Length", str(end - start + 1))
        handler.end_headers()
        handler._cache_sent = True
        if send_body and body:
            handler.wfile.write(body)

    # -- request body draining (keep-alive framing) ---------------------------

    @staticmethod
    def _drain_request_body(handler):
        if "chunked" in handler.headers.get("Transfer-Encoding", "").lower():
            while True:
                line = handler.rfile.readline(16)
                if not line:
                    handler.close_connection = True
                    return
                try:
                    size = int(line.split(b";", 1)[0].strip(), 16)
                except ValueError:
                    handler.close_connection = True
                    return
                if size == 0:
                    while True:
                        trailer = handler.rfile.readline(8192)
                        if trailer in (b"\r\n", b"\n", b""):
                            break
                    return
                if size > 1024 * 1024:
                    handler.close_connection = True
                    return
                handler.rfile.read(size)
                handler.rfile.read(2)
        declared = handler.headers.get("Content-Length")
        if declared is None:
            return
        try:
            size = int(declared)
        except ValueError:
            handler.close_connection = True
            return
        if size <= 0 or size > 1024 * 1024:
            handler.close_connection = True
            return
        handler.rfile.read(size)


class _CacheHandler(BaseHTTPRequestHandler):
    """Serves one downstream request from the cache's selected version."""

    protocol_version = "HTTP/1.1"

    def do_GET(self):
        self.server._handle(self, True)

    def do_HEAD(self):
        self.server._handle(self, False)
