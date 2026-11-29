"""Stable HTTP entry point in front of two independent byte-range origins.

``OriginGateway`` fronts a primary origin A and a candidate origin B.  Until a
manual promotion succeeds every plain request is served from A.  ``promote()``
probes B *through its real HTTP address* and only then flips the gateway so
that every subsequent request -- including follow-up requests on an HTTP/1.1
connection opened before the flip -- selects B.  Exchanges already assigned to
A may finish normally; ``old_status()`` reports when A is ``"draining"`` or
fully ``"drained"`` so operators know when it is safe to shut A down.

One failure mode is repaired transparently: a GET that was assigned to A before
the promotion, received a valid strong-ETag single-range ``206`` and then
delivered a strict prefix before the connection ended, is completed with
exactly one ``Range: bytes=<L+k>-<R>`` / ``If-Range: <A ETag>`` re-read on B.
The client sees A's original status, range, length, type and ETag with A's
prefix spliced onto B's remaining bytes.

Only the standard library is used; the module starts and stops exactly like
:class:`range_origin.RangeOrigin`.
"""
import threading
from http.client import HTTPConnection, HTTPException, IncompleteRead
from http.server import BaseHTTPRequestHandler

from range_origin import MAX_BODY_SIZE, RangeOrigin

MAX_CHECKS = 4
MAX_CHECK_BYTES = 64 * 1024
UPSTREAM_TIMEOUT = 5.0
MAX_RESPONSE_BODY = 2 * 1024 * 1024  # 2 MiB incl. multipart framing

# Response headers that are forwarded verbatim when the origin sent them.
_FORWARD_HEADERS = ("Content-Type", "Content-Length", "Content-Range", "ETag",
                    "Accept-Ranges", "X-Range-Window", "X-Range-Error")

__all__ = ["OriginGateway"]


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _valid_endpoint(value, name):
    if (not isinstance(value, (tuple, list)) or len(value) != 2
            or not isinstance(value[0], str) or not value[0]
            or "\r" in value[0] or "\n" in value[0]
            or not _is_int(value[1]) or not 1 <= value[1] <= 65535):
        raise ValueError(f"{name} must be a (host, port) HTTP address")
    return (value[0], value[1])


def _valid_etag(value):
    return (isinstance(value, str) and bool(value)
            and not value.startswith("W/")
            and "\r" not in value and "\n" not in value)


def _validate_checks(checks):
    if isinstance(checks, (str, bytes)) or checks is None:
        raise ValueError("checks must be an iterable of probe tuples")
    try:
        checks = list(checks)
    except TypeError as exc:
        raise ValueError("checks must be an iterable of probe tuples") from exc
    if not 1 <= len(checks) <= MAX_CHECKS:
        raise ValueError(f"checks must contain 1 to {MAX_CHECKS} probes")
    validated = []
    paths = set()
    for item in checks:
        if not isinstance(item, (tuple, list)) or len(item) != 5:
            raise ValueError(
                "each check must be (path, etag, total, start, expected_bytes)")
        path, etag, total, start, expected = item
        if (not isinstance(path, str) or not path.startswith("/")
                or "\r" in path or "\n" in path or " " in path):
            raise ValueError("check path must be an absolute HTTP path")
        if path in paths:
            raise ValueError("check paths must be distinct")
        paths.add(path)
        if not _valid_etag(etag):
            raise ValueError(f"check for {path!r} needs a strong ETag")
        if not _is_int(total) or not 1 <= total <= MAX_BODY_SIZE:
            raise ValueError(f"check total for {path!r} must be 1 to {MAX_BODY_SIZE}")
        if not _is_int(start) or not 0 <= start < total:
            raise ValueError(f"check start for {path!r} must be inside the object")
        if (not isinstance(expected, bytes)
                or not 1 <= len(expected) <= MAX_CHECK_BYTES):
            raise ValueError(
                f"check expected_bytes for {path!r} must be 1 to {MAX_CHECK_BYTES} bytes")
        if start + len(expected) > total:
            raise ValueError(f"check range for {path!r} exceeds the object")
        validated.append((path, etag, total, start, expected))
    return validated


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


class _UpstreamFailure(Exception):
    """An upstream exchange failed or exceeded the body cap."""


class OriginGateway(RangeOrigin):
    """Stable HTTP entry in front of a primary (A) and candidate (B) origin."""

    daemon_threads = True

    def __init__(self, address, primary, candidate, checks):
        self._primary = _valid_endpoint(primary, "primary")
        self._candidate = _valid_endpoint(candidate, "candidate")
        self._checks = _validate_checks(checks)
        if self._primary == self._candidate:
            raise ValueError("primary and candidate must differ")

        self._promote_lock = threading.Lock()
        self._inflight_lock = threading.Lock()
        self._inflight = 0
        self._promoted = False

        # RangeOrigin's __init__ binds the listening socket and installs the
        # resource store; the gateway serves no resources of its own.
        super().__init__(address, {}, range_window=None)
        self.RequestHandlerClass = _GatewayHandler

    # -- promotion ----------------------------------------------------------

    def promote(self):
        """Probe B, then move plain traffic from A to B exactly once.

        Returns ``"promoted"`` when this call flipped the gateway,
        ``"already-promoted"`` when it had already flipped and ``"probe-failed"``
        when any probe did not match.  A failed probe changes nothing and may be
        retried.
        """
        with self._promote_lock:
            if self._is_promoted():
                return "already-promoted"
            for path, etag, total, start, expected in self._checks:
                if not self._probe(path, etag, total, start, expected):
                    return "probe-failed"
            with self._inflight_lock:
                self._promoted = True
            return "promoted"

    def _probe(self, path, etag, total, start, expected):
        end = start + len(expected) - 1
        conn = HTTPConnection(*self._candidate, timeout=UPSTREAM_TIMEOUT)
        try:
            conn.request("GET", path, headers={
                "Range": f"bytes={start}-{end}", "If-Range": etag,
                "Accept-Encoding": "identity"})
            response = conn.getresponse()
            if response.status != 206:
                return False
            if response.getheader("ETag") != etag:
                return False
            span = _split_content_range(response.getheader("Content-Range"))
            if span != (start, end, total):
                return False
            declared = response.getheader("Content-Length")
            if declared is None or declared != str(len(expected)):
                return False
            body = response.read()
            return body == expected
        except (HTTPException, OSError):
            return False
        finally:
            conn.close()

    def old_status(self):
        """``"active"`` before promotion, otherwise ``"draining"``/``"drained"``."""
        with self._inflight_lock:
            if not self._promoted:
                return "active"
            return "draining" if self._inflight else "drained"

    # -- exchange accounting ------------------------------------------------

    def _begin(self, host):
        if host == self._primary:
            with self._inflight_lock:
                self._inflight += 1

    def _end(self, host):
        if host == self._primary:
            with self._inflight_lock:
                self._inflight -= 1

    def _select(self):
        with self._inflight_lock:
            return self._candidate if self._promoted else self._primary

    def _is_promoted(self):
        with self._inflight_lock:
            return self._promoted


class _GatewayHandler(BaseHTTPRequestHandler):
    """Relays one client request to whichever origin the gateway selects."""

    protocol_version = "HTTP/1.1"

    def do_GET(self):
        self._forward("GET")

    def do_HEAD(self):
        self._forward("HEAD")

    def _forward(self, method):
        body = self._read_request_body()
        host = self.server._select()
        headers = {"Accept-Encoding": "identity"}
        for name in ("Range", "If-Range"):
            value = self.headers.get(name)
            if value is not None:
                headers[name] = value

        # ``sent`` flips once the downstream response status line is emitted;
        # ``released`` records that A's exchange slot was given back early.
        state = {"sent": False, "released": False}
        self.server._begin(host)
        conn = HTTPConnection(*host, timeout=UPSTREAM_TIMEOUT)
        try:
            conn.request(method, self.path, headers=headers,
                         encode_chunked=bool(body))
            if body:
                conn.send(body)
            response = conn.getresponse()
            self._relay(host, method, response, state)
        except (HTTPException, OSError):
            self.close_connection = True
            if not state["sent"]:
                self._send_failure()
        finally:
            conn.close()
            if not state["released"]:
                self.server._end(host)

    # -- relay paths --------------------------------------------------------

    def _relay(self, host, method, response, state):
        if method == "HEAD":
            self._relay_head(response)
            self.server._end(host)
            state["released"] = True
            return
        if (host == self.server._primary and response.status == 206
                and self._recoverable_shape(response) is not None):
            self._relay_recoverable(host, response, state)
            return
        try:
            data = self._read_all(response)
        except _UpstreamFailure:
            self.close_connection = True
            if not state["sent"]:
                self._send_failure()
            return
        state["sent"] = True
        self._emit(response, data)

    def _relay_head(self, response):
        self._start_response(response)
        self._relay_status_headers(response)
        self.end_headers()
        # A HEAD has no body on success.  For an error the origin may still send
        # a small diagnostic body; read and relay it so the connection stays
        # framed (a HEAD client is not expected to read it, but length is kept).
        if response.status >= 400:
            try:
                data = self._read_all(response)
            except _UpstreamFailure:
                self.close_connection = True
                return
            if data:
                self.wfile.write(data)

    def _relay_recoverable(self, host, response, state):
        """Complete a truncated strong-ETag single-range 206 from A with B."""
        start, end, total, expected, etag = self._recoverable_shape(response)
        chunks = []
        delivered = 0
        while delivered < expected:
            try:
                chunk = response.read(min(expected - delivered, 64 * 1024))
            except IncompleteRead as exc:
                if exc.partial:
                    chunks.append(bytes(exc.partial))
                    delivered += len(exc.partial)
                break
            except (HTTPException, OSError):
                break
            if not chunk:
                break
            chunks.append(chunk)
            delivered += len(chunk)
        prefix = b"".join(chunks)

        if delivered == expected:
            # A delivered the whole selection; normal relay, release after.
            state["sent"] = True
            self._emit(response, prefix)
            return

        # A's exchange is finished either way: free its slot before the B read
        # so a download that has moved on to B no longer blocks draining.
        self.server._end(host)
        state["released"] = True

        if delivered == 0 or not self.server._is_promoted():
            # Nothing usable to splice, or the gateway never left A; the
            # ordinary failure contract applies (502 before any header).
            self.close_connection = True
            if not state["sent"]:
                self._send_failure()
            return

        # Exactly one re-read on B for the missing tail.
        remainder = self._reread(etag, total, start + delivered, end)
        if remainder is not None:
            state["sent"] = True
            self._emit(response, prefix + remainder)
            return
        # B could not continue the same version: never ship a stitched
        # "complete" body.  Nothing was sent yet, so answer with a 502.
        self.close_connection = True
        if not state["sent"]:
            self._send_failure()

    def _recoverable_shape(self, response):
        """Return ``(start, end, total, expected, etag)`` or ``None``."""
        etag = response.getheader("ETag")
        span = _split_content_range(response.getheader("Content-Range"))
        declared = response.getheader("Content-Length")
        if (not _valid_etag(etag) or span is None or declared is None
                or not declared.isdigit()
                or int(declared) != span[1] - span[0] + 1):
            return None
        start, end, total = span
        return start, end, total, end - start + 1, etag

    def _reread(self, etag, total, offset, end):
        """Exactly one ``Range`` re-read on B for the tail; ``None`` on mismatch."""
        conn = HTTPConnection(*self.server._candidate, timeout=UPSTREAM_TIMEOUT)
        try:
            conn.request("GET", self.path, headers={
                "Range": f"bytes={offset}-{end}", "If-Range": etag,
                "Accept-Encoding": "identity"})
            response = conn.getresponse()
            if response.status != 206:
                return None
            if response.getheader("ETag") != etag:
                return None
            if _split_content_range(response.getheader("Content-Range")) != (
                    offset, end, total):
                return None
            declared = response.getheader("Content-Length")
            if declared is None or declared != str(end - offset + 1):
                return None
            try:
                body = response.read()
            except (HTTPException, OSError):
                return None
            if len(body) != end - offset + 1:
                return None
            return body
        except (HTTPException, OSError):
            return None
        finally:
            conn.close()

    # -- helpers ------------------------------------------------------------

    def _read_all(self, response):
        chunks = []
        total = 0
        try:
            while True:
                chunk = response.read(64 * 1024)
                if not chunk:
                    break
                total += len(chunk)
                if total > MAX_RESPONSE_BODY:
                    raise _UpstreamFailure("upstream response exceeds the cap")
                chunks.append(chunk)
        except (HTTPException, OSError) as exc:
            raise _UpstreamFailure(str(exc)) from exc
        return b"".join(chunks)

    def _read_request_body(self):
        if "chunked" in self.headers.get("Transfer-Encoding", "").lower():
            chunks = []
            total = 0
            while True:
                line = self.rfile.readline(16)
                if not line:
                    self.close_connection = True
                    return b""
                try:
                    size = int(line.split(b";", 1)[0].strip(), 16)
                except ValueError:
                    self.close_connection = True
                    return b""
                if size == 0:
                    while True:  # consume trailers up to the blank line
                        trailer = self.rfile.readline(8192)
                        if trailer in (b"\r\n", b"\n", b""):
                            break
                    return b"".join(chunks)
                total += size
                if total > 1024 * 1024:
                    self.close_connection = True
                    return b""
                chunks.append(self.rfile.read(size))
                self.rfile.read(2)  # trailing CRLF
        declared = self.headers.get("Content-Length")
        if declared is None:
            return b""
        try:
            size = int(declared)
        except ValueError:
            self.close_connection = True
            return b""
        if size <= 0 or size > 1024 * 1024:
            self.close_connection = True
            return b""
        return self.rfile.read(size)

    def _start_response(self, response):
        self.send_response(response.status, response.reason)

    def _relay_status_headers(self, response):
        for name in _FORWARD_HEADERS:
            value = response.getheader(name)
            if value is not None:
                self.send_header(name, value)

    def _emit(self, response, data):
        self._start_response(response)
        self._relay_status_headers(response)
        self.end_headers()
        if data:
            self.wfile.write(data)

    def _send_failure(self):
        payload = b"upstream failure\n"
        self.send_response(502)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        try:
            self.wfile.write(payload)
        except OSError:
            self.close_connection = True
