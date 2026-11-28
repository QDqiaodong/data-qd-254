"""Small HTTP origin supporting one byte range per request."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import secrets
import threading

MAX_PATHS = 16
MAX_BODY_SIZE = 1024 * 1024  # 1 MiB


def select_range(header, size):
    if header is None:
        return None
    if not header.startswith("bytes=") or "," in header:
        raise ValueError("one bytes range is supported")
    spec = header[6:].strip()
    left, sep, right = spec.partition("-")
    if not sep:
        raise ValueError("invalid byte range")
    if not left:
        if not right.isdigit() or int(right) <= 0:
            raise ValueError("invalid suffix range")
        length = min(int(right), size)
        return (size - length, size - 1) if length else None
    if not left.isdigit() or (right and not right.isdigit()):
        raise ValueError("invalid byte range")
    start = int(left)
    end = min(int(right), size - 1) if right else size - 1
    if start >= size or end < start:
        return None
    return start, end


class RangeOrigin(ThreadingHTTPServer):
    """HTTP origin serving immutable resource versions.

    ``resources`` maps a path to ``(mime, body)``. Every stored resource is an
    immutable ``(mime, body, etag)`` tuple; publishing replaces the whole tuple
    atomically, so a request always observes one complete version.
    """

    daemon_threads = True

    def __init__(self, address, resources):
        self._lock = threading.Lock()
        self._version = 0
        self._etag_salt = secrets.token_hex(8)
        self.resources = {}
        super().__init__(address, RangeHandler)
        with self._lock:
            for path, (mime, body) in resources.items():
                self.resources[path] = (mime, body, self._next_etag())

    def _next_etag(self):
        # Opaque, strong validator: callers must not parse or predict it.
        self._version += 1
        return f'"{self._etag_salt}-{self._version}"'

    def publish(self, path, mime, body, if_match=None):
        """Conditionally publish a resource version.

        Returns ``(status, etag)`` where status is ``"created"`` or
        ``"updated"`` on success, or ``("conflict", current_etag)`` when the
        precondition fails (``current_etag`` is ``None`` if the path does not
        exist). A conflict never changes the stored resource.

        ``if_match=None`` may only create a missing path. Replacing an existing
        resource requires the ETag observed at the start of the publish. Every
        successful publish mints a new strong ETag, even for identical bytes.
        """
        if not isinstance(path, str) or not path:
            raise ValueError("path must be a non-empty string")
        if not isinstance(mime, str) or not mime:
            raise ValueError("mime must be a non-empty string")
        if not isinstance(body, bytes):
            raise TypeError("body must be bytes")
        if len(body) > MAX_BODY_SIZE:
            raise ValueError(f"body exceeds {MAX_BODY_SIZE} bytes")
        with self._lock:
            current = self.resources.get(path)
            current_etag = current[2] if current is not None else None
            if if_match is None:
                if current is not None:
                    return "conflict", current_etag
            elif current is None or if_match != current_etag:
                return "conflict", current_etag
            if current is None and len(self.resources) >= MAX_PATHS:
                raise ValueError(f"limit of {MAX_PATHS} resource paths reached")
            new_etag = self._next_etag()
            self.resources[path] = (mime, body, new_etag)
            return ("created" if current is None else "updated"), new_etag


class RangeHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _snapshot_hook(self):
        """Hook fired after a request has selected its immutable version.

        Production code keeps this a no-op; tests replace it to hold a request
        at a deterministic point between snapshotting the version and emitting
        the response.
        """

    def do_GET(self):
        self._respond(True)

    def do_HEAD(self):
        self._respond(False)

    def _respond(self, send_body):
        # Snapshot one immutable version under the publish lock; every header
        # and byte of this response derives from that single tuple.
        with self.server._lock:
            resource = self.server.resources.get(self.path)
        self._snapshot_hook()
        if resource is None:
            self._send(404, b"not found\n", send_body)
            return
        mime, body, etag = resource
        range_header = self.headers.get("Range")
        if_range = self.headers.get("If-Range")
        if range_header is not None and if_range is not None and if_range != etag:
            range_header = None
        if range_header is None:
            self.send_response(200)
            self.send_header("Content-Type", mime)
            self.send_header("ETag", etag)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if send_body:
                self.wfile.write(body)
            return
        try:
            selected = select_range(range_header, len(body))
        except ValueError:
            self._send(400, b"invalid range\n", send_body)
            return
        if selected is None:
            self.send_response(416)
            self.send_header("Content-Range", f"bytes */{len(body)}")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        start, end = selected
        part = body[start:end + 1]
        self.send_response(206)
        self.send_header("Content-Type", mime)
        self.send_header("ETag", etag)
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Range", f"bytes {start}-{end}/{len(body)}")
        self.send_header("Content-Length", str(len(part)))
        self.end_headers()
        if send_body:
            self.wfile.write(part)

    def _send(self, code, body, send_body):
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if send_body:
            self.wfile.write(body)
