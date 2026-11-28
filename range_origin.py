"""Small HTTP origin supporting one byte range per request."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import hashlib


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


class RangeOrigin(HTTPServer):
    def __init__(self, address, resources):
        self.resources = {path: (mime, body, '"' + hashlib.sha256(body).hexdigest() + '"')
                          for path, (mime, body) in resources.items()}
        super().__init__(address, RangeHandler)


class RangeHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        self._respond(True)

    def do_HEAD(self):
        self._respond(False)

    def _respond(self, send_body):
        resource = self.server.resources.get(self.path)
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
