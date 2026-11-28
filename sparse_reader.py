"""Sparse byte-range reader for :mod:`range_origin`.

``read_sparse`` reads a handful of disjoint-or-overlapping byte intervals from a
single immutable resource using as few HTTP GETs as possible.  It first issues
one ``HEAD`` to learn the resource length, strong ``ETag`` and the origin's
read-window limit, then plans a set of non-overlapping windows that cover every
requested byte.  Each window costs one GET and is billed by its outermost byte
span (holes between requested intervals count towards the budget; HTTP headers
and multipart framing do not).

The budget is the sum of all window spans.  If no plan fits the GET limit, the
origin window limit and the total budget, :class:`BudgetError` is raised before
any GET is sent.  Any failed GET aborts the whole read with
:class:`OriginError`; partial results are never returned.
"""
from http.client import HTTPConnection, HTTPException
from urllib.parse import urlsplit

MAX_RANGES = 8
MAX_GETS = 8
MAX_TOTAL_WINDOW = 1024 * 1024  # 1 MiB
MAX_RESOURCE_SIZE = 1024 * 1024  # 1 MiB


class SparseReadError(Exception):
    """Base class for sparse-read failures."""


class BudgetError(SparseReadError):
    """No plan fits the GET limit, origin window limit and total budget."""


class OriginError(SparseReadError):
    """The origin was unreachable, malformed, inconsistent or truncated."""


def _int_in(value, low, high, name):
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise ValueError(f"{name} must be an integer from {low} to {high}")


def _validate_args(ranges, max_gets, budget):
    if not isinstance(ranges, (list, tuple)) or not 1 <= len(ranges) <= MAX_RANGES:
        raise ValueError(f"ranges must be a sequence of 1 to {MAX_RANGES} intervals")
    checked = []
    for item in ranges:
        if (not isinstance(item, (list, tuple)) or len(item) != 2
                or any(isinstance(v, bool) or not isinstance(v, int) for v in item)):
            raise ValueError("each range must be a pair of integers")
        start, end = item
        if start < 0 or end < start:
            raise ValueError("each range must be a valid zero-based closed interval")
        checked.append((start, end))
    _int_in(max_gets, 1, MAX_GETS, "max_gets")
    _int_in(budget, 1, MAX_TOTAL_WINDOW, "budget")
    return checked


def _merge(intervals):
    ordered = sorted(intervals)
    merged = [list(ordered[0])]
    for start, end in ordered[1:]:
        if start <= merged[-1][1] + 1:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    return [tuple(item) for item in merged]


def _plan(intervals, max_gets, budget, max_window):
    """Return the cheapest feasible window list, or ``None``.

    ``intervals`` are sorted, disjoint and non-adjacent tuples of required
    bytes.  The dynamic program partitions the required bytes into at most
    ``max_gets`` windows; each window starts and ends on a required byte,
    spans at most ``max_window`` bytes and the total span is minimised.
    """
    infinity = float("inf")

    def first_after(q):
        for start, end in intervals:
            if q < start:
                return start
            if start <= q < end:
                return q + 1
        return None

    def containing(pos):
        for index, (start, end) in enumerate(intervals):
            if start <= pos <= end:
                return index
        raise AssertionError("position is not required")

    memo = {}

    def solve(pos, left):
        if pos is None:
            return 0
        if left == 0:
            return infinity
        key = (pos, left)
        if key in memo:
            return memo[key]
        reach = pos + max_window - 1
        index = containing(pos)
        ends = {min(intervals[index][1], reach)}
        nxt = index + 1
        while nxt < len(intervals) and intervals[nxt][0] <= reach:
            ends.add(min(intervals[nxt][1], reach))
            nxt += 1
        best = infinity
        for end in ends:
            rest = solve(first_after(end), left - 1)
            if rest != infinity:
                best = min(best, end - pos + 1 + rest)
        memo[key] = best
        return best

    if solve(intervals[0][0], max_gets) > budget:
        return None

    # Reconstruct one optimal set of windows.
    windows = []
    pos = intervals[0][0]
    left = max_gets
    while pos is not None:
        reach = pos + max_window - 1
        index = containing(pos)
        ends = {min(intervals[index][1], reach)}
        nxt = index + 1
        while nxt < len(intervals) and intervals[nxt][0] <= reach:
            ends.add(min(intervals[nxt][1], reach))
            nxt += 1
        target = solve(pos, left)
        chosen = None
        for end in sorted(ends):
            rest = solve(first_after(end), left - 1)
            if rest != infinity and end - pos + 1 + rest == target:
                chosen = end
                break
        if chosen is None:  # pragma: no cover - solve() guarantees a choice
            return None
        windows.append((pos, chosen))
        pos = first_after(chosen)
        left -= 1
    return windows


def _parse_origin(address):
    if not isinstance(address, str) or not address:
        raise ValueError("origin must be a non-empty string")
    if "://" not in address:
        address = "http://" + address
    parsed = urlsplit(address)
    if parsed.scheme != "http" or not parsed.hostname:
        raise ValueError("origin must be an http://host[:port] address")
    try:
        port = parsed.port or 80
    except ValueError as exc:
        raise ValueError("origin has an invalid port") from exc
    return parsed.hostname, port


def _http(host, port, method, path, headers):
    conn = HTTPConnection(host, port, timeout=5)
    try:
        conn.request(method, path, headers=headers)
        response = conn.getresponse()
        data = response.read()
        return response.status, response.headers, data
    except (HTTPException, OSError) as exc:
        raise OriginError(f"{method} {path} failed: {exc}") from exc
    finally:
        conn.close()


def _head_metadata(host, port, path):
    status, headers, _ = _http(host, port, "HEAD", path, {})
    if status != 200:
        raise OriginError(f"HEAD returned status {status}")
    etag = headers.get("ETag")
    if (not etag or len(etag) < 2 or etag.startswith("W/")
            or not etag.startswith('"') or not etag.endswith('"')):
        raise OriginError("HEAD did not return a strong ETag")
    declared = headers.get("Content-Length")
    if declared is None or not declared.isdigit():
        raise OriginError("HEAD did not return a valid Content-Length")
    size = int(declared)
    if size > MAX_RESOURCE_SIZE:
        raise OriginError(f"resource exceeds {MAX_RESOURCE_SIZE} bytes")
    window_header = headers.get("X-Range-Window")
    if window_header is None or not window_header.isdigit():
        raise OriginError("HEAD did not return a valid X-Range-Window")
    window = int(window_header)
    if not 1 <= window <= MAX_TOTAL_WINDOW:
        raise OriginError("HEAD returned an out-of-range X-Range-Window")
    return size, etag, window


def _parse_content_range(value, size):
    if not value or not value.startswith("bytes "):
        raise OriginError("206 response is missing a valid Content-Range")
    spec = value[6:].strip()
    span, sep, total = spec.partition("/")
    start_text, dash, end_text = span.partition("-")
    if (not sep or dash != "-" or not total.isdigit()
            or not start_text.isdigit() or not end_text.isdigit()):
        raise OriginError(f"malformed Content-Range: {value!r}")
    start, end, declared_total = int(start_text), int(end_text), int(total)
    if declared_total != size or start > end or end >= size:
        raise OriginError(f"inconsistent Content-Range: {value!r}")
    return start, end


def _overlaps(intervals, low, high):
    """Intersect sorted disjoint ``intervals`` with ``[low, high]``."""
    out = []
    for start, end in intervals:
        lo, hi = max(start, low), min(end, high)
        if lo <= hi:
            out.append((lo, hi))
    return out


def _fetch_window(host, port, path, etag, size, window, needed):
    start, stop = window
    status, headers, body = _http(
        host, port, "GET", path, {"Range": f"bytes={start}-{stop}",
                                  "If-Range": etag})
    if status != 206:
        raise OriginError(f"expected 206 for window {start}-{stop}, got {status}")
    if headers.get("ETag") != etag:
        raise OriginError("ETag changed or missing on a GET response")
    resp_start, resp_end = _parse_content_range(headers.get("Content-Range"), size)
    if resp_start < start or resp_end > stop:
        raise OriginError("response range does not match the requested window")
    declared = headers.get("Content-Length")
    if declared is None or not declared.isdigit():
        raise OriginError("206 response is missing a valid Content-Length")
    if int(declared) != resp_end - resp_start + 1:
        raise OriginError("Content-Length disagrees with Content-Range")
    if len(body) != int(declared):
        raise OriginError("truncated or oversized 206 response body")
    # Every requested byte assigned to this window must be covered by the
    # returned range, even if the server chose to return a wider range.
    for lo, hi in needed:
        if resp_start > lo or hi > resp_end:
            raise OriginError("response range does not cover the requested bytes")
    return resp_start, body


def read_sparse(origin, path, ranges, max_gets, budget):
    """Read several byte intervals from ``origin`` with a bounded GET budget.

    ``origin`` is ``http://host[:port]``; ``path`` is the resource path.
    ``ranges`` is a list of 1 to 8 zero-based closed ``(start, end)`` tuples,
    returned in the same order (duplicates and overlaps are preserved).
    ``max_gets`` bounds the number of GETs (1 to 8) and ``budget`` bounds the
    total read-window width (1 to 1 MiB).  The HEAD is free on both counts.

    Raises :class:`BudgetError` when no plan is feasible (no GET is sent) and
    :class:`OriginError` for any HEAD/GET failure.  Invalid arguments raise
    :class:`ValueError`.
    """
    checked = _validate_args(ranges, max_gets, budget)
    host, port = _parse_origin(origin)
    if not isinstance(path, str) or not path.startswith("/"):
        raise ValueError("path must be an absolute HTTP path starting with '/'")

    size, etag, window = _head_metadata(host, port, path)

    if size == 0:
        raise ValueError("cannot read ranges from an empty resource")
    for start, end in checked:
        if end >= size:
            raise ValueError(
                f"range {start}-{end} is outside the {size}-byte resource")

    merged = _merge(checked)
    windows = _plan(merged, max_gets, budget, window)
    if windows is None:
        raise BudgetError(
            f"no plan fits {max_gets} GET(s) and {budget} window byte(s)")

    # Map each window to the required byte spans it must cover, then verify
    # the returned ranges really contain them.
    segments = []
    for win_start, win_end in windows:
        needed = _overlaps(merged, win_start, win_end)
        resp_start, body = _fetch_window(
            host, port, path, etag, size, (win_start, win_end), needed)
        segments.append((resp_start, body))

    # Assemble results only after every GET has succeeded.
    results = []
    for start, end in checked:
        chunk = bytearray(end - start + 1)
        filled = 0
        for resp_start, body in segments:
            lo = max(start, resp_start)
            hi = min(end, resp_start + len(body) - 1)
            if lo <= hi:
                chunk[lo - start:hi - start + 1] = (
                    body[lo - resp_start:hi - resp_start + 1])
                filled += hi - lo + 1
        if filled != end - start + 1:
            raise OriginError("requested bytes were not returned by any window")
        results.append(bytes(chunk))
    return results
