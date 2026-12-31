# SPDX-License-Identifier: Apache-2.0
"""HTTP client with one deadline over connect, read, and retries, for crates-io.py."""

from __future__ import annotations

import http.client as http_client
import socket
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable

from crates_io_decide import RETRYABLE, Response, parse_retry_after

USER_AGENT = "fraktor-rs-release (+https://github.com/fraktor-io/fraktor-rs)"
BODY_CHUNK = 64 * 1024


class Deadline:
    def __init__(self, seconds: float, clock: Callable[[], float] = time.monotonic):
        self.clock, self.end = clock, clock() + seconds

    def remaining(self) -> float:
        return max(0.0, self.end - self.clock())


def _read_body(resp: object, deadline: Deadline, timeout: float) -> bytes:
    sock = getattr(getattr(getattr(resp, "fp", None), "raw", None), "_sock", None)
    sock = sock if isinstance(sock, socket.socket) else None
    read_fn = getattr(resp, "read1", None) or resp.read  # type: ignore[attr-defined]
    shut_err: list[OSError] = []

    def _shut() -> None:
        if sock is not None and sock.fileno() >= 0:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError as err:
                shut_err.append(err)

    timer = threading.Timer(max(deadline.remaining(), 0.0), _shut) if sock else None
    if timer:
        timer.daemon = True
        timer.start()
    try:
        chunks: list[bytes] = []
        while True:
            if (left := deadline.remaining()) <= 0:
                raise TimeoutError("deadline passed while reading body")
            if sock is not None and sock.fileno() >= 0:
                sock.settimeout(min(timeout, left))
            if not (chunk := read_fn(BODY_CHUNK)):
                break
            chunks.append(chunk)
        if deadline.remaining() <= 0:
            raise TimeoutError("deadline passed while reading body")
        if isinstance((rem := getattr(resp, "length", None)), int) and rem > 0:
            raise http_client.IncompleteRead(b"".join(chunks), rem)
        return b"".join(chunks)
    finally:
        if timer:
            timer.cancel()
            if shut_err:
                raise TimeoutError(f"socket shutdown failed: {shut_err[0]}")


def http(
    url: str,
    deadline: Deadline,
    timeout: float = 60.0,
    headers: dict[str, str] | None = None,
    method: str = "GET",
    body: bytes | None = None,
) -> Response:
    left = deadline.remaining()
    if left <= 0:
        return Response(None)
    outcome: list[object] = []
    hdrs = {"User-Agent": USER_AGENT, **(headers or {})}
    credential = hdrs.pop("Authorization", None)
    step_t = min(timeout, left)

    def run() -> None:
        try:
            req = urllib.request.Request(url, data=body, headers=hdrs, method=method)
            if credential is not None:
                # A redirect never gets the credential.
                req.add_unredirected_header("Authorization", credential)
            try:
                with urllib.request.urlopen(req, timeout=step_t) as r:
                    answer = _read_body(r, deadline, step_t)
                    outcome.append(Response(r.status, answer, parse_retry_after(r.headers)))
            except urllib.error.HTTPError as err:
                with err:
                    ra = parse_retry_after(err.headers)
                    try:
                        answer = _read_body(getattr(err, "fp", None) or err, deadline, step_t)
                        outcome.append(Response(err.code, answer, ra))
                    except (urllib.error.URLError, http_client.HTTPException, TimeoutError, OSError, ValueError):
                        outcome.append(Response(err.code if err.code in RETRYABLE else None, b"", ra))
        except (urllib.error.URLError, http_client.HTTPException, TimeoutError, OSError, ValueError):
            outcome.append(Response(None))
        except BaseException as err:  # noqa: BLE001
            outcome.append(err)

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(max(0.0, deadline.remaining()))
    res = outcome[0] if outcome else Response(None)
    if isinstance(res, BaseException):
        raise res
    return res  # type: ignore[return-value]


def http_with_backoff(
    url: str,
    deadline: Deadline,
    headers: dict[str, str] | None = None,
    max_retries: int = 4,
    sleep: Callable[[float], None] = time.sleep,
) -> Response:
    resp = Response(None)
    for attempt in range(max_retries + 1):
        resp = http(url, deadline, headers=headers)
        if (
            (resp.code is not None and resp.code not in RETRYABLE)
            or attempt == max_retries
            or deadline.remaining() <= 0
        ):
            return resp
        sleep(min(max(float(2**attempt), resp.retry_after or 0.0), deadline.remaining()))
    return resp
