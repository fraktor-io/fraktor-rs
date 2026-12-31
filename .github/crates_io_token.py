# SPDX-License-Identifier: Apache-2.0
"""Short-lived crates.io tokens from Trusted Publishing: exchange, replacement, and revocation for crates-io.py."""

from __future__ import annotations

import json
import os
import re
from collections.abc import Callable
from pathlib import Path

from crates_io_decide import RETRYABLE, Response, Stop
from crates_io_files import atomic_write_bytes, read_regular
from crates_io_http import Deadline, http

# crates.io ends a token after 30 minutes. A token this old is replaced, so every upload starts with 15 minutes left.
REPLACE_AFTER = 15 * 60.0
ATTEMPTS = 4
SECRET = re.compile(r"[A-Za-z0-9._~+/=-]+")
# (method, url, authorization, body) -> Response
Send = Callable[[str, str, str | None, bytes | None], Response]


def credential_sender(deadline: Deadline) -> Send:
    """Send requests that hold or return a credential, over HTTPS only."""

    def send(method: str, url: str, authorization: str | None, body: bytes | None) -> Response:
        if not url.startswith("https://"):
            raise Stop("a credential goes over HTTPS only")
        headers = {"Authorization": authorization} if authorization else {}
        if body is not None:
            headers["Content-Type"] = "application/json"
        return http(url, deadline, headers=headers, method=method, body=body)

    return send


def _mask(secret: object, what: str) -> str:
    """Hide a secret in the log before anything else can print it."""
    if not isinstance(secret, str) or not SECRET.fullmatch(secret):
        raise Stop(f"{what} answered without a bearer token")
    if os.environ.get("GITHUB_ACTIONS") == "true":
        print(f"::add-mask::{secret}", flush=True)
    return secret


def _secret_in(resp: Response, field: str, what: str) -> str | None:
    """The secret that a successful response holds, None when it is worth another attempt."""
    if resp.code is None or resp.code in RETRYABLE:
        return None
    try:
        body = json.loads(resp.body)
    except ValueError:
        body = None
    if resp.code != 200:
        errors = body.get("errors") if isinstance(body, dict) else None
        raise Stop(f"{what} refused with status {resp.code}: {errors!r}")
    return _mask(body.get(field) if isinstance(body, dict) else None, what)


def _unrevoked(file: Path) -> list[str]:
    return read_regular(file, "token file").decode("ascii").split() if os.path.lexists(file) else []


def revoke_tokens(file: Path, tokens_url: str, send: Send) -> bool:
    """Revoke every token in `file`, and keep only those that crates.io did not confirm."""
    kept = []
    for token in _unrevoked(file):
        code = send("DELETE", tokens_url, f"Bearer {token}", None).code
        if code != 204:
            kept.append(token)
            print(f"crates.io did not confirm a revocation (status {code})")
    if kept:
        atomic_write_bytes(file, "\n".join(kept).encode("ascii"), ".token-")
    else:
        file.unlink(missing_ok=True)
    return not kept


def revoke_with_retries(file: Path, tokens_url: str, send: Send, sleep: Callable[[float], None]) -> bool:
    """Whether crates.io confirmed within a few attempts that every token in `file` is revoked."""
    for attempt in range(ATTEMPTS):
        if attempt:
            sleep(2.0**attempt)
        if revoke_tokens(file, tokens_url, send):
            return True
    return False


class PublishTokens:
    """The crates.io token of one publish job. `file` lists the tokens to revoke, also for a later step.

    The job never holds two tokens that crates.io accepts, also when crates.io does not confirm a revocation.
    """

    def __init__(
        self, file: Path, tokens_url: str, send: Send, clock: Callable[[], float], sleep: Callable[[float], None]
    ) -> None:
        self._file, self._tokens_url, self._send, self._clock, self._sleep = file, tokens_url, send, clock, sleep
        self._token, self._since = "", 0.0

    def current(self) -> str:
        """A token that crates.io accepts for at least another 15 minutes."""
        if not self._token or self._clock() - self._since >= REPLACE_AFTER:
            if not revoke_with_retries(self._file, self._tokens_url, self._send, self._sleep):
                raise Stop(
                    "crates.io did not confirm that the old token is revoked, so the job asks for no other one; "
                    "re-run the failed jobs to go on with the missing crates"
                )
            self._token = self._exchange()
        return self._token

    def _exchange(self) -> str:
        for attempt in range(ATTEMPTS):
            if attempt:
                self._sleep(2.0**attempt)
            # crates.io accepts each JWT once, so every attempt gets its own. When only the answer of an exchange is
            # lost, crates.io may accept a token that nobody has. It cannot be revoked and ends by itself.
            jwt = self._github_jwt()
            if jwt is None:
                continue
            self._since = self._clock()
            body = json.dumps({"jwt": jwt}).encode("ascii")
            answer = self._send("POST", self._tokens_url, None, body)
            token = _secret_in(answer, "token", "the crates.io token exchange")
            if token is not None:
                atomic_write_bytes(self._file, "\n".join([*_unrevoked(self._file), token]).encode("ascii"), ".token-")
                return token
        raise Stop("no crates.io token after several attempts; re-run the failed jobs to go on with the missing crates")

    def _github_jwt(self) -> str | None:
        url, bearer = os.environ.get("ACTIONS_ID_TOKEN_REQUEST_URL"), os.environ.get("ACTIONS_ID_TOKEN_REQUEST_TOKEN")
        if not url or not bearer:
            raise Stop("no GitHub OIDC endpoint; the job needs `id-token: write`")
        resp = self._send("GET", f"{url}&audience=crates.io", f"bearer {bearer}", None)
        return _secret_in(resp, "value", "the GitHub OIDC token")
