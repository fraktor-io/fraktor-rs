# SPDX-License-Identifier: Apache-2.0
"""Offline tests of the Trusted Publishing tokens of crates-io.py."""

from __future__ import annotations

import contextlib
import io
import os
import re
import stat
import subprocess
import tempfile
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from unittest import mock

from release_test_support import (
    PUBLISHED_CRATES,
    REPOSITORY,
    TrustedPublishingStub,
    crates_io_http,
    load_crates_io,
    workspace_metadata,
)

crates = load_crates_io()
SHA = "a" * 40
VERSION = "0.1.1"
MASK = "::add-mask::"
CREDENTIAL = re.compile(r"jwt\.\d|cio_tp_|request-token")


class TokenTest(unittest.TestCase):
    """The real publish loop and token code. Only Cargo, the registry lookups and the two endpoints are stand-ins."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.file = self.dir / "crates-io-tokens"
        self.service = TrustedPublishingStub()
        self.uploaded: list[str] = []
        self.minutes = 1
        github = {"GITHUB_ACTIONS": "true", "GITHUB_REPOSITORY": REPOSITORY, "GITHUB_SHA": SHA}
        self.env = {**self.service.ENV, **github}
        self.log = io.StringIO()
        for patch in (
            mock.patch.dict(os.environ, self.env),
            mock.patch("crates_io_token.http", self.service.http),
            mock.patch.object(subprocess, "run", self._cargo),
            mock.patch.object(crates, "precheck_crate", self._precheck),
            mock.patch.object(crates, "confirm_crate", self._confirm),
            contextlib.redirect_stdout(self.log),
            contextlib.redirect_stderr(self.log),
        ):
            self.enterContext(patch)
        lock, archives = self.dir / "Cargo.lock", self.dir / "package"
        lock.write_text("lock", encoding="utf-8")
        archives.mkdir()
        for name in PUBLISHED_CRATES:
            (archives / f"{name}-{VERSION}.crate").write_bytes(name.encode())
        metadata = workspace_metadata(VERSION)
        self.manifest = crates.record_manifest(VERSION, lock, archives, self.dir / "manifest.json", metadata)

    def _cargo(self, cmd, env, **_kwargs):
        crate = cmd[-1]
        if cmd[1] == "package":
            self.assertNotIn("CARGO_REGISTRY_TOKEN", env)
            archive = Path(cmd[cmd.index("--target-dir") + 1]) / "package" / f"{crate}-{VERSION}.crate"
            archive.parent.mkdir()
            archive.write_bytes(crate.encode())
            return subprocess.CompletedProcess(cmd, 0, "", "")
        if not self.service.accepts(env.get("CARGO_REGISTRY_TOKEN")):
            return subprocess.CompletedProcess(cmd, 101, "", "403 Forbidden")
        self.uploaded.append(crate)
        return subprocess.CompletedProcess(cmd, 0, "", "")

    def _precheck(self, crate, *_args, **_kwargs):
        return "published" if crate in self.uploaded else "pending"

    def _confirm(self, *_args, **_kwargs):
        self.service.now += self.minutes * 60

    def _sleep(self, seconds):
        self.service.now += seconds

    def _runtime(self):
        return crates.Runtime(
            sleep=self._sleep, clock=lambda: self.service.now, git=lambda *_: "", token_file=self.file
        )

    def publish(self):
        runtime = self._runtime()
        return crates.publish_loop(self.manifest, SHA, "origin", 1, crates.Deadline(24 * 3600, runtime.clock), runtime)

    def revoke(self):
        return crates.main(["crates-io.py", "revoke-tokens", "--token-file", str(self.file)], self._runtime())

    def test_a_publish_longer_than_a_token_replaces_and_revokes_every_token(self):
        self.minutes = 3
        self.publish()
        self.assertEqual(self.uploaded, list(PUBLISHED_CRATES))
        self.assertGreater(self.service.now, 4 * self.service.LIFETIME)

        *replaced, last = self.service.tokens
        self.assertGreaterEqual(len(replaced), 4)
        self.assertEqual(self.service.revoked, replaced)
        self.assertEqual(self.file.read_text(encoding="ascii"), last)
        self.assertEqual(stat.S_IMODE(self.file.stat().st_mode), 0o600)

        self.assertEqual(self.revoke(), 0)
        self.assertEqual(self.service.revoked, [*replaced, last])
        self.assertFalse(self.file.exists())

    def test_every_secret_is_masked_and_printed_nowhere_else(self):
        self.minutes = 3
        self.publish()
        self.revoke()
        lines = self.log.getvalue().splitlines()
        masked = [line.removeprefix(MASK) for line in lines if line.startswith(MASK)]
        self.assertEqual(sorted(masked), sorted([*self.service.jwts, *self.service.tokens]))
        rest = "\n".join(line for line in lines if not line.startswith(MASK))
        self.assertIsNone(CREDENTIAL.search(rest))

    def test_outside_github_actions_no_secret_and_no_mask_command_is_printed(self):
        for value in (None, "", "false", "TRUE", "1"):
            with self.subTest(GITHUB_ACTIONS=value):
                self.doCleanups()
                self.setUp()
                if value is None:
                    del os.environ["GITHUB_ACTIONS"]
                else:
                    os.environ["GITHUB_ACTIONS"] = value
                self.minutes = 15
                self.service.failures = [("DELETE", 500)]
                self.publish()
                self.revoke()
                self.assertEqual(self.uploaded, list(PUBLISHED_CRATES))
                self.assertGreater(len(self.service.tokens), 1)
                log = self.log.getvalue()
                self.assertIn("crates.io did not confirm a revocation (status 500)", log)
                self.assertNotIn(MASK, log)
                self.assertIsNone(CREDENTIAL.search(log))

    def test_one_token_is_not_enough_for_a_long_publish(self):
        """Negative control: without the replacement the same run ends at a refused upload."""
        self.minutes = 3
        with (
            mock.patch("crates_io_token.REPLACE_AFTER", float("inf")),
            self.assertRaisesRegex(crates.Stop, "cargo publish failed .* 403"),
        ):
            self.publish()
        self.assertEqual(len(self.uploaded), 10)

    def test_a_token_is_replaced_at_half_of_its_life(self):
        for minutes, tokens in ((14, 1), (15, 2)):
            self.minutes, before = minutes, len(self.service.tokens)
            two_crates = mock.patch.object(
                crates, "precheck_crate", side_effect=["pending", "pending", InterruptedError]
            )
            with self.subTest(minutes=minutes), two_crates:
                self.assertRaises(InterruptedError, self.publish)
                self.assertEqual(len(self.service.tokens) - before, tokens)

    def test_a_resume_uploads_the_rest_and_asks_for_no_token_without_need(self):
        self.uploaded = list(PUBLISHED_CRATES[:-1])
        self.assertEqual(self.publish()["published"], [PUBLISHED_CRATES[-1]])
        self.assertEqual(len(self.service.tokens), 1)
        self.revoke()
        self.assertEqual(self.publish()["published"], [])
        self.assertEqual(len(self.service.jwts), 1)
        self.assertFalse(self.file.exists())

    def test_a_run_on_another_commit_uploads_nothing(self):
        with (
            mock.patch.dict(os.environ, {"GITHUB_SHA": "b" * 40}),
            self.assertRaisesRegex(crates.Stop, "re-run the failed jobs of the run that the tag started"),
        ):
            self.publish()
        self.assertEqual((self.uploaded, self.service.jwts), ([], []))
        self.uploaded = list(PUBLISHED_CRATES)
        with mock.patch.dict(os.environ, {"GITHUB_SHA": "b" * 40}):
            self.assertEqual(self.publish()["published"], [])

    def test_a_failed_exchange_is_repeated_with_a_new_jwt(self):
        self.service.failures = [("GET", 503), ("POST", None), ("POST", 429)]
        self.publish()
        self.assertEqual(self.uploaded, list(PUBLISHED_CRATES))
        self.assertEqual(len(self.service.jwts), len(set(self.service.jwts)))
        self.assertGreater(len(self.service.jwts), len(self.service.tokens))

    def test_an_exchange_that_cannot_succeed_stops_before_any_upload(self):
        for failures, message in (
            ([("GET", 503)] * 4, "no crates.io token after several attempts"),
            ([("GET", 403)], "GitHub OIDC token refused with status 403"),
            # The answer cannot start a workflow command on a line of its own.
            ([("POST", 400)], r"exchange refused with status 400: .*asked for\\nby the test"),
            ([("POST", 200)], "answered without a bearer token"),
        ):
            with self.subTest(message):
                self.service.failures = list(failures)
                with self.assertRaisesRegex(crates.Stop, message):
                    self.publish()
                self.assertEqual((self.uploaded, self.service.tokens), ([], {}))
                self.assertFalse(self.file.exists())

    def test_no_credential_leaves_without_https_or_an_oidc_endpoint(self):
        for env, message in (
            ({"ACTIONS_ID_TOKEN_REQUEST_URL": ""}, "id-token: write"),
            ({"ACTIONS_ID_TOKEN_REQUEST_URL": "http://github.invalid/?"}, "HTTPS only"),
            ({"CRATES_IO_API_URL": "http://crates.invalid"}, "HTTPS only"),
        ):
            with self.subTest(env), mock.patch.dict(os.environ, env), self.assertRaisesRegex(crates.Stop, message):
                self.publish()
        self.assertEqual(self.service.tokens, {})

    def test_a_refused_revocation_is_repeated_before_the_next_token(self):
        self.minutes = 15
        self.service.failures = [("DELETE", 500), ("DELETE", None), ("DELETE", 503)]
        self.publish()
        self.assertEqual(self.uploaded, list(PUBLISHED_CRATES))
        self.assertEqual((self.service.denied, self.service.most_accepted), (3, 1))
        self.assertEqual(self.service.revoked, list(self.service.tokens)[:-1])

        self.service.failures = [("DELETE", None), ("DELETE", 500), ("DELETE", 503)]
        self.assertEqual(self.revoke(), 0)
        self.assertEqual((self.service.denied, self.service.accepted()), (6, 0))
        self.assertFalse(self.file.exists())
        self.assertNotIn("::warning::", self.log.getvalue())

    def test_a_token_that_cannot_be_revoked_gets_no_successor(self):
        for refusals, left in ((4, 0), (7, 0), (8, 1)):
            with self.subTest(refusals=refusals):
                self.doCleanups()
                self.setUp()
                self.minutes = 15
                self.service.failures = [("DELETE", 500)] * refusals
                with self.assertRaisesRegex(crates.Stop, "did not confirm that the old token is revoked"):
                    self.publish()
                self.assertEqual((self.service.denied, self.service.most_accepted), (4, 1))
                self.assertEqual((self.uploaded, len(self.service.jwts)), (list(PUBLISHED_CRATES[:1]), 1))
                self.assertEqual(self.file.read_text(encoding="ascii"), "cio_tp_0")

                self.assertEqual(self.revoke(), 0)
                self.assertEqual((self.service.denied, self.service.accepted()), (refusals, left))
                self.assertEqual(self.file.exists(), bool(left))

    def test_a_cleanup_that_crates_io_refuses_warns_and_keeps_the_release(self):
        self.publish()
        self.service.failures = [("DELETE", 500)] * 9
        self.assertEqual(self.revoke(), 0)
        self.assertEqual((self.service.denied, self.service.accepted()), (4, 1))
        self.assertEqual(self.file.read_text(encoding="ascii"), list(self.service.tokens)[-1])
        warnings = [line for line in self.log.getvalue().splitlines() if line.startswith("::warning::")]
        self.assertEqual(len(warnings), 1)
        self.assertIn("a crates.io token of this job is not revoked", warnings[0])
        self.service.now += self.service.LIFETIME
        self.assertEqual(self.service.accepted(), 0)

    def test_revoking_without_a_token_asks_nobody(self):
        with mock.patch("crates_io_token.http", side_effect=AssertionError):
            self.assertEqual(self.revoke(), 0)


class CredentialRequestTest(unittest.TestCase):
    def test_a_redirect_gets_no_credential(self):
        seen: list[urllib.request.Request] = []

        def urlopen(request, **_kwargs):
            seen.append(request)
            raise urllib.error.URLError("offline")

        with mock.patch.object(urllib.request, "urlopen", urlopen):
            crates_io_http.http(
                "https://crates.io/a",
                crates.Deadline(5),
                headers={"Authorization": "Bearer secret"},
                method="DELETE",
                body=b"{}",
            )
        request = seen[0]
        self.assertEqual((request.get_method(), request.data), ("DELETE", b"{}"))
        self.assertEqual(request.get_header("Authorization"), "Bearer secret")
        lookup = urllib.request.Request("https://crates.io/a", headers=request.headers)
        lookup.unredirected_hdrs = request.unredirected_hdrs
        redirect = urllib.request.HTTPRedirectHandler().redirect_request(
            lookup, None, 302, "Found", {}, "https://elsewhere.invalid/"
        )
        self.assertFalse(redirect.has_header("Authorization"))
        self.assertTrue(redirect.has_header("User-agent"))


if __name__ == "__main__":
    unittest.main()
