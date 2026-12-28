#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests and negative controls for scripts/fetch_aeneas_release.py (#3401)."""

from __future__ import annotations

import hashlib
import io
import json
import sys
import tarfile
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stderr, redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import fetch_aeneas_release as fetcher

ROOT = Path(__file__).resolve().parent.parent
REPO = "fraktor-io/aeneas-mirror"
TOKEN = "anonymous-pull-token"
RELEASE_TAG = "nightly-test"


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def tarball(name: str) -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        info = tarfile.TarInfo(name)
        info.size = len(name)
        tar.addfile(info, io.BytesIO(name.encode()))
    return buffer.getvalue()


class StubServer:
    """A local HTTP server that answers from a table and records each path with its Authorization."""

    def __init__(self) -> None:
        self.seen: list[tuple[str, str | None]] = []
        self.bodies: dict[str, bytes] = {}
        self.redirects: dict[str, str] = {}
        self.required_auth: str | None = None
        self.rejects_auth = False
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                auth = self.headers.get("Authorization")
                outer.seen.append((self.path, auth))
                status, body = outer.answer(self.path, auth)
                self.send_response(status)
                if status == 307:
                    self.send_header("Location", outer.redirects[self.path])
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args: object) -> None:
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, args=(0.01,), daemon=True).start()

    def answer(self, path: str, auth: str | None) -> tuple[int, bytes]:
        if self.rejects_auth and auth is not None:
            return 400, b"storage rejects a second authorization"
        if self.required_auth is not None and path.startswith("/v2/") and auth != self.required_auth:
            return 401, b"authentication required"
        if path in self.redirects:
            return 307, b""
        body = self.bodies.get(path)
        return (404, b"not found") if body is None else (200, body)

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class FetchTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.downloads = Path(directory.name) / "downloads"
        self.aeneas_dir = Path(directory.name) / ".aeneas"
        self.registry, self.storage = StubServer(), StubServer()
        self.addCleanup(self.registry.close)
        self.addCleanup(self.storage.close)
        self.registry.required_auth = f"Bearer {TOKEN}"
        self.storage.rejects_auth = True
        self.blobs = {
            "aeneas-linux-x86_64.tar.gz": tarball("charon"),
            "lean-build-aeneas-x86_64-unknown-linux-gnu.tar.gz": tarball("Aeneas.olean"),
        }
        hashes = [sha256(blob) for blob in self.blobs.values()]
        self.env = {
            "AENEAS_RELEASE_TAG": RELEASE_TAG,
            "AENEAS_SHA256": hashes[0],
            "AENEAS_LEAN_BUILD_SHA256": hashes[1],
            "AENEAS_SHA256_ARM64": hashes[0],
            "AENEAS_LEAN_BUILD_SHA256_ARM64": hashes[1],
            "AENEAS_GHCR_REPO": REPO,
        }
        token_path = f"/token?service=ghcr.io&scope=repository%3A{REPO.replace('/', '%2F')}%3Apull"
        self.registry.bodies[token_path] = json.dumps({"token": TOKEN}).encode()
        for blob in self.blobs.values():
            path = f"/v2/{REPO}/blobs/sha256:{sha256(blob)}"
            self.registry.redirects[path] = f"{self.storage.url}/{sha256(blob)}"
            self.storage.bodies[f"/{sha256(blob)}"] = blob
        self.publish_manifest(dict(zip(self.blobs, hashes, strict=True)))

    def publish_manifest(self, layers: dict[str, str]) -> None:
        manifest = {
            "schemaVersion": 2,
            "layers": [
                {"digest": f"sha256:{digest}", "annotations": {fetcher.TITLE: name}} for name, digest in layers.items()
            ],
        }
        raw = json.dumps(manifest).encode()
        self.env["AENEAS_GHCR_MANIFEST_DIGEST"] = f"sha256:{sha256(raw)}"
        self.manifest_path = f"/v2/{REPO}/manifests/sha256:{sha256(raw)}"
        self.registry.bodies[self.manifest_path] = raw

    def fetch(self, machine: str = "x86_64") -> fetcher.Release:
        release = fetcher.select_release(machine, self.env)
        fetcher.fetch(release, self.env, self.downloads, registry=self.registry.url, upstream=self.registry.url)
        return release

    def downloaded(self) -> list[str]:
        return sorted(path.name for path in self.downloads.iterdir())

    def test_x86_64_fetches_both_blobs_through_the_pinned_manifest(self) -> None:
        release = self.fetch()
        for name, blob in self.blobs.items():
            self.assertEqual((self.downloads / name).read_bytes(), blob)
        self.assertIn((self.manifest_path, f"Bearer {TOKEN}"), self.registry.seen)
        fetcher.unpack(release, self.downloads, self.aeneas_dir)
        self.assertEqual((self.aeneas_dir / "charon").read_text(), "charon")
        self.assertEqual((self.aeneas_dir / "backends/lean/.lake/build/Aeneas.olean").read_text(), "Aeneas.olean")

    def test_token_is_not_sent_to_the_redirect_target(self) -> None:
        self.fetch()
        self.assertEqual(len(self.storage.seen), 2)
        self.assertEqual([auth for _, auth in self.storage.seen], [None, None])

    def test_ordinary_authorization_header_would_reach_the_redirect_target(self) -> None:
        """Negative control: urllib itself does not drop the header, so the stub must see and reject it."""
        path = next(iter(self.registry.redirects))
        leaking = urllib.request.Request(self.registry.url + path, headers={"Authorization": f"Bearer {TOKEN}"})
        with self.assertRaises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(leaking, timeout=10)
        self.addCleanup(caught.exception.close)
        self.assertEqual(caught.exception.code, 400)
        self.assertEqual(self.storage.seen[0][1], f"Bearer {TOKEN}")

    def test_rejects_a_manifest_that_does_not_match_the_pinned_digest(self) -> None:
        self.registry.bodies[self.manifest_path] += b"\n"
        with self.assertRaisesRegex(fetcher.FetchError, "manifest digest mismatch"):
            self.fetch()
        self.assertEqual(self.downloaded(), [])

    def test_rejects_a_manifest_whose_layers_differ_from_the_archive_pins(self) -> None:
        names, hashes = list(self.blobs), [sha256(blob) for blob in self.blobs.values()]
        for label, layers in {
            "wrong digest": {names[0]: hashes[0], names[1]: "0" * 64},
            "missing layer": {names[0]: hashes[0]},
            "swapped layers": {names[0]: hashes[1], names[1]: hashes[0]},
        }.items():
            with self.subTest(label):
                self.publish_manifest(layers)
                with self.assertRaisesRegex(fetcher.FetchError, "manifest layer mismatch"):
                    self.fetch()
                self.assertEqual(self.downloaded(), [])

    def test_rejects_a_blob_that_does_not_match_its_pin(self) -> None:
        self.storage.bodies[f"/{self.env['AENEAS_LEAN_BUILD_SHA256']}"] = tarball("tampered")
        with self.assertRaisesRegex(fetcher.FetchError, "SHA-256 mismatch for lean-build-aeneas-x86_64"):
            self.fetch()
        self.assertEqual(self.downloaded(), ["aeneas-linux-x86_64.tar.gz"])

    def test_verified_archives_are_not_downloaded_again(self) -> None:
        self.fetch()
        self.registry.seen.clear()
        self.fetch()
        self.assertEqual(self.registry.seen, [])

    def test_downloads_only_the_missing_or_corrupted_archive(self) -> None:
        self.fetch()
        corrupted = self.downloads / "aeneas-linux-x86_64.tar.gz"
        corrupted.write_bytes(b"truncated")
        self.storage.seen.clear()
        self.fetch()
        self.assertEqual([path for path, _ in self.storage.seen], [f"/{self.env['AENEAS_SHA256']}"])
        self.assertEqual(corrupted.read_bytes(), self.blobs[corrupted.name])

    def test_arm64_fetches_from_the_upstream_release_without_a_token(self) -> None:
        names = ["aeneas-linux-aarch64.tar.gz", "lean-build-aeneas-aarch64-unknown-linux-gnu.tar.gz"]
        for name, blob in zip(names, self.blobs.values(), strict=True):
            self.registry.bodies[f"/{RELEASE_TAG}/{name}"] = blob
        for machine in ("aarch64", "arm64"):
            with self.subTest(machine):
                self.registry.seen.clear()
                for path in self.downloads.glob("*"):
                    path.unlink()
                self.fetch(machine)
                self.assertEqual(self.registry.seen, [(f"/{RELEASE_TAG}/{name}", None) for name in names])
                self.assertEqual(self.downloaded(), sorted(names))

    def test_main_reports_a_failure_as_an_annotation(self) -> None:
        argv = ["--download-dir", str(self.downloads), "--aeneas-dir", str(self.aeneas_dir)]
        errors = io.StringIO()
        with (
            mock.patch.object(fetcher.platform, "machine", return_value="riscv64"),
            redirect_stderr(errors),
            redirect_stdout(io.StringIO()),
        ):
            self.assertEqual(fetcher.main(argv), 1)
        self.assertIn("::error::unsupported architecture for the Aeneas release: riscv64", errors.getvalue())
        self.assertFalse(self.aeneas_dir.exists())


class PinTests(unittest.TestCase):
    def setUp(self) -> None:
        text = (ROOT / ".github/workflows/lean-verify.yml").read_text(encoding="utf-8")
        self.env = yaml.safe_load(text)["env"]

    def test_workflow_pins_select_each_architecture(self) -> None:
        for machine, suffix, from_ghcr in (("x86_64", "", True), ("aarch64", "_ARM64", False)):
            with self.subTest(machine):
                release = fetcher.select_release(machine, self.env)
                self.assertEqual(
                    [archive.sha256 for archive in release.archives],
                    [self.env[f"AENEAS_SHA256{suffix}"], self.env[f"AENEAS_LEAN_BUILD_SHA256{suffix}"]],
                )
                self.assertTrue(all(machine in archive.name for archive in release.archives))
                self.assertEqual(release.from_ghcr, from_ghcr)
        self.assertEqual(self.env["AENEAS_GHCR_REPO"], REPO)
        self.assertRegex(self.env["AENEAS_GHCR_MANIFEST_DIGEST"], r"^sha256:[0-9a-f]{64}$")

    def test_rejects_a_missing_or_malformed_pin(self) -> None:
        with self.assertRaisesRegex(fetcher.FetchError, "missing or empty environment variable AENEAS_SHA256"):
            fetcher.select_release("x86_64", {**self.env, "AENEAS_SHA256": " "})
        with self.assertRaisesRegex(fetcher.FetchError, "AENEAS_SHA256 is not a SHA-256"):
            fetcher.select_release("x86_64", {**self.env, "AENEAS_SHA256": "abc"})


if __name__ == "__main__":
    unittest.main()
