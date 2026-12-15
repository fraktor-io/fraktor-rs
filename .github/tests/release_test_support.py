# SPDX-License-Identifier: Apache-2.0
"""Shared offline fixtures and HTTP stub for release-gate.py and crates-io.py tests."""

from __future__ import annotations

import importlib.util
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
GITHUB = ROOT / ".github"
REPOSITORY = "fraktor-io/fraktor-rs"
VERSION_FILE = "Cargo.toml"
LOOPBACK = "127.0.0.1,localhost"

EXPECTED_LAYERS: tuple[tuple[str, ...], ...] = (
    (
        "fraktor-actor-kernel-domain",
        "fraktor-actor-port",
        "fraktor-actor-typed-domain",
        "fraktor-remote-kernel-domain",
        "fraktor-remote-port",
        "fraktor-stream-kernel-domain",
        "fraktor-stream-port",
    ),
    (
        "fraktor-actor-adaptor-std",
        "fraktor-actor-adaptor-tokio",
        "fraktor-actor-kernel",
        "fraktor-remote-kernel",
        "fraktor-stream-adaptor-deflate",
        "fraktor-stream-adaptor-std",
        "fraktor-stream-adaptor-zstd",
    ),
    ("fraktor-actor", "fraktor-actor-typed", "fraktor-stream-kernel"),
    ("fraktor-stream", "fraktor-stream-testkit", "fraktor-stream-typed", "fraktor-testkit"),
    ("fraktor-testkit-typed",),
)

ALL_CRATES: tuple[str, ...] = tuple(crate for layer in EXPECTED_LAYERS for crate in layer)

WORKSPACE_DEPS: dict[str, tuple[str, ...]] = {
    "fraktor-actor-kernel-domain": (),
    "fraktor-actor-port": (),
    "fraktor-actor-typed-domain": (),
    "fraktor-remote-kernel-domain": (),
    "fraktor-remote-port": (),
    "fraktor-stream-kernel-domain": (),
    "fraktor-stream-port": (),
    "fraktor-actor-adaptor-std": ("fraktor-actor-port",),
    "fraktor-actor-adaptor-tokio": ("fraktor-actor-port",),
    "fraktor-actor-kernel": ("fraktor-actor-kernel-domain", "fraktor-actor-port"),
    "fraktor-remote-kernel": ("fraktor-actor-kernel-domain", "fraktor-remote-kernel-domain", "fraktor-remote-port"),
    "fraktor-stream-adaptor-deflate": ("fraktor-stream-port",),
    "fraktor-stream-adaptor-std": ("fraktor-stream-port",),
    "fraktor-stream-adaptor-zstd": ("fraktor-stream-port",),
    "fraktor-actor": (
        "fraktor-actor-adaptor-std",
        "fraktor-actor-adaptor-tokio",
        "fraktor-actor-kernel",
        "fraktor-actor-port",
    ),
    "fraktor-actor-typed": (
        "fraktor-actor-kernel",
        "fraktor-actor-kernel-domain",
        "fraktor-actor-port",
        "fraktor-actor-typed-domain",
    ),
    "fraktor-stream-kernel": (
        "fraktor-actor-kernel",
        "fraktor-actor-port",
        "fraktor-stream-kernel-domain",
        "fraktor-stream-port",
    ),
    "fraktor-stream": (
        "fraktor-actor-kernel",
        "fraktor-stream-adaptor-deflate",
        "fraktor-stream-adaptor-std",
        "fraktor-stream-adaptor-zstd",
        "fraktor-stream-kernel",
        "fraktor-stream-kernel-domain",
        "fraktor-stream-port",
    ),
    "fraktor-stream-testkit": ("fraktor-actor", "fraktor-stream-kernel"),
    "fraktor-stream-typed": ("fraktor-actor-kernel", "fraktor-actor-typed", "fraktor-stream-kernel"),
    "fraktor-testkit": ("fraktor-actor", "fraktor-actor-adaptor-std", "fraktor-actor-kernel", "fraktor-actor-port"),
    "fraktor-testkit-typed": (
        "fraktor-actor",
        "fraktor-actor-kernel",
        "fraktor-actor-kernel-domain",
        "fraktor-actor-typed",
        "fraktor-testkit",
    ),
}


def load_module(name: str, path: Path):
    if str(GITHUB) not in sys.path:
        sys.path.insert(0, str(GITHUB))
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def load_gate():
    return load_module("release_gate", GITHUB / "release-gate.py")


def load_crates_io():
    return load_module("crates_io", GITHUB / "crates-io.py")


def workspace_cargo_toml(version: str = "0.1.0", include_deps: bool = True) -> str:
    """Build a realistic root Cargo.toml with [workspace.package] and optional deps."""
    lines = [
        "[workspace]",
        'members = ["crates/*", "examples"]',
        'resolver = "2"',
        "",
        "[workspace.package]",
        f'version = "{version}"',
        'edition = "2021"',
        'rust-version = "1.85.0"',
        'license = "Apache-2.0"',
    ]
    if include_deps:
        lines.append("")
        lines.append("[workspace.dependencies]")
        for crate in sorted(ALL_CRATES):
            lines.append(f'{crate} = {{ version = "{version}", path = "crates/{crate}" }}')
    return "\n".join(lines) + "\n"


def workspace_metadata(
    version: str = "0.1.0",
    version_overrides: dict[str, str] | None = None,
    extra_deps: dict[str, list[tuple[str, str | None]]] | None = None,
    drop_crates: set[str] | None = None,
    include_examples: bool = True,
) -> dict:
    """Build an offline cargo metadata --no-deps fixture matching fraktor-rs."""
    overrides = version_overrides or {}
    extra = extra_deps or {}
    dropped = drop_crates or set()
    packages = []
    member_ids = []

    for crate in sorted(ALL_CRATES):
        if crate in dropped:
            continue
        crate_ver = overrides.get(crate, version)
        pkg_id = f"path+file:///workspace/crates/{crate}#{crate_ver}"
        deps = [{"name": dep, "kind": None} for dep in WORKSPACE_DEPS[crate] if dep not in dropped]
        # Mirror real dev-dependency cycle: fraktor-actor <-> fraktor-testkit.
        if crate == "fraktor-actor" and "fraktor-testkit" not in dropped:
            deps.append({"name": "fraktor-testkit", "kind": "dev"})
        for dep_name, dep_kind in extra.get(crate, []):
            deps.append({"name": dep_name, "kind": dep_kind})
        packages.append({"id": pkg_id, "name": crate, "version": crate_ver, "dependencies": deps})
        member_ids.append(pkg_id)

    if include_examples:
        ex_id = f"path+file:///workspace/examples#{version}"
        packages.append(
            {
                "id": ex_id,
                "name": "fraktor-examples",
                "version": version,
                "dependencies": [
                    {"name": "fraktor-actor-kernel", "kind": None},
                    {"name": "fraktor-actor-port", "kind": None},
                ],
            }
        )
        member_ids.append(ex_id)

    return {"packages": packages, "workspace_members": member_ids}


def pull(
    sha: str,
    version: str = "0.1.1",
    previous: str = "0.1.0",
    repo: str = REPOSITORY,
    ref: str | None = None,
    base: str = "main",
    merged: bool = True,
    whole_diff: object = "default",
) -> dict:
    if whole_diff == "default":
        whole_diff = {
            "files": [VERSION_FILE],
            "before": workspace_cargo_toml(previous),
            "after": workspace_cargo_toml(version),
        }
    return {
        "number": 42,
        "merged_at": "2026-12-14T00:00:00Z" if merged else None,
        "merge_commit_sha": sha,
        "base": {"ref": base},
        "head": {"ref": ref or f"release/v{version}", "repo": {"full_name": repo}},
        "whole_diff": whole_diff,
    }


def _semver_key(version: str) -> tuple:
    core_str, _, pre = version.partition("-")
    core = tuple(int(part) for part in core_str.split("."))
    if not pre:
        return (*core, 1, ())
    ids = tuple((0, int(p)) if p.isdigit() else (1, p) for p in pre.split("."))
    return (*core, 0, ids)


def workspace_cargo_lock(version: str = "0.1.0", ext_version: str = "1.0.0", ext_checksum: str = "a" * 64) -> str:
    return (
        "version = 4\n\n"
        "[[package]]\n"
        'name = "fraktor-actor-port"\n'
        f'version = "{version}"\n\n'
        "[[package]]\n"
        'name = "fraktor-actor"\n'
        f'version = "{version}"\n'
        f'dependencies = [\n "fraktor-actor-port {version}",\n "spin",\n]\n\n'
        "[[package]]\n"
        'name = "spin"\n'
        f'version = "{ext_version}"\n'
        'source = "registry+https://github.com/rust-lang/crates.io-index"\n'
        f'checksum = "{ext_checksum}"\n'
    )


class CratesStub:
    """In-process loopback HTTP stub for crates.io API and sparse index."""

    def __init__(self) -> None:
        self.crates: dict[str, dict[str, dict]] = {}
        self.visible: set[tuple[str, str]] = set()
        self.fail: dict[str, object] = {}
        self.fail_sequence: dict[str, list[object]] = {}
        self.requests: list[tuple[str, str, dict[str, str]]] = []
        stub = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args) -> None:
                pass

            def send_json(self, status: int, payload: object, extra_headers: dict[str, str] | None = None) -> None:
                body = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                for key, val in (extra_headers or {}).items():
                    self.send_header(key, val)
                self.end_headers()
                self.wfile.write(body)

            def _apply_failure(self, action: object) -> bool:
                if action == "drop":
                    self.send_response(200)
                    self.send_header("Content-Length", "100")
                    self.end_headers()
                    self.wfile.write(b'{"version": {}}')
                    self.close_connection = True
                    return True
                if isinstance(action, tuple):
                    code, retry_after = action
                    self.send_json(code, {"error": code}, {"Retry-After": str(retry_after)})
                    return True
                if isinstance(action, int):
                    self.send_json(action, {"error": action})
                    return True
                return False

            def do_GET(self) -> None:
                path = urlsplit(self.path).path
                stub.requests.append(("GET", path, dict(self.headers)))

                for prefix, seq in list(stub.fail_sequence.items()):
                    if path.startswith(prefix) and seq:
                        action = seq.pop(0)
                        if self._apply_failure(action):
                            return

                for prefix, action in stub.fail.items():
                    if path.startswith(prefix) and self._apply_failure(action):
                        return

                if path.startswith("/api/v1/crates/"):
                    parts = path.removeprefix("/api/v1/crates/").split("/")
                    if len(parts) == 2 and parts[1] == "versions":
                        crate = parts[0]
                        if crate not in stub.crates:
                            self.send_json(404, {"errors": [{"detail": "Not Found"}]})
                            return
                        versions = sorted(
                            stub.crates[crate].values(), key=lambda item: _semver_key(item["num"]), reverse=True
                        )
                        self.send_json(200, {"versions": versions[:1]})
                        return
                    if len(parts) == 2:
                        crate, ver = parts
                        info = stub.crates.get(crate, {}).get(ver)
                        if info is None:
                            self.send_json(404, {"errors": [{"detail": "Not Found"}]})
                            return
                        self.send_json(200, {"version": info})
                        return

                if path.startswith("/index/"):
                    crate = path.rsplit("/", 1)[-1]
                    lines = [
                        json.dumps({"name": crate, "vers": ver, "cksum": info.get("index_checksum", info["checksum"])})
                        for ver, info in stub.crates.get(crate, {}).items()
                        if (crate, ver) in stub.visible
                    ]
                    if not lines:
                        self.send_json(404, {"error": "not found"})
                        return
                    body = ("\n".join(lines) + "\n").encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return

                self.send_json(404, {"error": "unknown path"})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def add(
        self,
        crate: str,
        version: str,
        sha: str = "a" * 40,
        repository: str = REPOSITORY,
        checksum: str = "c" * 64,
        yanked: bool = False,
        trust: bool = True,
        visible: bool = True,
        index_checksum: str | None = None,
    ) -> None:
        trustpub = {"provider": "github", "repository": repository, "sha": sha} if trust else None
        self.crates.setdefault(crate, {})[version] = {
            "num": version,
            "yanked": yanked,
            "checksum": checksum,
            "index_checksum": checksum if index_checksum is None else index_checksum,
            "trustpub_data": trustpub,
        }
        if visible:
            self.visible.add((crate, version))

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
