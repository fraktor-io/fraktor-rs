# SPDX-License-Identifier: Apache-2.0
"""Shared offline fixtures and HTTP stub for release-gate.py and crates-io.py tests."""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
import threading
from graphlib import TopologicalSorter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import ClassVar
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
GITHUB = ROOT / ".github"
REPOSITORY = "fraktor-io/fraktor-rs"
VERSION_FILE = "Cargo.toml"
LOOPBACK = "127.0.0.1,localhost"

sys.path.insert(0, str(GITHUB))
import crates_io_http  # noqa: F401 (for the tests, which do not set the path themselves)
from crates_io_decide import Response
from release_workspace import library_packages, offline_metadata


def dependency_graph(metadata: dict) -> dict[str, set[str]]:
    packages = library_packages(metadata)
    return {
        name: {dep["name"] for dep in pkg["dependencies"] if dep["kind"] in (None, "build") and dep["name"] in packages}
        for name, pkg in packages.items()
    }


def expected_layers(dag: dict[str, set[str]]) -> tuple[tuple[str, ...], ...]:
    sorter = TopologicalSorter(dag)
    sorter.prepare()
    layers = []
    while sorter.is_active():
        ready = sorter.get_ready()
        layers.append(tuple(sorted(ready)))
        sorter.done(*ready)
    return tuple(layers)


WORKSPACE = offline_metadata(ROOT)
# Every library shares the release version, but the domain crates of the cluster family have no runtime to ship yet.
WORKSPACE_DEPS = dependency_graph(WORKSPACE)
ALL_CRATES = tuple(crate for layer in expected_layers(WORKSPACE_DEPS) for crate in layer)
HELD_BACK = frozenset({"fraktor-cluster-domain", "fraktor-cluster-sharding-domain", "fraktor-distributed-data-domain"})
PUBLISHED_DEPS = {crate: deps for crate, deps in WORKSPACE_DEPS.items() if crate not in HELD_BACK}
EXPECTED_LAYERS = expected_layers(PUBLISHED_DEPS)
PUBLISHED_CRATES = tuple(crate for layer in EXPECTED_LAYERS for crate in layer)


def load_module(name: str, path: Path):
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
    publish: dict[str, object] | None = None,
) -> dict:
    """Preserve Cargo member IDs when simulating missing package rows."""
    metadata = copy.deepcopy(WORKSPACE)
    packages = metadata["packages"]
    packages[:] = [p for p in packages if p["name"] not in (drop_crates or set())]
    for pkg in packages:
        name = pkg["name"]
        if name in WORKSPACE_DEPS:
            pkg["version"] = (version_overrides or {}).get(name, version)
            pkg["publish"] = (publish or {}).get(name, pkg["publish"])
        for dep, kind in (extra_deps or {}).get(name, []):
            pkg["dependencies"].append({"name": dep, "kind": kind})
    return metadata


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
    local = ""
    for name in ALL_CRATES:
        local += f'[[package]]\nname = "{name}"\nversion = "{version}"\n'
        deps = sorted(WORKSPACE_DEPS[name])
        if deps:
            local += "dependencies = " + json.dumps([f"{dep} {version}" for dep in deps]) + "\n"
    return (
        f"version = 4\n\n{local}\n"
        "[[package]]\n"
        'name = "spin"\n'
        f'version = "{ext_version}"\n'
        'source = "registry+https://github.com/rust-lang/crates.io-index"\n'
        f'checksum = "{ext_checksum}"\n'
    )


class TrustedPublishingStub:
    """The OIDC endpoint of GitHub and the token endpoint of crates.io, on a clock of their own."""

    TOKENS_URL = "https://crates.io/api/v1/trusted_publishing/tokens"
    LIFETIME = 30 * 60
    ENV: ClassVar = {
        "ACTIONS_ID_TOKEN_REQUEST_URL": "https://github.invalid/token?api-version=2.0",
        "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "request-token",
    }

    def __init__(self) -> None:
        self.now = 0.0
        self.jwts: list[str] = []
        self.used_jwts: set[str] = set()
        self.tokens: dict[str, float] = {}
        self.revoked: list[str] = []
        self.failures: list[tuple[str, int | None]] = []
        # The revocations that `failures` answered, and the most tokens that were accepted at one time.
        self.denied, self.most_accepted = 0, 0

    def accepted(self) -> int:
        return sum(map(self.accepts, self.tokens))

    def accepts(self, token: str | None) -> bool:
        return token in self.tokens and token not in self.revoked and self.now - self.tokens[token] < self.LIFETIME

    def http(
        self, url: str, _deadline: object, headers: dict[str, str], method: str = "GET", body: bytes | None = None
    ) -> Response:
        """Stand in for `crates_io_http.http`, with the answers of `failures` first."""
        if self.failures and self.failures[0][0] == method:
            self.denied += method == "DELETE"
            return Response(self.failures.pop(0)[1], b'{"errors": [{"detail": "asked for\\nby the test"}]}')
        answer = {"GET": self._jwt, "POST": self._exchange, "DELETE": self._revoke}[method]
        return answer(url, headers.get("Authorization", ""), body)

    def _jwt(self, url: str, authorization: str, _body: bytes | None) -> Response:
        if (url, authorization) != (
            self.ENV["ACTIONS_ID_TOKEN_REQUEST_URL"] + "&audience=crates.io",
            "bearer request-token",
        ):
            return Response(401)
        self.jwts.append(f"jwt.{len(self.jwts)}")
        return Response(200, json.dumps({"value": self.jwts[-1]}).encode())

    def _exchange(self, url: str, _authorization: str, body: bytes | None) -> Response:
        jwt = json.loads(body or b"{}").get("jwt")
        if url != self.TOKENS_URL or jwt not in self.jwts or jwt in self.used_jwts:
            return Response(400, b'{"errors": [{"detail": "JWT has already been used"}]}')
        self.used_jwts.add(jwt)
        token = f"cio_tp_{len(self.tokens)}"
        self.tokens[token] = self.now
        self.most_accepted = max(self.most_accepted, self.accepted())
        return Response(200, json.dumps({"token": token}).encode())

    def _revoke(self, url: str, authorization: str, _body: bytes | None) -> Response:
        scheme, _, token = authorization.partition(" ")
        if url != self.TOKENS_URL or scheme != "Bearer" or token not in self.tokens:
            return Response(401)
        self.revoked.append(token)
        return Response(204)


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
