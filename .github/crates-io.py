#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Topological publishing for all publishable crates, SHA-256 verification, and crates.io helpers."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path

from crates_io_decide import (
    RELEASE,
    RETRYABLE,
    Manifest,
    Response,
    Stop,
    compute_publish_order,
    index_path,
    latest_release_tag_with_sha,
    parse_index_versions,
    read_max_version,
    read_version,
    registry_ok,
    validate_sha256,
    verify_published_record,
    version_key,
)
from crates_io_files import (
    cargo_publish,
    copy_lock,
    load_cargo_metadata,
    load_manifest,
    ls_remote_tags,
    manifest_and_digest,
    read_regular,
    record_manifest,
    resolve_lockfile,
    validate_manifest_against_workspace,
    verify_crates,
)
from crates_io_http import Deadline, http


@dataclass(frozen=True)
class Runtime:
    sleep: Callable[[float], None] = time.sleep
    clock: Callable[[], float] = time.monotonic
    git: Callable[[str, Deadline], str] | None = None
    publisher: Callable[[str], None] | None = None
    metadata: dict | None = None
    lockfile: Path | None = None
    crates_dir: Path | None = None
    manifest_path: Path | None = None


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


def _api(path: str) -> str:
    return os.environ.get("CRATES_IO_API_URL", "https://crates.io").rstrip("/") + path


def _index_url(crate: str) -> str:
    return f"{os.environ.get('CRATES_INDEX_URL', 'https://index.crates.io').rstrip('/')}/{index_path(crate)}"


def precheck_crate(
    crate: str,
    version: str,
    sha: str,
    deadline: Deadline,
    latest_tag: tuple[str, str] | None,
    sleep: Callable[[float], None] = time.sleep,
) -> str:
    if not RELEASE.fullmatch(version):
        raise Stop(f"{version!r} is not a release version (X.Y.Z)")
    repo = os.environ["GITHUB_REPOSITORY"]
    existing = read_version(http_with_backoff(_api(f"/api/v1/crates/{crate}/{version}"), deadline, sleep=sleep))
    if existing is not None:
        verify_published_record(crate, version, sha, repo, existing)
        return "published"
    max_v = read_max_version(
        http_with_backoff(_api(f"/api/v1/crates/{crate}/versions?per_page=1&sort=semver"), deadline, sleep=sleep)
    )
    if max_v is not None and (mk := version_key(max_v)) and (vk := version_key(version)) and mk >= vk:
        raise Stop(f"crates.io already has {crate} {max_v} >= {version}")
    if latest_tag is None or latest_tag[0] != f"v{version}" or latest_tag[1] != sha:
        raise Stop(f"v{version} at {sha} does not match latest release tag ({latest_tag})")
    return "pending"


def confirm_crate(
    crate: str,
    version: str,
    sha256: str | None,
    interval: float,
    deadline: Deadline,
    sleep: Callable[[float], None] = time.sleep,
    sha: str | None = None,
) -> None:
    if not interval > 0:
        raise Stop(f"--interval must be > 0, got {interval}")
    if sha256 is not None:
        validate_sha256(sha256, "--sha256")
    attempt = 0
    while True:
        attempt += 1
        wait = interval
        idx_resp = http_with_backoff(_index_url(crate), deadline, headers={"Cache-Control": "no-cache"}, sleep=sleep)
        if idx_resp.retry_after is not None:
            wait = max(wait, idx_resp.retry_after)
        found = parse_index_versions(idx_resp)
        if found is not None and version in found:
            if sha256 is None and sha is None:
                print(f"sparse index serves {crate} {version} (attempt {attempt})")
                return
            api = http_with_backoff(_api(f"/api/v1/crates/{crate}/{version}"), deadline, sleep=sleep)
            if api.retry_after is not None:
                wait = max(wait, api.retry_after)
            if registry_ok(api, f"crates.io checksum lookup for {crate} {version}"):
                info = read_version(api)
                if sha is not None:
                    verify_published_record(crate, version, sha, os.environ["GITHUB_REPOSITORY"], info)
                api_ck = info.get("checksum") if info else None
                if sha256 is not None and (found[version] != sha256 or api_ck != sha256):
                    raise Stop(f"checksum mismatch for {crate} {version}: index={found[version]!r} api={api_ck!r}")
                print(f"confirmed {crate} {version} with verified checksum (attempt {attempt})")
                return
        if deadline.remaining() <= 0:
            raise Stop(f"timeout confirming {crate} {version}; reconcile only, do not resend")
        sleep(min(wait, deadline.remaining()))


def _unique_action(path: str, key: str, deadline: Deadline) -> dict:
    repo = os.environ["GITHUB_REPOSITORY"]
    response = http(f"https://api.github.com/repos/{repo}/actions/{path}", deadline, timeout=10)
    if response.code != 200:
        raise Stop(f"cannot verify release intent ({key}, status {response.code})")
    try:
        data = json.loads(response.body)
    except (ValueError, UnicodeError) as err:
        raise Stop(f"invalid release intent response for {key}") from err
    rows = data.get(key) if isinstance(data, dict) else None
    if not isinstance(rows, list) or len(rows) != 1 or data.get("total_count") != 1 or not isinstance(rows[0], dict):
        raise Stop(f"missing or ambiguous release intent ({key})")
    return rows[0]


def _initial_upload(args: argparse.Namespace, manifest: Manifest, digest: str, deadline: Deadline) -> bool:
    if args.tag != f"v{manifest.version}" or not re.fullmatch(r"[0-9a-f]{40}", args.sha):
        raise Stop("invalid release intent tag or commit")
    name = f"release-intent-{args.tag}-{args.sha}-{digest}"
    run = _unique_action(f"workflows/lib-release.yml/runs?event=push&head_sha={args.sha}", "workflow_runs", deadline)
    artifact = _unique_action(f"artifacts?name={name}", "artifacts", deadline)
    source = artifact.get("workflow_run")
    if (
        not isinstance(source, dict)
        or any(type(row.get("id")) is not int or row["id"] <= 0 for row in (run, artifact, source))
        or run.get("event") != "push"
        or run.get("head_sha") != args.sha
        or source.get("id") != run["id"]
        or source.get("head_sha") != args.sha
        or artifact.get("name") != name
        or artifact.get("expired") is not False
    ):
        raise Stop("release intent does not match the original push and sealed manifest")
    if not args.artifact_id:
        if args.resume and os.environ.get("GITHUB_RUN_ID") != str(run["id"]):
            raise Stop("only the original run can continue")
        return False
    if (
        os.environ.get("GITHUB_EVENT_NAME") != "push"
        or os.environ.get("GITHUB_RUN_ATTEMPT") != "1"
        or os.environ.get("GITHUB_RUN_ID") != str(run["id"])
        or args.token_deadline is None
        or str(artifact["id"]) != args.artifact_id
    ):
        raise Stop("release intent: only the original tag push may upload")
    return True


def _continuation(args, manifest: Manifest, digest: str, deadline: Deadline) -> int:
    """Approve only the next attempt of this same, sealed tag creation run."""
    run = os.environ["GITHUB_RUN_ID"]
    attempt = os.environ["GITHUB_RUN_ATTEMPT"]
    approval = args.resume.split(":")
    if (
        os.environ.get("GITHUB_EVENT_NAME") != "push"
        or not re.fullmatch(r"[1-9][0-9]*", attempt)
        or int(attempt) <= 1
        or len(approval) != 4 or approval[:3] != [run, attempt, digest]
        or not re.fullmatch(r"0|[1-9][0-9]*", approval[3])
        or int(approval[3]) >= len(manifest.ordered)
        or args.artifact_id
    ):
        raise Stop("invalid continuation approval")
    start = int(approval[3])
    name = f"unsent-{run}-{int(attempt) - 1}-{args.tag}-{args.sha}-{digest}-{start}"
    proof = _unique_action(f"artifacts?name={name}", "artifacts", deadline)
    source = proof.get("workflow_run")
    if (
        not isinstance(source, dict)
        or any(type(row.get("id")) is not int or row["id"] <= 0 for row in (proof, source))
        or str(source["id"]) != run or source.get("head_sha") != args.sha
        or proof.get("expired") is not False or proof.get("name") != name
    ):
        raise Stop("missing or invalid unsent suffix proof")
    return start


def publish_loop(
    manifest: Manifest,
    sha: str,
    remote: str,
    interval: float,
    deadline: Deadline,
    runtime: Runtime | None = None,
    *,
    allow_upload: bool = False,
    start: int = 0,
) -> dict[str, list[str]]:
    if not interval > 0:
        raise Stop(f"--interval must be > 0, got {interval}")
    rt = runtime or Runtime()
    if rt.manifest_path is not None and rt.lockfile is not None:
        expected_lock = (rt.manifest_path.resolve().parent / "Cargo.lock").resolve()
        if rt.lockfile.resolve() != expected_lock:
            raise Stop(f"--lockfile ({rt.lockfile}) does not match workspace Cargo.lock ({expected_lock})")
    if rt.metadata is not None:
        validate_manifest_against_workspace(manifest, rt.metadata, rt.lockfile)
    if rt.crates_dir is not None:
        verify_crates(manifest, rt.crates_dir)
    latest_tag = latest_release_tag_with_sha((rt.git or ls_remote_tags)(remote, deadline)) if allow_upload else None
    skipped, published_now = [], []
    pub_fn = rt.publisher or (
        lambda c: cargo_publish(
            c, manifest.version, manifest.crates[c], deadline, manifest_path=rt.manifest_path, lockfile=rt.lockfile
        )
    )
    if type(start) is not int or not 0 <= start < len(manifest.ordered):
        raise Stop("invalid continuation boundary")
    for index, crate in enumerate(manifest.ordered):
        if deadline.remaining() <= 0:
            raise Stop(f"publish window expired before checking {crate}; reconcile only, do not resend")
        if (
            not allow_upload or index < start
            or precheck_crate(crate, manifest.version, sha, deadline, latest_tag, sleep=rt.sleep) == "published"
        ):
            print(f"skipping upload for {crate} {manifest.version}; confirming origin and checksum")
            confirm_crate(crate, manifest.version, manifest.crates[crate], interval, deadline, rt.sleep, sha=sha)
            skipped.append(crate)
            continue
        if rt.crates_dir is not None and (
            hashlib.sha256(read_regular(rt.crates_dir / f"{crate}-{manifest.version}.crate", crate)).hexdigest()
            != manifest.crates[crate]
        ):
            raise Stop(f"{crate} staged archive changed before upload; aborting")
        if deadline.remaining() <= 0:
            raise Stop(f"publish window expired before uploading {crate}; reconcile only, do not resend")
        current = latest_release_tag_with_sha((rt.git or ls_remote_tags)(remote, deadline))
        if current != (f"v{manifest.version}", sha) or deadline.remaining() <= 0:
            raise Stop(f"release changed or expired before uploading {crate}")
        print(f"publishing {crate} {manifest.version}")
        pub_fn(crate)
        confirm_crate(crate, manifest.version, manifest.crates[crate], interval, deadline, rt.sleep, sha=sha)
        published_now.append(crate)
    return {"skipped": skipped, "published": published_now}


def _write_out(**values: str | int) -> None:
    if path := os.environ.get("GITHUB_OUTPUT"):
        with open(path, "a", encoding="utf-8") as handle:
            handle.writelines(f"{k}={v}\n" for k, v in values.items())


def _precheck_cmd(a: argparse.Namespace, rt: Runtime) -> None:
    dl = Deadline(a.deadline, rt.clock)
    lt = latest_release_tag_with_sha((rt.git or ls_remote_tags)(a.remote, dl))
    if a.manifest:
        m = load_manifest(Path(a.manifest))
        pub, pend = [], []
        for c in m.ordered:
            (pub if precheck_crate(c, m.version, a.sha, dl, lt, rt.sleep) == "published" else pend).append(c)
        print(json.dumps({"published": pub, "pending": pend}))
        _write_out(published_count=len(pub), pending_count=len(pend))
        return
    if not a.crate or not a.version:
        raise Stop("precheck requires --manifest or both --crate and --version")
    st = precheck_crate(a.crate, a.version, a.sha, dl, lt, rt.sleep)
    print(f"{a.crate} {a.version}: {st}")
    _write_out(action=st)


def _run_upload(manifest, args, deadline, runtime, enabled, start):
    boundary = start

    def send(crate):
        nonlocal boundary
        # Advance before entering Cargo. Any error after this point is ambiguous.
        boundary = manifest.ordered.index(crate) + 1
        if runtime.publisher:
            runtime.publisher(crate)
        else:
            cargo_publish(
                crate, manifest.version, manifest.crates[crate], deadline,
                manifest_path=runtime.manifest_path, lockfile=runtime.lockfile,
            )

    try:
        return publish_loop(
            manifest, args.sha, args.remote, args.interval, deadline, replace(runtime, publisher=send),
            allow_upload=enabled, start=start,
        )
    except Stop:
        if enabled and boundary < len(manifest.ordered):
            _write_out(unsent=boundary)
        raise


def _dispatch(args: argparse.Namespace, rt: Runtime) -> None:
    def _check_crate(a: argparse.Namespace) -> None:
        validate_sha256(a.sha256, "--sha256")
        if (dg := hashlib.sha256(read_regular(Path(a.crate), "crate archive")).hexdigest()) != a.sha256:
            raise Stop(f"{a.crate} SHA-256 {dg} != {a.sha256}")
        print(f"{a.crate} matches verified crate ({dg})")

    def _pub_loop(a: argparse.Namespace) -> None:
        deadline = Deadline(min(a.deadline, 900), rt.clock)
        if a.token_deadline is not None:
            deadline.end = min(deadline.end, a.token_deadline)
            if deadline.remaining() <= 0:
                raise Stop("publish window expired during authentication; reconcile only, do not resend")
        mpath = rt.manifest_path or Path(a.manifest_path).resolve()
        meta = (
            rt.metadata
            if rt.metadata is not None
            else load_cargo_metadata(a.metadata, str(mpath), timeout=deadline.remaining())
        )
        lock = rt.lockfile or resolve_lockfile(mpath, a.lockfile)
        cdir = rt.crates_dir or (Path(a.crates_dir) if a.crates_dir else None)
        eff = Runtime(rt.sleep, rt.clock, rt.git, rt.publisher, meta, lock, cdir, mpath)
        manifest, digest = manifest_and_digest(Path(a.manifest))
        initial = _initial_upload(a, manifest, digest, deadline)
        start = _continuation(a, manifest, digest, deadline) if a.resume else 0
        if a.check_resume:
            if not a.resume:
                raise Stop("missing continuation approval")
            return
        if a.resume and a.token_deadline is None:
            raise Stop("missing continuation deadline")
        result = _run_upload(manifest, a, deadline, eff, initial or bool(a.resume), start)
        print(json.dumps(result))

    handlers = {
        "plan": lambda a: (
            print("\n".join(p.ordered) if a.format == "lines" else json.dumps({"layers": [list(x) for x in p.layers]}))
            if (p := compute_publish_order(load_cargo_metadata(a.metadata, a.manifest_path), rehearsal=a.rehearsal))
            else None
        ),
        "record-manifest": lambda a: (
            record_manifest(
                a.version,
                resolve_lockfile(Path(a.manifest_path), a.lockfile),
                Path(a.crates_dir),
                Path(a.output),
                load_cargo_metadata(a.metadata, a.manifest_path),
            ),
            print(f"wrote manifest to {a.output}"),
        ),
        "copy-lock": lambda a: copy_lock(
            a.source, a.to, load_manifest(Path(a.manifest)).cargo_lock_sha256 if a.manifest else a.sha256
        ),
        "check-crate": _check_crate,
        "verify-crates": lambda a: verify_crates(
            load_manifest(Path(a.manifest)), Path(a.crates_dir), load_cargo_metadata(a.metadata, a.manifest_path)
        ),
        "precheck": lambda a: _precheck_cmd(a, rt),
        "confirm": lambda a: confirm_crate(
            a.crate, a.version, a.sha256, a.interval, Deadline(a.deadline, rt.clock), rt.sleep
        ),
        "publish-loop": _pub_loop,
    }
    handlers[args.command](args)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="crates-io.py")
    sub = parser.add_subparsers(dest="command", required=True)
    req, flt = {"required": True}, lambda d: {"type": float, "default": d}
    specs = {
        "plan": [
            ("--rehearsal", {"action": "store_true"}),
            ("--metadata", {}),
            ("--manifest-path", {"default": "Cargo.toml"}),
            ("--format", {"choices": ("json", "lines"), "default": "json"}),
        ],
        "record-manifest": [
            ("--version", req),
            ("--lockfile", {}),
            ("--crates-dir", req),
            ("--output", req),
            ("--metadata", {}),
            ("--manifest-path", {"default": "Cargo.toml"}),
        ],
        "check-crate": [("--crate", req), ("--sha256", req)],
        "verify-crates": [
            ("--manifest", req),
            ("--crates-dir", req),
            ("--metadata", {}),
            ("--manifest-path", {"default": "Cargo.toml"}),
        ],
        "precheck": [
            ("--sha", req),
            ("--remote", {"default": "origin"}),
            ("--deadline", flt(600)),
            ("--crate", {}),
            ("--version", {}),
            ("--manifest", {}),
        ],
        "confirm": [
            ("--crate", req),
            ("--version", req),
            ("--sha256", {}),
            ("--interval", flt(20)),
            ("--deadline", flt(1800)),
        ],
        "publish-loop": [
            ("--manifest", req),
            ("--tag", req),
            ("--resume", {}),
            ("--check-resume", {"action": "store_true"}),
            ("--artifact-id", {"help": "First-attempt receipt. Without a receipt or approved continuation, only reconcile."}),
            ("--sha", req),
            ("--remote", {"default": "origin"}),
            ("--interval", flt(20)),
            ("--deadline", flt(900)),
            ("--token-deadline", {"type": int, "help": "Absolute monotonic cutoff on this runner, in seconds"}),
            ("--metadata", {}),
            ("--manifest-path", {"default": "Cargo.toml"}),
            ("--lockfile", {}),
            ("--crates-dir", {}),
        ],
    }
    for name, opts in specs.items():
        cmd = sub.add_parser(name)
        for flag, kw in opts:
            cmd.add_argument(flag, **kw)
    lk = sub.add_parser("copy-lock")
    lk.add_argument("--from", dest="source", required=True)
    lk.add_argument("--to", required=True)
    grp = lk.add_mutually_exclusive_group(required=True)
    for flag in ("--sha256", "--manifest"):
        grp.add_argument(flag)
    return parser


def main(argv: list[str], runtime: Runtime | None = None) -> int:
    args = build_parser().parse_args(argv[1:])
    try:
        _dispatch(args, runtime or Runtime())
    except Stop as err:
        print(f"::error::{err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
