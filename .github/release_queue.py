# SPDX-License-Identifier: Apache-2.0
"""Compare first-parent version changes with a saved main and tag advertisement."""

import argparse
import os
import re
import subprocess
import sys

from release_gate_manifest import VERSION_FILE, GateError, locate_version, parse


def _git(*argv: str) -> str:
    result = subprocess.run(
        ["git", "--no-replace-objects", *argv],
        capture_output=True,
        text=True,
        env={**os.environ, "GIT_NO_LAZY_FETCH": "1"},
    )
    if result.returncode:
        raise GateError(f"cannot inspect push history: {result.stderr.strip()}")
    return result.stdout


def _valid_oid(oid: str) -> bool:
    return bool(re.fullmatch(r"[0-9a-f]{40}", oid)) and oid != "0" * 40


def version_changes(before: str, after: str, *, require_checkout: bool) -> list[tuple[str, str]]:
    if not all(_valid_oid(oid) for oid in (before, after)):
        raise GateError("push requires two existing commit IDs")
    if require_checkout and _git("rev-parse", "HEAD").strip() != after:
        raise GateError("checkout does not match the push tip")
    commits = _git("rev-list", "--first-parent", "--reverse", f"{before}..{after}").splitlines()
    if not commits or commits[-1] != after or _git("rev-parse", f"{commits[0]}^").strip() != before:
        raise GateError("push is not a first-parent advance")

    previous = locate_version(_git("show", f"{before}:{VERSION_FILE}")).version
    changes = []
    for sha in commits:
        version = locate_version(_git("show", f"{sha}:{VERSION_FILE}")).version
        if version != previous:
            changes.append((sha, version))
            previous = version
    return changes


def _snapshot(lines: list[str]) -> dict[str, str]:
    refs = {}
    for line in lines:
        oid, _, ref = line.partition("\t")
        if not _valid_oid(oid) or ref in refs or not re.fullmatch(r"refs/(heads/main|tags/v\S+)", ref):
            raise GateError("invalid or duplicate remote reference")
        refs[ref] = oid
    if "refs/heads/main" not in refs:
        raise GateError("missing main in snapshot")
    if any(ref.endswith("^{}") and ref[:-3] not in refs for ref in refs):
        raise GateError("peeled tag without its original reference")
    return refs


def audit(before: str, lines: list[str]) -> int:
    refs = _snapshot(lines)
    changes = version_changes(before, refs["refs/heads/main"], require_checkout=False)
    unresolved = False
    for sha, version in changes:
        tag = f"v{version}"
        ref = f"refs/tags/{tag}"
        target = refs.get(ref + "^{}", refs.get(ref))
        if parse(version) is None:
            print("review", tag, sha)
        elif target is None:
            print("missing", tag, sha)
        elif target != sha:
            print("conflict", tag, sha, target)
        else:
            print("matched", tag, sha)
            continue
        unresolved = True
    return int(unresolved)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", required=True, help="last audited first-parent commit before the suspect pushes")
    args = parser.parse_args()
    try:
        sys.exit(audit(args.before, sys.stdin.read().splitlines()))
    except GateError as error:
        print(f"invalid audit evidence: {error}", file=sys.stderr)
        sys.exit(2)
