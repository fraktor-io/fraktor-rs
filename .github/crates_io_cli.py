# SPDX-License-Identifier: Apache-2.0
"""Command-line arguments for the crates.io release tools."""

import argparse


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
            (
                "--artifact-id",
                {"help": "First-attempt receipt. Without a receipt or approved continuation, only reconcile."},
            ),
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
