# SPDX-License-Identifier: Apache-2.0
"""Build the test binaries used by MBT selection and report Cargo failures."""

import json
import subprocess
import sys


def report_build_failure(stdout, stderr):
    limit = 20
    diagnostic_count = 0
    errors = []
    others = []
    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            event = None
        if isinstance(event, dict) and event.get("reason") == "compiler-message":
            diagnostic_count += 1
            message = event.get("message")
            level = None
            if isinstance(message, dict):
                level = message.get("level", "diagnostic")
                line = message.get("rendered") or f"{level}: {message.get('message', line)}"
            group = errors if level == "error" else others
            if len(group) < limit:
                group.append(line.rstrip())
        elif "error" in line.lower() or "warning" in line.lower():
            print(line, file=sys.stderr)
    for diagnostic in (errors + others)[:limit]:
        print(diagnostic, file=sys.stderr)
    if diagnostic_count > limit:
        print(f"... {diagnostic_count - limit} more diagnostics omitted", file=sys.stderr)
    lines = stderr.splitlines()
    for line in lines[:-50]:
        if "error" in line.lower() or "warning" in line.lower():
            print(line, file=sys.stderr)
    for line in lines[-50:]:
        print(line, file=sys.stderr)


def test_binaries(cargo_args):
    build = subprocess.run(
        ["cargo", "test", *cargo_args, "--no-run", "--message-format=json"],
        capture_output=True,
        text=True,
        errors="replace",
    )
    if build.returncode:
        report_build_failure(build.stdout, build.stderr)
        build.check_returncode()
    binaries = []
    for line in build.stdout.splitlines():
        message = json.loads(line) if line.startswith("{") else {}
        if message.get("reason") == "compiler-artifact" and message["profile"]["test"] and message.get("executable"):
            binaries.append(message)
    return binaries
