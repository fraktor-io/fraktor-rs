# SPDX-License-Identifier: Apache-2.0
"""Drive the release workflow offline. Only the Rust caller reads the oracle."""

import contextlib
import json
import sys
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / ".github/tests")]


def release_path(crash_after, fault):
    from release_test_support import load_crates_io

    crates = load_crates_io()
    layers = (("left", "right"), ("dependent",))
    manifest = crates.Manifest("1.0.0", "0" * 64, layers, {c: "1" * 64 for layer in layers for c in layer})
    events = []

    def precheck(name, *args, **kwargs):
        if fault == "republish_confirmed" and name == "left":
            return "missing"
        return "published" if [name, "Published"] in events else "missing"

    def publish(name):
        events.append([name, "Published"])
        if len(events) == crash_after:
            raise InterruptedError

    def confirm(name, *args, **kwargs):
        if [name, "Confirmed"] not in events:
            events.append([name, "Confirmed"])

    runtime = crates.Runtime(git=lambda *_: "", publisher=publish)
    with patch.object(crates, "precheck_crate", precheck), patch.object(crates, "confirm_crate", confirm):
        for attempt in range(2):
            try:
                crates.publish_loop(manifest, "a" * 40, "origin", 1, crates.Deadline(60), runtime)
            except InterruptedError:
                if attempt:
                    raise
            else:
                break
    return events


if __name__ == "__main__":
    workflows = {"release_path": release_path}
    with contextlib.redirect_stdout(sys.stderr):
        observations = list(workflows[sys.argv[1]](json.loads(sys.argv[2]), sys.argv[3]))
    print(json.dumps(observations))
