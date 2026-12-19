"""Scala original case reading for the ledger checks (issue #225, #1846, #1183).

The reader is ``xtask ledger-scala-cases read`` (tools/xtask/ledger-scala-cases-domain). The serial
warm-up of scripts/check_fast_gates.sh installs the binary under a root no other cargo command
writes, so no parallel gate task rewrites it under a caller; a caller outside the fast gates
installs it there when it is missing. #1226 removes this module when the callers move to Rust.
"""

import json
import subprocess
from pathlib import Path
from typing import NamedTuple

_XTASK = Path(__file__).resolve().parents[2] / "tools/xtask/target/ledger-scala-cases/bin/xtask"
_INSTALL = ["cargo", "install", "--locked", "--debug", "--path", str(_XTASK.parents[3] / "xtask"), "--bin", "xtask"]
_INSTALL += ["--root", str(_XTASK.parents[1]), "--target-dir", str(_XTASK.parents[2])]


class ScalaCases(NamedTuple):
    """The cases of a Scala original, or why the file cannot be read.

    cases is a set of (heading, name) when unreadable is None, else None.
    """

    cases: set | None
    unreadable: str | None


def read_scala_cases(path, *, require_heading=False):
    """Run ``xtask ledger-scala-cases read`` on path; removed by #1226."""
    if not _XTASK.exists():
        subprocess.run(_INSTALL, check=True, stdout=subprocess.DEVNULL)
    args = [str(_XTASK), "ledger-scala-cases", "read", str(path)] + ["--require-heading"] * require_heading
    out = json.loads(subprocess.run(args, check=True, capture_output=True, text=True, encoding="utf-8").stdout)
    headings, cases = out["headings"], out["cases"]
    found = None if cases is None else {(None if h is None else headings[h], name) for h, name in cases}
    return ScalaCases(found, out["unreadable"])
