#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""CLI entry point for Apache Pekko stream inventory tools.

Usage:
    uv run --with pyyaml python3 ledger/tools/stream_inventory.py specs \
      --pekko ~/Sources/github.com/j5ik2o/pekko --ref v2.0.0 --json out.json

    uv run --with pyyaml python3 ledger/tools/stream_inventory.py draft-ledger \
      --pekko ~/Sources/github.com/j5ik2o/pekko --ref v2.0.0 --ledger ledger/nodes.yaml

    uv run --with pyyaml python3 ledger/tools/stream_inventory.py deps \
      --pekko ~/Sources/github.com/j5ik2o/pekko --ref v2.0.0 --json deps.json
"""

from __future__ import annotations

import argparse
import pathlib
import sys

SCRIPT_DIR = pathlib.Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from stream_inventory_deps import cmd_deps  # noqa: E402
from stream_inventory_ledger import cmd_draft_ledger  # noqa: E402
from stream_inventory_specs import cmd_specs  # noqa: E402


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_specs = sub.add_parser("specs", help="Inventory stream Spec/Test files and cases")
    p_specs.add_argument("--pekko", default="~/Sources/github.com/j5ik2o/pekko")
    p_specs.add_argument("--ref", default="v2.0.0")
    p_specs.add_argument("--json", default=None)
    p_specs.set_defaults(func=cmd_specs)

    p_draft = sub.add_parser("draft-ledger", help="Update/append stream nodes in ledger/nodes.yaml")
    p_draft.add_argument("--pekko", default="~/Sources/github.com/j5ik2o/pekko")
    p_draft.add_argument("--ref", default="v2.0.0")
    p_draft.add_argument("--ledger", default="ledger/nodes.yaml")
    p_draft.add_argument("--unverified-json", default=None)
    p_draft.add_argument("--dry-run", action="store_true")
    p_draft.set_defaults(func=cmd_draft_ledger)

    p_deps = sub.add_parser("deps", help="Scan stream main sources for actor dependencies")
    p_deps.add_argument("--pekko", default="~/Sources/github.com/j5ik2o/pekko")
    p_deps.add_argument("--ref", default="v2.0.0")
    p_deps.add_argument("--json", default=None)
    p_deps.set_defaults(func=cmd_deps)
    return ap


def main() -> int:
    args = build_parser().parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
