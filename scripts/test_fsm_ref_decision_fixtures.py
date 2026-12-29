#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate the fixed Quint traces replayed by test_fsm_ref_decision_mbt_test.rs."""

import argparse
import json
import subprocess
import tempfile
from pathlib import Path

SPEC = "crates/actor-testkit/bundle/specs/interface/test_fsm_ref_decision_contract.qnt"
FIXTURE = Path("crates/actor/bundle/tests/fixtures/test_fsm_ref_decision/0x1756.txt")
QUINT = "node_modules/.bin/quint"
SAMPLES = 24
MAX_STEPS = 10


def quint_args(out_itf: str) -> list[str]:
    return [
        "run",
        SPEC,
        "--seed",
        FIXTURE.stem,
        "--max-samples",
        str(SAMPLES),
        "--n-traces",
        str(SAMPLES),
        "--out-itf",
        out_itf,
        "--mbt",
        "--verbosity",
        "0",
        "--max-steps",
        str(MAX_STEPS),
    ]


def field(value: bool | str | dict) -> str:
    if isinstance(value, dict):
        return value["#bigint"]
    return str(value).lower() if isinstance(value, bool) else value


def line(state: dict) -> str:
    picks = state["mbt::nondetPicks"]
    args = [picks[name]["value"] if picks[name]["tag"] == "Some" else "-" for name in ("d", "k", "target")]
    machine, observed = state["machine"], state["observed"]
    fields = (
        state["mbt::actionTaken"],
        *args,
        state["decisions"],
        machine["generation"],
        machine["childStopped"],
        observed["readable"],
        observed["state"],
        observed["dataGen"],
        observed["named"],
        observed["other"],
        state["lastCall"],
    )
    return " ".join(map(field, fields))


def render() -> str:
    version = subprocess.check_output([QUINT, "--version"], text=True).strip()
    command = " ".join(quint_args("DIR/run_{seq}.itf.json"))
    rows = [
        "# Regenerate with: python3 scripts/test_fsm_ref_decision_fixtures.py",
        f"# Quint {version}: quint {command}",
        "# action directive childKind target decisions generation childStopped readable state dataGen named other lastCall",
    ]
    with tempfile.TemporaryDirectory(prefix="test-fsm-ref-decision-") as tmp:
        subprocess.run([QUINT, *quint_args(f"{tmp}/run_{{seq}}.itf.json")], check=True)
        files = sorted(Path(tmp).glob("run_*.itf.json"), key=lambda path: int(path.name.split(".")[0][4:]))
        if len(files) != SAMPLES:
            raise ValueError(f"Quint wrote {len(files)} traces, expected {SAMPLES}")
        for file in files:
            if file != files[0]:
                rows.append("")
            rows.extend(line(state) for state in json.loads(file.read_text(encoding="utf-8"))["states"])
    return "\n".join(rows) + "\n"


LEGACY_SPEC = "crates/actor/bundle/specs/test_fsm_ref_decision.qnt"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="fail when the fixture differs from a fresh run")
    args = parser.parse_args()
    text = render()
    if args.check:
        existing = FIXTURE.read_text(encoding="utf-8") if FIXTURE.is_file() else None
        if existing is None or existing.replace(LEGACY_SPEC, SPEC) != text:
            raise SystemExit(f"stale fixture: {FIXTURE}")
    else:
        FIXTURE.parent.mkdir(parents=True, exist_ok=True)
        FIXTURE.write_text(text, encoding="utf-8")


if __name__ == "__main__":
    main()
