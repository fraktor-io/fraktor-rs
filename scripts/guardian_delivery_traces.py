"""Regenerates the guardian delivery and supervision fixtures (#681, #488).

Each fixture maps named runs in crates/fraktor-actor/specs to their states,
keeping the fields that the replay in crates/fraktor-actor/tests reads.
Generation uses seed 0x417 and the Quint version pinned in package-lock.json.

    python3 scripts/guardian_delivery_traces.py          # rewrite the fixtures
    python3 scripts/guardian_delivery_traces.py --check  # fail if one differs

A mutant (#739) is a copy of a spec with one change. Its runs go to
<spec>_<mutant>_traces.json, for the negative controls of the replay; they
fail their own `expect`, and their states are written all the same.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SEED = "0x417"
SHUTDOWN = ("input", "systemTerminated", "errors", "rootKillLetters")
SUPERVISION = (
    "input",
    "strategy",
    "decided",
    "preRestart",
    "childStopped",
    "watchedTerminated",
    "existenceConfirmed",
    "addressTerminated",
    "userStopping",
    "systemTerminated",
)
STOP = ("input", "childStopped", "systemTerminated", "errors", "childLetters")
RUNS_BY_SPEC = {
    "guardian_delivery": {
        "directUserTest": ("input", "childStopped", "hookSenders"),
        "overlappingStopTest": SHUTDOWN,
        "downRootTest": SHUTDOWN,
        "userStopTest": STOP,
        "topLevelStopTest": STOP,
    },
    "user_guardian_supervision": {
        "deferredDecisionTest": SUPERVISION,
        "queuedKillTest": SUPERVISION,
        "configuredStopStrategyTest": SUPERVISION,
        "configuredEscalateStrategyTest": SUPERVISION,
    },
}

MUTANTS_BY_SPEC = {
    "guardian_delivery": {
        # A Kill sent straight to /user does not stop the guardian (M1).
        "no_user_stop": (
            'take("kill_user_direct", s => { ...s, userStopping: true, pendingHookSenders: ["deadLetters"] })',
            'take("kill_user_direct", s => { ...s, userStopping: false, pendingHookSenders: ["deadLetters"] })',
        ),
        # The root's stop leaves /system up, so its Kill is a failure of its own (M2).
        "root_leaves_system": (
            "else { ...s, rootDown: true, systemDown: true, userStopping: true, errors: s.errors.append(rootFailure) }",
            "else { ...s, rootDown: true, systemDown: false, userStopping: true, errors: s.errors.append(rootFailure) }",
        ),
        # A Kill to the root that is down is dropped instead of dead-lettered (M14).
        "down_root_drops": (
            'if (s.rootDown) { ...s, rootKillLetters: s.rootKillLetters.append((sender, "root")) }',
            "if (s.rootDown) s",
        ),
        # ActorSystem.stop on /user leaves the system up (#476).
        "user_stop_leaves_system": (
            'take("stop_user", s => { ...s, userStopping: true })',
            'take("stop_user", s => s)',
        ),
        # ActorSystem.stop on a top-level actor sends it Terminate directly (#437).
        "top_level_terminate_direct": (
            'take("stop_child", s => { ...s, stopChildQueued: true })',
            'take("stop_child", s => { ...s, childTerminate: true })',
        ),
    },
    "user_guardian_supervision": {
        # /user decides on the failure within the child's turn (#861).
        "decided_in_child_turn": (
            'state\' = { ...state, input: "fail_child", failedPending: true }',
            'state\' = { ...state, input: "fail_child", failedPending: true, decided: true }',
        ),
        # A granted restart does not run the child's preRestart.
        "restart_skips_pre_restart": (
            'input: "drain_restart", preRestart: true',
            'input: "drain_restart", preRestart: false',
        ),
        # A Kill that /user handles before the failure does not stop it.
        "kill_leaves_user_running": (
            'input: "receive_kill", killPending: false, userStopping: true',
            'input: "receive_kill", killPending: false, userStopping: false',
        ),
        # Configured Stop strategy terminates the whole system instead of stopping only the child (GAP-LC-014, #133).
        "stop_terminates_system": (
            '      input: "drain_stop",\n      childStopped: true,\n      watchedTerminated: true,\n      existenceConfirmed: true,\n      addressTerminated: false,',
            '      input: "drain_stop",\n      childStopped: true,\n      watchedTerminated: true,\n      existenceConfirmed: true,\n      addressTerminated: false,\n      userStopping: true,\n      systemTerminated: true,',
        ),
        # Configured Stop strategy delivers Terminated with inverted existenceConfirmed/addressTerminated flags (GAP-LC-014, #133).
        "stop_wrong_terminated_flags": (
            "      existenceConfirmed: true,\n      addressTerminated: false,",
            "      existenceConfirmed: false,\n      addressTerminated: true,",
        ),
        # Configured Escalate strategy leaves the ActorSystem alive instead of terminating it (GAP-LC-014, #133).
        "escalate_leaves_system_alive": (
            '      input: "drain_escalate",\n      childStopped: true,\n      userStopping: true,\n      systemTerminated: true,',
            '      input: "drain_escalate",\n      childStopped: true,\n      userStopping: true,\n      systemTerminated: false,',
        ),
    },
}


def generate(spec: str, runs: dict[str, tuple[str, ...]], source: str | None = None) -> str:
    """The fixture of `runs`; `source`, when given, replaces the spec's text."""
    with tempfile.TemporaryDirectory() as out:
        path = spec
        if source is not None:
            path = str(Path(out, Path(spec).name))
            Path(path).write_text(source)
        subprocess.run(
            [
                str(ROOT / "node_modules/.bin/quint"),
                "test",
                f"--seed={SEED}",
                f"--out-itf={out}/{{test}}.itf.json",
                path,
            ],
            cwd=ROOT,
            check=source is None,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL if source is not None else None,
        )
        traces = {}
        for run, fields in runs.items():
            states = json.loads(Path(out, f"{run}.itf.json").read_text())["states"]
            traces[run] = [{field: state["state"][field] for field in fields} for state in states]
    lines = [f"{json.dumps(run)}:{json.dumps(states, separators=(',', ':'))}" for run, states in traces.items()]
    return "{\n" + ",\n".join(lines) + "\n}\n"


def main() -> int:
    args = sys.argv[1:]
    if args not in ([], ["--check"]):
        print("usage: python3 scripts/guardian_delivery_traces.py [--check]", file=sys.stderr)
        return 2
    for name, runs in RUNS_BY_SPEC.items():
        spec = f"crates/fraktor-actor/specs/{name}.qnt"
        outputs = {ROOT / f"crates/fraktor-actor/tests/{name}_traces.json": generate(spec, runs)}
        source = (ROOT / spec).read_text()
        for mutant, (before, after) in MUTANTS_BY_SPEC.get(name, {}).items():
            if source.count(before) != 1:
                print(f"mutant {mutant} must match {spec} exactly once", file=sys.stderr)
                return 1
            fixture = ROOT / f"crates/fraktor-actor/tests/{name}_{mutant}_traces.json"
            outputs[fixture] = generate(spec, runs, source.replace(before, after, 1))
        for fixture, generated in outputs.items():
            if args:
                if not fixture.exists() or fixture.read_text() != generated:
                    print(f"{fixture.relative_to(ROOT)} differs from {spec}; regenerate the fixtures", file=sys.stderr)
                    return 1
            else:
                fixture.write_text(generated)
    return 0


if __name__ == "__main__":
    sys.exit(main())
