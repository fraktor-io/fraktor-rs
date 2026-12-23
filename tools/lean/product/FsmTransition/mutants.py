"""Break the pure FSM termination/transition judgments (crate fraktor-actor-kernel-domain)
or the translated Spec one way at a time and check that the proofs no longer build (#1705).

usage: python3 mutants.py [name ...]   (run from tools/lean/product/FsmTransition; it takes the
machine-wide Lean lock through ../scripts/build.sh, #1697)

Each code mutant edits and translates a temporary copy of the Rust crate.
Each Spec mutant edits a temporary copy of Spec.lean. Lake builds the proofs
in the temporary project using the shared Aeneas release and built packages.
"""

import os
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
LEAN = os.path.dirname(HERE)
while not os.path.isfile(os.path.join(LEAN, "lakefile.lean")):
    assert LEAN != os.path.dirname(LEAN), "no lakefile.lean above this script"
    LEAN = os.path.dirname(LEAN)
# The directory of the proofs below tools/lean, as `src_dir` in targets/ names it.
SRC_DIR = os.path.relpath(os.path.dirname(HERE), LEAN)
ERROR = f"error: {os.path.relpath(HERE, LEAN)}/"
REPO = os.path.dirname(os.path.dirname(LEAN))
DOMAIN_CRATE = "crates/actor/kernel-domain"
FSM = os.path.join(DOMAIN_CRATE, "src", "fsm")
TERM_DECISION = os.path.join(FSM, "fsm_termination_decision.rs")
TRANS_DECISION = os.path.join(FSM, "fsm_transition_decision.rs")
MACHINE = os.path.join(FSM, "fsm_machine_state.rs")
SPEC = "Spec"

MUTANTS = {
    # The control: nothing changes, so it must survive.
    "control": (TRANS_DECISION, "let reported = is_goto || state_changed;", "let reported = is_goto || state_changed;"),
    # fsm_termination.qnt stopExternallyBugIgnoresGuard: terminate ignores an already recorded reason.
    "terminate-ignores-guard": (TERM_DECISION, "if stop_reason_recorded {", "if false && stop_reason_recorded {"),
    # fsm_termination.qnt stopWithDataBugOldData: handler sees stale data instead of installed stopping data.
    "terminate-old-data": (MACHINE, "self.last_handler_data = self.data;", "self.last_handler_data = 0;"),
    # fsm_termination.qnt bumpBugKeepsReason: transition leaves stop_reason recorded.
    "stay-keeps-reason": (TRANS_DECISION, "clears_stop_reason: true,", "clears_stop_reason: false,"),
    # fsm_transition.qnt stayBugNotifies: stay notifies listeners as well.
    "stay-notifies": (TRANS_DECISION, "let reported = is_goto || state_changed;", "let reported = true;"),
    # fsm_transition.qnt gotoSameStateBugOmitsNotice (#1856): goto(currentState) skips notifying listeners.
    "goto-same-state-omits-notice": (
        TRANS_DECISION,
        "let reported = is_goto || state_changed;",
        "let reported = state_changed;",
    ),
    # fsm_transition.qnt tickBugLeaksNextData (#1546): transition leaks next_state_data.
    "leaks-next-state-data": (TRANS_DECISION, "clears_next_state_data: true", "clears_next_state_data: false"),
    # fsm_termination.qnt gotoMissing: transition accepts an unregistered target state.
    "missing-target-moves": (TRANS_DECISION, "if !has_current || !target_exists {", "if !has_current {"),
    # Spec mutant: stay reports transitions.
    "spec-stay-notifies": (SPEC, "reported := isGoto || stateChanged", "reported := true"),
    "spec-goto-omits-recipients": (
        SPEC,
        "if reported then listeners.filter",
        "if false && reported then listeners.filter",
    ),
    # Spec mutant: terminate ignores stopReasonRecorded guard.
    "spec-terminate-ignores-guard": (SPEC, "if stopReasonRecorded then", "if false && stopReasonRecorded then"),
}


def project(work):
    """A copy of tools/lean with only what FsmTransition needs."""
    root = os.path.join(work, "tools", "lean")
    os.makedirs(root)
    for name in ("lakefile.lean", "lean-toolchain", "lake-manifest.json"):
        shutil.copy(os.path.join(LEAN, name), root)
    proofs = os.path.join(root, SRC_DIR)
    os.makedirs(proofs, exist_ok=True)
    for name in ("CoreTime.lean", "RestartHistory.lean", "FsmTransition.lean"):
        shutil.copy(os.path.join(LEAN, SRC_DIR, name), proofs)
    shutil.copytree(os.path.join(LEAN, "targets"), os.path.join(root, "targets"))
    os.makedirs(os.path.join(root, "scripts"))
    shutil.copy(os.path.join(LEAN, "scripts", "build.sh"), os.path.join(root, "scripts"))
    shutil.copytree(
        os.path.join(LEAN, SRC_DIR, "RestartHistory"),
        os.path.join(root, SRC_DIR, "RestartHistory"),
        ignore=shutil.ignore_patterns(".extract", "__pycache__"),
    )
    shutil.copytree(
        HERE, os.path.join(root, SRC_DIR, "FsmTransition"), ignore=shutil.ignore_patterns(".extract", "__pycache__")
    )
    packages = os.path.realpath(os.path.join(LEAN, ".lake", "packages"))
    if not os.path.isdir(os.path.join(packages, "mathlib", ".lake", "build")):
        sys.exit(f"no built Mathlib under {packages}; link .lake/packages first (syn-check/README.md)")
    os.makedirs(os.path.join(root, ".lake"))
    os.symlink(packages, os.path.join(root, ".lake", "packages"))
    os.symlink(os.path.realpath(os.path.join(LEAN, ".aeneas")), os.path.join(root, ".aeneas"))
    return root


def replace_once(path, old, new, name):
    with open(path, encoding="utf-8") as source:
        text = source.read()
    assert text.count(old) == 1, f"{name}: pattern not found once in {path}"
    with open(path, "w", encoding="utf-8") as source:
        source.write(text.replace(old, new))


def run(name, target, old, new):
    with tempfile.TemporaryDirectory(prefix=f"fsm-mutant-{name}-") as work:
        root = project(work)
        if target == SPEC:
            replace_once(os.path.join(root, SRC_DIR, "FsmTransition", "Spec.lean"), old, new, name)
        else:
            shutil.copytree(
                os.path.join(REPO, DOMAIN_CRATE),
                os.path.join(work, DOMAIN_CRATE),
                ignore=shutil.ignore_patterns("target"),
            )
            with open(os.path.join(work, "Cargo.toml"), "w", encoding="utf-8") as manifest:
                manifest.write(f'[workspace]\nmembers = ["{DOMAIN_CRATE}"]\nresolver = "2"\n\n[workspace.lints]\n')
            replace_once(os.path.join(work, target), old, new, name)
            extract = os.path.join(work, "extract")
            ex = subprocess.run(
                ["bash", os.path.join(root, SRC_DIR, "RestartHistory", "extract.sh")],
                capture_output=True,
                text=True,
                env=dict(os.environ, OUT=extract),
            )
            if ex.returncode != 0:
                return "EXTRACT-FAILED\n" + (ex.stdout + ex.stderr)[-2000:]
            for f in ("Types.lean", "Funs.lean"):
                shutil.copy(os.path.join(extract, f), os.path.join(root, SRC_DIR, "RestartHistory", f))
        env = dict(os.environ, LEAN_NUM_THREADS=os.environ.get("LEAN_NUM_THREADS", "4"))
        b = subprocess.run(["lake", "build", "FsmTransition"], cwd=root, env=env, capture_output=True, text=True)
    out = b.stdout + b.stderr
    errors = [l for l in out.splitlines() if l.startswith(ERROR)]
    if b.returncode == 0:
        return "SURVIVED"
    proof = [l for l in errors if l.startswith(f"{ERROR}Proofs.lean:") and "failed to open file" not in l]
    if not proof:
        return "BUILD-FAILED (no error in Proofs.lean)\n" + "\n".join(errors[:3] or [out[-500:]])
    if all("heartbeats" in l for l in proof):
        return "TIMEOUT (Proofs.lean ran out of heartbeats; not a proof failure)\n" + proof[0]
    return "KILLED " + next(l for l in proof if "heartbeats" not in l)


if __name__ == "__main__":
    build = os.path.join(LEAN, "scripts", "build.sh")
    if subprocess.run([build, "holds-lock"]).returncode != 0:
        os.execv(build, [build, "run", sys.executable, os.path.abspath(__file__), *sys.argv[1:]])
    selected = sys.argv[1:] or list(MUTANTS)
    if "control" not in selected:
        selected.insert(0, "control")
    passed = True
    for name in selected:
        result = run(name, *MUTANTS[name])
        print(f"{name}: {result}", flush=True)
        expected = result == "SURVIVED" if name == "control" else result.startswith("KILLED ")
        if not expected:
            passed = False
    sys.exit(0 if passed else 1)
