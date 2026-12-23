"""Break ReceiveTimeoutState (crates/actor/kernel-domain) or the translated Spec one way at a time
and check that the proofs no longer build (#1704).

usage: python3 mutants.py [name ...]   (run from tools/lean/product/ReceiveTimeout; it takes the
machine-wide Lean lock through ../scripts/build.sh, #1697)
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
DOMAIN_CRATE = os.path.join(REPO, "crates/actor/kernel-domain")
STATE = "src/receive_timeout/receive_timeout_state.rs"
SPEC = "Spec"

MUTANTS = {
    # The control (Rust re-extraction path): nothing changes, so it must survive.
    "control": (
        STATE,
        "    self.task = ReceiveTimeoutTask::Fired;\n  }\n}",
        "    self.task = ReceiveTimeoutTask::Fired;\n  }\n}",
    ),
    # The Spec control (committed path): nothing changes, so it must survive.
    "spec-control": (SPEC, "def initState : State :=", "def initState : State :="),
    # I5: set_receive_timeout cancels the task immediately instead of leaving it for the next check.
    "set-cancels-task": (
        STATE,
        "    self.timeout = timeout;\n    self.version = self.version.wrapping_add(1);",
        "    self.timeout = timeout;\n    self.task = ReceiveTimeoutTask::Empty;\n"
        "    self.version = self.version.wrapping_add(1);",
    ),
    # I3 (#1803): check skips scheduling a finite timeout.
    "check-skips-schedule": (
        STATE,
        "            | Some(deadline) => ReceiveTimeoutTask::Scheduled { deadline, timeout },",
        "            | Some(_deadline) => ReceiveTimeoutTask::Empty,",
    ),
    # I2: check ignores reschedule=false and always reschedules.
    "check-always-reschedules": (
        STATE,
        "        if reschedule || self.task == ReceiveTimeoutTask::Empty {\n          self.task = match deadline {",
        "        if true || reschedule || self.task == ReceiveTimeoutTask::Empty {\n"
        "          self.task = match deadline {",
    ),
    # I4: mark_fired leaves the task as-is so it can fire twice.
    "mark-fired-noop": (
        STATE,
        "  pub fn mark_fired(&mut self) {\n    self.task = ReceiveTimeoutTask::Fired;\n  }",
        "  pub fn mark_fired(&mut self) {\n  }",
    ),
    # Spec I2: processNotInfluencing cancels and reschedules like processInfluencing.
    "spec-not-influencing-cancels": (
        SPEC,
        "  let after := gatedCheck st.armed st.setting st.task false",
        "  let after := gatedCheck st.armed st.setting .empty true",
    ),
    # Spec I7 (#2322): a restart drops the cell's record of the receive timeout.
    "spec-restart-forgets-record": (
        SPEC,
        "    lastAction := .restart\n    prevTask := st.task\n"
        "    prevEpoch := st.epoch\n    settingUnchecked := false\n    armed := st.armed }",
        "    lastAction := .restart\n    prevTask := st.task\n"
        "    prevEpoch := st.epoch\n    settingUnchecked := false\n    armed := false }",
    ),
    # Spec I7 (#2322): setting the timeout does not make the cell's record.
    "spec-set-does-not-arm": (
        SPEC,
        "    settingUnchecked := false\n    armed := true }",
        "    settingUnchecked := false\n    armed := st.armed }",
    ),
    # Spec I4: deadlineComes keeps task scheduled.
    "spec-deadline-keeps-scheduled": (
        SPEC,
        "def deadlineComes (st : State) : State :=\n  { setting := st.setting\n    task := .fired",
        "def deadlineComes (st : State) : State :=\n  { setting := st.setting\n    task := .scheduled",
    ),
}


def project(work):
    """A copy of tools/lean with only what ReceiveTimeout needs."""
    root = os.path.join(work, "lean")
    os.makedirs(root)
    for name in ("lakefile.lean", "lean-toolchain", "lake-manifest.json"):
        shutil.copy(os.path.join(LEAN, name), root)
    proofs = os.path.join(root, SRC_DIR)
    os.makedirs(proofs, exist_ok=True)
    for name in ("CoreTime.lean", "ReceiveTimeout.lean"):
        shutil.copy(os.path.join(LEAN, SRC_DIR, name), proofs)
    shutil.copytree(os.path.join(LEAN, "targets"), os.path.join(root, "targets"))
    os.makedirs(os.path.join(root, "scripts"))
    shutil.copy(os.path.join(LEAN, "scripts", "build.sh"), os.path.join(root, "scripts"))
    shutil.copytree(
        HERE, os.path.join(root, SRC_DIR, "ReceiveTimeout"), ignore=shutil.ignore_patterns(".extract", "__pycache__")
    )
    packages = os.path.realpath(os.path.join(LEAN, ".lake", "packages"))
    if not os.path.isdir(os.path.join(packages, "mathlib", ".lake", "build")):
        sys.exit(f"no built Mathlib under {packages}; link .lake/packages first")
    os.makedirs(os.path.join(root, ".lake"))
    os.symlink(packages, os.path.join(root, ".lake", "packages"))
    os.symlink(os.path.realpath(os.path.join(LEAN, ".aeneas")), os.path.join(root, ".aeneas"))
    return root


def isolated_crate(work):
    """An isolated copy of crates/actor/kernel-domain so live files are never mutated."""
    crate_dir = os.path.join(work, "crate")
    shutil.copytree(DOMAIN_CRATE, crate_dir, ignore=shutil.ignore_patterns("target"))
    manifest_path = os.path.join(crate_dir, "Cargo.toml")
    manifest = open(manifest_path, encoding="utf-8").read()
    manifest = manifest.replace("[lints]\nworkspace = true\n", "")
    manifest += "\n[workspace]\n"
    open(manifest_path, "w", encoding="utf-8").write(manifest)
    return crate_dir


def replace_once(path, old, new, name):
    text = open(path, encoding="utf-8").read()
    assert text.count(old) == 1, f"{name}: pattern not found once in {path}"
    open(path, "w", encoding="utf-8").write(text.replace(old, new))
    return text


def run(name, target, old, new):
    with tempfile.TemporaryDirectory(prefix=f"rt-mutant-{name}-") as work:
        root = project(work)
        if target == SPEC:
            replace_once(os.path.join(root, SRC_DIR, "ReceiveTimeout", "Spec.lean"), old, new, name)
        else:
            crate_dir = isolated_crate(work)
            replace_once(os.path.join(crate_dir, target), old, new, name)
            ex = subprocess.run(
                ["bash", os.path.join(HERE, "extract.sh")],
                capture_output=True,
                text=True,
                env=dict(os.environ, OUT=os.path.join(work, "extract"), CRATE_DIR=crate_dir),
            )
            if ex.returncode != 0:
                diag = "\n".join(part for part in (ex.stdout, ex.stderr) if part)
                return f"EXTRACT-FAILED\n{diag[-2000:]}"
            for f in ("Types.lean", "Funs.lean"):
                shutil.copy(os.path.join(work, "extract", f), os.path.join(root, SRC_DIR, "ReceiveTimeout", f))
        env = dict(os.environ, LEAN_NUM_THREADS=os.environ.get("LEAN_NUM_THREADS", "4"))
        b = subprocess.run(["lake", "build", "ReceiveTimeout"], cwd=root, env=env, capture_output=True, text=True)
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


CONTROLS = {STATE: "control", SPEC: "spec-control"}


def is_expected(name, result):
    if name in CONTROLS.values():
        return result == "SURVIVED"
    return result.startswith("KILLED ")


if __name__ == "__main__":
    build = os.path.join(LEAN, "scripts", "build.sh")
    if subprocess.run([build, "holds-lock"]).returncode != 0:
        os.execv(build, [build, "run", sys.executable, os.path.abspath(__file__), *sys.argv[1:]])
    selected = sys.argv[1:] or list(MUTANTS)
    required_controls = []
    for name in selected:
        ctrl = CONTROLS[MUTANTS[name][0]]
        if ctrl not in required_controls:
            required_controls.append(ctrl)
    for ctrl in required_controls:
        result = run(ctrl, *MUTANTS[ctrl])
        print(f"{ctrl}: {result}", flush=True)
        if not is_expected(ctrl, result):
            sys.exit(1)
    ok = True
    for name in selected:
        if name in required_controls:
            continue
        result = run(name, *MUTANTS[name])
        print(f"{name}: {result}", flush=True)
        if not is_expected(name, result):
            ok = False
    if not ok:
        sys.exit(1)
