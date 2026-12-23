"""Break RestartHistory::request_permission (crate fraktor-actor-kernel-domain) or the translated Spec one way at a time and check
that the proofs no longer build (#1687).

usage: python3 mutants.py [name ...]   (run from tools/lean/product/RestartHistory; it takes the
machine-wide Lean lock through ../scripts/build.sh, #1697)

A code mutant edits the Rust source in the working tree, translates it with extract.sh, and puts
the source back before anything else runs, also when the translation fails. A Spec mutant edits
the copy of Spec.lean only. Each mutant is then built with lake in a scratch copy of the
tools/lean project that reuses the Aeneas release and the built packages.
A mutant that still builds is printed as SURVIVED, one with a proof error in Proofs.lean as
KILLED, one whose only errors in Proofs.lean are heartbeat timeouts as TIMEOUT, and one whose
build breaks outside Proofs.lean (the generated or model files) as BUILD-FAILED.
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
SUPERVISION = os.path.join(REPO, "crates/actor/kernel-domain/src/supervision")
HISTORY = os.path.join(SUPERVISION, "restart_history.rs")
LIMIT = os.path.join(SUPERVISION, "retry_limit.rs")
SPEC = "Spec"

MUTANTS = {
    # The control: nothing changes, so it must survive.
    "control": (
        HISTORY,
        "let retries_done = self.count.saturating_add(1);",
        "let retries_done = self.count.saturating_add(1);",
    ),
    # Line 77: the boundary of the window does not count.
    "boundary-exclusive": (
        HISTORY,
        "now.saturating_sub(window_start) <= window",
        "now.saturating_sub(window_start) < window",
    ),
    # Lines 81-84: an expired window keeps counting.
    "no-reset": (HISTORY, "      self.count = 1;\n", "      self.count = retries_done;\n"),
    # Line 83: an expired window keeps its old start.
    "keep-start": (HISTORY, "      self.count = 1;\n      self.window_start = Some(now);\n", "      self.count = 1;\n"),
    # Line 59: a refused request without a window is not counted (the shape of #485).
    "plain-no-count": (
        HISTORY,
        "        self.record_plain();\n        limit.permits(self.count)",
        "        let permitted = limit.permits(self.count.saturating_add(1));\n"
        "        if permitted {\n          self.record_plain();\n        }\n        permitted",
    ),
    # Line 58: a limit below one does not deny.
    "zero-allows": (HISTORY, "    if limit.forbids_restart() {", "    if false && limit.forbids_restart() {"),
    # Line 60: an omitted limit with a window allows any number of restarts.
    "window-unlimited": (LIMIT, "      | None => Self::new(1),", "      | None => Self::new(u32::MAX),"),
    # Line 61: an omitted limit without a window counts the request.
    "unlimited-counts": (
        HISTORY,
        "      | None if limit.is_unlimited() => true,",
        "      | None if limit.is_unlimited() => {\n        self.record_plain();\n        true\n      },",
    ),
    # The Spec translated from restart_permission.qnt: the boundary does not count.
    "spec-boundary-exclusive": (
        SPEC,
        "if ((now : Int) - (opened : Int)) ≤ (window : Int) then",
        "if ((now : Int) - (opened : Int)) < (window : Int) then",
    ),
    # The Spec: an expired window keeps counting.
    "spec-no-reset": (
        SPEC,
        "(true, { maxNrOfRetriesCount := 1, restartTimeWindowStartNanos := now })",
        "(true, { maxNrOfRetriesCount := retriesDone, restartTimeWindowStartNanos := now })",
    ),
}


def project(work):
    """A copy of tools/lean with only what RestartHistory needs."""
    root = os.path.join(work, "lean")
    os.makedirs(root)
    for name in ("lakefile.lean", "lean-toolchain", "lake-manifest.json"):
        shutil.copy(os.path.join(LEAN, name), root)
    proofs = os.path.join(root, SRC_DIR)
    os.makedirs(proofs, exist_ok=True)
    for name in ("CoreTime.lean", "RestartHistory.lean"):
        shutil.copy(os.path.join(LEAN, SRC_DIR, name), proofs)
    shutil.copytree(os.path.join(LEAN, "targets"), os.path.join(root, "targets"))
    # extract.sh takes the Lean lock through scripts/build.sh beside it (#1697).
    os.makedirs(os.path.join(root, "scripts"))
    shutil.copy(os.path.join(LEAN, "scripts", "build.sh"), os.path.join(root, "scripts"))
    shutil.copytree(
        HERE, os.path.join(root, SRC_DIR, "RestartHistory"), ignore=shutil.ignore_patterns(".extract", "__pycache__")
    )
    packages = os.path.realpath(os.path.join(LEAN, ".lake", "packages"))
    if not os.path.isdir(os.path.join(packages, "mathlib", ".lake", "build")):
        sys.exit(f"no built Mathlib under {packages}; link .lake/packages first (syn-check/README.md)")
    os.makedirs(os.path.join(root, ".lake"))
    os.symlink(packages, os.path.join(root, ".lake", "packages"))
    os.symlink(os.path.realpath(os.path.join(LEAN, ".aeneas")), os.path.join(root, ".aeneas"))
    return root


def replace_once(path, old, new, name):
    text = open(path, encoding="utf-8").read()
    assert text.count(old) == 1, f"{name}: pattern not found once in {path}"
    open(path, "w", encoding="utf-8").write(text.replace(old, new))
    return text


def run(name, target, old, new):
    work = tempfile.mkdtemp(prefix=f"mutant-{name}-")
    root = project(work)
    if target == SPEC:
        replace_once(os.path.join(root, SRC_DIR, "RestartHistory", "Spec.lean"), old, new, name)
    else:
        original = replace_once(target, old, new, name)
        try:
            ex = subprocess.run(
                ["bash", os.path.join(HERE, "extract.sh")],
                capture_output=True,
                text=True,
                env=dict(os.environ, OUT=os.path.join(work, "extract")),
            )
        finally:
            open(target, "w", encoding="utf-8").write(original)
        if ex.returncode != 0:
            return f"EXTRACT-FAILED\n{ex.stdout[-2000:]}"
        for f in ("Types.lean", "Funs.lean"):
            shutil.copy(os.path.join(work, "extract", f), os.path.join(root, SRC_DIR, "RestartHistory", f))
    env = dict(os.environ, LEAN_NUM_THREADS=os.environ.get("LEAN_NUM_THREADS", "4"))
    b = subprocess.run(["lake", "build", "RestartHistory"], cwd=root, env=env, capture_output=True, text=True)
    out = b.stdout + b.stderr
    errors = [l for l in out.splitlines() if l.startswith(ERROR)]
    shutil.rmtree(work, ignore_errors=True)
    if b.returncode == 0:
        return "SURVIVED"
    # An import that cannot be read (a file-descriptor limit, a missing package) is the
    # environment, not a proof that caught the mutant.
    proof = [l for l in errors if l.startswith(f"{ERROR}Proofs.lean:") and "failed to open file" not in l]
    if not proof:
        # An error in the generated or model files means the mutant broke the translation, not
        # that a proof caught it.
        return "BUILD-FAILED (no error in Proofs.lean)\n" + "\n".join(errors[:3] or [out[-500:]])
    if all("heartbeats" in l for l in proof):
        return "TIMEOUT (Proofs.lean ran out of heartbeats; not a proof failure)\n" + proof[0]
    return "KILLED " + next(l for l in proof if "heartbeats" not in l)


if __name__ == "__main__":
    build = os.path.join(LEAN, "scripts", "build.sh")
    if subprocess.run([build, "holds-lock"]).returncode != 0:
        os.execv(build, [build, "run", sys.executable, os.path.abspath(__file__), *sys.argv[1:]])
    for name in sys.argv[1:] or list(MUTANTS):
        print(f"{name}: {run(name, *MUTANTS[name])}", flush=True)
