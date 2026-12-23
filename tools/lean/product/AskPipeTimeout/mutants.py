"""Break AskLifecycle (crate fraktor-actor-kernel-domain) or the translated Spec one way at a time
and check that the proofs no longer build (#1703).

usage: python3 mutants.py [name ...]   (run from tools/lean/product/AskPipeTimeout; it takes the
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
DOMAIN_CRATE = "crates/actor/kernel-domain"
LIFECYCLE = "src/pattern/ask_lifecycle.rs"
SPEC = "Spec"

MUTANTS = {
    # The control: nothing changes, so it must survive.
    "control": (
        LIFECYCLE,
        "Self { outcome: AskOutcomeKind::Pending, system_terminated: false }",
        "Self { outcome: AskOutcomeKind::Pending, system_terminated: false }",
    ),
    # #1452: termination of the asked actor's system does not block expire.
    "expire-ignores-terminated": (
        LIFECYCLE,
        "  pub fn expire(&mut self) -> AskCompletionAction {\n    if self.system_terminated {",
        "  pub fn expire(&mut self) -> AskCompletionAction {\n    if false && self.system_terminated {",
    ),
    # Expiry after a reply overwrites the outcome and flushes timeout.
    "expire-after-reply": (
        LIFECYCLE,
        "      | AskOutcomeKind::Pending => {\n"
        "        self.outcome = AskOutcomeKind::TimedOut;\n"
        "        AskCompletionAction::FlushTimeout\n"
        "      },\n"
        "      | AskOutcomeKind::Replied | AskOutcomeKind::Failed | AskOutcomeKind::TimedOut => AskCompletionAction::Ignored,",
        "      | AskOutcomeKind::Pending | AskOutcomeKind::Replied => {\n"
        "        self.outcome = AskOutcomeKind::TimedOut;\n"
        "        AskCompletionAction::FlushTimeout\n"
        "      },\n"
        "      | AskOutcomeKind::Failed | AskOutcomeKind::TimedOut => AskCompletionAction::Ignored,",
    ),
    # Reply after a timeout overwrites the outcome and flushes reply.
    "reply-after-timeout": (
        LIFECYCLE,
        "      | AskOutcomeKind::Pending => {\n"
        "        self.outcome = AskOutcomeKind::Replied;\n"
        "        AskCompletionAction::FlushReply\n"
        "      },\n"
        "      | AskOutcomeKind::Replied | AskOutcomeKind::Failed | AskOutcomeKind::TimedOut => AskCompletionAction::Ignored,",
        "      | AskOutcomeKind::Pending | AskOutcomeKind::TimedOut => {\n"
        "        self.outcome = AskOutcomeKind::Replied;\n"
        "        AskCompletionAction::FlushReply\n"
        "      },\n"
        "      | AskOutcomeKind::Replied | AskOutcomeKind::Failed => AskCompletionAction::Ignored,",
    ),
    # #1455: piping after expiry queues instead of delivering timeout.
    "pipe-after-timeout-queues": (
        LIFECYCLE,
        "      | AskOutcomeKind::TimedOut => AskPipeDelivery::DeliverTimeout,",
        "      | AskOutcomeKind::TimedOut => AskPipeDelivery::Queue,",
    ),
    # Piping after reply delivers timeout instead of reply.
    "pipe-after-reply-timeout": (
        LIFECYCLE,
        "      | AskOutcomeKind::Replied => AskPipeDelivery::DeliverReply,",
        "      | AskOutcomeKind::Replied => AskPipeDelivery::DeliverTimeout,",
    ),
    "pipe-after-failure-replies": (
        LIFECYCLE,
        "      | AskOutcomeKind::Failed => AskPipeDelivery::DeliverFailure,",
        "      | AskOutcomeKind::Failed => AskPipeDelivery::DeliverReply,",
    ),
    "fail-reply-drops-piped": (
        LIFECYCLE,
        "        self.outcome = AskOutcomeKind::Failed;\n        AskCompletionAction::FlushFailure",
        "        self.outcome = AskOutcomeKind::Failed;\n        AskCompletionAction::Ignored",
    ),
    # #1455: expiry transitions outcome but drops queued recipients.
    "expire-drops-piped": (
        LIFECYCLE,
        "        self.outcome = AskOutcomeKind::TimedOut;\n        AskCompletionAction::FlushTimeout",
        "        self.outcome = AskOutcomeKind::TimedOut;\n        AskCompletionAction::Ignored",
    ),
    # can_expire ignores system_terminated.
    "can-expire-after-terminated": (
        LIFECYCLE,
        "  pub fn can_expire(self) -> bool {\n    if self.system_terminated {",
        "  pub fn can_expire(self) -> bool {\n    if false && self.system_terminated {",
    ),
    # terminate_system forgets to mark system_terminated.
    "terminate-drops-flag": (LIFECYCLE, "    self.system_terminated = true;", "    self.system_terminated = false;"),
    # Spec mutant: expire ignores systemTerminated.
    "spec-expire-ignores-terminated": (
        SPEC,
        "def expire (s : PipeState) : PipeState :=\n  if s.systemTerminated then s else complete s .timedOut",
        "def expire (s : PipeState) : PipeState :=\n  complete s .timedOut",
    ),
    # Spec mutant: complete overwrites Replied with TimedOut.
    "spec-complete-overwrites": (SPEC, "  if r.outcome != .pending then r", "  if r.outcome == .timedOut then r"),
}


def project(work):
    """A copy of tools/lean with only what AskPipeTimeout needs."""
    root = os.path.join(work, "lean")
    os.makedirs(root)
    for name in ("lakefile.lean", "lean-toolchain", "lake-manifest.json"):
        shutil.copy(os.path.join(LEAN, name), root)
    proofs = os.path.join(root, SRC_DIR)
    os.makedirs(proofs, exist_ok=True)
    for name in ("AskPipeTimeout.lean",):
        shutil.copy(os.path.join(LEAN, SRC_DIR, name), proofs)
    os.makedirs(os.path.join(root, "scripts"))
    shutil.copy(os.path.join(LEAN, "scripts", "build.sh"), os.path.join(root, "scripts"))
    os.makedirs(os.path.join(root, "targets"))
    shutil.copy(os.path.join(LEAN, "targets", "AskPipeTimeout.json"), os.path.join(root, "targets"))
    shutil.copytree(
        HERE, os.path.join(root, SRC_DIR, "AskPipeTimeout"), ignore=shutil.ignore_patterns(".extract", "__pycache__")
    )
    packages = os.path.realpath(os.path.join(LEAN, ".lake", "packages"))
    if not os.path.isdir(os.path.join(packages, "mathlib", ".lake", "build")):
        sys.exit(f"no built Mathlib under {packages}; link .lake/packages first")
    os.makedirs(os.path.join(root, ".lake"))
    os.symlink(packages, os.path.join(root, ".lake", "packages"))
    os.symlink(os.path.realpath(os.path.join(LEAN, ".aeneas")), os.path.join(root, ".aeneas"))
    return root


def isolated_repo(work):
    """A repository root holding the Lean targets and a copy of the domain crate, so live files are never mutated."""
    repo = os.path.join(work, "repo")
    shutil.copytree(os.path.join(LEAN, "targets"), os.path.join(repo, "tools", "lean", "targets"))
    crate_dir = os.path.join(repo, DOMAIN_CRATE)
    shutil.copytree(os.path.join(REPO, DOMAIN_CRATE), crate_dir, ignore=shutil.ignore_patterns("target"))
    manifest_path = os.path.join(crate_dir, "Cargo.toml")
    manifest = open(manifest_path, encoding="utf-8").read()
    manifest = manifest.replace("[lints]\nworkspace = true\n", "")
    manifest += "\n[workspace]\n"
    open(manifest_path, "w", encoding="utf-8").write(manifest)
    return repo


def replace_once(path, old, new, name):
    text = open(path, encoding="utf-8").read()
    assert text.count(old) == 1, f"{name}: pattern not found once in {path}"
    open(path, "w", encoding="utf-8").write(text.replace(old, new))
    return text


def run(name, target, old, new):
    work = tempfile.mkdtemp(prefix=f"mutant-{name}-")
    root = project(work)
    if target == SPEC:
        replace_once(os.path.join(root, SRC_DIR, "AskPipeTimeout", "Spec.lean"), old, new, name)
    else:
        repo = isolated_repo(work)
        replace_once(os.path.join(repo, DOMAIN_CRATE, target), old, new, name)
        ex = subprocess.run(
            ["bash", os.path.join(HERE, "extract.sh")],
            capture_output=True,
            text=True,
            env=dict(os.environ, OUT=os.path.join(work, "extract"), REPO_ROOT=repo),
        )
        if ex.returncode != 0:
            shutil.rmtree(work, ignore_errors=True)
            return f"EXTRACT-FAILED\n{(ex.stdout + ex.stderr)[-2000:]}"
        generated = os.path.join(work, "extract", "gen_AskPipeTimeout", "AskPipeTimeout.lean")
        shutil.copy(generated, os.path.join(root, SRC_DIR, "AskPipeTimeout", "Generated.lean"))
    env = dict(os.environ, LEAN_NUM_THREADS=os.environ.get("LEAN_NUM_THREADS", "4"))
    b = subprocess.run(["lake", "build", "AskPipeTimeout"], cwd=root, env=env, capture_output=True, text=True)
    out = b.stdout + b.stderr
    errors = [l for l in out.splitlines() if l.startswith(ERROR)]
    shutil.rmtree(work, ignore_errors=True)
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
    failed = False
    for name in sys.argv[1:] or list(MUTANTS):
        result = run(name, *MUTANTS[name])
        print(f"{name}: {result}", flush=True)
        if name == "control" and result != "SURVIVED":
            failed = True
        elif name != "control" and not result.startswith("KILLED "):
            failed = True
    sys.exit(1 if failed else 0)
