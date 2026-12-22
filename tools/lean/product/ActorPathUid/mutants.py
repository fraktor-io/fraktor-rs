#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Off-by-one bound drift negative controls for ActorPathUid (#1379).

Mutates an isolated copy of `crates/actor/kernel-domain/src/actor/actor_path_uid.rs`
(or `ActorPathUid/Spec.lean`), re-extracts with Charon/Aeneas, and checks that
`lake build ActorPathUid` fails in `ActorPathUid/Proofs.lean`.

usage:
  python3 mutants.py [name ...]                # full extraction + lake build (takes Lean lock)
  python3 mutants.py --extract-only [name ...] # verify mutant extraction drift without lake build
"""

from __future__ import annotations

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
UID_FILE = os.path.join(DOMAIN_CRATE, "src", "actor", "actor_path_uid.rs")
SPEC = "Spec"

MUTANTS = {
    # Control: unchanged constructor must survive.
    "control": (
        UID_FILE,
        "let limit: i64 = if negative { 2_147_483_648 } else { 2_147_483_647 };",
        "let limit: i64 = if negative { 2_147_483_648 } else { 2_147_483_647 };",
    ),
    # Off-by-one upper bound: rejects i32::MAX (2147483647) while Spec accepts it.
    "off-by-one-positive-limit": (
        UID_FILE,
        "let limit: i64 = if negative { 2_147_483_648 } else { 2_147_483_647 };",
        "let limit: i64 = if negative { 2_147_483_648 } else { 2_147_483_646 };",
    ),
    # Off-by-one lower bound: rejects i32::MIN (-2147483648) while Spec accepts it.
    "off-by-one-negative-limit": (
        UID_FILE,
        "let limit: i64 = if negative { 2_147_483_648 } else { 2_147_483_647 };",
        "let limit: i64 = if negative { 2_147_483_647 } else { 2_147_483_647 };",
    ),
    # Off-by-one ASCII digit range: rejects '9' while Spec accepts 48..=57.
    "off-by-one-ascii-digit-upper": (
        UID_FILE,
        "| b'0'..=b'9' => Some((b0 - b'0', 1)),",
        "| b'0'..=b'8' => Some((b0 - b'0', 1)),",
    ),
    # Spec off-by-one upper bound: Spec rejects i32::MAX while Rust accepts it.
    "spec-off-by-one-positive-limit": (
        SPEC,
        "let limit : Int := if negative then 2147483648 else 2147483647",
        "let limit : Int := if negative then 2147483648 else 2147483646",
    ),
}


def resolve_aeneas_dir() -> str | None:
    if env_dir := os.environ.get("AENEAS_DIR"):
        return os.path.realpath(env_dir)
    local_dir = os.path.join(LEAN, ".aeneas")
    if os.path.isdir(local_dir):
        return os.path.realpath(local_dir)
    if charon := shutil.which("charon"):
        return os.path.dirname(charon)
    return None


def project(work: str, *, require_lake: bool) -> str:
    """Create a temporary Lean project with only what ActorPathUid needs."""
    root = os.path.join(work, "tools", "lean")
    os.makedirs(root)
    for name in ("lakefile.lean", "lean-toolchain", "lake-manifest.json"):
        shutil.copy(os.path.join(LEAN, name), root)
    proofs = os.path.join(root, SRC_DIR)
    os.makedirs(proofs, exist_ok=True)
    for name in ("CoreTime.lean", "RestartHistory.lean", "ActorPathUid.lean"):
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
        HERE, os.path.join(root, SRC_DIR, "ActorPathUid"), ignore=shutil.ignore_patterns(".extract", "__pycache__")
    )
    aeneas_dir = resolve_aeneas_dir()
    if aeneas_dir is not None:
        os.symlink(aeneas_dir, os.path.join(root, ".aeneas"))
    if require_lake:
        if aeneas_dir is None:
            sys.exit("no Aeneas toolchain found; set AENEAS_DIR or install tools/lean/.aeneas")
        packages = os.path.realpath(os.path.join(LEAN, ".lake", "packages"))
        if not os.path.isdir(os.path.join(packages, "mathlib", ".lake", "build")):
            sys.exit(f"no built Mathlib under {packages}; link .lake/packages first")
        os.makedirs(os.path.join(root, ".lake"))
        os.symlink(packages, os.path.join(root, ".lake", "packages"))
    return root


def replace_once(path: str, old: str, new: str, name: str) -> None:
    with open(path, encoding="utf-8") as source:
        text = source.read()
    assert text.count(old) == 1, f"{name}: pattern not found once in {path}"
    with open(path, "w", encoding="utf-8") as source:
        source.write(text.replace(old, new))


def extract_crate_mutant(work: str, root: str, target: str, old: str, new: str, name: str) -> tuple[str | None, str]:
    shutil.copytree(
        os.path.join(REPO, DOMAIN_CRATE), os.path.join(work, DOMAIN_CRATE), ignore=shutil.ignore_patterns("target")
    )
    with open(os.path.join(work, "Cargo.toml"), "w", encoding="utf-8") as manifest:
        manifest.write(
            f'[workspace]\nmembers = ["{DOMAIN_CRATE}"]\nresolver = "2"\n\n'
            "[workspace.package]\n"
            'edition = "2021"\n'
            'rust-version = "1.95"\n'
            'license = "Apache-2.0"\n'
            'authors = ["fraktor-rs"]\n'
            'repository = "https://github.com/fraktor-io/fraktor-rs"\n'
            'homepage = "https://github.com/fraktor-io/fraktor-rs"\n\n'
            "[workspace.lints]\n"
        )
    replace_once(os.path.join(work, target), old, new, name)
    extract_dir = os.path.join(work, "extract")
    env = dict(os.environ, OUT=extract_dir)
    if "AENEAS_DIR" not in env and (aeneas_dir := resolve_aeneas_dir()) is not None:
        env["AENEAS_DIR"] = aeneas_dir
    ex = subprocess.run(
        ["bash", os.path.join(root, SRC_DIR, "RestartHistory", "extract.sh")], capture_output=True, text=True, env=env
    )
    if ex.returncode != 0:
        return None, "EXTRACT-FAILED\n" + (ex.stdout + ex.stderr)[-2000:]
    return extract_dir, ""


def run(name: str, target: str, old: str, new: str, *, extract_only: bool, baseline_funs: list[str]) -> str:
    with tempfile.TemporaryDirectory(prefix=f"uid-mutant-{name}-") as work:
        root = project(work, require_lake=not extract_only)
        if target == SPEC:
            spec_path = os.path.join(root, SRC_DIR, "ActorPathUid", "Spec.lean")
            before = open(spec_path, encoding="utf-8").read()
            replace_once(spec_path, old, new, name)
            after = open(spec_path, encoding="utf-8").read()
            if extract_only:
                return "EXTRACTED-UNCHANGED" if before == after else "EXTRACTED-DRIFT"
        else:
            extract_dir, err = extract_crate_mutant(work, root, target, old, new, name)
            if extract_dir is None:
                return err
            if extract_only:
                gen = open(os.path.join(extract_dir, "Funs.lean"), encoding="utf-8").read()
                if not baseline_funs:
                    baseline_funs.append(gen)
                    return "EXTRACTED-UNCHANGED"
                return "EXTRACTED-UNCHANGED" if baseline_funs[0] == gen else "EXTRACTED-DRIFT"
            for fname in ("Types.lean", "Funs.lean"):
                shutil.copy(os.path.join(extract_dir, fname), os.path.join(root, SRC_DIR, "RestartHistory", fname))
        env = dict(os.environ, LEAN_NUM_THREADS=os.environ.get("LEAN_NUM_THREADS", "4"))
        b = subprocess.run(["lake", "build", "ActorPathUid"], cwd=root, env=env, capture_output=True, text=True)
    out = b.stdout + b.stderr
    errors = [line for line in out.splitlines() if line.startswith(ERROR)]
    if b.returncode == 0:
        return "SURVIVED"
    proof = [line for line in errors if line.startswith(f"{ERROR}Proofs.lean:") and "failed to open file" not in line]
    if not proof:
        return "BUILD-FAILED (no error in Proofs.lean)\n" + "\n".join(errors[:3] or [out[-500:]])
    if all("heartbeats" in line for line in proof):
        return "TIMEOUT (Proofs.lean ran out of heartbeats; not a proof failure)\n" + proof[0]
    return "KILLED " + next(line for line in proof if "heartbeats" not in line)


def main(argv: list[str]) -> int:
    extract_only = "--extract-only" in argv
    selected = [arg for arg in argv if arg != "--extract-only"] or list(MUTANTS)
    if "control" not in selected:
        selected.insert(0, "control")
    baseline_funs: list[str] = []
    passed = True
    for name in selected:
        result = run(name, *MUTANTS[name], extract_only=extract_only, baseline_funs=baseline_funs)
        print(f"{name}: {result}", flush=True)
        if extract_only:
            expected = result == "EXTRACTED-UNCHANGED" if name == "control" else result == "EXTRACTED-DRIFT"
        else:
            expected = result == "SURVIVED" if name == "control" else result.startswith("KILLED ")
        if not expected:
            passed = False
    return 0 if passed else 1


if __name__ == "__main__":
    build = os.path.join(LEAN, "scripts", "build.sh")
    if subprocess.run([build, "holds-lock"]).returncode != 0:
        os.execv(build, [build, "run", sys.executable, os.path.abspath(__file__), *sys.argv[1:]])
    sys.exit(main(sys.argv[1:]))
