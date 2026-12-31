"""Break the engine or the rule's data one way at a time and check that the proofs no longer build.

usage: python3 mutants.py [name ...]   (run from tools/lean/tooling/syn-check; it takes the
machine-wide Lean lock through ../scripts/build.sh, #1697)
Each mutant is copied to a scratch directory, translated with extract.sh, and its `SynCheck`
library is built with lake in a copy of the tools/lean project.
A mutant that still builds is printed as SURVIVED, one whose proofs fail as KILLED, and one whose
build breaks without a proof error (a missing package, a full disk) as BUILD-FAILED.
"""

import os
import shutil
import subprocess
import sys
import tempfile

LEAN = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(LEAN)
while not os.path.isfile(os.path.join(ROOT, "lakefile.lean")):
    assert ROOT != os.path.dirname(ROOT), "no lakefile.lean above this script"
    ROOT = os.path.dirname(ROOT)
# `src_dir` of the target, below tools/lean.
SRC_DIR = os.path.relpath(LEAN, ROOT)
SYN_CHECK = os.path.join(os.path.dirname(ROOT), "syn-check")
SRC = "judge/src/replaced_drop.rs"

MUTANTS = {
    # The control: nothing changes, so it must survive.
    "control": ("pub const LOCK_CALLBACK: Rule", "pub const LOCK_CALLBACK: Rule"),
    "live-inverted": ("if rule.only_while_live && !assign.live {", "if rule.only_while_live && assign.live {"),
    "data-not-only-live": ("  only_while_live: true,\n  trait_objects", "  only_while_live: false,\n  trait_objects"),
    "data-no-trait-objects": ("  trait_objects: true,", "  trait_objects: false,"),
    "data-no-fnonce": (
        "closure_traits: [Trait::Fn, Trait::FnMut, Trait::FnOnce]",
        "closure_traits: [Trait::Fn, Trait::FnMut, Trait::FnMut]",
    ),
    "data-no-guard-fields": ("  through_bound_guards: true,", "  through_bound_guards: false,"),
    "data-value-as-guard": (
        "guard_kinds: [BindingKind::Guard, BindingKind::BorrowedGuard, BindingKind::SectionPlace]",
        "guard_kinds: [BindingKind::Guard, BindingKind::BorrowedGuard, BindingKind::Value]",
    ),
    "rebind-reported": (
        "    | Root::Ident(_) | Root::Path => true,\n    | Root::Other => false,",
        "    | Root::Ident(_) => false,\n    | Root::Path => true,\n    | Root::Other => false,",
    ),
    "no-method-call": (
        "      | Step::OtherUnary => return None,",
        "      | Step::OtherUnary | Step::MethodCall => return None,",
    ),
    "negation-as-place": ("      | Step::OtherUnary => return None,\n      | _ => {},", "      | _ => {},"),
    "first-field-only": (
        "        if field_holds_foreign(rule, cx, field) {\n          return Some(field.name);\n        }",
        "        if field_holds_foreign(rule, cx, field) {\n          return Some(field.name);\n        }\n        return None;",
    ),
    "data-no-owner": ("  match_owner: true,", "  match_owner: false,"),
    "owner-ignored": ("    | Some(owner) => !rule.match_owner || owner == declared,", "    | Some(_) => true,"),
    "generic-name-ignored": ("  generic.name == name && bounds_have_closure", "  bounds_have_closure"),
    "own-generics-ignored": (
        "generic_is_closure(rule, &cx.generics, name) || generic_is_closure(rule, own, name)",
        "generic_is_closure(rule, &cx.generics, name)",
    ),
}


def run(name, old, new):
    work = tempfile.mkdtemp(prefix=f"mutant-{name}-")
    shutil.copytree(os.path.join(SYN_CHECK, "judge"), os.path.join(work, "syn-check", "judge"))
    root = os.path.join(work, "lean")
    os.makedirs(root)
    for name_ in ("lakefile.lean", "lean-toolchain", "lake-manifest.json"):
        shutil.copy(os.path.join(ROOT, name_), root)
    shutil.copytree(os.path.join(ROOT, "targets"), os.path.join(root, "targets"))
    shutil.copytree(LEAN, os.path.join(root, SRC_DIR), ignore=shutil.ignore_patterns(".extract"))
    # extract.sh takes the Lean lock through scripts/build.sh beside it (#1697).
    os.makedirs(os.path.join(root, "scripts"))
    shutil.copy(os.path.join(ROOT, "scripts", "build.sh"), os.path.join(root, "scripts"))
    # Reuse the Aeneas release and the built packages; a copy without the packages would make
    # lake fetch and build Mathlib.
    packages = os.path.realpath(os.path.join(ROOT, ".lake", "packages"))
    if not os.path.isdir(os.path.join(packages, "mathlib", ".lake", "build")):
        sys.exit(f"no built Mathlib under {packages}; link .lake/packages first (README)")
    os.makedirs(os.path.join(root, ".lake"))
    os.symlink(packages, os.path.join(root, ".lake", "packages"))
    os.symlink(os.path.realpath(os.path.join(ROOT, ".aeneas")), os.path.join(root, ".aeneas"))
    path = os.path.join(work, "syn-check", SRC)
    text = open(path).read()
    assert text.count(old) == 1, f"{name}: pattern not found once"
    open(path, "w").write(text.replace(old, new))
    lean = os.path.join(root, SRC_DIR)
    judge = os.path.join(work, "syn-check", "judge")
    shutil.rmtree(os.path.join(judge, "target"), ignore_errors=True)
    # The copied judge has no workspace above it, and its manifest inherits the lints of one.
    with open(os.path.join(judge, "Cargo.toml"), "a") as f:
        f.write("\n[workspace]\n\n[workspace.lints]\n")
    ex = subprocess.run(["bash", "extract.sh"], cwd=lean, capture_output=True, text=True)
    if ex.returncode != 0:
        return f"EXTRACT-FAILED\n{ex.stdout[-2000:]}"
    shutil.copy(os.path.join(lean, ".extract", "Judge.lean"), os.path.join(lean, "SynCheck", "Judge.lean"))
    env = dict(os.environ, LEAN_NUM_THREADS=os.environ.get("LEAN_NUM_THREADS", "4"))
    b = subprocess.run(["lake", "build", "SynCheck"], cwd=root, env=env, capture_output=True, text=True)
    out = b.stdout + b.stderr
    errors = [l for l in out.splitlines() if l.startswith(f"error: {SRC_DIR}/SynCheck/")]
    shutil.rmtree(work, ignore_errors=True)
    if b.returncode == 0:
        return "SURVIVED"
    if not errors:
        return "BUILD-FAILED (no proof error; the build itself broke)\n" + out[-500:]
    return "KILLED " + errors[0]


if __name__ == "__main__":
    build = os.path.join(ROOT, "scripts", "build.sh")
    if subprocess.run([build, "holds-lock"]).returncode != 0:
        os.execv(build, [build, "run", sys.executable, os.path.abspath(__file__), *sys.argv[1:]])
    for name in sys.argv[1:] or list(MUTANTS):
        old, new = MUTANTS[name]
        print(f"{name}: {run(name, old, new)}", flush=True)
