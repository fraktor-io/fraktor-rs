-- SPDX-License-Identifier: Apache-2.0
import LeanTargets.Types

/-! What `xtask lean-targets` promises (#2142, #2426, #2164). No verdict has a state that changes, so
no `.qnt` models them. The statements come from `docs/guides/lean-aeneas.md` §1 (one file in
`tools/lean/targets/` for each target, and no target in `lakefile.lean`),
`docs/design/formal-verification-mandatory-gate.md` (`Lean Verify Gate` reports on every pull request
and merge group), and rows 9, RT-6 and RT-8 of `docs/verification/threat-model.md` (no undeclared
import, no step removed from the workflow).

Reading the files, finding libraries and imports in the text, and printing the faults are not
extracted. `tools/xtask/check-domain/tests/lean_targets.rs` and
`tools/xtask/xtask/src/lean_targets_test.rs` test them. -/

namespace LeanTargets.Spec
open Aeneas.Std check_domain.lean_targets

/-- The value of a list in a target file. -/
def listOf (file : Registration) : ListKey → ListState
  | .RustPaths => file.rust_paths
  | .LeanPaths => file.lean_paths
  | .DependsOn => file.depends_on
  | .Roots => file.roots

/-- Every target names its paths. Its dependencies and its roots have a default. -/
def IsRequired (key : ListKey) : Prop := key = .RustPaths ∨ key = .LeanPaths

/-- The value can stand for a list of names. A target without any root has no module to prove. -/
def CanBeRead (key : ListKey) (state : ListState) : Prop :=
  state = .Filled ∨ (state = .Empty ∧ key ≠ .Roots) ∨ (state = .Absent ∧ ¬ IsRequired key)

/-- The file declares a target: it has only known keys, and each of them can be read. -/
def DeclaresTarget (file : Registration) : Prop :=
  file.unknown_keys = false ∧ (∀ key, CanBeRead key (listOf file key)) ∧ file.scalars_readable = true

/-- A path that may be a glob selects files by name, so it may match none. -/
def MayBePattern (role : PathRole) : Prop := role = .RustPath ∨ role = .LeanPath

/-- The roles whose path exists in a sound tree: all but the manifest that the target files replace. -/
def IsExpected (role : PathRole) : Prop := role ≠ .RetiredManifest

/-- The value leaves nothing to look up, and no other rule needs a path here. -/
def IsExcused (role : PathRole) (state : PathState) : Prop :=
  (role = .AxiomsFile ∧ state = .Unset) ∨ (role = .CrateDir ∧ (state = .Unset ∨ state = .NotText)) ∨
    (MayBePattern role ∧ state = .Pattern)

/-- Everything that the check looks at in an `extract` entry. -/
def partsOf (keys : List Bool) (files : Usize) : List ExtractPart :=
  .Entry :: .GeneratedFiles files :: keys.map .RequiredKey

/-- `owner` has the longest prefix of the module that is a root of some target. `owners` has the
target of each prefix, the shortest first. -/
def IsLongestOwner (owners : List (Option Usize)) (owner : Usize) : Prop :=
  ∃ position : Nat, owners[position]? = some (some owner) ∧
    ∀ longer, position < longer → ∀ other, owners[longer]? ≠ some (some other)

/-- Every pull request and merge group gets a result of `Lean Verify Gate`, which stands for the
selection of the targets, the isolation check, and the four steps that extract and prove. -/
def IsGuarded (workflow : Workflow) : Prop :=
  workflow.pull_request = .EveryPath ∧ workflow.merge_group = true ∧
    workflow.start_variables = { child_selection := false, bits := false, ledger := false } ∧
    workflow.changes = some { selects_targets := true, checks_isolation := true } ∧
    workflow.verify =
      some { extract := true, diff := true, sync_generated := true, verify_proofs := true } ∧
    workflow.gate =
      some { has_required_name := true, needs_changes := true, needs_verify := true, runs_always := true }

end LeanTargets.Spec
