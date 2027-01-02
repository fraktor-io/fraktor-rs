-- SPDX-License-Identifier: Apache-2.0
import LeanKernelTargets.Types

/-! What `xtask lean-kernel-targets` promises (#3844, #2164). It compares two commits and keeps no
state, so no `.qnt` models it. The statements come from "Domain object placement" in
`docs/guides/porting-and-design.md` §6 and from `docs/guides/lean-aeneas.md` §1: the pure Rust of
every crate group is in `crates/<group>/domain`, no new target takes its Rust from
`crates/*/kernel`, an exception has a reason that a reviewer judges, and the targets that still have
to move only become fewer.

Splitting a path, reading the arguments of Cargo, pairing the renamed files, and the messages are not
extracted. `tools/xtask/check-domain/tests/lean_kernel_targets.rs` and
`tools/xtask/xtask/src/lean_kernel_targets_test.rs` test them. -/

namespace LeanKernelTargets.Spec
open Aeneas.Std check_domain.lean_kernel_targets

/-- `crates/<group>/kernel` starts at `start`, whatever the name of the group is. -/
def IsKernelCrate (parts : List PathPart) (start : Nat) : Prop :=
  parts[start]? = some .Crates ∧ parts[start + 2]? = some .Kernel

def IsFirstKernelCrate (parts : List PathPart) (start : Nat) : Prop :=
  IsKernelCrate parts start ∧ ∀ earlier < start, ¬ IsKernelCrate parts earlier

/-- What the baseline of the base commit says of a source. `none` is a base without a baseline. -/
def atBase {Source : Type} [DecidableEq Source] (base : Option (Finset Source)) (source : Source) :
    AtBase :=
  match base with
  | none => .NoBaseline
  | some rows => if source ∈ rows then .Listed else .Unlisted

/-- The file of a source that left the debt of the same target is now the one of `source`. `movedTo`
gives the new path of an old one, so one old path stands for one new path at most. -/
def IsRenamed {Target Path : Type} (base debt : Finset (Target × Path))
    (movedTo : Path → Option Path) (source : Target × Path) : Prop :=
  ∃ old, movedTo old = some source.2 ∧ (source.1, old) ∈ base ∧ (source.1, old) ∉ debt

/-- The path had a file, and nothing is there any more. -/
def HasLeft (path : History) : Prop := path.base = .File ∧ path.tree = .Absent

/-- The path has a file where the base had nothing. -/
def HasCome (path : History) : Prop := path.base = .Absent ∧ path.tree = .File

/-- Whether a row meets what the baseline asks of one of its parts. -/
def meets (row : Row) : RowFault → Bool
  | .Keys => row.exact_keys
  | .Target => row.names_target
  | .Reason => row.states_reason
  | .Issue => row.names_issue
  | .Sources => row.readable_sources

end LeanKernelTargets.Spec
