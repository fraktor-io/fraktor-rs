-- SPDX-License-Identifier: Apache-2.0
import LeanOmega.Types

/-! What `xtask lean-omega` promises about one file (#199, #2164). One verdict has no state that
changes, so no `.qnt` models it. The statements come from the rule on `tools/lean/**/*.lean` in
`AGENTS.md`: no new occurrence is allowed, and `scripts/lean-omega-baseline.json` caps the existing
ones per file.

Finding the occurrences in the text, reading the baseline and printing the faults are not extracted.
`tools/xtask/xtask/src/lean_omega_test.rs` tests them. -/

namespace LeanOmega.Spec
open Aeneas.Std check_domain.lean_omega

/-- How many occurrences the baseline allows a file. It allows none to a file without an entry. -/
def allowance : Option Usize → Nat
  | none => 0
  | some limit => limit.val

/-- The occurrence at `position`, counted from 0, is new: the ones before it use up the allowance. -/
def IsNew (count : Nat) (limit : Option Usize) (position : Nat) : Prop :=
  position < count ∧ allowance limit ≤ position

/-- The occurrences of a file that remain as faults under a verdict. -/
def faults {α : Type} (occurrences : List α) : LimitVerdict → List α
  | .Within => []
  | .Exceeded allowed => occurrences.drop allowed.val

end LeanOmega.Spec
