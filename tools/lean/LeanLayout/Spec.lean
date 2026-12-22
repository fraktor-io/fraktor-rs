-- SPDX-License-Identifier: Apache-2.0
import LeanLayout.Types

/-! What `xtask lean-layout` promises, from `tools/xtask/specs/lean_layout.qnt` (#2224). -/

namespace LeanLayout.Spec
open Aeneas.Std check_domain.lean_layout

/-- The fact of `g` in `gs`. -/
def has (gs : Groups) : Group → Bool
  | .Product => gs.product
  | .Tooling => gs.tooling
  | .Examples => gs.examples

/-- `gs` holds for `g` and for no other group. -/
def isOnly (gs : Groups) (g : Group) : Prop := ∀ h, has gs h = true ↔ h = g

def isEmpty (gs : Groups) : Prop := ∀ h, has gs h = false

/-- The Rust paths name the group alone, or there are none and the target declares it. -/
def belongsTo (rust : Groups) (declared : Declared) (g : Group) : Prop :=
  (isOnly rust g ∧ declared = .Absent) ∨ (isEmpty rust ∧ declared = .Known g)

/-- A file has one owner, or it is the listed root of a library that has no target. -/
def accountedFor (owners : Nat) (libraryRoot listed : Bool) : Prop :=
  owners = 1 ∨ (owners = 0 ∧ libraryRoot = true ∧ listed = true)

end LeanLayout.Spec
