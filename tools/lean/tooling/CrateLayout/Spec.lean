-- SPDX-License-Identifier: Apache-2.0
import CrateLayout.Types

/-! What `xtask crate-layout` promises about the crates below `crates/`, from
`tools/xtask/specs/boundary/crate_layout_boundary.qnt`. The rules are owner decisions, written down in
`docs/guides/porting-and-design.md`, section 6. The model joins words where this file joins bytes.

| Definition of the `.qnt` | Here |
|---|---|
| `isPlaced` | `Placed`: over every byte string, where the model has a list of paths |
| `endsInDomain` | `EndsInDomain` |
| `nameOfPath` | `nameOfPath` |
| `requiredName` | `requiredName` |
| `mayKeepRole` | `MayKeepRole` | -/

namespace CrateLayout.Spec
open Aeneas.Std crate_boundary_domain.crate_layout

/-- The bytes of a text in ASCII. -/
def ascii (text : String) : List U8 := text.toList.map fun c => ⟨BitVec.ofNat _ c.toNat⟩

/-- `path` is `crates/<group>/<role>`: two directories below `crates/`, neither of them empty. -/
structure Placed (path group role : List U8) : Prop where
  joined : path = ascii "crates/" ++ (group ++ (ascii "/" ++ role))
  group_nonempty : group ≠ []
  role_nonempty : role ≠ []
  group_is_one_directory : ∀ byte ∈ group, [byte] ≠ ascii "/"
  role_is_one_directory : ∀ byte ∈ role, [byte] ≠ ascii "/"

/-- `<something>-domain`, which the role `domain` itself is not. -/
def EndsInDomain (directory : List U8) : Prop := ∃ stem, directory = stem ++ ascii "-domain"

/-- A role or a group that ends in `-domain` is for the frozen crates only. -/
def MayKeepRole (frozen : List (List U8)) (path group role : List U8) : Prop :=
  path ∈ frozen ∨ (¬ EndsInDomain group ∧ ¬ EndsInDomain role)

/-- The package name of a crate without a row in the table of pinned names. -/
def nameOfPath (group role : List U8) : List U8 :=
  if role = ascii "bundle" then ascii "fraktor-" ++ group
  else ascii "fraktor-" ++ (group ++ (ascii "-" ++ role))

/-- The one name that a crate may have. -/
def requiredName (pinned : List (List U8 × List U8)) (path group role : List U8) : List U8 :=
  match pinned.find? (·.1 = path) with
  | some row => row.2
  | none => nameOfPath group role

/-- The name that a report of a wrong name shows. -/
def shown : expected_name.ExpectedName → List U8
  | .Pinned crate_name => crate_name.val
  | .Bundle group => ascii "fraktor-" ++ group.val
  | .Role group role => ascii "fraktor-" ++ (group.val ++ (ascii "-" ++ role.val))

/-- The bytes of the rows of a table. -/
def rowsOf (rows : Slice (alloc.vec.Vec U8)) : List (List U8) := rows.val.map (·.val)
def pinsOf (pinned : Slice pinned_name.PinnedName) : List (List U8 × List U8) :=
  pinned.val.map fun row => (row.path.val, row.«name».val)

end CrateLayout.Spec
