-- SPDX-License-Identifier: Apache-2.0
import ConfigResolve.Funs

/-! The lookup rules of `crates/config/kernel/specs/interface/config_resolution_contract.qnt`,
`runObject`, `childReadsFinal`, `lookBack`, and `selfRefReadsBelow` (HOCON.md:669-694,790-825,845-853).
The innermost layer is first in these lists. A field covers the path if it is a prefix of the path.
The path contains the field if it is a prefix of the field. Both hold exactly at equality. -/

namespace fraktor_config_domain.Visibility

open Aeneas Aeneas.Std

/-- Facts about a layer relative to the path being read. -/
structure Layer where
  place : Std.Usize
  covers : Bool
  contained : Bool
  reference : Bool

/-- The first covering definition controls lookup. A substitution outside the current object
    cannot restrict its children, even when it supplied the object itself. -/
def source (boundary : Std.Usize) (layers : List Layer) : Option Std.Usize :=
  ((layers.find? Layer.covers).filter fun l => l.reference && decide (boundary ≤ l.place)).map Layer.place

/-- The first substitution strictly below the requested object makes that object provisional. -/
def nested (layers : List Layer) : Option Std.Usize :=
  (layers.find? fun l => l.contained && !l.covers && l.reference).map Layer.place

/-- A cached entry is valid at all layers only when no covering field is under substitution. -/
def reusable (layers : List Layer) : Prop :=
  ∀ l ∈ layers, l.covers = true → l.reference = false

end fraktor_config_domain.Visibility
