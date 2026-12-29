-- SPDX-License-Identifier: Apache-2.0
import ConfigResolve.Funs

/-! The lookup rules of `crates/config/kernel/specs/interface/config_resolution_contract.qnt`,
`runObject`, `childReadsFinal`, `runList`, `elementsReadFinal`, `ownListLooksBack`, `lookBack`,
`selfRefReadsBelow`, `pathReadsFinal`, `pathKeepsLookBack`, `entryAddsItsElementOnce`, `entryKeepsBelow`,
`otherStacksKeepTheirLayers`, `ownStackIsReadOnce`, `copiedAppendAddsItsElementOnce`, `copiedAppendClosesNoCycle`,
`identityLayerChangesNothing`, `stackReadToItsEndAddsNothing` and `cycleHasAReference`
(HOCON.md:197-205,398-399,625-642,669-694,714-717,719-736,738-761,790-825,845-853).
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

/-- The first covering definition controls lookup. A substitution outside the current list or object
    cannot restrict what is inside, even when it supplied the list or the object itself. -/
def source (boundary : Std.Usize) (layers : List Layer) : Option Std.Usize :=
  ((layers.find? Layer.covers).filter fun l => l.reference && decide (boundary ≤ l.place)).map Layer.place

/-- The first substitution strictly below the requested object makes that object provisional, unless
    it stands outside the current list or object. -/
def nested (boundary : Std.Usize) (layers : List Layer) : Option Std.Usize :=
  (layers.find? fun l => l.contained && !l.covers && l.reference && decide (boundary ≤ l.place)).map
    Layer.place

/-- A cached entry is valid at all layers only when no covering field is under substitution. -/
def reusable (layers : List Layer) : Prop :=
  ∀ l ∈ layers, l.covers = true → l.reference = false

/-- One step on the way from the root of a document to a value, with the number of layers active there. -/
inductive Step where
  | reference (depth : Std.Usize)
  | object (depth : Std.Usize)
  | list

/-- The layers of a value begin where the last reference or object on the way to it stands. The
    innermost step is first. -/
def ownLayers : List Step → Std.Usize
  | [] => 0#usize
  | .reference depth :: _ => depth
  | .object depth :: _ => depth
  | .list :: way => ownLayers way

/-- A chain of references goes on through a reference. An object ends it (`a = {b = ${a}}`). A list
    keeps the layers of the value that it belongs to (`a = ${?a} [b]`), and no layer before them
    (`a = ${b}, b = [${a}]`). -/
def chainStart : List Step → Std.Usize
  | [] => 0#usize
  | .reference _ :: way => chainStart way
  | .object depth :: _ => depth
  | .list :: way => ownLayers way

/-- A field that is entered once more looks back as far as the last reference on the way did. -/
def reentryStart : List Step → Std.Usize
  | [] => 0#usize
  | .reference _ :: way => chainStart way
  | .object _ :: way => reentryStart way
  | .list :: way => reentryStart way

/-- Whether the walk along a path expression leaves the layer at `place` behind. `children` has the number of
    active layers at each child that the walk went on into, the innermost first. A layer that the walk added on the
    way to one of them belongs to another field than the one it reads there. The layers from before `start` are
    those of the field that is being evaluated. -/
def LeftBehind (start : Std.Usize) (children : List Std.Usize) (place : Std.Usize) : Prop :=
  start ≤ place ∧ ∃ depth ∈ children, place < depth

/-- Whether the innermost list or object around an entry is the value of the field whose layer is at `place`.
    `containers` has the number of active layers at each list or object on the way to the entry, the innermost first.
    `a = ${b}` adds the layer of `a` after the object around `a` was entered and before `b` is. -/
def ValueOf (containers : List Std.Usize) (place : Std.Usize) : Prop :=
  ∃ depth outer, containers = depth :: outer ∧ place < depth ∧ ∀ around ∈ outer, around ≤ place

/-- Whether a merge of the values in `layers` reads the one at `index`. `stack` is the place of the current layer of a
    merge stack, or `none` for a concatenation. The value that wins is first, and every value comes with the places of
    the layers whose self-reference its lookup has gone through.
    HOCON.md:197-205,398-399: a merge reads every value. HOCON.md:738-746: only the self-reference of the field itself
    has read what is below it already. -/
def IsRead (stack : Option Std.Usize) (layers : List (List Std.Usize)) (index : Nat) : Prop :=
  index < layers.length ∧ ∀ owners ∈ layers.take index, ∀ owner ∈ owners, stack ≠ some owner

/-- What a reader has of a reference to a field. The field may have no value (`none`). HOCON.md:625-642: an optional
    reference is left out then, and a required one is an error. -/
inductive Read (Value : Type) where
  | value (found : Value)
  | leftOut
  | fails

/-- Follow a reference to a field that has `value`. -/
def readReference {Value : Type} (isOptional : Bool) : Option Value → Read Value
  | some found => .value found
  | none => if isOptional then .leftOut else .fails

/-- What the field that a reader looks up has for that reader. A field without a value is left out. -/
def readField {Value : Type} : Option Value → Read Value
  | some found => .value found
  | none => .leftOut

/-- Whether a reference was followed after the visit at `place` began. `references` has the number of visits that had
    begun at each reference on the way, the innermost first. HOCON.md:669-694: only a reference leads from a field back
    to it. -/
def ReferenceSince (references : List Std.Usize) (place : Std.Usize) : Prop :=
  ∃ visits ∈ references, place < visits

/-- An active layer around a merge stack. `share` is what stands below it for the field of the stack. -/
structure OuterLayer (α : Type) where
  place : Std.Usize
  isAround : Bool
  looksBack : Bool
  share : List α

/-- All that stands below a reference in one evaluation: what its own field has, and then the shares of the layers
    around that field, the innermost first. HOCON.md:197-205: a merge reads every layer of the field.
    HOCON.md:738-746: a self-reference around the field has read the layers further out. -/
def wholeStack {α : Type} (below : List α) : List (OuterLayer α) → List α
  | [] => below
  | layer :: outer =>
    if layer.isAround then
      if layer.looksBack then below else wholeStack (below ++ layer.share) outer
    else wholeStack below outer

end fraktor_config_domain.Visibility
