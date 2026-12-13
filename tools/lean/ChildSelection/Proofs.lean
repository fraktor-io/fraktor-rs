import HeavyQueueGuard
import ChildSelection.Generated

/-! Properties of the selection value objects in
`crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/`: `ActorUid`, `UidSelector`, `ParentCell` and
`SingleChild` (item 2276, after #1503 and #1434).

The proofs say that `SingleChild::pick` and `SingleChild::pick_from`, as Charon and Aeneas
translate them, pick the same child as Pekko v2.0.0, written below from the original in raw
`Int` terms (`I32` here, as fraktor stores the uid):

* `Children.getSingleChild` (`actor/dungeon/Children.scala` L230-243): the cell child with the
  name when the requested uid is undefined (zero) or equals the child's, otherwise the function
  reference with the name under the same rule (`getFunctionRefOrNobody`, L73-79), otherwise
  nobody. An element without `#` takes the shortcut of L231-236, which asks for no uid.
* `ActorSelection.deliverSelection` (`actor/ActorSelection.scala` L231): a step asks the cell of
  the step's parent. A terminated cell has no children (`TerminatedChildrenContainer`) and no
  function references (`Children.stopFunctionRefs`), so a step from it reaches nobody.

Informal argument: `pick` matches on the cell child, then on the function reference, and every
branch asks `admits`, which is the original's `uid == undefinedUid || uid == child.uid`; so a case
split on the two options and on `admits` lines each branch up with a branch of the original.
`pick_from` asks `sees_children` first, which is `true` exactly for a current parent.

Out of scope: how `ActorTree::get_single_child` turns tree entries into the uids it passes and
the picked case back into an entry, what `is_current` decides (the tree's record of the
incarnation at a path), and the parsing of `name#uid` (`split_name_and_uid`). -/

namespace ChildSelection.Spec

open Aeneas.Std

/-- The child a step reaches in the original. -/
inductive Out | cell | fref | nobody
  deriving DecidableEq, Repr

/-- `Children.getFunctionRefOrNobody` (Children.scala L73-79). -/
def functionRefOrNobody (fref : Option I32) (uid : I32) : Out :=
  match fref with
  | none => .nobody
  | some f => if uid = 0#i32 ∨ uid = f then .fref else .nobody

/-- `Children.getSingleChild` (Children.scala L230-243). `hasHash` is `name.indexOf('#') != -1`
and `uid` what `ActorCell.splitNameAndUid` parsed after `#`. -/
def getSingleChild (hasHash : Bool) (uid : I32) (cell fref : Option I32) : Out :=
  if hasHash then
    match cell with
    | some c => if uid = 0#i32 ∨ uid = c then .cell else functionRefOrNobody fref uid
    | none => functionRefOrNobody fref uid
  else
    match cell with
    | some _ => .cell
    | none => functionRefOrNobody fref 0#i32

/-- One child step of `deliverSelection` (ActorSelection.scala L231), from a parent cell that is
`live` or terminated. -/
def childStep (live : Bool) (hasHash : Bool) (uid : I32) (cell fref : Option I32) : Out :=
  if live then getSingleChild hasHash uid cell fref else getSingleChild hasHash uid none none

/-- `a#0` reaches what `a` reaches (L231-243: zero is the undefined uid). -/
theorem hash_zero_is_any (cell fref : Option I32) :
    getSingleChild true 0#i32 cell fref = getSingleChild false 0#i32 cell fref := by
  cases cell <;> cases fref <;> simp [getSingleChild, functionRefOrNobody]

/-! Pekko's outcomes on a few cases, as a check on the specification itself. -/
example : getSingleChild true 9#i32 (some 7#i32) none = .nobody := by decide
example : getSingleChild true 9#i32 (some 7#i32) (some 9#i32) = .fref := by decide
example : getSingleChild true 7#i32 (some 7#i32) (some 9#i32) = .cell := by decide
example : getSingleChild false 0#i32 none (some 9#i32) = .fref := by decide
example : childStep false false 0#i32 (some 7#i32) (some 9#i32) = .nobody := by decide

end ChildSelection.Spec

namespace ChildSelection.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel ChildSelection.Spec
open kernel.actor.actor_ref.actor_uid kernel.actor.actor_ref.uid_selector
  kernel.actor.actor_ref.parent_cell kernel.actor.actor_ref.single_child

/-- The Rust outcome of an original outcome. -/
def toRust : Out → SingleChild
  | .cell => .Cell
  | .fref => .FunctionRef
  | .nobody => .Nobody

/-- Whether a parent cell is the current incarnation. -/
def isCurrent : ParentCell → Bool
  | .Current => true
  | .Terminated => false

/-- The raw uid of an optional child. -/
def raw (o : Option ActorUid) : Option I32 := o.map (·.value)

/-! Leaf lemmas: each generated function as a pure value. -/

theorem get_eq (a : ActorUid) : ActorUid.get a = ok a.value := rfl

theorem admits_eq (s : UidSelector) (a : ActorUid) :
    UidSelector.admits s a = ok (decide (s.raw = 0#i32 ∨ s.raw = a.value)) := by
  unfold UidSelector.admits
  split <;> simp [get_eq] <;> agrind

theorem from_raw_eq (u : I32) : UidSelector.from_raw u = ok ⟨u⟩ := rfl

theorem any_eq : UidSelector.ANY = ⟨0#i32⟩ := by
  unfold UidSelector.ANY
  rfl

theorem from_current_eq (b : Bool) :
    ParentCell.from_current b = ok (if b then .Current else .Terminated) := by
  unfold ParentCell.from_current
  cases b <;> rfl

theorem sees_children_eq (p : ParentCell) :
    ParentCell.sees_children p = ok (isCurrent p) := by
  unfold ParentCell.sees_children
  cases p <;> rfl

/-! Main theorems. -/

/-- `pick` never fails and picks the original's child for an element with `#`. -/
theorem pick_eq (cell fref : Option ActorUid) (u : I32) :
    SingleChild.pick cell fref ⟨u⟩ = ok (toRust (getSingleChild true u (raw cell) (raw fref))) := by
  unfold SingleChild.pick
  cases cell <;> cases fref <;> simp [admits_eq, getSingleChild, functionRefOrNobody, raw] <;>
    (repeat' split) <;> simp [toRust, *]

/-- With `ANY`, `pick` takes the original's shortcut for an element without `#`. -/
theorem pick_any_eq (cell fref : Option ActorUid) :
    SingleChild.pick cell fref UidSelector.ANY =
      ok (toRust (getSingleChild false 0#i32 (raw cell) (raw fref))) := by
  rw [any_eq, pick_eq, hash_zero_is_any]

/-- `pick_from` is one child step of the original from a current or a terminated parent. -/
theorem pick_from_eq (p : ParentCell) (cell fref : Option ActorUid) (u : I32) :
    SingleChild.pick_from p cell fref ⟨u⟩ =
      ok (toRust (childStep (isCurrent p) true u (raw cell) (raw fref))) := by
  unfold SingleChild.pick_from
  cases p <;> simp [sees_children_eq, isCurrent, pick_eq, childStep, getSingleChild, functionRefOrNobody, toRust]

/-- A parent classified from `is_current` sees its children exactly when it is current. -/
theorem from_current_sees (b : Bool) :
    (do let p ← ParentCell.from_current b; ParentCell.sees_children p) = ok b := by
  cases b <;> simp [from_current_eq, sees_children_eq, isCurrent]

/-! The rules #1503 and #1434 broke, as corollaries. -/

/-- A defined uid that differs from the only child's reaches nobody (#1503's shape). -/
theorem other_uid_reaches_nobody (c : ActorUid) (u : I32) (hu : u ≠ 0#i32) (hc : u ≠ c.value) :
    SingleChild.pick (some c) none ⟨u⟩ = ok .Nobody := by
  rw [pick_eq]
  simp [getSingleChild, functionRefOrNobody, raw, toRust, hu, hc]

/-- A step from a terminated parent reaches nobody, whatever lives at its path (#1434's shape). -/
theorem terminated_reaches_nobody (cell fref : Option ActorUid) (s : UidSelector) :
    SingleChild.pick_from .Terminated cell fref s = ok .Nobody := by
  unfold SingleChild.pick_from
  simp [sees_children_eq, isCurrent]

/-- A defined uid reaches at most one of two incarnations with the same name. -/
theorem one_incarnation (c1 c2 : ActorUid) (u : I32) (hu : u ≠ 0#i32) (hne : c1.value ≠ c2.value) :
    ¬ (SingleChild.pick (some c1) none ⟨u⟩ = ok .Cell ∧ SingleChild.pick (some c2) none ⟨u⟩ = ok .Cell) := by
  rw [pick_eq, pick_eq]
  by_cases h1 : u = c1.value
  · have h2 : u ≠ c2.value := fun h => hne (h1.symm.trans h)
    simp [getSingleChild, functionRefOrNobody, raw, toRust, hu, h2]
  · simp [getSingleChild, functionRefOrNobody, raw, toRust, hu, h1]

/-! The translated Rust on a few cases, computed from the generated `pick` and the leaf lemma
alone, so a failure here tells a wrong rule from a stale proof script. -/

example : SingleChild.pick (some ⟨7#i32⟩) none ⟨9#i32⟩ = ok .Nobody := by
  unfold SingleChild.pick; simp [admits_eq]

example : SingleChild.pick (some ⟨7#i32⟩) (some ⟨9#i32⟩) ⟨9#i32⟩ = ok .FunctionRef := by
  unfold SingleChild.pick; simp [admits_eq]

example : SingleChild.pick (some ⟨7#i32⟩) none ⟨0#i32⟩ = ok .Cell := by
  unfold SingleChild.pick; simp [admits_eq]

example : SingleChild.pick_from .Terminated (some ⟨7#i32⟩) none ⟨0#i32⟩ = ok .Nobody := by
  unfold SingleChild.pick_from; simp [sees_children_eq, isCurrent]

end ChildSelection.Proofs
