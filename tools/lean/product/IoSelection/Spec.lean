/-
The places and the channels of a selection handler, translated from the Quint contract
`crates/actor/kernel/specs/interface/io_selection_contract.qnt`, which cites Pekko v2.0.0 at each
declaration. A definition has the name it has there. Counts are natural numbers here, so none wraps
around.

Pekko has an object for each registration. The host here is a port that names a registration by a slot, a
generation and a request, so `Told` and `Slot` say what a name means.
-/

namespace IoSelection.Spec

/-- What a handler does with a command (`io/SelectionHandler.scala:367-385`). -/
inductive Answer where
  | start
  | retry (retriesLeft : Nat)
  | refuse

/-- `hasPlace` (`io/SelectionHandler.scala:369`). No limit is `-1` there. -/
def HasPlace (limit : Option Nat) (workers : Nat) : Prop :=
  ∀ most, limit = some most → workers < most

/-- `withCommand`: the answer to a command (`io/SelectionHandler.scala:367-385`). -/
def Answers (limit : Option Nat) (workers retriesLeft : Nat) (answer : Answer) : Prop :=
  (HasPlace limit workers → answer = .start) ∧
  (¬ HasPlace limit workers → retriesLeft ≥ 1 → answer = .retry (retriesLeft - 1)) ∧
  (¬ HasPlace limit workers → retriesLeft = 0 → answer = .refuse)

/-- `capacityIsKept`. -/
def CapacityIsKept (limit : Option Nat) (workers : Nat) : Prop :=
  ∀ most, limit = some most → workers ≤ most

/-- `Phase`, for the channel that has a slot (`io/SelectionHandler.scala:255-267`). -/
inductive Phase where
  | vacant
  | open
  | closing

/-- `Wait`: `enabled`, with the number of the request that is enabled and of the one that was told last. -/
structure Wait where
  enabled : Bool
  latest : Nat
  told : Nat

/-- `toldOncePerEnable`: an enabled interest has one more telling to come, and never more tellings than
requests (`io/SelectionHandler.scala:170-179`). -/
def ToldOncePerEnable (w : Wait) : Prop := w.told ≤ w.latest ∧ (w.enabled = true → w.told < w.latest)

/-- A readiness is told when its request was made and no later one was told. -/
def Tells (w : Wait) (op : Nat) : Prop := w.told < op ∧ op ≤ w.latest

/-- `toldWait`: the request that was enabled last ends the enabling, and an earlier one does not
(`io/SelectionHandler.scala:172`). -/
def toldWait (w : Wait) (op : Nat) : Wait :=
  { w with enabled := w.enabled && !decide (op = w.latest), told := op }

end IoSelection.Spec
