/-
Independent specification of mutable behavior actor-ownership checks
(`crates/actor-typed/domain/src/behavior/actor_ownership_verdict.rs`, Issue #3169),
translated from `crates/actor-typed/kernel/specs/interface/typed_stateful_behavior_contract.qnt`
(`shareAttempt`, `onlyOwnerCanRun`, `sharingPreservesOwnerTest`) and Apache Pekko v2.0.0.

- `actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/AbstractBehavior.scala:82-88,92,98`
  checks context identity on both message and signal delivery.
- `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorThreadSpec.scala:244-278`
  rejects the second actor when two actors share a mutable instance.
- `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:1557-1580`
  rejects the wrong context on delivery and PostStop.
-/

namespace TypedBehaviorOwnership.Spec

/-- Ownership verdict independent of the extracted Rust enum. -/
inductive Verdict where
  | BindOwner
  | AllowSameOwner
  | RejectForeignOwner
  deriving DecidableEq, Repr

/-- Pure ownership verdict over mathematical `Option Int × Bool × Int`. -/
def decideOwnership (bound : Option Int) (samePath : Bool) (incoming : Int) : Verdict :=
  match bound with
  | none => .BindOwner
  | some ownerIncarnation =>
    if samePath && decide (ownerIncarnation = incoming) then
      .AllowSameOwner
    else
      .RejectForeignOwner

/-- Pure owner-binding state transition after applying a verdict. -/
def nextBoundOwner (bound : Option Int) (incoming : Int) (verdict : Verdict) : Option Int :=
  match verdict with
  | .BindOwner => some incoming
  | .AllowSameOwner => bound
  | .RejectForeignOwner => bound

example : decideOwnership none false 7 = .BindOwner := by decide
example : decideOwnership (some 7) true 7 = .AllowSameOwner := by decide
example : decideOwnership (some 7) false 7 = .RejectForeignOwner := by decide
example : decideOwnership (some 7) true 8 = .RejectForeignOwner := by decide
example : decideOwnership (some 7) false 8 = .RejectForeignOwner := by decide

end TypedBehaviorOwnership.Spec
