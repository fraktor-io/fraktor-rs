import Aeneas
/-
The answer to a read of a number from a byte string, translated from the Quint contract
`crates/actor/kernel-domain/specs/interface/byte_string_reads_contract.qnt`, which cites Pekko v2.0.0
at each declaration. `answerOf` has the name of the contract and is `checkReadBounds`
(`util/ByteString.scala:2938-2942`). Lengths and offsets are natural numbers here, so the end of a
read never wraps around. A negative offset is no `usize`.
-/

namespace NumericRead.Spec

/-- What a read answers: the value whose first byte is at an index, or the error. -/
inductive Answer where
  | valueAt (first : Nat)
  | outOfBounds
  deriving DecidableEq

/-- `checkReadBounds` throws exactly when the end of the read passes the length. -/
def answerOf (length offset size : Nat) : Answer :=
  if offset + size > length then .outOfBounds else .valueAt offset

/-- The invariant `valueOnlyInside`: a value starts at the offset and ends inside. -/
def valueOnlyInside (length offset size : Nat) (answer : Answer) : Prop :=
  ∀ first, answer = .valueAt first → first = offset ∧ first + size ≤ length

/-- The invariant `errorOnlyPastTheEnd`: an error means that the read passes the end. -/
def errorOnlyPastTheEnd (length offset size : Nat) (answer : Answer) : Prop :=
  answer = .outOfBounds → length < offset + size

end NumericRead.Spec
