-- SPDX-License-Identifier: Apache-2.0
import Aeneas

/-! `crates/actor-testkit/bundle/specs/interface/message_match_contract.qnt`,
`anyOf`, `unmatched`, `allOf` and `invariant`. Apache Pekko v2.0.0,
`testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:599-604,648-665`.
Use an arbitrary comparison between message and candidate types. No equivalence
laws or equal batch lengths are required for the membership decisions. -/

namespace MessageMatch.Spec

variable {M E : Type}

/-- The received value has a witness among the candidates. -/
def AnyOf (eq : M → E → Bool) (m : M) (xs : List E) : Prop :=
  ∃ e ∈ xs, eq m e = true

/-- Every value on either side has a witness on the other side. -/
def AllOf (eq : M → E → Bool) (xs : List E) (ys : List M) : Prop :=
  (∀ e ∈ xs, ∃ m ∈ ys, eq m e = true) ∧ (∀ m ∈ ys, AnyOf eq m xs)

/-- Positions of the entries without witnesses, in the order of the input. -/
def unmatched {α : Type} (p : α → Bool) (start : Nat) (xs : List α) : List Nat :=
  (xs.zipIdx start).filterMap fun (x, i) => if p x then none else some i

end MessageMatch.Spec
