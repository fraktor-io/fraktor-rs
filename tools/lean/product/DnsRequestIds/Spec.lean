import Aeneas
/-
The ids of the DNS questions, translated from the Quint contract
`crates/actor/kernel/specs/interface/dns_request_ids_contract.qnt`, which cites Pekko v2.0.0 at each
declaration. The lines below are those of `io/dns/internal/AsyncDnsResolver.scala`. The contract has three
ids. Here every `Short` is one.
-/

namespace DnsRequestIds.Spec

/-- `MAX_DRAWS`: `1 << 16` (`:225`). -/
def maxDraws : Nat := 65536

/-- `activeRequestIds` (`:234`): the ids that are reserved. -/
abbrev Reserved := Int → Prop

/-- `Set.empty` (`:234`). -/
def none : Reserved := fun _ => False

/-- `activeRequestIds += id` (`:274`). -/
def withId (ids : Reserved) (id : Int) : Reserved := fun other => ids other ∨ other = id

/-- `activeRequestIds -= id` (`:241`, `:259`). -/
def withoutId (ids : Reserved) (id : Int) : Reserved := fun other => ids other ∧ other ≠ id

/-- What came of a question (`:240-256`). -/
inductive Outcome where
  | answered
  | duplicateId
  | failed
  | unexpected

/-- `withAnswer`, `withDuplicate`, `withFailure`: only the answer to a question frees its id
(`:240-256`). -/
def afterOutcome (ids : Reserved) (id : Int) : Outcome → Reserved
  | .answered => withoutId ids id
  | .duplicateId => ids
  | .failed => ids
  | .unexpected => ids

end DnsRequestIds.Spec
