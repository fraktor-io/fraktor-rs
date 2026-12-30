import Aeneas
/-
How one name is resolved, translated from the Quint contract
`crates/actor/kernel/specs/interface/dns_resolution_contract.qnt`, which cites Pekko v2.0.0 at each
declaration. The lines below are those of `io/dns/internal/AsyncDnsResolver.scala`. The number of the
search domains and of the servers has no bound here.
-/

namespace DnsResolution.Spec

/-- A name that is asked for: the given one, or that name with a search domain (`:351`). -/
inductive Name where
  | given
  | withDomain (place : Nat)

/-- `namesToResolve`: the names in their order (`:350-364`). -/
def names (dots : Nat) (ndots : Int) (domains : Nat) : List Name :=
  let listed := (List.range domains).map Name.withDomain
  if (dots : Int) ≥ ndots then Name.given :: listed else listed ++ [Name.given]

/-- `Flight`: the places of the name and of the server that are asked, or how the resolution ended. -/
inductive Progress where
  | asking (place server : Nat)
  | resolved
  | failed

/-- `afterAnswer`: an empty answer goes on to the next name on the same server, and every other answer
ends the resolution (`:382-388`). -/
def afterAnswer (names : Nat) (isEmpty : Bool) : Progress → Progress
  | .asking place server =>
    if isEmpty ∧ place + 1 < names then .asking (place + 1) server else .resolved
  | .resolved => .resolved
  | .failed => .failed

/-- `afterFailure`: the next server is asked for the first name again (`:398-401`). -/
def afterFailure (servers : Nat) : Progress → Progress
  | .asking _ server => if server + 1 < servers then .asking 0 (server + 1) else .failed
  | .resolved => .resolved
  | .failed => .failed

/-- `Reply`: what is known of one of the two questions of an attempt (`:439-452`). -/
inductive Reply where
  | notAsked
  | pending
  | answered
  | failed

/-- `isSettled`: a question that is not asked counts as answered without records (`:442`, `:446`). -/
def isSettled (reply : Reply) : Prop := reply = .notAsked ∨ reply = .answered

/-- `flatMap` of the first question over the second one (`:448-452`): the first one decides alone when it
fails, and the second one counts only after the first one has an answer. -/
def fails (first second : Reply) : Prop := first = .failed ∨ isSettled first ∧ second = .failed

/-- Both questions have their answers (`:448-452`). -/
def hasAnswers (first second : Reply) : Prop := isSettled first ∧ isSettled second

end DnsResolution.Spec
