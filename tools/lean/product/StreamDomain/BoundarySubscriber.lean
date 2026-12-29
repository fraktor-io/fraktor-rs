import StreamDomain.Funs

/-
Which subscriber of a publisher is accepted when the materializer may have shut down, proved for every
subscriber and both states of the materializer.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `island_subscribes_whatever_the_materializer_does` | `crates/stream/kernel/specs/interface/materializer_shutdown_race_contract.qnt` | `started`, `everyStartedIslandSubscribed` |
| `direct_subscriber_is_refused_iff_shut_down` | `crates/stream/kernel/specs/impl/traversal_subscription_rollback_impl.qnt` | `lateSubscribe` (`mustReject`) |
| `subscription_behind_the_shutdown_has_an_island` | `crates/stream/kernel/specs/impl/traversal_subscription_rollback_impl.qnt` | `shutdownLeavesNothingRetained` |
-/

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev BoundarySubscriber := boundary.boundary_subscriber.BoundarySubscriber

/- Informal: `preStart` subscribes and does not ask whether the materializer has shut down
(`ActorGraphInterpreter.scala:182`). -/
theorem island_subscribes_whatever_the_materializer_does (shutDown : Bool) :
    boundary.boundary_subscriber.BoundarySubscriber.may_subscribe .Island shutDown = ok true := rfl

/- Informal: a subscriber without an island is refused exactly when the materializer has shut down, which is
`mustReject` of the spec for a traversal that was not aborted. -/
theorem direct_subscriber_is_refused_iff_shut_down (shutDown : Bool) :
    boundary.boundary_subscriber.BoundarySubscriber.may_subscribe .Direct shutDown = ok false ↔
      shutDown = true := by
  cases shutDown <;> simp [boundary.boundary_subscriber.BoundarySubscriber.may_subscribe]

/- Informal: behind the shutdown only the stop of an island still ends a subscription
(`ActorGraphInterpreter.scala:1063-1081`), so a subscription that takes place then belongs to an island. -/
theorem subscription_behind_the_shutdown_has_an_island (subscriber : BoundarySubscriber) :
    boundary.boundary_subscriber.BoundarySubscriber.may_subscribe subscriber true = ok true ↔
      subscriber = .Island := by
  cases subscriber <;> simp [boundary.boundary_subscriber.BoundarySubscriber.may_subscribe]

end StreamDomain.Proofs
