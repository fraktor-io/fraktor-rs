// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// Traversal subscription tracking and rollback across `PendingSubscriptions`, `RetainedPublisher`,
// `VirtualPublisher`, `MaterializedTraversal::run`, and `StreamMaterializer::run_islands`.
//
// | spec | Rust |
// |---|---|
// | `lifecycle` | `PendingSubscriptions` state (`Pending` -> `Committed` or `Failed`) |
// | `unrelated` | unrelated running `Source::from_publisher` stream on the same `StreamMaterializer` |
// | `directSub` | direct `Source::from_publisher` -> `Sink::from_subscriber` wire in this traversal |
// | `virtualSub` | `Source::from_publisher` -> `Sink::as_publisher(false)` wire and its late subscriber |
// | `retainedCount` | `StreamMaterializer::retained_count()` |
// | `materializeCommit` | `RunnableGraph::run(&mat)` succeeding and calling `PendingSubscriptions::commit()` |
// | `materializeFailAttachment` | trailing refusing attachment failing in `connect_boundaries` -> `subscriptions.abort(&err)` |
// | `materializeFailIsland` | missing dispatcher failing in `StreamMaterializer::run_islands` -> `run.subscriptions.abort(&err)` |
// | `lateSubscribe` | `VirtualPublisher::subscribe(late_sub)` after commit, abort, or shutdown |
// | `shutdownMaterializer` | `StreamMaterializer::shutdown()` |
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:447-448, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:486-596, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:829-875, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:899-921, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:931-963, stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:88-109, stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:473-536
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/ActorMaterializerSpec.scala:114-134
// Differences: fraktor tracks direct traversal subscriptions in PendingSubscriptions and RetainedPublisher until all islands start so attachment or island startup failure cancels only this traversal's subscriptions, releases retention, rejects late virtual-publisher subscribers, and preserves unrelated streams.
module traversal_subscription_rollback_impl {
  import traversal_subscription_rollback_rules as contract from "../boundary/traversal_subscription_rollback_boundary"

  // fraktor-added: lifecycle phase of the traversal's `PendingSubscriptions`.
  type Lifecycle = Planned | Committed | Aborted

  // fraktor-added: observed status of each subscription boundary.
  type SubStatus = SubAbsent | SubAwaitingLate | SubActive | SubCancelled | SubRejected

  // fraktor-added: complete observable state and boundary contract record.
  type State = {
    lifecycle: Lifecycle,
    hasDirect: bool,
    hasVirtual: bool,
    unrelated: SubStatus,
    directSub: SubStatus,
    virtualSub: SubStatus,
    retainedCount: int,
    materializerShut: bool,
    seen: contract::Contract,
  }

  // fraktor-added: action recorded in traces for quint-connect replay.
  type Action =
    | Init
    | StartUnrelated
    | AddDirect
    | AddVirtual
    | MaterializeCommit
    | MaterializeFailAttachment
    | MaterializeFailIsland
    | LateSubscribe
    | ShutdownMaterializer

  // fraktor-added: single state record variable.
  var state: State

  // fraktor-added: last action taken, read by the replay driver.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:486-596
  pure val initial: State = {
    lifecycle: Planned,
    hasDirect: false,
    hasVirtual: false,
    unrelated: SubAbsent,
    directSub: SubAbsent,
    virtualSub: SubAbsent,
    retainedCount: 0,
    materializerShut: false,
    seen: contract::initial,
  }

  // fraktor-added: counts whether a single subscription currently holds a retention entry.
  pure def activeWeight(sub: SubStatus): int = if (sub == SubActive) 1 else 0

  // fraktor-added: total retained entries expected in `StreamMaterializer`.
  pure def expectedRetained(s: State): int =
    activeWeight(s.unrelated) + activeWeight(s.directSub) + activeWeight(s.virtualSub)

  // fraktor-added: compare the observed result with the plan, including the unrelated stream.
  pure def observe(before: State, after: State): State = {
    val exact = after.retainedCount == expectedRetained(after)
    val isolated = after.unrelated == before.unrelated
    val seen =
      if (before.lifecycle != Planned)
        contract::recordLateSubscribe(before.seen, before.lifecycle == Aborted or before.materializerShut,
          after.virtualSub == SubActive, exact, isolated)
      else if (after.lifecycle == Committed)
        contract::recordCommit(before.seen, before.hasDirect, after.directSub == SubActive, exact, isolated)
      else
        contract::recordAbort(before.seen, before.hasDirect, after.directSub == SubCancelled, exact, isolated)
    { ...after, seen: seen }
  }

  // fraktor-added: transitions a subscription that is active to cancelled on materializer shutdown.
  pure def cancelIfActive(sub: SubStatus): SubStatus =
    if (sub == SubActive) SubCancelled else sub

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:583-594
  pure def committedState(s: State): State = {
    val nextDirect = if (s.hasDirect) SubActive else SubAbsent
    val nextVirtual = if (s.hasVirtual) SubAwaitingLate else SubAbsent
    val nextRetained = s.retainedCount + (if (s.hasDirect) 1 else 0)
    {
      ...s,
      lifecycle: Committed,
      directSub: nextDirect,
      virtualSub: nextVirtual,
      retainedCount: nextRetained,
    }
  }

  // fraktor-added: rollback state when a later attachment or island startup fails.
  pure def abortedState(s: State): State = {
    val nextDirect = if (s.hasDirect) SubCancelled else SubAbsent
    val nextVirtual = if (s.hasVirtual) SubAwaitingLate else SubAbsent
    {
      ...s,
      lifecycle: Aborted,
      directSub: nextDirect,
      virtualSub: nextVirtual,
      retainedCount: activeWeight(s.unrelated),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:499-516
  pure def lateSubscribedState(s: State): State = {
    val mustReject = s.lifecycle == Aborted or s.materializerShut
    val nextVirtual = if (mustReject) SubRejected else SubActive
    val nextRetained = if (mustReject) s.retainedCount else s.retainedCount + 1
    {
      ...s,
      virtualSub: nextVirtual,
      retainedCount: nextRetained,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:447-448
  pure def shutDownState(s: State): State = {
    ...s,
    unrelated: cancelIfActive(s.unrelated),
    directSub: cancelIfActive(s.directSub),
    virtualSub: cancelIfActive(s.virtualSub),
    retainedCount: 0,
    materializerShut: true,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:486-596
  action init: bool = all {
    state' = initial,
    lastAction' = Init,
  }

  // fraktor-added: start an unrelated running stream on the same `StreamMaterializer` to verify isolation.
  action startUnrelated: bool = all {
    state.lifecycle == Planned,
    state.unrelated == SubAbsent,
    not(state.materializerShut),
    state' = { ...state, unrelated: SubActive, retainedCount: state.retainedCount + 1 },
    lastAction' = StartUnrelated,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:931-963
  action addDirect: bool = all {
    state.lifecycle == Planned,
    not(state.hasDirect),
    state' = { ...state, hasDirect: true },
    lastAction' = AddDirect,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:88-109
  action addVirtual: bool = all {
    state.lifecycle == Planned,
    not(state.hasVirtual),
    state' = { ...state, hasVirtual: true },
    lastAction' = AddVirtual,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:583-594
  action materializeCommit: bool = all {
    state.lifecycle == Planned,
    not(state.materializerShut),
    state' = observe(state, committedState(state)),
    lastAction' = MaterializeCommit,
  }

  // fraktor-added: later direct attachment fails during `connect_boundaries`, triggering `PendingSubscriptions::abort`.
  action materializeFailAttachment: bool = all {
    state.lifecycle == Planned,
    not(state.materializerShut),
    state' = observe(state, abortedState(state)),
    lastAction' = MaterializeFailAttachment,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:829-875
  action materializeFailIsland: bool = all {
    state.lifecycle == Planned,
    not(state.materializerShut),
    state' = observe(state, abortedState(state)),
    lastAction' = MaterializeFailIsland,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:499-516
  action lateSubscribe: bool = all {
    state.lifecycle != Planned,
    state.virtualSub == SubAwaitingLate,
    state' = observe(state, lateSubscribedState(state)),
    lastAction' = LateSubscribe,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:447-448
  action shutdownMaterializer: bool = all {
    state.lifecycle != Planned,
    not(state.materializerShut),
    state' = shutDownState(state),
    lastAction' = ShutdownMaterializer,
  }

  // fraktor-added: next-state relation of the traversal rollback model.
  action step: bool = any {
    startUnrelated,
    addDirect,
    addVirtual,
    materializeCommit,
    materializeFailAttachment,
    materializeFailIsland,
    lateSubscribe,
    shutdownMaterializer,
  }

  // fraktor-added: negative control, rollback skips cancelling an earlier direct subscription.
  action mutantSkipDirectCancel: bool = all {
    state.lifecycle == Planned,
    state.hasDirect,
    not(state.materializerShut),
    state' = observe(state, {
      ...abortedState(state),
      directSub: SubActive,
    }),
    lastAction' = MaterializeFailAttachment,
  }

  // fraktor-added: negative control, island startup rollback cancels direct subscription but leaks retention.
  action mutantFailIslandLeaksRetention: bool = all {
    state.lifecycle == Planned,
    state.hasDirect,
    not(state.materializerShut),
    state' = observe(state, {
      ...abortedState(state),
      retainedCount: activeWeight(state.unrelated) + 1,
    }),
    lastAction' = MaterializeFailIsland,
  }

  // fraktor-added: negative control, late subscriber is erroneously accepted after an aborted traversal.
  action mutantAcceptLateAfterAbort: bool = all {
    state.lifecycle == Aborted,
    state.virtualSub == SubAwaitingLate,
    state' = observe(state, {
      ...state,
      virtualSub: SubActive,
    }),
    lastAction' = LateSubscribe,
  }

  // fraktor-added: negative control, rollback erroneously cancels an unrelated running stream.
  action mutantCancelUnrelated: bool = all {
    state.lifecycle == Planned,
    state.hasDirect,
    state.unrelated == SubActive,
    not(state.materializerShut),
    state' = observe(state, {
      ...abortedState(state),
      unrelated: SubCancelled,
    }),
    lastAction' = MaterializeFailAttachment,
  }

  // fraktor-added: negative control, commit erroneously cancels an active direct subscription.
  action mutantCommitCancelsDirect: bool = all {
    state.lifecycle == Planned,
    state.hasDirect,
    not(state.materializerShut),
    state' = observe(state, {
      ...committedState(state),
      directSub: SubCancelled,
    }),
    lastAction' = MaterializeCommit,
  }

  // fraktor-added: materializer retention count always equals the exact number of active subscriptions.
  val retentionMatchesActive: bool = state.retainedCount == expectedRetained(state)

  // fraktor-added: an aborted traversal never leaves its direct subscription active.
  val abortedCancelsDirect: bool =
    state.lifecycle == Aborted implies (if (state.hasDirect) state.directSub == SubCancelled else state.directSub == SubAbsent)

  // fraktor-added: an aborted traversal never allows a late virtual-publisher subscriber to become active.
  val abortedNeverAcceptsLate: bool =
    state.lifecycle == Aborted implies state.virtualSub != SubActive

  // fraktor-added: once the materializer shuts down, nothing remains active or retained.
  val shutdownLeavesNothingRetained: bool =
    state.materializerShut implies and {
      state.retainedCount == 0,
      state.unrelated != SubActive,
      state.directSub != SubActive,
      state.virtualSub != SubActive,
    }

  // fraktor-added: full safety invariant joining the boundary contract promises.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    retentionMatchesActive,
    abortedCancelsDirect,
    abortedNeverAcceptsLate,
    shutdownLeavesNothingRetained,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:583-594
  run commitKeepsDirectAndAcceptsLateTest = init
    .then(startUnrelated)
    .then(addDirect)
    .then(addVirtual)
    .then(materializeCommit)
    .expect(state.lifecycle == Committed and state.directSub == SubActive and state.virtualSub == SubAwaitingLate and state.unrelated == SubActive and state.retainedCount == 2 and invariant)
    .then(lateSubscribe)
    .expect(state.virtualSub == SubActive and state.retainedCount == 3 and invariant)
    .then(shutdownMaterializer)
    .expect(state.unrelated == SubCancelled and state.directSub == SubCancelled and state.virtualSub == SubCancelled and state.retainedCount == 0 and invariant)

  // fraktor-added: later attachment failure rolls back direct subscription, releases retention, rejects late subscriber, and spares unrelated stream.
  run failedAttachmentRollsBackDirectAndRejectsLateTest = init
    .then(startUnrelated)
    .then(addDirect)
    .then(addVirtual)
    .then(materializeFailAttachment)
    .expect(state.lifecycle == Aborted and state.directSub == SubCancelled and state.virtualSub == SubAwaitingLate and state.unrelated == SubActive and state.retainedCount == 1 and invariant)
    .then(lateSubscribe)
    .expect(state.virtualSub == SubRejected and state.retainedCount == 1 and state.unrelated == SubActive and invariant)
    .then(shutdownMaterializer)
    .expect(state.unrelated == SubCancelled and state.directSub == SubCancelled and state.retainedCount == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:829-875
  run failedIslandStartupRollsBackDirectAndRejectsLateTest = init
    .then(startUnrelated)
    .then(addDirect)
    .then(addVirtual)
    .then(materializeFailIsland)
    .expect(state.lifecycle == Aborted and state.directSub == SubCancelled and state.virtualSub == SubAwaitingLate and state.unrelated == SubActive and state.retainedCount == 1 and invariant)
    .then(lateSubscribe)
    .expect(state.virtualSub == SubRejected and state.retainedCount == 1 and state.unrelated == SubActive and invariant)

  // fraktor-added: empty pending rollback transitions to Aborted and still rejects late subscribers without leaking retention.
  run emptyPendingRollbackRejectsLateTest = init
    .then(startUnrelated)
    .then(addVirtual)
    .then(materializeFailIsland)
    .expect(state.lifecycle == Aborted and state.directSub == SubAbsent and state.virtualSub == SubAwaitingLate and state.retainedCount == 1 and invariant)
    .then(lateSubscribe)
    .expect(state.virtualSub == SubRejected and state.retainedCount == 1 and state.unrelated == SubActive and invariant)

  // fraktor-added: single refusing attachment with no earlier wires releases self-retention and preserves unrelated stream.
  run emptyTraversalAttachmentFailureKeepsUnrelatedTest = init
    .then(startUnrelated)
    .then(materializeFailAttachment)
    .expect(state.lifecycle == Aborted and state.directSub == SubAbsent and state.virtualSub == SubAbsent and state.unrelated == SubActive and state.retainedCount == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/ActorMaterializerSpec.scala:114-134
  run shutdownBeforeLateSubscribeRejectsLateTest = init
    .then(startUnrelated)
    .then(addVirtual)
    .then(materializeCommit)
    .then(shutdownMaterializer)
    .expect(state.unrelated == SubCancelled and state.retainedCount == 0 and state.materializerShut and invariant)
    .then(lateSubscribe)
    .expect(state.virtualSub == SubRejected and state.retainedCount == 0 and invariant)

  // fraktor-added: negative control verifying cancellation divergence is caught.
  run mutantSkipDirectCancelTest = init
    .then(startUnrelated)
    .then(addDirect)
    .then(mutantSkipDirectCancel)
    .expect(not(contract::contractHolds(state.seen)) and not(invariant))

  // fraktor-added: negative control verifying retention-release divergence on island rollback is caught.
  run mutantFailIslandLeaksRetentionTest = init
    .then(startUnrelated)
    .then(addDirect)
    .then(mutantFailIslandLeaksRetention)
    .expect(not(contract::contractHolds(state.seen)) and not(invariant))

  // fraktor-added: negative control verifying late-subscriber acceptance after abort is caught.
  run mutantAcceptLateAfterAbortTest = init
    .then(startUnrelated)
    .then(addVirtual)
    .then(materializeFailIsland)
    .then(mutantAcceptLateAfterAbort)
    .expect(not(contract::contractHolds(state.seen)) and not(invariant))

  // fraktor-added: negative control verifying unrelated-stream cancellation during rollback is caught.
  run mutantCancelUnrelatedTest = init
    .then(startUnrelated)
    .then(addDirect)
    .then(mutantCancelUnrelated)
    .expect(not(contract::contractHolds(state.seen)) and not(invariant))

  // fraktor-added: negative control verifying commit-time cancellation of a direct subscription is caught.
  run mutantCommitCancelsDirectTest = init
    .then(startUnrelated)
    .then(addDirect)
    .then(mutantCommitCancelsDirect)
    .expect(not(contract::contractHolds(state.seen)) and not(invariant))
}
