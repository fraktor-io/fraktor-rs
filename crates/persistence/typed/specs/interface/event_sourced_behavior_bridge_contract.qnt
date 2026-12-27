// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Compare the public effects of a counter with a directly configured effector.
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehavior.scala:65-86, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/scaladsl/Effect.scala:26-247, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:594-1042
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorReplySpec.scala:99-180, persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:190-281
// Differences: none.
module event_sourced_behavior_bridge_contract {
  // fraktor-added: the two writes and two distinguishable queued commands bound the domain.
  type Phase = Ready | FirstHeld | BothHeld | Writing | Committed | Drained | Ended
  // fraktor-added: observations shared by the two actors.
  type Counter = { value: int, seqNr: int }
  // fraktor-added: order encodes the decimal digits emitted by callbacks.
  type State = { phase: Phase, bridge: Counter, effector: Counter, queued: int, reply: int, order: int, callback: int }
  // fraktor-added: the inputs passed to both actors and the journal acknowledgement.
  type Action = Start | HoldOne | HoldTwo | Persist | Confirm | Release | Stop
  // fraktor-added: current observations.
  var state: State
  // fraktor-added: trace label.
  var lastAction: Action

  // fraktor-added: the initial counter.
  pure val initial: State = { phase: Ready, bridge: { value: 0, seqNr: 0 }, effector: { value: 0, seqNr: 0 }, queued: 0, reply: 0, order: 0, callback: 0 }
  // fraktor-added: set the replay label and both observations.
  action take(a: Action, s: State): bool = all { lastAction' = a, state' = s }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehavior.scala:65-72
  action init: bool = take(Start, initial)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/scaladsl/Effect.scala:81-83
  action holdOne = all { state.phase == Ready, take(HoldOne, { ...state, phase: FirstHeld, queued: 1 }) }
  // fraktor-added: a second queued command exposes swapped callbacks.
  action holdTwo = all { state.phase == FirstHeld, take(HoldTwo, { ...state, phase: BothHeld, queued: state.queued * 10 + 2 }) }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:642-651
  action persist = all { state.phase == BothHeld, take(Persist, { ...state, phase: Writing }) }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:831-833
  action confirm = all {
    state.phase == Writing,
    take(Confirm, { ...state, phase: Committed,
      bridge: { value: state.bridge.value + 1 + 2, seqNr: state.bridge.seqNr + 2 },
      effector: { value: 3, seqNr: 2 }, reply: state.bridge.value + 3 })
  }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105
  action release = all { state.phase == Committed, take(Release, { ...state, phase: Drained, order: state.queued, queued: 0 }) }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:1009-1042
  action stop = all { state.phase == Drained, take(Stop, { ...state, phase: Ended, callback: state.bridge.value }) }
  // fraktor-added: terminal stutter.
  action step: bool = any { holdOne, holdTwo, persist, confirm, release, stop, all { state.phase == Ended, take(Stop, state) } }

  // fraktor-added: both paths agree on committed state and sequence.
  val bridgeMatchesEffectorStateAndSeqNr = state.bridge == state.effector
  // fraktor-added: a reply is absent until both events commit.
  val sideEffectsRunStrictlyAfterPersist = state.reply == state.effector.value
  // fraktor-added: draining preserves both digits in order.
  val stashUnstashParity = state.order == (if (state.phase.in(Set(Drained, Ended))) 12 else 0)
  // fraktor-added: the final callback saw the committed value.
  val stopTerminatesAfterCallbacks = state.phase == Ended implies state.callback == 3
  // fraktor-added: joint safety property.
  val invariant: bool = and { bridgeMatchesEffectorStateAndSeqNr, sideEffectsRunStrictlyAfterPersist, stashUnstashParity, stopTerminatesAfterCallbacks }

  // fraktor-added: every action occurs once.
  run bridgeTest = init.then(holdOne).then(holdTwo).then(persist).then(confirm).then(release).then(stop).expect(invariant)
}
