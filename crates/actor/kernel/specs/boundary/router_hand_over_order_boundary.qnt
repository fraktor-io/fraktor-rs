// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// In which order a router hands on what it has (#4224).
//
// A router that starts sends on one message at a time, and behind each one the system messages that its
// send left. A tail-chopping delivery hands the first question to the dispatcher, and then books its deadline.
//
// | spec | Rust |
// |---|---|
// | `holdQuiet`, `holdWaking` | `RoutedEndpoint::send_message` before the start |
// | `start` | `RoutedEndpoint::started`, in which a resizer sends a system message for each waking one |
// | `ask` | `TailChoppingRoutees::deliver` |
// | `askRefused` | the same with a dispatcher that refuses the first question |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the send of a held message calls
// the code of the user, which sends to the same router again.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:292-304
// impl: actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:83-113
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:221-235
// spec: no counterpart.
// Differences: none that this model adds.
module router_hand_over_order_rules {
  // `isWaiting` says whether a system message waits for its run. `overtaken` counts the messages that were
  // sent on ahead of it, and `unasked` the deadlines that were booked ahead of their question.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  type Contract = { isWaiting: bool, overtaken: int, asked: int, booked: int, unasked: int }

  // `drainSysmsgQueue` runs behind each `cell.sendMessage(queue.poll())`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-246
  pure def noMessageOvertakes(c: Contract): bool = c.overtaken == 0

  // `scheduleWithFixedDelay(Duration.Zero, ..)` comes ahead of `scheduleOnce(within)`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:91-104
  pure def everyDeadlineHasItsQuestion(c: Contract): bool = c.unasked == 0 and c.booked <= c.asked

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  pure def contractHolds(c: Contract): bool = and {
    noMessageOvertakes(c),
    everyDeadlineHasItsQuestion(c),
  }
}

module router_hand_over_order_boundary {
  import router_hand_over_order_rules.*

  // fraktor-added: a bound on the messages that a router holds.
  pure val MAX_HELD: int = 3

  // fraktor-added: a bound on the deliveries of one walk.
  pure val MAX_ASKED: int = 2

  // Whether the send of a message sends a system message to the router.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-246
  type Load = Quiet | Waking

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  type Event = Routed | HeadRuns | Asked | Booked

  // fraktor-added: one record. `log` has the events in their order.
  type State = { seen: Contract, held: List[Load], isStarted: bool, log: List[Event] }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:95-133
  pure val initial: State = {
    seen: { isWaiting: false, overtaken: 0, asked: 0, booked: 0, unasked: 0 },
    held: List(),
    isStarted: false,
    log: List(),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:243
  pure def routed(s: State, load: Load): State = {
    ...s,
    seen: {
      ...s.seen,
      overtaken: s.seen.overtaken + (if (s.seen.isWaiting) 1 else 0),
      isWaiting: s.seen.isWaiting or load == Waking,
    },
    log: s.log.append(Routed),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:226-238
  pure def drained(s: State): State =
    if (s.seen.isWaiting) { ...s, seen: { ...s.seen, isWaiting: false }, log: s.log.append(HeadRuns) } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:91
  pure def asked(s: State): State = { ...s, seen: { ...s.seen, asked: s.seen.asked + 1 }, log: s.log.append(Asked) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:104
  pure def booked(s: State): State = {
    ...s,
    seen: {
      ...s.seen,
      booked: s.seen.booked + 1,
      unasked: s.seen.unasked + (if (s.seen.booked >= s.seen.asked) 1 else 0),
    },
    log: s.log.append(Booked),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:95-133
  action init: bool = state' = initial

  // fraktor-added: what the two kinds of messages share.
  action hold(load: Load): bool = all {
    not(state.isStarted),
    state.held.length() < MAX_HELD,
    state' = { ...state, held: state.held.append(load) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-281
  action holdQuiet: bool = hold(Quiet)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-281
  action holdWaking: bool = hold(Waking)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  action start: bool = all {
    not(state.isStarted),
    state' = {
      ...state.held.foldl(state, (s, load) => drained(routed(s, load))),
      held: List(),
      isStarted: true,
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:83-113
  action ask: bool = all {
    state.seen.asked < MAX_ASKED,
    state' = booked(asked(state)),
  }

  // `execute` throws out of the first `schedule`, so nobody books the deadline.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:221-235
  action askRefused: bool = all {
    state.seen.asked < MAX_ASKED,
    state' = asked(state),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { holdQuiet, holdWaking, start, ask, askRefused }

  // fraktor-added: negative control, the system messages wait for the end of all held messages.
  action mutantStartInOneBatch: bool = all {
    not(state.isStarted),
    state.held == List(Waking, Quiet),
    state' = {
      ...drained(state.held.foldl(state, (s, load) => routed(s, load))),
      held: List(),
      isStarted: true,
    },
  }

  // fraktor-added: negative control, the deadline is booked ahead of the first question.
  action mutantBookFirst: bool = all {
    state.seen.asked < MAX_ASKED,
    state' = asked(booked(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  val invariant: bool = and {
    contractHolds(state.seen),
    not(state.seen.isWaiting),
    state.isStarted implies state.held == List(),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-246
  run systemMessageGoesBehindItsMessageTest = init
    .then(holdWaking).then(holdQuiet).then(holdWaking).then(start)
    .expect(state.log == List(Routed, HeadRuns, Routed, Routed, HeadRuns) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:83-113
  run questionGoesAheadOfItsDeadlineTest = init
    .then(ask).then(askRefused)
    .expect(state.log == List(Asked, Booked, Asked) and invariant)

  // fraktor-added: the first negative control breaks the invariant.
  run mutantStartInOneBatchTest = init
    .then(holdWaking).then(holdQuiet).then(mutantStartInOneBatch).expect(not(invariant))

  // fraktor-added: the second negative control breaks the invariant.
  run mutantBookFirstTest = init.then(mutantBookFirst).expect(not(invariant))
}
