// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// A message on its way through a router, while the code of the user fails (#4178).
//
// In Pekko the exception of a log handler or of a resizer leaves `sendMessage`, the cell logs the one of
// an overridden dispatcher, and the garbage collector gets the message. Rust drops the message while that
// failure unwinds. In this model the drop of such a message panics as well, and a second panic ends the
// process unless the kernel keeps it inside.
//
// | spec | Rust |
// |---|---|
// | `hold` | `RoutedEndpoint::send_message` before the router has started |
// | `start` | `RoutedEndpoint::started`, which a resizer stops at the first held message |
// | `giveUp` | `send_message` waits longer than `pekko.actor.unstarted-push-timeout` |
// | `logHandlerFails` | the same, and a subscriber of the warning panics |
// | `handOn` | the resizer returns, and `started` comes to its end |
// | `route`, `manage` | `RoutedEndpoint::send_started` for a routee, and for the head |
// | `interceptorFails` | `MessageDispatcherInterceptor::dispatch` panics in `send_started` |
// | `resizerFails` | `Resizer::is_time_for_resize` panics in `send_started` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): messages are in flight between
// `start` and `handOn`, and the three failing steps unwind over the `Drop` of a message that nobody took.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
// impl: actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:302-309
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-291
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-179
// spec: no counterpart.
// Differences: none that this model adds.
module unsent_message_drop_rules {
  // `Ended` is a process that two panics at once have ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179
  type Process = Runs | Ended

  // Where the messages are: held by the router, with their receiver, in the dead letters, or gone while
  // a failure unwound.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-291
  type Contract = { process: Process, sent: int, held: int, arrived: int, dead: int, gone: int }

  // No failure loses another message than its own, and none stays behind.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-291
  pure def everyMessageIsSomewhere(c: Contract): bool = c.sent == c.held + c.arrived + c.dead + c.gone

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179
  pure def contractHolds(c: Contract): bool = and {
    c.process == Runs,
    everyMessageIsSomewhere(c),
  }
}

module unsent_message_drop_boundary {
  import unsent_message_drop_rules.*

  // fraktor-added: a bound on the messages of one walk.
  pure val MAX_SENT: int = 5

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:95-133
  type Router = Unstarted | HandingOn | Started

  // What the last sender saw: its call returned, or it threw.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179
  type Answer = NotAsked | Returned | Thrown

  // fraktor-added: one record. `logged` counts the sends whose failure the router has logged.
  type State = { seen: Contract, router: Router, answer: Answer, logged: int }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:95-133
  pure val initial: State = {
    seen: { process: Runs, sent: 0, held: 0, arrived: 0, dead: 0, gone: 0 },
    router: Unstarted,
    answer: NotAsked,
    logged: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-281
  pure def held(c: Contract): Contract = { ...c, sent: c.sent + 1, held: c.held + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
  pure def arrived(c: Contract): Contract = { ...c, sent: c.sent + 1, arrived: c.arrived + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:282-289
  pure def dead(c: Contract): Contract = { ...c, sent: c.sent + 1, dead: c.dead + 1 }

  // fraktor-added: the garbage collector of the JVM takes such a message without a trace.
  pure def gone(c: Contract): Contract = { ...c, sent: c.sent + 1, gone: c.gone + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  pure def handedOn(c: Contract): Contract = { ...c, held: 0, arrived: c.arrived + c.held }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:95-133
  action init: bool = state' = initial

  // fraktor-added: what the steps of a sender share.
  action sendTo(router: Router, seen: Contract, answer: Answer): bool = all {
    state.router == router,
    state.seen.sent < MAX_SENT,
    state' = { ...state, seen: seen, answer: answer },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-281
  action hold: bool = sendTo(Unstarted, held(state.seen), Returned)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  action start: bool = all {
    state.router == Unstarted,
    state' = { ...state, router: if (state.seen.held == 0) Started else HandingOn },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:282-289
  action giveUp: bool = sendTo(HandingOn, dead(state.seen), Returned)

  // `eventStream.publish` throws out of `sendMessage`, ahead of the dead letter.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:282-289
  action logHandlerFails: bool = sendTo(HandingOn, gone(state.seen), Thrown)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  action handOn: bool = all {
    state.router == HandingOn,
    state' = { ...state, router: Started, seen: handedOn(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
  action route: bool = sendTo(Started, arrived(state.seen), Returned)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
  action manage: bool = sendTo(Started, arrived(state.seen), Returned)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179
  action interceptorFails: bool = all {
    state.router == Started,
    state.seen.sent < MAX_SENT,
    state' = { ...state, seen: gone(state.seen), answer: Returned, logged: state.logged + 1 },
  }

  // The resizer runs outside the `try` of the cell.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:302-309
  action resizerFails: bool = sendTo(Started, gone(state.seen), Thrown)

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    hold, start, giveUp, logHandlerFails, handOn, route, manage, interceptorFails, resizerFails,
  }

  // fraktor-added: negative control, `send_message` drops the message while the log handler unwinds.
  action mutantLogHandlerEndsTheProcess: bool =
    sendTo(HandingOn, { ...gone(state.seen), process: Ended }, Thrown)

  // fraktor-added: negative control, `send_started` drops the message while the interceptor unwinds.
  action mutantInterceptorEndsTheProcess: bool = all {
    state.router == Started,
    state.seen.sent < MAX_SENT,
    state' = {
      ...state,
      seen: { ...gone(state.seen), process: Ended },
      answer: Returned,
      logged: state.logged + 1,
    },
  }

  // fraktor-added: negative control, the kernel forgets the message in place of dropping it.
  action mutantFirstMessageLeaks: bool = all {
    state.router == Started,
    state.seen.sent == 0,
    state' = { ...state, seen: { ...state.seen, sent: 1 }, answer: Returned, logged: 1 },
  }

  // fraktor-added: the walks of the first negative control.
  action mutantStepLogHandlerEndsTheProcess: bool = any { step, mutantLogHandlerEndsTheProcess }

  // fraktor-added: the walks of the second negative control.
  action mutantStepInterceptorEndsTheProcess: bool = any { step, mutantInterceptorEndsTheProcess }

  // fraktor-added: the walks of the third negative control.
  action mutantStepFirstMessageLeaks: bool = any { step, mutantFirstMessageLeaks }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179
  val invariant: bool = and {
    contractHolds(state.seen),
    state.router == Started implies state.seen.held == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-291
  run logHandlerFailsTest = init
    .then(hold).then(hold).then(start).expect(state.router == HandingOn and invariant)
    .then(logHandlerFails).expect(state.answer == Thrown and state.seen.gone == 1 and invariant)
    .then(giveUp).expect(state.answer == Returned and state.seen.dead == 1 and invariant)
    .then(handOn).expect(state.seen.arrived == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179
  run interceptorFailsTest = init
    .then(start).then(interceptorFails)
    .expect(state.answer == Returned and state.logged == 1 and state.seen.gone == 1 and invariant)
    .then(manage).then(route).expect(state.seen.arrived == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:302-309
  run resizerFailsTest = init
    .then(start).then(resizerFails).expect(state.answer == Thrown and state.logged == 0 and invariant)
    .then(route).expect(state.seen.arrived == 1 and invariant)

  // fraktor-added: the first negative control breaks the invariant.
  run mutantLogHandlerEndsTheProcessTest =
    init.then(hold).then(start).then(mutantLogHandlerEndsTheProcess).expect(not(invariant))

  // fraktor-added: the second negative control breaks the invariant.
  run mutantInterceptorEndsTheProcessTest =
    init.then(start).then(mutantInterceptorEndsTheProcess).expect(not(invariant))

  // fraktor-added: the third negative control breaks the invariant.
  run mutantFirstMessageLeaksTest = init.then(start).then(mutantFirstMessageLeaks).expect(not(invariant))
}
