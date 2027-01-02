// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Owners in the kernel that let go of several values of the user in one go (#4224).
//
// Pekko leaves the messages of a mailbox, the routees of a router and the message of a failed send to the
// garbage collector, which fails nobody. Rust drops them on the thread that lets go. In this model every
// drop panics, and a second panic at the same time ends the process unless the kernel keeps them apart.
//
// | spec | Rust |
// |---|---|
// | `queueGoes` | the drop of a `PriorityQueue` with two envelopes |
// | `routerGoes` | the drop of the last `Router` with two `Routee::Custom` |
// | `severalGo` | the drop of a `Routee::Several` |
// | `replyGoes` | the drop of a `Routees` |
// | `tailChoppingGoes`, `scatterGatherGoes` | the drop of what the logic selected |
// | `checkFails` | `MessageEnvelope::transport` panics in `SharedTables::verify_send` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): each step is the `Drop` of an owner
// with values that nobody took, and `checkFails` unwinds over the `Drop` of a message in flight.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:756-820
// impl: actor/src/main/scala/org/apache/pekko/routing/Router.scala:60-145
// impl: actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:74-113
// impl: actor/src/main/scala/org/apache/pekko/routing/ScatterGatherFirstCompleted.scala:54-77
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-207
// spec: no counterpart.
// Differences: none that this model adds.
module several_values_drop_rules {
  // `Ended` is a process that two panics at once have ended.
  // fraktor-added: the garbage collector of the JVM ends no process.
  type Process = Runs | Ended

  // How many values the owners got, and how many of them were dropped.
  // fraktor-added: nobody sees when the garbage collector takes a value.
  type Contract = { process: Process, given: int, gone: int }

  // fraktor-added: an owner that is gone keeps no value back, and drops none twice.
  pure def everyValueGoes(c: Contract): bool = c.given == c.gone

  // fraktor-added: both rules together.
  pure def contractHolds(c: Contract): bool = and {
    c.process == Runs,
    everyValueGoes(c),
  }
}

module several_values_drop_boundary {
  import several_values_drop_rules.*

  // fraktor-added: a bound on the owners of one walk.
  pure val MAX_OWNERS: int = 6

  // fraktor-added: one record. `logged` counts the sends whose failure the actor has logged.
  type State = { seen: Contract, owners: int, logged: int }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: nobody has made an owner yet.
  pure val initial: State = { seen: { process: Runs, given: 0, gone: 0 }, owners: 0, logged: 0 }

  // fraktor-added: an owner gets `count` values, and lets go of them.
  pure def letGo(c: Contract, count: int): Contract = { ...c, given: c.given + count, gone: c.gone + count }

  // fraktor-added: initial state of the model.
  action init: bool = state' = initial

  // fraktor-added: what the steps share.
  action own(seen: Contract, logged: int): bool = all {
    state.owners < MAX_OWNERS,
    state' = { seen: seen, owners: state.owners + 1, logged: logged },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:756-820
  action queueGoes: bool = own(letGo(state.seen, 2), state.logged)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Router.scala:110-145
  action routerGoes: bool = own(letGo(state.seen, 2), state.logged)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Router.scala:60-100
  action severalGo: bool = own(letGo(state.seen, 2), state.logged)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:409-421
  action replyGoes: bool = own(letGo(state.seen, 2), state.logged)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:74-113
  action tailChoppingGoes: bool = own(letGo(state.seen, 2), state.logged)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ScatterGatherFirstCompleted.scala:54-77
  action scatterGatherGoes: bool = own(letGo(state.seen, 2), state.logged)

  // The cell logs what `serializeAndDeserialize` throws, and the message goes with the send.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-207
  action checkFails: bool = own(letGo(state.seen, 1), state.logged + 1)

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    queueGoes, routerGoes, severalGo, replyGoes, tailChoppingGoes, scatterGatherGoes, checkFails,
  }

  // fraktor-added: negative control, the heap drops two envelopes in one go.
  action mutantQueueEndsTheProcess: bool = own({ ...letGo(state.seen, 2), process: Ended }, state.logged)

  // fraktor-added: negative control, the message goes while the envelope unwinds.
  action mutantCheckEndsTheProcess: bool = own({ ...letGo(state.seen, 1), process: Ended }, state.logged + 1)

  // fraktor-added: negative control, a router forgets its second routee in place of dropping it.
  action mutantRouterLeaks: bool =
    own({ ...state.seen, given: state.seen.given + 2, gone: state.seen.gone + 1 }, state.logged)

  // fraktor-added: the walks of the first negative control.
  action mutantStepQueueEndsTheProcess: bool = any { step, mutantQueueEndsTheProcess }

  // fraktor-added: the walks of the second negative control.
  action mutantStepCheckEndsTheProcess: bool = any { step, mutantCheckEndsTheProcess }

  // fraktor-added: the walks of the third negative control.
  action mutantStepRouterLeaks: bool = any { step, mutantRouterLeaks }

  // fraktor-added: the contract, and no failed send without a log line.
  val invariant: bool = and {
    contractHolds(state.seen),
    state.logged <= state.owners,
  }

  // fraktor-added: every owner lets go of its values.
  run everyOwnerLetsGoTest = init
    .then(routerGoes).then(severalGo).then(replyGoes).then(tailChoppingGoes).then(scatterGatherGoes)
    .expect(state.seen.gone == 10 and invariant)

  // fraktor-added: a mailbox that goes with its messages.
  run queueGoesTest = init.then(queueGoes).expect(state.seen.gone == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-207
  run checkFailsTest = init.then(checkFails).expect(state.logged == 1 and state.seen.gone == 1 and invariant)

  // fraktor-added: the first negative control breaks the invariant.
  run mutantQueueEndsTheProcessTest = init.then(mutantQueueEndsTheProcess).expect(not(invariant))

  // fraktor-added: the second negative control breaks the invariant.
  run mutantCheckEndsTheProcessTest = init.then(mutantCheckEndsTheProcess).expect(not(invariant))

  // fraktor-added: the third negative control breaks the invariant.
  run mutantRouterLeaksTest = init.then(mutantRouterLeaks).expect(not(invariant))
}
