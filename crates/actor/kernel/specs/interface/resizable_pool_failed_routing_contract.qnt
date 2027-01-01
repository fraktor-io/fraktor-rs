// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A pool with a resizer whose routing logic throws for some messages, as a `hashMapping` of the
// user's can (#3673).
//
// - A message takes its place in the count of the resizer before it is routed, and `Resize` goes to
//   the head of the pool ahead of it. So the pool resizes for a message that cannot be routed, too.
// - What the pool is sent while it starts is routed once the head has started, in its order. The first
//   message that cannot be routed ends that: `actorOf` throws, what came behind it is lost, and the
//   pool, which has started, goes on and resizes.
// - The head itself routes nothing. A message that it is handed directly, as `TestActorRef.receive`
//   does, is unhandled, and the resizer does not count it.
//
// The resizer is the one of the replay. It asks for a resize at every second message, beginning with
// the first, and adds one routee as long as the pool has fewer than `MOST_ROUTEES`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:295-325, actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:349-376, actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-150, actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:157-218, actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:226-262, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-135, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:745-762, testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:107-120
// spec: no counterpart.
// Differences: none.
module resizable_pool_failed_routing_contract {
  // fraktor-added: bound of what waits for the start. The resizer is due for one of them at most, so
  // it does not matter when the head gets its turn.
  pure val MOST_HELD: int = 2

  // fraktor-added: bound of the steps behind the start in one walk.
  pure val MOST_STEPS: int = 5

  // fraktor-added: bound of the pool.
  pure val MOST_ROUTEES: int = 4

  // Whether the routing logic finds a routee for the message or throws.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:226-262
  type Kind = Routable | Unroutable

  // What `actorOf` gave.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:745-762
  type Start = NotStarted | Created | ConfigurationFailed

  // `held` is what waits for the start, and `taken` counts the messages that the resizer was asked
  // about. `delivered` counts those that a routee got, and `thrown` the sends to the running pool that
  // threw in their sender.
  // fraktor-added: one record for the pool. `steps` counts the steps behind the start.
  type State = {
    held: List[Kind], start: Start, taken: int, routees: int, delivered: int, thrown: int, steps: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: nobody has asked for the pool yet.
  pure val initial: State =
    { held: List(), start: NotStarted, taken: 0, routees: 0, delivered: 0, thrown: 0, steps: 0 }

  // fraktor-added: 1 for an event, and 0 for none.
  pure def count(isThere: bool): int = if (isThere) 1 else 0

  // fraktor-added: the answer of the resizer for the next message.
  pure def isDue(s: State): bool = s.taken % 2 == 0

  // The head handles `Resize` whatever becomes of the message behind it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:302-325
  pure def counted(s: State): State = {
    ...s, taken: s.taken + 1, routees: s.routees + count(isDue(s) and s.routees < MOST_ROUTEES),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
  pure def routed(s: State, kind: Kind): State =
    { ...counted(s), delivered: s.delivered + count(kind == Routable) }

  // `replaceWith` stops at the first message that throws.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  pure def handedOn(s: State, kind: Kind): State =
    if (s.start == ConfigurationFailed) s
    else { ...routed(s, kind), start: if (kind == Unroutable) ConfigurationFailed else s.start }

  // The pool starts with one routee.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-135
  pure def started(s: State): State =
    s.held.foldl({ ...s, held: List(), start: Created, routees: 1 }, (acc, kind) => handedOn(acc, kind))

  // The throw of the routing logic reaches the sender.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:302-309
  pure def sent(s: State, kind: Kind): State =
    { ...routed(s, kind), thrown: s.thrown + count(kind == Unroutable), steps: s.steps + 1 }

  // fraktor-added: what the number of routees must be after `taken` messages.
  pure def grownBy(taken: int): int = {
    val grown = 1 + (taken + 1) / 2
    if (grown < MOST_ROUTEES) grown else MOST_ROUTEES
  }

  // fraktor-added: nobody has asked for the pool yet.
  action init: bool = state' = initial

  // fraktor-added: a message that comes while the pool starts.
  action hold(kind: Kind): bool = all {
    state.start == NotStarted,
    state.held.length() < MOST_HELD,
    state' = { ...state, held: state.held.append(kind) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-290
  action holdRoutable: bool = hold(Routable)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-290
  action holdUnroutable: bool = hold(Unroutable)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
  action startPool: bool = all { state.start == NotStarted, state' = started(state) }

  // fraktor-added: a step of a pool that has started.
  action runs(after: State): bool = all {
    state.start != NotStarted,
    state.steps < MOST_STEPS,
    state' = after,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:302-309
  action sendRoutable: bool = runs(sent(state, Routable))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:302-309
  action sendUnroutable: bool = runs(sent(state, Unroutable))

  // `receive` of the head has no case for the message, neither here nor in the two classes that
  // extend it for a pool and for a pool with a resizer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:168-181
  action handHeadRoutable: bool = runs({ ...state, steps: state.steps + 1 })

  // `receive` of the head has no case for the message, neither here nor in the two classes that
  // extend it for a pool and for a pool with a resizer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:168-181
  action handHeadUnroutable: bool = runs({ ...state, steps: state.steps + 1 })

  // fraktor-added: nothing is left to do, and nothing changes.
  action rest: bool = all { state.steps >= MOST_STEPS, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    holdRoutable, holdUnroutable, startPool, sendRoutable, sendUnroutable, handHeadRoutable,
    handHeadUnroutable, rest,
  }

  // fraktor-added: negative control, the resize goes with the held message that cannot be routed.
  action mutantStartLosesTheResize: bool = all {
    state.start == NotStarted,
    state.held.length() > 0,
    state.held.head() == Unroutable,
    state' = { ...started(state), routees: 1 },
  }

  // fraktor-added: negative control, the resize goes with the message that cannot be routed.
  action mutantSendLosesTheResize: bool = all {
    isDue(state),
    state.routees < MOST_ROUTEES,
    runs({ ...sent(state, Unroutable), routees: state.routees }),
  }

  // fraktor-added: negative control, the head routes what it is handed, past the resizer.
  action mutantHeadRoutes: bool =
    runs({ ...state, delivered: state.delivered + 1, steps: state.steps + 1 })

  // fraktor-added: the walks that a negative control is in.
  action mutantStepStartLosesTheResize: bool = any { step, mutantStartLosesTheResize }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepSendLosesTheResize: bool = any { step, mutantSendLosesTheResize }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepHeadRoutes: bool = any { step, mutantHeadRoutes }

  // Every message that the resizer was due for has made the pool grow, whether it was routed or not.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:302-325
  val noResizeIsLost: bool =
    state.routees == (if (state.start == NotStarted) 0 else grownBy(state.taken))

  // A message that the resizer has counted reached a routee, or it threw.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
  val eachMessageIsRoutedOrThrows: bool =
    state.taken == state.delivered + state.thrown + count(state.start == ConfigurationFailed)

  // fraktor-added: every rule of the contract.
  val invariant: bool = and { noResizeIsLost, eachMessageIsRoutedOrThrows }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  run brokenStartKeepsTheResizeTest = init
    .then(holdUnroutable)
    .then(holdRoutable)
    .then(startPool)
    .expect(invariant and state.start == ConfigurationFailed and state.routees == 2 and state.delivered == 0)
    .then(sendRoutable)
    .then(sendRoutable)
    .expect(invariant and state.routees == 3 and state.delivered == 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:302-309
  run resizeOfAnEarlierMessageOutlivesTheFailureTest = init
    .then(holdRoutable)
    .then(holdUnroutable)
    .then(startPool)
    .expect(invariant and state.start == ConfigurationFailed and state.routees == 2 and state.delivered == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:302-309
  run failedSendKeepsTheResizeTest = init
    .then(startPool)
    .then(sendUnroutable)
    .expect(invariant and state.routees == 2 and state.thrown == 1)
    .then(sendRoutable)
    .then(sendRoutable)
    .expect(invariant and state.routees == 3 and state.delivered == 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:168-181
  run headRoutesNothingTest = init
    .then(startPool)
    .then(handHeadUnroutable)
    .then(handHeadRoutable)
    .expect(invariant and state.taken == 0 and state.routees == 1 and state.delivered == 0)
    .then(sendRoutable)
    .expect(invariant and state.routees == 2 and state.delivered == 1)

  // fraktor-added: the negative control breaks the contract.
  run mutantStartLosesTheResizeTest = init
    .then(holdUnroutable)
    .then(mutantStartLosesTheResize)
    .expect(not(noResizeIsLost))

  // fraktor-added: the negative control breaks the contract.
  run mutantSendLosesTheResizeTest = init
    .then(startPool)
    .then(mutantSendLosesTheResize)
    .expect(not(noResizeIsLost))

  // fraktor-added: the negative control breaks the contract.
  run mutantHeadRoutesTest = init
    .then(startPool)
    .then(mutantHeadRoutes)
    .expect(not(eachMessageIsRoutedOrThrows))
}
