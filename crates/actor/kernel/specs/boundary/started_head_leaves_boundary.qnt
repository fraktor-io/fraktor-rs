// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the call that takes an actor out of its parent and an end of the system by force
// promise about that actor (#3144, #3148,
// `crates/actor/kernel/specs/impl/started_head_leaves_impl.qnt`). The actor is a pool head
// that has started and whose creation was refused on a held message, a routee of a pool
// whose head never started, or a pool that could not start and whose parent ends. Nobody
// stops it or what is below it while the system runs, and none of them stays open once the
// end and the call are both over, in whatever order the two went on.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-135, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:752-762, actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:132-146
// spec: no counterpart.
// Differences: Pekko has no end by force (#102). There an actor without a parent goes away with the threads that run it.
module started_head_leaves_rules {
  // fraktor-added: whether the mailbox of an actor is closed.
  type Life = Open | Closed

  // fraktor-added: how far the end by force is, as its caller sees it.
  type System = Running | Ending | Ended

  // fraktor-added: what outlives the two calls.
  type Contract = { system: System, hasLeft: bool, leaver: Life, below: Life }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:129-131
  pure val initial: Contract = { system: Running, hasLeft: false, leaver: Open, below: Open }

  // fraktor-added: the end has begun.
  pure def ends(c: Contract): Contract = { ...c, system: Ending }

  // fraktor-added: the end has returned to its caller.
  pure def hasEnded(c: Contract): Contract = { ...c, system: Ended }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:752-762
  pure def leaves(c: Contract): Contract = { ...c, hasLeft: true }

  // fraktor-added: somebody closes the actor that leaves and what is below it.
  pure def closes(c: Contract): Contract = { ...c, leaver: Closed, below: Closed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  pure def goesOnWhileTheSystemRuns(c: Contract): bool =
    c.system == Running implies (c.leaver == Open and c.below == Open)

  // fraktor-added: an open mailbox and its cell would keep each other for ever.
  pure def nobodyStaysBehind(c: Contract): bool =
    (c.system == Ended and c.hasLeft) implies (c.leaver == Closed and c.below == Closed)

  // fraktor-added: every promise.
  pure def contractHolds(c: Contract): bool = and { goesOnWhileTheSystemRuns(c), nobodyStaysBehind(c) }
}
