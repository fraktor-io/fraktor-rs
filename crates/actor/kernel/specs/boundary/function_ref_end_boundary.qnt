// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a function reference of an actor promises those who watch it and what it
// watches when it ends (#2370, #2508), whichever thread ends it
// (`crates/actor/kernel/specs/impl/function_ref_end_impl.qnt`).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:899-964, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:966-1026, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:259-265
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/FunctionRefSpec.scala:63-69, actor-tests/src/test/scala/org/apache/pekko/actor/FunctionRefSpec.scala:86-90
// Differences: none.
module function_ref_end_rules {
  // fraktor-added: what outlives the steps of the threads. `open` says that a message runs the
  // function, `live` that the reference takes watchers, and `holds` that it still watches.
  // `told` counts the notices, and `isBroken` keeps a notice that came too early.
  type Contract = {
    open: bool,
    live: bool,
    holds: bool,
    told: str -> int,
    ownerTold: bool,
    down: bool,
    isBroken: bool,
  }

  // fraktor-added: a live reference which watches, and nobody has been told anything.
  pure val initial: Contract = {
    open: true,
    live: true,
    holds: true,
    told: Set("first", "late").mapBy(_ => 0),
    ownerTold: false,
    down: false,
    isBroken: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:958-964
  pure def closes(c: Contract): Contract = { ...c, open: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:904-918
  pure def ends(c: Contract): Contract = { ...c, live: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:920-922
  pure def letsGo(c: Contract): Contract = { ...c, holds: false }

  // fraktor-added: one more notice for each of `whom`.
  pure def counted(c: Contract, whom: Set[str]): str -> int =
    c.told.keys().mapBy(who => c.told.get(who) + if (whom.contains(who)) 1 else 0)

  // The watchers on the list hear of the end after the function is gone, and after the
  // reference has let go of what it watched.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:920-927
  pure def tells(c: Contract, whom: Set[str]): Contract =
    { ...c, told: counted(c, whom), isBroken: c.isBroken or (whom != Set() and (c.open or c.holds)) }

  // Who comes too late hears of the end at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:994-998
  pure def answers(c: Contract, whom: Set[str]): Contract =
    { ...c, told: counted(c, whom), isBroken: c.isBroken or (whom != Set() and (c.open or c.live)) }

  // An actor tells its own end after it has stopped its references.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:259-265
  pure def ownerEnds(c: Contract): Contract = { ...c, ownerTold: true, isBroken: c.isBroken or c.live }

  // fraktor-added: the system has ended.
  pure def systemEnds(c: Contract): Contract = { ...c, down: true }

  // Each watcher hears of the end once, and what has ended runs no function.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:899-918
  pure def contractHolds(c: Contract): bool = and {
    not(c.isBroken),
    c.told.keys().forall(who => c.told.get(who) <= 1),
    not(c.live) implies not(c.open),
    c.down implies not(c.live) and c.ownerTold,
  }
}
