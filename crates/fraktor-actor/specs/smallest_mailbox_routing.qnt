// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Which routee a smallest-mailbox router picks (#2671).
//
// Pekko v2.0.0 actor/src/main/scala/org/apache/pekko/routing/SmallestMailbox.scala:
// - :48-51: no routee is `NoRoutee`, which the router sends to dead letters
//   (Router.scala:128-137).
// - :64-93: two passes over the routees in order. A routee's score is
//   `Long.MaxValue - 1` when it is suspended; otherwise 1 when it processes a
//   message, plus 0 for an empty mailbox, or, for a mailbox with messages, its
//   number of messages in the second pass and `Long.MaxValue - 3` (unknown) in the
//   first. A score of 0 wins at once (:89). Otherwise the routee with a strictly
//   lower score than the best so far becomes the proposal, and the second pass
//   starts from the first pass's proposal (:90-91).
// A local actor that has stopped keeps the dead-letter mailbox
// (dispatch/AbstractDispatcher.scala:282, dispatch/Mailboxes.scala:54-61). That
// mailbox is closed but not suspended (dispatch/Mailbox.scala:48,54,140), has no
// message and does not process one, so its score is 0 and a stopped routee that
// comes first wins at once (:89). It is so even when the actor was suspended as
// it stopped (a failure that its supervisor stops, `Kill`): the swap drops the
// suspension with the old mailbox.
//
// fraktor closes the mailbox in place when the actor has stopped
// (`finish_terminate`), and a mailbox closed while suspended keeps its suspend
// count. A load here therefore carries `closed` and `suspended` apart, and the
// score reads `closed` first: a closed mailbox reads as the dead-letter mailbox
// whatever its suspend count.
//
// :73-74 replaces a proposal that is terminated after the second pass by a random
// routee. A stopped routee scores 0 and wins at once, so the proposal is
// terminated only when the routee stops between the read and that check, on
// another thread. This model has no such race, so it has no such step;
// `SmallestMailboxScan::settle` and its Lean theorems cover that decision.
//
// Specs: SmallestMailboxSpec.scala:28 (idleActorTest) and the cases of
// crates/fraktor-actor/tests/smallest_mailbox_spec.rs and
// crates/fraktor-actor/tests/smallest_mailbox_contract_test.rs: a routee
// processing a message loses to idle ones (idleOverProcessingTest,
// idleHeadOverProcessingTest), the second pass counts the messages
// (fewestQueuedTest), a suspended routee scores just below `Long.MaxValue`
// (suspendedTest), a stopped routee scores 0 (terminatedFirstTest,
// allTerminatedTest), also when it stopped while suspended (killedFirstTest,
// suspendedThenStoppedTest), and an empty pool sends to dead letters
// (emptyPoolTest).
//
// Boundaries: router_select_reentry.qnt owns `NoRoutee` at the routed endpoint and
// re-entry from the routing logic.
//
// Rust-specific checks (docs/guides/testing-and-verification.md 4.1, principle 2):
// - In flight: a routee that processes a message (`process` to `finish`) is the
//   one the runs route around; the routee itself sends while it processes.
// - Undelivered drop: a message routed to a stopped routee goes to dead letters
//   (`send` to a closed routee), and so do the messages a routee held when it
//   stopped (`terminate`).
// - Re-entry: the processing routee sends to its own router from its `receive`.
module smallest_mailbox_routing {
  type Load = { closed: bool, suspended: bool, processing: bool, queued: int }
  type Scan = { pick: int, score: int, hit: bool }

  // Long.MaxValue and the two scores below it of SmallestMailbox.scala:79,85.
  pure val Big = 1000000
  pure val MaxRoutees = 3
  pure val MaxQueued = 3

  var loads: List[Load]
  var deadLetters: int
  var picks: List[int]
  var lastAction: str
  // The loads the last send selected from, and its pick (-1 for dead letters).
  var lastLoads: List[Load]
  var lastPick: int

  pure val Idle: Load = { closed: false, suspended: false, processing: false, queued: 0 }

  // The score of SmallestMailbox.scala:78-87, reading `closed` first. `bug` names
  // a broken selection that only the negative controls use.
  pure def scoreWith(l: Load, deep: bool, bug: str): int =
    if (bug == "suspendedFirst" and l.suspended) Big - 1
    else if (l.closed) (if (bug == "closedAsSuspended") Big - 1 else 0)
    else if (l.suspended) Big - 1
    else (if (l.processing) 1 else 0)
      + (if (l.queued == 0) 0 else if (deep) l.queued else Big - 3)

  pure def score(l: Load, deep: bool): int = scoreWith(l, deep, "none")

  // One pass in routee order (SmallestMailbox.scala:76-91).
  pure def scan(ls: List[Load], deep: bool, bug: str, start: Scan): Scan =
    range(0, MaxRoutees).foldl(start, (acc, i) =>
      if (acc.hit or i >= ls.length() or (bug == "skipsHead" and i == 0)) acc
      else {
        val s = scoreWith(ls[i], deep, bug)
        if (s == 0) { pick: i, score: 0, hit: true }
        else if (s >= acc.score) acc
        else { pick: i, score: s, hit: false }
      })

  // The proposal after both passes (SmallestMailbox.scala:70-75).
  pure def proposal(ls: List[Load], bug: str): Scan = {
    val first = scan(ls, false, bug, { pick: -1, score: Big, hit: false })
    if (first.hit or bug == "shallowOnly") first else scan(ls, true, bug, first)
  }

  pure def firstZero(ls: List[Load]): int =
    range(0, MaxRoutees).foldl(-1, (found, i) =>
      if (found < 0 and i < ls.length() and score(ls[i], false) == 0) i else found)

  action init = all {
    loads' = [],
    deadLetters' = 0,
    picks' = [],
    lastAction' = "init",
    lastLoads' = [],
    lastPick' = -1,
  }

  action unchangedLast = all {
    lastLoads' = lastLoads,
    lastPick' = lastPick,
  }

  action setup(n: int): bool = all {
    lastAction == "init",
    0 <= n and n <= MaxRoutees,
    loads' = range(0, MaxRoutees).foldl([], (acc, i) => if (i < n) acc.append(Idle) else acc),
    deadLetters' = deadLetters,
    picks' = picks,
    lastAction' = "setup",
    unchangedLast,
  }

  // A message reaches the router, which sends it to the proposal, or to dead
  // letters when there is no routee or the proposal is closed.
  action send: bool = {
    val p = proposal(loads, "none")
    val pick = if (loads.length() == 0) -1 else p.pick
    val lost = pick < 0 or loads[pick].closed
    all {
      lastAction != "init",
      pick < 0 or loads[pick].queued < MaxQueued,
      loads' = if (lost) loads else loads.replaceAt(pick, { ...loads[pick], queued: loads[pick].queued + 1 }),
      deadLetters' = if (lost) deadLetters + 1 else deadLetters,
      picks' = picks.append(pick),
      lastAction' = "send",
      lastLoads' = loads,
      lastPick' = pick,
    }
  }

  // A message sent straight to a routee, not through the router.
  action enqueue(i: int): bool = all {
    0 <= i and i < loads.length(),
    not(loads[i].closed),
    loads[i].queued < MaxQueued,
    loads' = loads.replaceAt(i, { ...loads[i], queued: loads[i].queued + 1 }),
    deadLetters' = deadLetters,
    picks' = picks,
    lastAction' = "enqueue",
    unchangedLast,
  }

  // A routee takes its next message and processes it until `finish`.
  action process(i: int): bool = all {
    0 <= i and i < loads.length(),
    not(loads[i].closed),
    not(loads[i].suspended),
    not(loads[i].processing),
    loads[i].queued > 0,
    loads' = loads.replaceAt(i, { ...loads[i], processing: true, queued: loads[i].queued - 1 }),
    deadLetters' = deadLetters,
    picks' = picks,
    lastAction' = "process",
    unchangedLast,
  }

  action finish(i: int): bool = all {
    0 <= i and i < loads.length(),
    loads[i].processing,
    loads' = loads.replaceAt(i, { ...loads[i], processing: false }),
    deadLetters' = deadLetters,
    picks' = picks,
    lastAction' = "finish",
    unchangedLast,
  }

  // A routee that does not process a message stops; its messages go to dead
  // letters and its mailbox closes, suspended or not.
  action terminate(i: int): bool = all {
    0 <= i and i < loads.length(),
    not(loads[i].closed),
    not(loads[i].processing),
    loads' = loads.replaceAt(i, { ...loads[i], closed: true, queued: 0 }),
    deadLetters' = deadLetters + loads[i].queued,
    picks' = picks,
    lastAction' = "terminate",
    unchangedLast,
  }

  // A routee with an empty queue gets `Kill`: it fails, its mailbox is
  // suspended for the supervisor, which stops it (`ActorKilledException`, the
  // default decider), so its mailbox closes while suspended. Requiring
  // `queued == 0` matches FIFO delivery of `Kill` without dropping earlier
  // messages as dead letters.
  action kill(i: int): bool = all {
    0 <= i and i < loads.length(),
    not(loads[i].closed),
    not(loads[i].suspended),
    not(loads[i].processing),
    loads[i].queued == 0,
    loads' = loads.replaceAt(i, { ...loads[i], closed: true, suspended: true }),
    deadLetters' = deadLetters,
    picks' = picks,
    lastAction' = "kill",
    unchangedLast,
  }

  // A routee's mailbox is suspended, as while its failure awaits its supervisor.
  action suspend(i: int): bool = all {
    0 <= i and i < loads.length(),
    not(loads[i].closed),
    not(loads[i].suspended),
    not(loads[i].processing),
    loads' = loads.replaceAt(i, { ...loads[i], suspended: true }),
    deadLetters' = deadLetters,
    picks' = picks,
    lastAction' = "suspend",
    unchangedLast,
  }

  action resume(i: int): bool = all {
    0 <= i and i < loads.length(),
    not(loads[i].closed),
    loads[i].suspended,
    loads' = loads.replaceAt(i, { ...loads[i], suspended: false }),
    deadLetters' = deadLetters,
    picks' = picks,
    lastAction' = "resume",
    unchangedLast,
  }

  action step = {
    nondet n = 0.to(MaxRoutees).oneOf()
    nondet i = 0.to(MaxRoutees - 1).oneOf()
    any {
      setup(n),
      send,
      enqueue(i),
      process(i),
      finish(i),
      terminate(i),
      kill(i),
      suspend(i),
      resume(i),
    }
  }

  val sent = lastAction == "send" and lastLoads.length() > 0

  // A routee with score 0 wins, the first one in order (SmallestMailbox.scala:89).
  val zeroFirst = not(sent) or firstZero(lastLoads) < 0 or lastPick == firstZero(lastLoads)
  // Without one, the pick has the lowest score of the second pass.
  val lowestScore = not(sent) or firstZero(lastLoads) >= 0
    or 0.to(MaxRoutees - 1).forall(i =>
      i >= lastLoads.length() or score(lastLoads[lastPick], true) <= score(lastLoads[i], true))

  val invariant = zeroFirst and lowestScore

  // SmallestMailboxSpec.scala:28: the busy routee processes a message, has one
  // more queued, and the next three messages avoid it.
  run idleActorTest = init
    .then(setup(3))
    .then(send)
    .then(process(0))
    .then(enqueue(0))
    .then(send)
    .then(send)
    .then(send)
    .then(finish(0))
    .expect(invariant and picks == [0, 1, 2, 1])

  // A processing routee with an empty mailbox loses to idle ones.
  run idleOverProcessingTest = init
    .then(setup(3))
    .then(send)
    .then(process(0))
    .then(send)
    .then(send)
    .then(finish(0))
    .expect(invariant and picks == [0, 1, 2])

  // A live, empty routee at the head wins over a processing routee behind it.
  run idleHeadOverProcessingTest = init
    .then(setup(3))
    .then(enqueue(1))
    .then(process(1))
    .then(enqueue(2))
    .then(send)
    .then(finish(1))
    .expect(invariant and picks == [0])

  // The second pass counts the queued messages.
  run fewestQueuedTest = init
    .then(setup(3))
    .then(enqueue(0))
    .then(enqueue(0))
    .then(enqueue(1))
    .then(enqueue(2))
    .then(enqueue(2))
    .then(send)
    .expect(invariant and picks == [1])

  run emptyPoolTest = init
    .then(setup(0))
    .then(send)
    .expect(invariant and picks == [-1] and deadLetters == 1)

  // A suspended routee scores just below `Long.MaxValue`.
  run suspendedTest = init
    .then(setup(2))
    .then(enqueue(1))
    .then(suspend(0))
    .then(send)
    .then(resume(0))
    .then(send)
    .expect(invariant and picks == [1, 0])

  // A stopped routee that comes first scores 0 and wins at once (#2671).
  run terminatedFirstTest = init
    .then(setup(3))
    .then(terminate(0))
    .then(enqueue(1))
    .then(enqueue(2))
    .then(enqueue(2))
    .then(send)
    .expect(invariant and picks == [0] and deadLetters == 1)

  // Every routee stopped: the first one scores 0 too.
  run allTerminatedTest = init
    .then(setup(2))
    .then(terminate(0))
    .then(terminate(1))
    .then(send)
    .expect(invariant and picks == [0] and deadLetters == 1)

  // A routee stopped by `Kill` closes while suspended and still scores 0 (#2671).
  run killedFirstTest = init
    .then(setup(2))
    .then(kill(0))
    .then(enqueue(1))
    .then(send)
    .expect(invariant and picks == [0] and deadLetters == 1)

  // A routee that stops while suspended scores 0 too.
  run suspendedThenStoppedTest = init
    .then(setup(2))
    .then(suspend(0))
    .then(terminate(0))
    .then(enqueue(1))
    .then(send)
    .expect(invariant and picks == [0] and deadLetters == 1)
}
