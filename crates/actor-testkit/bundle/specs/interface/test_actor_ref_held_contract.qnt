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

// Reads of a `TestActorRef` whose instance is held for a supervision
// decision (item 1737). `test_actor_ref.qnt` models one actor and its probe
// order; this module adds the supervision chain above it.
//
// The chain is a deciding root, `A`, `B` and the read actor `C`, each the
// parent of the next. A failure of `A`, `B` or `C` waits for its parent's
// decision. Until then Pekko keeps every instance below the failed actor in
// place: the failure suspends the subtree and clears no actor field
// (dungeon/FaultHandling.scala:124-128, 215-235), and `underlyingActor`
// returns the field at once while the mailbox is open
// (TestActorRef.scala:124-133). A restart of `C` whose `post_restart` fails
// keeps the fresh instance, marks `C` failed fatally and waits for a second
// decision (dungeon/FaultHandling.scala:278-301). Outside a held decision
// the port reads through a probe, which runs after the user messages queued
// before it (the order `test_actor_ref.qnt` checks as I4).
//
// `initFatalB` starts from a `B` marked failed fatally: a restart of `B`
// whose `post_restart` failed, before `C` was started, and a second restart
// that succeeded. No restart clears the mark, and a later failure of `B`
// keeps it in place of a perpetrator (dungeon/FaultHandling.scala:79-87,
// 215-225), yet it suspends `C` and waits for a decision like any other.
// A restart of the marked `B` skips `pre_restart`, so it does not stop `C`
// but restarts it as a surviving child (dungeon/FaultHandling.scala:92-105,
// 278-293).
//
// A decision is one step: it settles every run it causes, so no read falls
// between a restart of `A` or `B` and the stop of `C` it brings. The one
// exception is a restart of `C` whose `post_restart` fails: the step ends
// with the second decision pending. The deciders answer `Restart` or `Stop`
// as the step picks; `test_actor_ref.qnt` covers the default strategy,
// which stops an actor whose `post_restart` failed.
module test_actor_ref_held {
  type Read = { kind: str, gen: int, failures: int, count: int }

  pure val MaxUser = 3
  pure val MaxQueue = 2
  pure val NoRead: Read = { kind: "none", gen: 0, failures: 0, count: 0 }

  // The read actor `C` and its current instance.
  var cAlive: bool
  var cGen: int
  var cFailures: int
  var cCount: int
  var cQueue: int
  var cFatal: bool
  // Whether `B` carries the fatal mark of an earlier failed restart.
  var bFatal: bool
  // The failure that waits for a decision: "none", "A", "B" or "C".
  var pending: str
  // Whether the next restart of `C` fails in `post_restart`.
  var fatalArmed: bool
  var decisions: int
  var userSent: int
  var lastRead: Read
  // Model-only bookkeeping.
  var readMovedDecision: bool
  var readSkippedQueue: bool

  action initWith(markB: bool): bool = all {
    bFatal' = markB,
    cAlive' = true,
    cGen' = 1,
    cFailures' = 0,
    cCount' = 0,
    cQueue' = 0,
    cFatal' = false,
    pending' = "none",
    fatalArmed' = false,
    decisions' = 0,
    userSent' = 0,
    lastRead' = NoRead,
    readMovedDecision' = false,
    readSkippedQueue' = false,
  }

  action init = initWith(false)

  action initFatalB = initWith(true)

  val held = cAlive and pending != "none"
  // `C` runs on CallingThread while `A` and `B` are hand-driven: `C`'s mailbox
  // is suspended immediately when `C` itself or its direct parent `B` fails,
  // whereas `A`'s `Suspend` to `B` waits in `B`'s hand-driven mailbox.
  val cSuspended = cAlive and (pending == "B" or pending == "C")

  val current: Read = { kind: "value", gen: cGen, failures: cFailures, count: cCount }

  action keepGhosts = all {
    readMovedDecision' = readMovedDecision,
    readSkippedQueue' = readSkippedQueue,
  }

  // `who` fails on a message it handles at once; the failure waits for its
  // parent. `C`'s next restart fails in `post_restart` when `fatalRestart`.
  action raise(who: str, fatalRestart: bool): bool = all {
    cAlive,
    pending == "none",
    cQueue == 0,
    pending' = who,
    cFailures' = if (who == "C") cFailures + 1 else cFailures,
    fatalArmed' = (who == "C" and fatalRestart),
    cAlive' = cAlive,
    cGen' = cGen,
    cCount' = cCount,
    cQueue' = cQueue,
    cFatal' = cFatal,
    bFatal' = bFatal,
    decisions' = decisions,
    userSent' = userSent,
    lastRead' = lastRead,
    keepGhosts,
  }

  action sendUserWith(syncWhenRunning: bool): bool = all {
    cAlive,
    userSent < MaxUser,
    (cSuspended or not(syncWhenRunning)) implies cQueue < MaxQueue,
    cCount' = if (not(cSuspended) and syncWhenRunning) cCount + 1 else cCount,
    cQueue' = if (cSuspended or not(syncWhenRunning)) cQueue + 1 else cQueue,
    userSent' = userSent + 1,
    cAlive' = cAlive,
    cGen' = cGen,
    cFailures' = cFailures,
    cFatal' = cFatal,
    bFatal' = bFatal,
    pending' = pending,
    fatalArmed' = fatalArmed,
    decisions' = decisions,
    lastRead' = lastRead,
    keepGhosts,
  }

  action sendUser = sendUserWith(true)

  // The pending failure's parent decides. A restart or a stop of `A` or
  // `B` stops `C` with them, except that a restart of a `B` marked failed
  // fatally restarts `C`; a restart of `C` builds the next instance, which
  // then handles the queued messages, unless its `post_restart` fails.
  action decide(directive: str): bool = all {
    pending != "none",
    val restartsC = directive == "Restart" and (pending == "C" or (pending == "B" and bFatal))
    val failsAgain = restartsC and fatalArmed
    all {
      cAlive' = restartsC,
      cGen' = if (restartsC) cGen + 1 else cGen,
      cFailures' = if (restartsC) 0 else cFailures,
      cCount' = if (restartsC and not(failsAgain)) cQueue else if (restartsC) 0 else cCount,
      cQueue' = if (restartsC and failsAgain) cQueue else 0,
      cFatal' = (cFatal or failsAgain),
      pending' = if (failsAgain) "C" else "none",
      fatalArmed' = false,
    },
    bFatal' = bFatal,
    decisions' = decisions + 1,
    userSent' = userSent,
    lastRead' = lastRead,
    keepGhosts,
  }

  // A read of `C`. A stopped `C` makes it panic. A held instance is
  // returned at once and its queued messages stay queued; otherwise the
  // probe runs after them.
  action readWith(direct: bool, settleFirst: bool): bool = all {
    val settles = settleFirst and held
    // A decision a read drives answers `Restart`, which keeps `C` alive
    // only when it restarts `C` itself or a `B` marked failed fatally.
    val restartsC = settles and (pending == "C" or (pending == "B" and bFatal))
    all {
      cAlive' = (cAlive and not(settles and not(restartsC))),
      pending' = if (settles) "none" else pending,
      decisions' = if (settles) decisions + 1 else decisions,
      cGen' = if (restartsC) cGen + 1 else cGen,
      cFailures' = if (restartsC) 0 else cFailures,
      cFatal' = cFatal,
      bFatal' = bFatal,
      fatalArmed' = if (settles) false else fatalArmed,
      readMovedDecision' = (readMovedDecision or settles),
      val drains = cAlive and not(held) and not(direct)
      all {
        cCount' = if (restartsC) cQueue else if (drains) cCount + cQueue else cCount,
        cQueue' = if (settles or drains) 0 else cQueue,
        lastRead' =
          if (not(cAlive) or (settles and not(restartsC))) { kind: "terminated", gen: 0, failures: 0, count: 0 }
          else if (settles) { kind: "value", gen: cGen + 1, failures: 0, count: cQueue }
          else if (drains) { kind: "value", gen: cGen, failures: cFailures, count: cCount + cQueue }
          else current,
        readSkippedQueue' = (readSkippedQueue or (cAlive and not(held) and direct and cQueue > 0)),
      },
    },
    userSent' = userSent,
  }

  action read = readWith(false, false)

  action step = any {
    nondet who = Set("A", "B", "C").oneOf()
    nondet fatalRestart = Set(true, false).oneOf()
    raise(who, fatalRestart),
    sendUser,
    read,
    nondet directive = Set("Restart", "Stop").oneOf()
    decide(directive),
  }

  // ---- Invariants. ----

  // A read of a held instance moves no decision.
  val readKeepsDecisions = not(readMovedDecision)
  // A read outside a held decision sees every message queued before it.
  val readKeepsOrder = not(readSkippedQueue)
  val pendingOnlyWhileAlive = pending == "none" or cAlive
  // On CallingThread (#259, #1972), `sendUser` runs synchronously whenever `C`'s
  // mailbox is not suspended, so no user message sits queued then.
  val synchronousWhileRunning = not(cSuspended) implies cQueue == 0

  val invariant = readKeepsDecisions and readKeepsOrder and pendingOnlyWhileAlive and synchronousWhileRunning

  // ---- Bugs the negative controls inject. ----

  // Before item 1737: every read goes through the probe, which drives the
  // pending decision before it is processed.
  action bugProbeDrivesEveryDecision = readWith(false, true)

  // 5d5f9c2ce: only `C`'s own non-fatal failure is read off the instance.
  action bugOwnFailureOnly = readWith(false, not(pending == "C" and not(cFatal)))

  // 4a100d8d7: `C`'s own non-fatal failure and its parent's are read off
  // the instance, but not a failed grandparent or a fatal restart.
  action bugParentOnly = readWith(false, not((pending == "C" and not(cFatal)) or pending == "B"))

  // 220cdd5a6: the ancestors are read off the instance only when they
  // recorded a perpetrator, so a failure of a `B` marked failed fatally goes
  // through the probe. `C`'s own fatal mark still reads it directly, since
  // `B`'s failure suspends `C`.
  action bugAncestorPerpetratorOnly = readWith(false, pending == "B" and bFatal and not(cFatal))

  // Pre-#259 negative control: `sendUser` queues instead of running
  // synchronously on CallingThread while `C` is running.
  action bugSendUserQueuesWhileRunning = sendUserWith(false)

  // ---- Runs. ----

  // The read actor's own failure: the failed instance, no decision moved.
  run heldOwnFailureTest =
    init
      .then(raise("C", false))
      .then(read)
      .expect(lastRead == { kind: "value", gen: 1, failures: 1, count: 0 } and decisions == 0 and invariant)
      .then(decide("Restart"))
      .then(read)
      .expect(lastRead == { kind: "value", gen: 2, failures: 0, count: 0 } and decisions == 1 and invariant)

  // The parent's failure suspends `C`: its instance, no decision moved.
  run heldByParentTest =
    init
      .then(raise("B", false))
      .then(read)
      .expect(lastRead == { kind: "value", gen: 1, failures: 0, count: 0 } and decisions == 0 and invariant)
      .then(decide("Restart"))
      .then(read)
      .expect(lastRead.kind == "terminated" and decisions == 1 and invariant)

  // The grandparent's failure suspends the whole subtree.
  run heldByGrandparentTest =
    init
      .then(raise("A", false))
      .then(read)
      .expect(lastRead == { kind: "value", gen: 1, failures: 0, count: 0 } and decisions == 0 and invariant)
      .then(decide("Stop"))
      .then(read)
      .expect(lastRead.kind == "terminated" and decisions == 1 and invariant)

  // A failed `post_restart` keeps the fresh instance for the second decision.
  run heldAfterFatalRestartTest =
    init
      .then(raise("C", true))
      .then(decide("Restart"))
      .expect(pending == "C" and cFatal and cGen == 2)
      .then(read)
      .expect(lastRead == { kind: "value", gen: 2, failures: 0, count: 0 } and decisions == 1 and invariant)

  // The fatal mark stays after recovery, yet a read of the running actor
  // waits for the messages queued before it.
  run fatalRecoveryKeepsOrderTest =
    init
      .then(raise("C", true))
      .then(sendUser)
      .then(decide("Restart"))
      .then(decide("Restart"))
      .expect(pending == "none" and cFatal and cGen == 3 and cCount == 1)
      .then(sendUser)
      .then(read)
      .expect(lastRead == { kind: "value", gen: 3, failures: 0, count: 2 } and invariant)

  // A message queued while `C` is held waits; the read does not run it.
  run heldReadLeavesQueueTest =
    init
      .then(raise("B", false))
      .then(sendUser)
      .then(read)
      .expect(lastRead.count == 0 and cQueue == 1 and invariant)

  // The second decision after a fatal restart may stop `C`.
  run stopAfterFatalRestartTest =
    init
      .then(raise("C", true))
      .then(decide("Restart"))
      .then(decide("Stop"))
      .then(read)
      .expect(lastRead.kind == "terminated" and decisions == 2 and invariant)

  // A failure of a `B` marked failed fatally holds `C` like any other, and
  // the restart of `B` then restarts `C`, which runs the queued message.
  run heldByFatallyMarkedParentTest =
    initFatalB
      .then(raise("B", false))
      .then(sendUser)
      .then(read)
      .expect(lastRead == { kind: "value", gen: 1, failures: 0, count: 0 } and decisions == 0 and invariant)
      .then(decide("Restart"))
      .expect(cAlive and cGen == 2 and cCount == 1 and pending == "none")
      .then(read)
      .expect(lastRead == { kind: "value", gen: 2, failures: 0, count: 1 } and decisions == 1 and invariant)

  // A stop of the marked `B` stops `C` with it.
  run stopFatallyMarkedParentTest =
    initFatalB
      .then(raise("B", false))
      .then(decide("Stop"))
      .then(read)
      .expect(lastRead.kind == "terminated" and decisions == 1 and invariant)

  run bugProbeDrivesEveryDecisionTest =
    init
      .then(raise("C", false))
      .then(bugProbeDrivesEveryDecision)
      .expect(not(readKeepsDecisions))

  run bugOwnFailureOnlyTest =
    init
      .then(raise("B", false))
      .then(bugOwnFailureOnly)
      .expect(not(readKeepsDecisions) and lastRead.kind == "terminated")

  run bugParentOnlyGrandparentTest =
    init
      .then(raise("A", false))
      .then(bugParentOnly)
      .expect(not(readKeepsDecisions) and lastRead.kind == "terminated")

  run bugParentOnlyFatalTest =
    init
      .then(raise("C", true))
      .then(decide("Restart"))
      .then(bugParentOnly)
      .expect(not(readKeepsDecisions) and lastRead.gen == 3)

  run bugAncestorPerpetratorOnlyTest =
    initFatalB
      .then(raise("B", false))
      .then(bugAncestorPerpetratorOnly)
      .expect(not(readKeepsDecisions) and lastRead.gen == 2)

  run bugSendUserQueuesWhileRunningTest =
    init
      .then(bugSendUserQueuesWhileRunning)
      .expect(not(synchronousWhileRunning) and not(invariant))
}
