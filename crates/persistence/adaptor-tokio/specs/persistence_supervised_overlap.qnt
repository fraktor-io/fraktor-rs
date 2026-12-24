// SPDX-License-Identifier: Apache-2.0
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

// spec-kind: interface
// Storage calls that overlap under one Tokio supervisor (#2444).
//
// Pekko v2.0.0 sources (persistence/src/main):
// - scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:242-271, 489 (the journal actor
//   hands the requests to the store one by one in the order of its mailbox, and does not wait for their ends)
// - actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-294, Dispatcher.scala:146-171 and
//   actor/src/main/resources/reference.conf:622 (one run of a mailbox takes up to five requests on one thread of the
//   dispatcher, so a request that blocks this thread delays the requests behind it)
// - AsyncWriteJournal.scala:80, 230-236, 271, 366-372, 427-435 (the ends of earlier journal requests run on the other
//   threads of the dispatcher and do not pass through the journal actor, so a blocked request does not delay them)
// - AsyncWriteJournal.scala:86-99 and actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:804-857
//   (a call that exceeds its limit fails for the caller, goes on in the store, and its late result is dropped)
// - AsyncWriteJournal.scala:230-244, 579-600 and resources/reference.conf:160-173 (by default the replies
//   to writes go through a resequencer, which holds a reply until every earlier write has its reply)
// - AsyncWriteJournal.scala:330-376, 426-438 and snapshot/SnapshotStore.scala:50-125 (replays, deletions and
//   snapshot calls do not go through the resequencer)
// - snapshot/SnapshotStore.scala:65-84 (the end of a save is a message to the snapshot store actor, which then answers
//   the caller, so a save that blocks the thread of this actor delays the replies to the saves before it)
// - AsyncWriteJournal.scala:501-506 (a recovery does not wait for the end of an outstanding write)
// - Eventsourced.scala:362-372, 920-922 (the actor waits for the reply to its previous write)
//
// Deliberate differences:
// - A caller can cancel a call, also before the store has it. Pekko has no such request.
// - A journal call that exceeds its limit while its first poll blocks the thread fails for the caller at once. In Pekko
//   the journal actor replies only after the call to the plugin has returned (AsyncWriteJournal.scala:257-271).
// - The calls run on the runtime of the application, which can stop while they are open (#2586). They then fail for
//   the caller at once, and the store can lose the calls that it has not finished. Pekko runs the plugins on a
//   dispatcher that it owns and that does not shut down while it has work
//   (actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-305, 597-626).
//
// A run of the mailbox takes one of the threads that Tokio has for work that blocks. On a worker, the plugin could also
// hold back the replies to earlier calls, because a worker does not share the task that it woke last (#2706).
// A runtime with a single thread runs the mailbox on that thread, so everything waits for a plugin that blocks, as on a
// dispatcher of Pekko with one thread. The model does not cover that.
//
// The model has no clock. persistence_operation_timeouts.qnt has one (#2420). For a journal call that has started, "cancel" also stands for a call that
// exceeds its limit: both fail for the caller at once and go on in the store. The failure of a save at its limit goes
// through the snapshot store like its other ends, so "answer" stands for it. persistence_failed_snapshot_save.qnt has
// these ends and the deletion that follows a failure (#2491). As in Pekko, the limit of a write, a deletion, a read of
// the highest sequence number, or a snapshot call starts just before the call to the store
// (AsyncWriteJournal.scala:257-258, 348-349, 426-428, SnapshotStore.scala:54-109). Such a call behind a blocked one
// has no limit of its own yet. The test
// the_timeout_of_a_call_counts_from_the_moment_when_the_store_receives_it covers that.
//
// An outstanding write can still be stored after the next recovery, as in Pekko. A stopped actor, a new writer UUID
// for each recovery (#2400) and the replay filter (#2404) handle that case. This model does not cover it.
module persistence_supervised_overlap {
  type Action =
    | Init({ ordered: bool })
    // A call that "blocks" keeps its thread in its first poll until the release. Behind another such call, it does so
    // as soon as it is its turn.
    | Submit({ id: str, kind: str, pid: str, blocks: bool })
    | Release({ id: str })
    | Answer({ id: str })
    | Cancel({ id: str })
    | StopRuntime

  var lastAction: Action
  // write-response-global-order
  var ordered: bool
  // The requests arrive in the order "a", "b", "c". The IDs have no other meaning, so no case is lost.
  var kinds: str -> str
  var pids: str -> str
  // The place of each call among the calls that the stores have received, or 0 before that.
  var handed: str -> int
  // The number of calls that the stores have received.
  var received: int
  // The calls that block a thread, or that will block it when they start.
  var blocked: Set[str]
  // The calls that ended in the store, also when nobody waits for them.
  var finished: Set[str]
  // The end of each call for the supervisor.
  var outcomes: str -> str
  // What the caller sees. A "held" call has ended, but its reply waits for an earlier write, or, after a save, for the
  // saves that block the thread of the snapshot store.
  var phases: str -> str
  // The calls that the store answered and the calls that the caller cancelled.
  var answers: Set[str]
  var cancels: Set[str]
  // The blocking saves that the snapshot store takes before the end of each save, which is a message to it.
  var behind: str -> Set[str]
  // Whether the runtime of the calls has stopped.
  var stopped: bool
  // The place of each reply to a write among these replies, or 0 before that. Always 0 when they have no order.
  var replied: str -> int

  pure val IDS = Set("a", "b", "c")
  pure val KINDS = Set("write", "replay", "saveSnapshot")
  pure val PIDS = Set("account-1", "account-2")

  pure def isEarlier(one: str, other: str): bool = or {
    one == "a" and other != "a",
    one == "b" and other == "c",
  }

  pure def count(holds: str => bool): int =
    (if (holds("a")) 1 else 0) + (if (holds("b")) 1 else 0) + (if (holds("c")) 1 else 0)

  // Written out, because the model checker handles that faster than a quantifier over a set.
  pure def every(holds: str => bool): bool = and { holds("a"), holds("b"), holds("c") }
  pure def some(holds: str => bool): bool = or { holds("a"), holds("b"), holds("c") }
  // Each pair of an earlier and a later request.
  pure def everyPair(holds: (str, str) => bool): bool = and { holds("a", "b"), holds("a", "c"), holds("b", "c") }

  pure def mapIds(value: str => a): str -> a = Map("a" -> value("a"), "b" -> value("b"), "c" -> value("c"))

  pure def isEnded(phase: str): bool = or { phase == "answered", phase == "cancelled", phase == "stopped" }

  pure def isRunningWrite(kindOf: str -> str, ends: str -> str, id: str): bool =
    kindOf.get(id) == "write" and ends.get(id) == "running"

  pure def waitsForWrite(kindOf: str -> str, ends: str -> str, id: str): bool =
    kindOf.get(id) == "write" and some(o => isEarlier(o, id) and isRunningWrite(kindOf, ends, o))

  pure def visible(isOrdered: bool, kindOf: str -> str, ends: str -> str, before: str -> Set[str]): str -> str =
    mapIds(id =>
      if (isOrdered and isEnded(ends.get(id)) and waitsForWrite(kindOf, ends, id)) "held"
      else if (ends.get(id) == "running" and before.get(id) != Set()) "held"
      else ends.get(id)
    )

  // A write has its reply after every earlier write and before every later one, so its place is its rank.
  pure def reply(isOrdered: bool, kindOf: str -> str, seen: str -> str): str -> int =
    mapIds(id =>
      if (isOrdered and kindOf.get(id) == "write" and isEnded(seen.get(id)))
        1 + count(o => isEarlier(o, id) and kindOf.get(o) == "write")
      else 0
    )

  def isSubmitted(id: str): bool = outcomes.get(id) != "none"
  def isPending(id: str): bool = isSubmitted(id) and handed.get(id) == 0
  def isOpen(id: str): bool = phases.get(id) == "running" or phases.get(id) == "held"
  // The snapshot store receives the saves, and the journal the other calls.
  def samePlugin(id: str, kind: str): bool = (kinds.get(id) == "saveSnapshot") == (kind == "saveSnapshot")

  val open = IDS.filter(isOpen)
  val nextId = if (not(isSubmitted("a"))) "a" else if (not(isSubmitted("b"))) "b" else "c"

  // An actor waits for the reply to its previous call of a kind before it makes the next one.
  def actorIsFree(kind: str, pid: str): bool =
    every(id => not(isOpen(id) and kinds.get(id) == kind and pids.get(id) == pid))

  action initWith(isOrdered: bool): bool = all {
    lastAction' = Init({ ordered: isOrdered }),
    ordered' = isOrdered,
    kinds' = mapIds(_ => "none"),
    pids' = mapIds(_ => "none"),
    handed' = mapIds(_ => 0),
    received' = 0,
    blocked' = Set(),
    finished' = Set(),
    outcomes' = mapIds(_ => "none"),
    phases' = mapIds(_ => "none"),
    answers' = Set(),
    cancels' = Set(),
    behind' = mapIds(_ => Set()),
    stopped' = false,
    replied' = mapIds(_ => 0),
  }

  action init = {
    nondet isOrdered = Set(true, false).oneOf()
    initWith(isOrdered)
  }

  action submit(id: str, kind: str, pid: str, blocks: bool): bool = {
    val isBehind = some(o => isPending(o) and samePlugin(o, kind))
    val nextKinds = kinds.set(id, kind)
    val nextOutcomes = outcomes.set(id, if (stopped) "stopped" else "running")
    val nextPhases = visible(ordered, nextKinds, nextOutcomes, behind)
    all {
      id == nextId and not(isSubmitted(id)),
      actorIsFree(kind, pid),
      not(blocks and stopped),
      lastAction' = Submit({ id: id, kind: kind, pid: pid, blocks: blocks }),
      ordered' = ordered,
      kinds' = nextKinds,
      pids' = pids.set(id, pid),
      handed' = if (blocks or isBehind or stopped) handed else handed.set(id, received + 1),
      received' = if (blocks or isBehind or stopped) received else received + 1,
      blocked' = if (blocks) blocked.union(Set(id)) else blocked,
      finished' = finished,
      outcomes' = nextOutcomes,
      phases' = nextPhases,
      answers' = answers,
      cancels' = cancels,
      behind' = behind,
      stopped' = stopped,
      replied' = reply(ordered, nextKinds, nextPhases),
    }
  }

  // The first poll of the call that blocks the thread of its plugin ends. The calls behind it start in the order of
  // their requests, up to the next one that blocks.
  // This also holds on a stopped runtime, because the same run of the mailbox hands them over.
  // The ends of earlier saves that the snapshot store gets behind this call only now reach their callers.
  action release(id: str): bool = {
    def sharesPlugin(o) = samePlugin(o, kinds.get(id))
    def blocksToo(o) = o != id and o.in(blocked) and sharesPlugin(o)
    val starting = IDS.filter(o =>
      isPending(o) and sharesPlugin(o) and not(blocksToo(o)) and not(some(p => isEarlier(p, o) and blocksToo(p)))
    )
    val nextBehind = mapIds(o => behind.get(o).exclude(Set(id)))
    val nextOutcomes = mapIds(o =>
      if (outcomes.get(o) == "running" and behind.get(o) == Set(id)) "answered" else outcomes.get(o)
    )
    all {
      id.in(blocked),
      not(some(o => isEarlier(o, id) and blocksToo(o))),
      lastAction' = Release({ id: id }),
      ordered' = ordered, kinds' = kinds, pids' = pids,
      handed' = mapIds(o =>
        if (o.in(starting)) received + 1 + count(p => p.in(starting) and isEarlier(p, o)) else handed.get(o)
      ),
      received' = received + count(o => o.in(starting)),
      blocked' = blocked.exclude(Set(id)),
      finished' = finished,
      outcomes' = nextOutcomes,
      phases' = visible(ordered, kinds, nextOutcomes, nextBehind),
      answers' = answers,
      cancels' = cancels,
      behind' = nextBehind,
      stopped' = stopped,
      replied' = replied,
    }
  }

  action answer(id: str): bool = {
    val before = if (kinds.get(id) == "saveSnapshot") IDS.filter(o => o.in(blocked) and samePlugin(o, kinds.get(id)))
      else Set()
    val nextBehind = behind.set(id, before)
    val nextOutcomes = if (before != Set()) outcomes else
      outcomes.set(id, if (outcomes.get(id) == "running") "answered" else outcomes.get(id))
    val nextPhases = visible(ordered, kinds, nextOutcomes, nextBehind)
    all {
      not(stopped),
      handed.get(id) > 0,
      not(id.in(answers)),
      lastAction' = Answer({ id: id }),
      ordered' = ordered, kinds' = kinds, pids' = pids,
      handed' = handed,
      received' = received,
      blocked' = blocked,
      finished' = finished.union(Set(id)),
      outcomes' = nextOutcomes,
      phases' = nextPhases,
      answers' = answers.union(Set(id)),
      cancels' = cancels,
      behind' = nextBehind,
      stopped' = stopped,
      replied' = reply(ordered, kinds, nextPhases),
    }
  }

  action cancel(id: str): bool = {
    val nextOutcomes = outcomes.set(id, "cancelled")
    val nextPhases = visible(ordered, kinds, nextOutcomes, behind)
    all {
      outcomes.get(id) == "running",
      lastAction' = Cancel({ id: id }),
      ordered' = ordered, kinds' = kinds, pids' = pids,
      handed' = handed,
      received' = received,
      blocked' = blocked,
      finished' = finished,
      outcomes' = nextOutcomes,
      phases' = nextPhases,
      answers' = answers,
      cancels' = cancels.union(Set(id)),
      behind' = behind,
      stopped' = stopped,
      replied' = reply(ordered, kinds, nextPhases),
    }
  }

  // The runtime drops every task, also the calls that no store has received yet.
  action stopRuntime: bool = {
    val nextOutcomes = mapIds(id => if (outcomes.get(id) == "running") "stopped" else outcomes.get(id))
    val nextPhases = visible(ordered, kinds, nextOutcomes, behind)
    all {
      not(stopped),
      lastAction' = StopRuntime,
      ordered' = ordered, kinds' = kinds, pids' = pids,
      handed' = handed,
      received' = received,
      blocked' = blocked,
      finished' = finished,
      outcomes' = nextOutcomes,
      phases' = nextPhases,
      answers' = answers,
      cancels' = cancels,
      behind' = behind,
      stopped' = true,
      replied' = reply(ordered, kinds, nextPhases),
    }
  }

  action step = {
    nondet id = IDS.oneOf()
    nondet kind = KINDS.oneOf()
    nondet pid = PIDS.oneOf()
    nondet blocks = Set(true, false).oneOf()
    any {
      submit(nextId, kind, pid, blocks),
      release(id),
      answer(id),
      cancel(id),
      stopRuntime,
    }
  }

  // Each store receives its calls in the order of the requests, so a replay reads after an earlier write.
  val storeKeepsRequestOrder = everyPair((o, id) =>
    (handed.get(id) > 0 and samePlugin(o, kinds.get(id))) implies and {
      handed.get(o) > 0,
      handed.get(o) < handed.get(id),
    }
  )
  // Only a plugin that blocks its thread delays the start of a call, and only the calls behind the blocked one.
  val onlyBlockedPluginsDelay = every(id =>
    isPending(id) implies or {
      stopped,
      id.in(blocked),
      some(o => isEarlier(o, id) and o.in(blocked) and samePlugin(o, kinds.get(id))),
    }
  )
  val answeredCallsFinish = finished == answers
  val cancelledCallsStayCancelled = every(id => (outcomes.get(id) == "cancelled") == id.in(cancels))
  val writesOfOneIdAreSerialized = everyPair((o, id) => not(and {
    isOpen(o) and isOpen(id),
    kinds.get(o) == "write" and kinds.get(id) == "write",
    pids.get(o) == pids.get(id),
  }))
  val repliesKeepOrder = ordered implies everyPair((o, id) =>
    and {
      kinds.get(o) == "write" and kinds.get(id) == "write",
      isEnded(phases.get(id)),
    } implies and {
      replied.get(o) > 0,
      replied.get(o) < replied.get(id),
    }
  )
  val repliesAreHeldForAReason = every(id =>
    phases.get(id) == "held" implies or {
      ordered and waitsForWrite(kinds, outcomes, id),
      kinds.get(id) == "saveSnapshot" and some(o => o.in(blocked) and o != id and samePlugin(o, kinds.get(id))),
    }
  )
  // The snapshot store reports the end of a save after the blocking saves that it got before this end.
  val saveEndsKeepTheirPlace = every(id => phases.get(id) == "answered" implies behind.get(id) == Set())

  val stoppedRuntimeLeavesNoOpenCall = stopped implies every(id => not(isOpen(id)))

  // One negated "or" in place of an "and", so that the model checker proves it in one query and not in nine.
  val invariant = not(or {
    not(storeKeepsRequestOrder), not(onlyBlockedPluginsDelay), not(answeredCallsFinish),
    not(cancelledCallsStayCancelled), not(writesOfOneIdAreSerialized), not(repliesKeepOrder),
    not(repliesAreHeldForAReason), not(saveEndsKeepTheirPlace), not(stoppedRuntimeLeavesNoOpenCall),
  })

  run orderedRepliesTest = initWith(true)
    .then(submit("a", "write", "account-1", false)).then(submit("b", "write", "account-2", false))
    .then(answer("b"))
    .expect(phases.get("b") == "held" and not(actorIsFree("write", "account-2")))
    .then(answer("a"))
    .expect(open == Set())

  run unorderedRepliesTest = initWith(false)
    .then(submit("a", "write", "account-1", false)).then(submit("b", "write", "account-2", false))
    .then(answer("b"))
    .expect(phases.get("a") == "running" and phases.get("b") == "answered")
    .then(answer("a"))
    .expect(open == Set())

  run differentPluginsTest = initWith(true)
    .then(submit("a", "write", "account-1", false)).then(submit("b", "saveSnapshot", "account-1", false))
    .then(submit("c", "replay", "account-2", false))
    .expect(open == IDS and handed == Map("a" -> 1, "b" -> 2, "c" -> 3))
    .then(answer("c")).then(answer("b"))
    .expect(open == Set("a"))
    .then(answer("a"))

  run cancelTest = initWith(true)
    .then(submit("a", "write", "account-1", false)).then(submit("b", "write", "account-2", false))
    .then(cancel("a"))
    .expect(open == Set("b") and actorIsFree("write", "account-1"))
    .then(answer("a"))
    .expect(phases.get("a") == "cancelled" and finished == Set("a"))
    .then(submit("c", "write", "account-1", false)).then(answer("c"))
    .expect(phases.get("c") == "held")
    .then(answer("b"))
    .expect(open == Set())

  run blockedWriteTest = initWith(true)
    .then(submit("a", "write", "account-1", true)).then(cancel("a"))
    .expect(phases.get("a") == "cancelled")
    .then(submit("b", "replay", "account-1", false)).then(submit("c", "saveSnapshot", "account-1", false))
    .expect(handed == Map("a" -> 0, "b" -> 0, "c" -> 1))
    .then(release("a"))
    .expect(handed == Map("a" -> 2, "b" -> 3, "c" -> 1))
    .then(answer("b")).then(answer("c")).then(answer("a"))
    .expect(open == Set() and finished == IDS)

  // The caller of "b" waits for its reply when "b" starts, and "b" starts in the same run of the mailbox as "a" ends.
  run blockedOneAfterAnotherTest = initWith(true)
    .then(submit("a", "write", "account-1", true)).then(submit("b", "replay", "account-1", true))
    .then(submit("c", "replay", "account-2", false)).then(release("a"))
    .expect(handed == Map("a" -> 1, "b" -> 0, "c" -> 0))
    .then(cancel("b"))
    .expect(phases.get("b") == "cancelled")
    .then(release("b"))
    .expect(handed == Map("a" -> 1, "b" -> 2, "c" -> 3))

  // "b" starts just before "c" blocks the thread, and nobody waits for "c".
  run answeredBesideBlockedTest = initWith(true)
    .then(submit("a", "write", "account-1", true)).then(submit("b", "replay", "account-1", false))
    .then(submit("c", "replay", "account-2", true)).then(cancel("c")).then(release("a"))
    .expect(handed == Map("a" -> 1, "b" -> 2, "c" -> 0))
    .then(answer("b"))
    .expect(phases.get("b") == "answered" and finished == Set("b"))

  // "b" is the save of another actor. The end of "a" waits behind it, and the journal does not.
  run endOfASaveBehindABlockedOneTest = initWith(true)
    .then(submit("a", "saveSnapshot", "account-1", false)).then(submit("b", "saveSnapshot", "account-2", true))
    .then(answer("a"))
    .expect(phases.get("a") == "held" and finished == Set("a") and not(actorIsFree("saveSnapshot", "account-1")))
    .then(submit("c", "replay", "account-1", false)).then(answer("c"))
    .expect(phases == Map("a" -> "held", "b" -> "running", "c" -> "answered"))
    .then(release("b"))
    .expect(phases.get("a") == "answered" and handed == Map("a" -> 1, "b" -> 3, "c" -> 2))

  run endOfASaveBehindTwoBlockedOnesTest = initWith(true)
    .then(submit("a", "saveSnapshot", "account-1", false)).then(submit("b", "saveSnapshot", "account-2", true))
    .then(cancel("b")).then(submit("c", "saveSnapshot", "account-2", true)).then(answer("a")).then(release("b"))
    .expect(phases == Map("a" -> "held", "b" -> "cancelled", "c" -> "running"))
    .then(release("c"))
    .expect(phases.get("a") == "answered")

  run cancelledSaveBehindABlockedOneTest = initWith(true)
    .then(submit("a", "saveSnapshot", "account-1", false)).then(submit("b", "saveSnapshot", "account-2", true))
    .then(answer("a")).then(cancel("a"))
    .expect(phases.get("a") == "cancelled")
    .then(release("b"))
    .expect(phases.get("a") == "cancelled")

  run stoppedRuntimeTest = initWith(true)
    .then(submit("a", "write", "account-1", false)).then(submit("b", "replay", "account-1", false))
    .then(stopRuntime)
    .expect(open == Set() and replied == Map("a" -> 1, "b" -> 0, "c" -> 0))
    .then(submit("c", "write", "account-2", false))
    .expect(phases.get("c") == "stopped" and replied.get("c") == 2 and handed.get("c") == 0)
    .expect(finished == Set())

  run stoppedRuntimeWithHeldReplyTest = initWith(true)
    .then(submit("a", "write", "account-1", true)).then(submit("b", "write", "account-2", false))
    .then(cancel("b")).then(submit("c", "replay", "account-1", false))
    .expect(phases == Map("a" -> "running", "b" -> "held", "c" -> "running"))
    .then(stopRuntime)
    .expect(phases == Map("a" -> "stopped", "b" -> "cancelled", "c" -> "stopped"))
    .expect(replied == Map("a" -> 1, "b" -> 2, "c" -> 0))
    .then(release("a"))
    .expect(handed == Map("a" -> 1, "b" -> 2, "c" -> 3) and finished == Set())

  run sameIdTest = initWith(true)
    .then(submit("a", "write", "account-1", false))
    .expect(not(actorIsFree("write", "account-1")) and actorIsFree("write", "account-2"))
    .then(answer("a"))
    .expect(actorIsFree("write", "account-1"))
}
