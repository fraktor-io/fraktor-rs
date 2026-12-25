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

// How a journal actor answers writes that overlap (#2587). Internal model.
//
// Pekko v2.0.0 source:
//   persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala
//     46-52      the circuit breaker with its call timeout
//     80-99      a write past the breaker ends after the call timeout as well
//     240-326    each request takes its numbers at once, and is answered when its call has ended
//     576-600    the resequencer holds a response back until all earlier ones are sent
//   actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala
//     a call that ends after its timeout changes nothing, and neither does one of an open breaker
//
// Deliberate changes to Pekko's sequence:
//   - A request has one event, or one message that is only handed back. Its two responses are one
//     entry of `received`. They have numbers in a row, so nothing comes between them in order. Without
//     that order, the responses to two requests can mix. That is not modelled.
//   - The breaker does not close again. The model of the circuit breaker covers that.
//   - Without the order, the call timeout passes only while one write is open, because calls that time
//     out together may end in any order.
module persistence_journal_writes {
  // The last action with its arguments, so that a replay can repeat it.
  type Action =
    | Init({ ordered: bool })
    | Write({ deferred: bool, bypass: bool })
    | Finish({ number: int, succeeds: bool })
    | PassCallTimeout

  pure val MAX_WRITES = 4
  // The circuit breaker opens at this number of failures.
  pure val MAX_FAILURES = 2

  // `how` is "open", "done" or "failed".
  type Request = { deferred: bool, bypass: bool, how: str }
  type Response = { number: int, how: str }

  type Journal = {
    ordered: bool,
    writes: List[Request],
    // The calls of the plugin that have not ended. The actor can have given one up.
    running: Set[int],
    failures: int,
    called: List[int],
    received: List[Response],
  }

  var lastAction: Action
  var journal: Journal
  // What a replay compares: the writes that reached the plugin, and what the actor got.
  var called: List[int]
  var received: List[Response]

  pure def isOpen(journal: Journal): bool = journal.failures >= MAX_FAILURES

  pure def openWrites(journal: Journal): Set[int] =
    journal.writes.indices().filter(number => journal.writes[number].how == "open")

  // --- the responses ---

  // Sends the responses that no earlier write holds back.
  pure def resequence(journal: Journal): Journal =
    range(0, MAX_WRITES).foldl(journal, (before, number) =>
      if (number < before.writes.length() and before.received.length() == number and before.writes[number].how != "open")
        { ...before, received: before.received.append({ number: number, how: before.writes[number].how }) }
      else before)

  pure def answer(journal: Journal, number: int, how: str): Journal = {
    val answered = { ...journal, writes: journal.writes.replaceAt(number, { ...journal.writes[number], how: how }) }
    if (journal.ordered) resequence(answered)
    else { ...answered, received: answered.received.append({ number: number, how: how }) }
  }

  // --- the circuit breaker ---

  pure def count(journal: Journal, number: int, succeeds: bool): Journal =
    if (journal.writes[number].bypass or isOpen(journal)) journal
    else { ...journal, failures: if (succeeds) 0 else journal.failures + 1 }

  pure def end(journal: Journal, number: int, succeeds: bool): Journal =
    if (journal.writes[number].how != "open") journal
    else answer(count(journal, number, succeeds), number, if (succeeds) "done" else "failed")

  // --- actions ---

  action become(after: Journal): bool = all {
    journal' = after,
    called' = after.called,
    received' = after.received,
  }

  action start(ordered: bool): bool = all {
    lastAction' = Init({ ordered: ordered }),
    become({ ordered: ordered, writes: List(), running: Set(), failures: 0, called: List(), received: List() }),
  }

  action init = {
    nondet ordered = oneOf(Set(true, false))
    start(ordered)
  }

  // A message that is only handed back does not reach the plugin. An open breaker lets no write through
  // that does not bypass it.
  action write(deferred: bool, bypass: bool): bool = {
    val number = journal.writes.length()
    val reaches = not(deferred) and (bypass or not(isOpen(journal)))
    val asked = { ...journal, writes: journal.writes.append({ deferred: deferred, bypass: bypass, how: "open" }) }
    all {
      number < MAX_WRITES,
      lastAction' = Write({ deferred: deferred, bypass: bypass }),
      become(
        if (reaches) { ...asked, running: asked.running.union(Set(number)), called: asked.called.append(number) }
        else answer(asked, number, if (deferred) "done" else "failed")),
    }
  }

  // The call of the plugin ends. Nobody waits for it when it was given up.
  action finish(number: int, succeeds: bool): bool = all {
    journal.running.contains(number),
    lastAction' = Finish({ number: number, succeeds: succeeds }),
    become(end({ ...journal, running: journal.running.exclude(Set(number)) }, number, succeeds)),
  }

  action passCallTimeout = all {
    openWrites(journal) != Set(),
    journal.ordered or openWrites(journal).size() == 1,
    lastAction' = PassCallTimeout,
    become(range(0, MAX_WRITES).foldl(journal, (before, number) =>
      if (number < before.writes.length()) end(before, number, false) else before)),
  }

  action step = any {
    {
      nondet deferred = oneOf(Set(true, false))
      nondet bypass = oneOf(Set(true, false))
      write(deferred, bypass)
    },
    {
      nondet number = oneOf(journal.running)
      nondet succeeds = oneOf(Set(true, false))
      finish(number, succeeds)
    },
    passCallTimeout,
  }

  // --- invariants ---

  val inRequestOrder = journal.ordered implies
    received.indices().forall(place => received[place].number == place)

  val answeredOnce = received.indices().forall(place =>
    received.indices().forall(other => received[other].number == received[place].number implies other == place))

  val nothingIsHeldForever = openWrites(journal) == Set() implies received.length() == journal.writes.length()

  val everyWriteEndsInTime = lastAction == PassCallTimeout implies openWrites(journal) == Set()

  val bypassReachesThePlugin = journal.writes.indices().forall(number =>
    journal.writes[number].bypass and not(journal.writes[number].deferred) implies
      called.indices().exists(place => called[place] == number))

  val invariant = and {
    inRequestOrder,
    answeredOnce,
    nothingIsHeldForever,
    everyWriteEndsInTime,
    bypassReachesThePlugin,
  }

  // --- runs ---

  run responsesKeepTheirOrderTest = start(true)
    .then(write(false, false))
    .then(write(false, false))
    .then(finish(1, true))
    .expect(invariant and received == List())
    .then(finish(0, true))
    .expect(invariant and received == List({ number: 0, how: "done" }, { number: 1, how: "done" }))

  run responsesComeAsTheyEndTest = start(false)
    .then(write(false, false))
    .then(write(false, false))
    .then(finish(1, true))
    .then(finish(0, false))
    .expect(invariant and received == List({ number: 1, how: "done" }, { number: 0, how: "failed" }))

  run deferredMessageWaitsForItsTurnTest = start(true)
    .then(write(false, false))
    .then(write(true, false))
    .expect(invariant and received == List() and called == List(0))
    .then(finish(0, false))
    .expect(invariant and received == List({ number: 0, how: "failed" }, { number: 1, how: "done" }))

  run bypassingWriteEndsInTimeTest = start(true)
    .then(write(false, true))
    .then(write(false, false))
    .then(finish(1, true))
    .expect(invariant and received == List())
    .then(passCallTimeout)
    .expect(invariant and received == List({ number: 0, how: "failed" }, { number: 1, how: "done" }))

  run lateEndIsIgnoredTest = start(false)
    .then(write(false, true))
    .then(write(false, false))
    .then(finish(1, true))
    .then(passCallTimeout)
    .then(finish(0, true))
    .expect(invariant and received == List({ number: 1, how: "done" }, { number: 0, how: "failed" }))

  run openBreakerLetsOnlyBypassingWritesThroughTest = start(true)
    .then(write(false, false))
    .then(write(false, false))
    .then(passCallTimeout)
    .then(write(false, false))
    .expect(invariant and called == List(0, 1) and received.length() == 3)
    .then(write(false, true))
    .expect(invariant and called == List(0, 1, 3) and received.length() == 3)
    .then(finish(3, true))
    .expect(invariant and received[3] == { number: 3, how: "done" })
}
