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

// Filtering of replayed events by writer and sequence number (#2404, #2506).
//
// Pekko v2.0.0 source:
//   persistence/src/main/scala/org/apache/pekko/persistence/journal/ReplayFilter.scala
//     40-41    windowSize > 0 and maxOldWriters > 0 are required
//     75-78    buffer, old writers, current writer and its sequence number
//     85-88    a full window releases its first event
//     90-108   event from the current writer
//     110-123  event from an old writer
//     125-155  event from a new writer
//     167-179  buffered events are sent when the replay ends
//     187-198  a violation in Fail mode clears the buffer and ends the replay
//
// `pekko` follows those lines. `kernel` follows the Rust code, and `matchesPekko` compares them.
//
// Deliberate differences from Pekko:
//   - The window releases an event when it fills, not when the next event arrives. The kernel
//     returns events from a call and has no later message to wait for. The same events come out
//     in the same order.
//   - In Fail mode `push` returns an error, where Pekko sends ReplayMessagesFailure and cancels
//     the replay session. The kernel stops the recovery on that error.
module persistence_replay_filter {
  type Row = { seq: int, writer: str }
  type Config = { mode: str, window: int, maxOld: int }
  type Filter = {
    buffer: List[Row],
    emitted: List[Row],
    oldWriters: List[str],
    writer: str,
    seq: int,
    warnings: int,
    failed: bool,
  }

  // The last action with its arguments, so that a replay can repeat it.
  type Action =
    | Init
    | Configure({ mode: str, window: int, maxOld: int })
    | Push({ seq: int, writer: str })
    | Flush

  var lastAction: Action
  var config: Config
  var kernel: Filter
  var pekko: Filter
  var received: List[Row]
  var open: bool
  var configError: str
  // What a replay compares.
  var emitted: List[Row]
  var warnings: int
  var failed: bool

  pure val empty: Filter =
    { buffer: [], emitted: [], oldWriters: [], writer: "", seq: 0, warnings: 0, failed: false }

  pure def remembers(writers: List[str], writer: str): bool =
    writers.indices().exists(i => writers[i] == writer)

  pure def validateConfig(window: int, maxOld: int): str =
    if (window <= 0) "windowSize"
    else if (maxOld <= 0) "maxOldWriters"
    else ""

  // --- Pekko's receive ---

  pure def pekkoFail(f: Filter): Filter = { ...f, buffer: [], failed: true }

  pure def pekkoRelease(f: Filter, c: Config): Filter =
    if (f.buffer.length() == c.window)
      { ...f, buffer: f.buffer.tail(), emitted: f.emitted.append(f.buffer.head()) }
    else f

  pure def pekkoInvalid(f: Filter, c: Config, row: Row): Filter =
    if (c.mode == "fail") pekkoFail(f)
    else if (c.mode == "repair") { ...f, warnings: f.warnings + 1 }
    else { ...f, warnings: f.warnings + 1, buffer: f.buffer.append(row) }

  pure def pekkoNewWriter(f: Filter, c: Config, row: Row): Filter = {
    val named = if (f.writer != "" and not(f.oldWriters.remembers(f.writer))) f.oldWriters.append(f.writer) else f.oldWriters
    val known = if (named.length() > c.maxOld) named.tail() else named
    val issues = f.buffer.select(b => b.seq >= row.seq).length()
    if (issues > 0 and c.mode == "fail") pekkoFail(f)
    else {
      ...f,
      oldWriters: known,
      writer: row.writer,
      seq: row.seq,
      warnings: f.warnings + issues,
      buffer: (if (c.mode == "repair") f.buffer.select(b => b.seq < row.seq) else f.buffer).append(row),
    }
  }

  pure def pekkoReceive(before: Filter, c: Config, row: Row): Filter = {
    val f = pekkoRelease(before, c)
    if (before.failed) before
    else if (row.writer == f.writer) {
      if (row.seq < f.seq) pekkoInvalid(f, c, row)
      else { ...f, buffer: f.buffer.append(row), seq: row.seq }
    }
    else if (f.oldWriters.remembers(row.writer)) pekkoInvalid(f, c, row)
    else pekkoNewWriter(f, c, row)
  }

  // --- the Rust filter ---

  pure def cancel(f: Filter): Filter = { ...f, buffer: [], failed: true }

  pure def rejectRow(f: Filter, mode: str, row: Row): Filter =
    if (mode == "fail") cancel(f)
    else {
      ...f,
      warnings: f.warnings + 1,
      buffer: if (mode == "warn") f.buffer.append(row) else f.buffer,
    }

  pure def remember(writers: List[str], writer: str, maxOld: int): List[str] = {
    val grown = if (writer == "" or writers.remembers(writer)) writers else writers.append(writer)
    if (grown.length() > maxOld) grown.tail() else grown
  }

  pure def switchWriter(f: Filter, c: Config, row: Row): Filter = {
    val kept = f.buffer.select(b => b.seq < row.seq)
    val replaced = f.buffer.length() - kept.length()
    if (c.mode == "fail" and replaced > 0) cancel(f)
    else {
      ...f,
      warnings: f.warnings + replaced,
      buffer: (if (c.mode == "repair") kept else f.buffer).append(row),
      oldWriters: remember(f.oldWriters, f.writer, c.maxOld),
      writer: row.writer,
      seq: row.seq,
    }
  }

  pure def judge(f: Filter, c: Config, row: Row): Filter =
    if (f.oldWriters.remembers(row.writer)) rejectRow(f, c.mode, row)
    else if (f.writer != row.writer) switchWriter(f, c, row)
    else if (row.seq < f.seq) rejectRow(f, c.mode, row)
    else { ...f, seq: row.seq, buffer: f.buffer.append(row) }

  pure def pushRow(f: Filter, c: Config, row: Row): Filter =
    if (f.failed) f
    else {
      val judged = judge(f, c, row)
      if (judged.buffer.length() < c.window) judged
      else { ...judged, buffer: judged.buffer.tail(), emitted: judged.emitted.append(judged.buffer.head()) }
    }

  pure def flushed(f: Filter): Filter = { ...f, buffer: [], emitted: f.emitted.concat(f.buffer) }

  // --- actions ---

  action init = all {
    lastAction' = Init,
    config' = { mode: "none", window: 1, maxOld: 1 },
    kernel' = empty,
    pekko' = empty,
    received' = [],
    open' = false,
    configError' = "",
    emitted' = [],
    warnings' = 0,
    failed' = false,
  }

  action configure(mode: str, window: int, maxOld: int): bool = {
    val err = validateConfig(window, maxOld)
    val valid = err == ""
    all {
      config.mode == "none",
      lastAction' = Configure({ mode: mode, window: window, maxOld: maxOld }),
      config' = if (valid) { mode: mode, window: window, maxOld: maxOld } else { mode: "rejected", window: window, maxOld: maxOld },
      kernel' = kernel,
      pekko' = pekko,
      received' = received,
      open' = valid,
      configError' = err,
      emitted' = emitted,
      warnings' = warnings,
      failed' = failed,
    }
  }

  action push(seq: int, writer: str): bool = {
    val row = { seq: seq, writer: writer }
    val after = pushRow(kernel, config, row)
    all {
      open,
      lastAction' = Push({ seq: seq, writer: writer }),
      config' = config,
      kernel' = after,
      pekko' = pekkoReceive(pekko, config, row),
      received' = received.append(row),
      open' = open,
      configError' = configError,
      emitted' = after.emitted,
      warnings' = after.warnings,
      failed' = after.failed,
    }
  }

  action flush: bool = {
    val after = flushed(kernel)
    all {
      open,
      lastAction' = Flush,
      config' = config,
      kernel' = after,
      pekko' = flushed(pekko),
      received' = received,
      open' = false,
      configError' = configError,
      emitted' = after.emitted,
      warnings' = after.warnings,
      failed' = after.failed,
    }
  }

  action step = any {
    {
      nondet mode = oneOf(Set("repair", "warn", "fail"))
      nondet window = oneOf(Set(0, 1, 2, 4))
      nondet maxOld = oneOf(Set(0, 1, 2))
      configure(mode, window, maxOld)
    },
    {
      nondet seq = oneOf(1.to(4))
      nondet writer = oneOf(Set("", "a", "b", "c"))
      all { received.length() < 5, push(seq, writer) }
    },
    flush,
  }

  // --- invariants ---

  val delivered = kernel.emitted.concat(kernel.buffer)

  // The Rust filter has released what Pekko has released or still holds, in the same order.
  val matchesPekko = and {
    delivered == pekko.emitted.concat(pekko.buffer),
    kernel.warnings == pekko.warnings,
    kernel.failed == pekko.failed,
  }

  // Zero bounds are never accepted (`ReplayFilter.scala:40-41`).
  val positiveBoundsOnly = open implies (config.window > 0 and config.maxOld > 0 and configError == "")

  val zeroConfigRefused = match lastAction {
    | Configure(c) =>
      if (c.window <= 0) not(open) and configError == "windowSize"
      else if (c.maxOld <= 0) not(open) and configError == "maxOldWriters"
      else open and configError == ""
    | _ => true
  }

  // One writer after another, each continuing from the numbers of the writer before it. A row
  // without a writer comes from before the journal recorded writers.
  val correctHistory = received.indices().forall(i => received.indices().forall(j => i < j implies and {
    received[i].seq <= received[j].seq,
    received[i].writer != received[j].writer implies and {
      received[i].seq < received[j].seq,
      received.indices().forall(k => k > j implies received[k].writer != received[i].writer),
    },
  }))

  val correctHistoryIsKept = correctHistory implies and {
    delivered == received,
    kernel.warnings == 0,
    not(kernel.failed),
  }

  val lossIsReported = delivered != received implies kernel.warnings > 0 or kernel.failed

  val warnKeepsEverything = config.mode == "warn" implies delivered == received and not(kernel.failed)

  val repairNeverFails = config.mode == "repair" implies not(kernel.failed)

  val invariant = and {
    matchesPekko,
    positiveBoundsOnly,
    zeroConfigRefused,
    correctHistoryIsKept,
    lossIsReported,
    warnKeepsEverything,
    repairNeverFails,
  }

  // --- runs ---

  pure def row(seq: int, writer: str): Row = { seq: seq, writer: writer }

  run rejectZeroWindowTest = init
    .then(configure("repair", 0, 10))
    .expect(invariant and not(open) and configError == "windowSize")

  run rejectZeroMaxOldWritersTest = init
    .then(configure("repair", 10, 0))
    .expect(invariant and not(open) and configError == "maxOldWriters")

  run unitBoundsWorkTest = init
    .then(configure("repair", 1, 1))
    .then(push(1, "a"))
    .then(push(2, "b"))
    .then(push(3, "a"))
    .then(flush)
    .expect(invariant and warnings == 1 and emitted == [row(1, "a"), row(2, "b")])

  run repairGoesBackTest = init
    .then(configure("repair", 100, 10))
    .then(push(1, "a"))
    .then(push(2, "a"))
    .then(push(3, "a"))
    .then(push(2, "a"))
    .then(push(4, "a"))
    .then(flush)
    .expect(invariant and warnings == 1 and emitted == [row(1, "a"), row(2, "a"), row(3, "a"), row(4, "a")])

  run warnGoesBackTest = init
    .then(configure("warn", 100, 10))
    .then(push(1, "a"))
    .then(push(3, "a"))
    .then(push(2, "a"))
    .then(flush)
    .expect(invariant and warnings == 1 and emitted == [row(1, "a"), row(3, "a"), row(2, "a")])

  run failGoesBackTest = init
    .then(configure("fail", 2, 10))
    .then(push(1, "a"))
    .then(push(3, "a"))
    .then(push(2, "a"))
    .then(push(4, "a"))
    .then(flush)
    .expect(invariant and failed and emitted == [row(1, "a")])

  // A new writer after every restart, more writers than the filter remembers, and equal numbers.
  run restartsKeepHistoryTest = init
    .then(configure("repair", 2, 2))
    .then(push(1, ""))
    .then(push(2, "d"))
    .then(push(2, "d"))
    .then(push(3, "c"))
    .then(push(4, "b"))
    .then(push(6, "a"))
    .then(flush)
    .expect(invariant and correctHistory and emitted == received)

  run overlapRepairTest = init
    .then(configure("repair", 100, 10))
    .then(push(13, "a"))
    .then(push(14, "a"))
    .then(push(15, "a"))
    .then(push(14, "b"))
    .then(push(15, "b"))
    .then(push(16, "a"))
    .then(flush)
    .expect(invariant and warnings == 3 and emitted == [row(13, "a"), row(14, "b"), row(15, "b")])

  // The new writer continues from its own numbers, not from the highest one seen.
  run overlapWarnTest = init
    .then(configure("warn", 100, 10))
    .then(push(1, "a"))
    .then(push(3, "a"))
    .then(push(1, "b"))
    .then(push(2, "b"))
    .then(push(4, "a"))
    .then(flush)
    .expect(invariant and warnings == 3 and emitted == received)

  run overlapFailTest = init
    .then(configure("fail", 100, 10))
    .then(push(1, "a"))
    .then(push(2, "a"))
    .then(push(2, "b"))
    .expect(invariant and failed and emitted == [])

  // The first event left the window before the new writer arrived.
  run overlapOutsideWindowTest = init
    .then(configure("repair", 2, 10))
    .then(push(1, "a"))
    .then(push(2, "a"))
    .then(push(1, "b"))
    .then(flush)
    .expect(invariant and warnings == 1 and emitted == [row(1, "a"), row(1, "b")])

  // The writer seen first is forgotten first, so it counts as new again.
  run forgottenWriterTest = init
    .then(configure("repair", 100, 2))
    .then(push(1, "d"))
    .then(push(2, "c"))
    .then(push(3, "b"))
    .then(push(4, "a"))
    .then(push(5, "c"))
    .then(push(5, "d"))
    .then(flush)
    .expect(invariant and warnings == 1 and emitted == [row(1, "d"), row(2, "c"), row(3, "b"), row(4, "a"), row(5, "d")])
}
