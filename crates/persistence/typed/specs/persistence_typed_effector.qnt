// spec-kind: interface
// An aggregate that persists through `EventSourcedEffector`, seen from outside: `EffectorHost` and
// the hidden `EventSourcedStoreActor` (crates/persistence/typed/src/internal/). It follows Apache
// Pekko v2.0.0 `persistence-typed`:
// - `ReplayingEvents.scala` and `Running.scala:731-765`: commands wait during recovery and a write.
// - `StashManagement.scala:43-90`: a full stash drops the newest command, and waiting commands are
//   handled in the order of arrival, each before the next one.
// - `Running.scala:841-866`: a rejected or failed write fails the actor without its side effects.
// - `EventSourcedBehaviorImpl.scala:237-242`: an actor that stops clears the waiting commands without
//   a report.
// - `StashManagement.scala:77-90` and `StashBufferImpl.scala:232-248`: after a handler or a side
//   effect stopped the actor, the one command that is unstashed next goes to dead letters.
//
// Deliberate differences from Pekko:
// - Pekko has no effector. There, one `EventSourcedBehavior` handles commands and owns the journal
//   calls. Here the aggregate is an ordinary typed actor, and a hidden child actor owns the journal
//   calls, so a continuation runs in the aggregate after the store actor's reply.
// - Signals wait during recovery and a write. Pekko hands them to the signal handler at once
//   (`ReplayingEvents.scala:122-129`, `Running.scala:882-890`). The model has no signals.
// - A failure does not signal the aggregate before it fails (`ReplayingEvents.scala:271`,
//   `Running.scala:852,862`).
// - No recovery permit (`RequestingRecoveryPermit.scala:52-58`), and no restart that keeps the
//   waiting commands (`EventSourcedBehaviorImpl.scala:145-146,253`).
// - `Crash` has no counterpart: a journal call that panics ends the write as a failure.
//
// One action is one stimulus, and the aggregate then runs until it is idle. A `Persist` command
// stores one event. The continuation of a `Chain` command stores a second one.
module persistence_typed_effector {
  type Command = { id: int, kind: str }
  type Entry = { what: str, id: int }
  type Action = Init | Recover | FailRecovery | Send({ kind: str }) | Store | Reject | Fail | Crash

  pure val STASH_CAPACITY = 3
  pure val MAX_COMMANDS = 5
  pure val KINDS = Set("Read", "Persist", "Chain", "Stop")

  type Aggregate = {
    phase: str,
    waiting: List[Command],
    // Meaningful only while persisting.
    writing: Command,
    log: List[Entry],
    journal: List[int],
    // Commands published as dead letters, and waiting commands that ended without a report.
    deadLetters: int,
    cleared: int,
  }

  var lastAction: Action
  var aggregate: Aggregate
  var sent: int
  // Commands sent after the aggregate ended.
  var late: int
  // What a user observes: handled commands and fired continuations in order, stored events, commands
  // published as dropped or as dead letters, and whether the aggregate stopped.
  var log: List[Entry]
  var journal: List[int]
  var dropped: int
  var deadLetters: int
  var stopped: bool

  pure def handle(a: Aggregate, c: Command): Aggregate = {
    ...a,
    log: a.log.append({ what: "handled", id: c.id }),
    phase: if (c.kind == "Read") "Ready" else if (c.kind == "Stop") "Stopped" else "Persisting",
    writing: c,
  }

  // The waiting commands are handled in order until one of them starts a write or stops the aggregate.
  pure def drain(a: Aggregate): Aggregate =
    a.waiting.foldl({ ...a, waiting: [] }, (acc, c) =>
      if (acc.phase == "Ready") handle(acc, c)
      else if (acc.phase != "Stopped") { ...acc, waiting: acc.waiting.append(c) }
      else if (acc.deadLetters == a.deadLetters) { ...acc, deadLetters: acc.deadLetters + 1 }
      else { ...acc, cleared: acc.cleared + 1 })

  pure def stored(a: Aggregate): Aggregate = {
    val fired = {
      ...a,
      journal: a.journal.append(a.writing.id),
      log: a.log.append({ what: "fired", id: a.writing.id }),
    }
    if (a.writing.kind == "Chain") { ...fired, writing: { ...a.writing, kind: "Persist" } }
    else drain({ ...fired, phase: "Ready" })
  }

  pure def stopAfterFailure(a: Aggregate): Aggregate = {
    ...a,
    phase: "Failed",
    waiting: [],
    cleared: a.cleared + a.waiting.length(),
  }

  pure def ended(a: Aggregate): bool = a.phase == "Stopped" or a.phase == "Failed"

  action become(a: Aggregate): bool = all {
    aggregate' = a,
    log' = a.log,
    journal' = a.journal,
    deadLetters' = a.deadLetters,
    stopped' = ended(a),
  }

  action init = all {
    lastAction' = Init,
    become({
      phase: "Recovering", waiting: [], writing: { id: 0, kind: "Read" },
      log: [], journal: [], deadLetters: 0, cleared: 0,
    }),
    sent' = 0, dropped' = 0, late' = 0,
  }

  action recover = all {
    aggregate.phase == "Recovering",
    lastAction' = Recover,
    become(drain({ ...aggregate, phase: "Ready" })),
    sent' = sent, dropped' = dropped, late' = late,
  }

  action send(kind: str): bool = {
    val c = { id: sent + 1, kind: kind }
    val waits = aggregate.phase == "Recovering" or aggregate.phase == "Persisting"
    val fits = aggregate.waiting.length() < STASH_CAPACITY
    all {
      sent < MAX_COMMANDS,
      lastAction' = Send({ kind: kind }),
      become(
        if (aggregate.phase == "Ready") handle(aggregate, c)
        else if (waits and fits) { ...aggregate, waiting: aggregate.waiting.append(c) }
        else if (ended(aggregate)) { ...aggregate, deadLetters: aggregate.deadLetters + 1 }
        else aggregate
      ),
      sent' = sent + 1,
      dropped' = dropped + (if (waits and not(fits)) 1 else 0),
      late' = late + (if (ended(aggregate)) 1 else 0),
    }
  }

  action store = all {
    aggregate.phase == "Persisting",
    lastAction' = Store,
    become(stored(aggregate)),
    sent' = sent, dropped' = dropped, late' = late,
  }

  // The write or recovery in flight ends without a result: its continuation never fires.
  action end(phase: str, act: Action): bool = all {
    aggregate.phase == phase,
    lastAction' = act,
    become(stopAfterFailure(aggregate)),
    sent' = sent, dropped' = dropped, late' = late,
  }

  action failRecovery = end("Recovering", FailRecovery)
  action reject = end("Persisting", Reject)
  action failWrite = end("Persisting", Fail)
  action crash = end("Persisting", Crash)

  action step = any {
    recover,
    failRecovery,
    nondet kind = oneOf(KINDS)
    send(kind),
    store,
    reject,
    failWrite,
    crash,
  }

  // --- Invariants ---

  pure def idsOf(entries: List[Entry], what: str): List[int] =
    entries.select(e => e.what == what).foldl([], (ids, e) => ids.append(e.id))

  // A continuation fires once for each stored event, in the same order, and for nothing else.
  val firesOncePerEvent = idsOf(log, "fired") == journal

  // Commands are handled in the order they were sent.
  val handledInOrder = {
    val ids = idsOf(log, "handled")
    ids.indices().forall(i => i == 0 or ids[i - 1] < ids[i])
  }

  // A continuation directly follows its command or its own previous continuation, so no command is
  // handled while a write is in flight.
  val writesAreNotInterleaved =
    log.indices().forall(i => log[i].what == "fired" implies (i > 0 and log[i - 1].id == log[i].id))

  // An aggregate that can handle commands has none waiting.
  val readyLeavesNothingWaiting = aggregate.phase == "Ready" implies aggregate.waiting == []

  // Each command is handled, waits, is reported, or was waiting when the aggregate ended.
  val eachCommandHasOneFate = sent ==
    idsOf(log, "handled").length() + aggregate.waiting.length() + dropped + deadLetters + aggregate.cleared

  // Commands are cleared only by an end, and a failure reports none of them.
  val failureReportsNothing = not(aggregate.phase == "Stopped") implies deadLetters == late

  // A stop reports one waiting command before it clears the others.
  val stopReportsOne = aggregate.phase == "Stopped" implies {
    val reported = deadLetters - late
    reported <= 1 and (aggregate.cleared > 0 implies reported == 1)
  }

  val stashIsBounded = aggregate.waiting.length() <= STASH_CAPACITY

  val invariant = all {
    firesOncePerEvent,
    handledInOrder,
    writesAreNotInterleaved,
    readyLeavesNothingWaiting,
    eachCommandHasOneFate,
    failureReportsNothing,
    stopReportsOne,
    stashIsBounded,
  }

  // --- Runs ---

  run waitDuringRecoveryTest = init.then(send("Persist")).then(send("Read"))
    .expect(log == [] and aggregate.waiting.length() == 2)
    .then(recover).expect(log == [{ what: "handled", id: 1 }])
    .then(store).expect(log.length() == 3 and journal == [1])
    .then(send("Read")).expect(invariant and log.length() == 4)

  run waitDuringWriteTest = init.then(recover).then(send("Persist")).then(send("Persist")).then(send("Read"))
    .expect(log.length() == 1)
    .then(store).expect(log.length() == 3 and aggregate.waiting.length() == 1)
    .then(store).expect(invariant and log.length() == 5 and journal == [1, 2])

  run chainTest = init.then(recover).then(send("Chain")).then(send("Read"))
    .then(store).expect(log.length() == 2 and aggregate.phase == "Persisting")
    .then(store).expect(invariant and log.length() == 4 and journal == [1, 1])

  run overflowTest = init.then(send("Read")).then(send("Read")).then(send("Read"))
    .then(send("Read")).expect(dropped == 1)
    .then(recover).then(send("Read")).expect(invariant and idsOf(log, "handled") == [1, 2, 3, 5])

  run rejectTest = init.then(recover).then(send("Persist")).then(send("Read"))
    .then(reject).expect(stopped and journal == [] and deadLetters == 0)
    .then(send("Read")).expect(invariant and deadLetters == 1)

  run failTest = init.then(recover).then(send("Chain")).then(store)
    .then(failWrite).expect(invariant and stopped and journal == [1])

  run crashTest = init.then(recover).then(send("Persist")).then(send("Read"))
    .then(crash).expect(invariant and stopped and deadLetters == 0)

  run failRecoveryTest = init.then(send("Read"))
    .then(failRecovery).expect(invariant and stopped and log == [] and deadLetters == 0)

  // The oldest command that waits behind the stop is reported, and the other one is cleared.
  run stopWhileWaitingTest = init.then(recover).then(send("Persist")).then(send("Stop")).then(send("Read"))
    .then(send("Read"))
    .then(store).expect(stopped and log.length() == 3 and deadLetters == 1 and aggregate.cleared == 1)
    .then(send("Read")).expect(invariant and deadLetters == 2)

  run stopDuringRecoveryTest = init.then(send("Stop")).then(send("Read"))
    .then(recover).expect(invariant and stopped and log.length() == 1 and deadLetters == 1)
}
