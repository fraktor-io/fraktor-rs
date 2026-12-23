// spec-kind: interface
// An aggregate that persists through `EventSourcedEffector`, seen from outside: `EffectorHost` and
// the hidden `EventSourcedStoreActor` (crates/persistence/typed/src/internal/). It follows Apache
// Pekko v2.0.0 `persistence-typed`:
// - `ReplayingEvents.scala` and `Running.scala:731-765`: commands wait during recovery and a write.
// - `StashManagement.scala:93-105, 142-163` and `Running.scala:831-833, 1034-1036`: `unstashAll` only
//   counts the commands in the user's stash. After each handled command or stored write, one of them is
//   handled, before the commands that arrived during the write. A command that is stashed again waits
//   for the next `unstashAll`.
// - `StashManagement.scala:43-90`: a full stash drops the newest command, and waiting commands are
//   handled in the order of arrival, each before the next one.
// - `Running.scala:841-866`: a rejected or failed write fails the actor without its side effects.
// - `EventSourcedBehaviorImpl.scala:237-242`: an actor that stops clears the waiting commands without
//   a report.
// - `Running.scala:882-890`: the aggregate handles a signal at once, also during a write. An
//   unhandled termination ends it (`Behavior.scala:280-290`).
// - `Running.scala:757-762, 883-886`: after a request to stop, waiting commands are still handled and
//   later ones are unhandled.
// - `StashManagement.scala:77-90` and `StashBufferImpl.scala:232-248`: after a handler or a side
//   effect stopped the actor, the one command that is unstashed next goes to dead letters.
//
// Deliberate differences from Pekko:
// - Pekko has no effector. There, one `EventSourcedBehavior` handles commands and owns the journal
//   calls. Here the aggregate is an ordinary typed actor, and a hidden child actor owns the journal
//   calls, so a continuation runs in the aggregate after the store actor's reply.
// - A signal handler returns a behavior, which in Pekko it cannot (`EventSourcedBehavior.scala:149`).
//   `stopped` during a write stops the aggregate like Pekko after a `PoisonPill`: after the write and
//   the waiting commands. Another behavior fails the aggregate, because only events change the state.
// - Signals wait during recovery (#2513). Pekko hands them to the signal handler at once
//   (`ReplayingEvents.scala:122-129`). The model has no signals during recovery.
// - A failure does not signal the aggregate before it fails (`ReplayingEvents.scala:271`,
//   `Running.scala:852,862`).
// - No recovery permit (`RequestingRecoveryPermit.scala:52-58`), and no restart that keeps the
//   waiting commands (`EventSourcedBehaviorImpl.scala:145-146,253`).
// - Supervisors inside the aggregate. `FailRestart` fails with an error that one of them would restart,
//   and `FailResume` and `PersistFail` with an error that another one resumes. Pekko has none there: a
//   restart recovers from the journal again (`EventSourcedBehaviorImpl.scala:190-253`), and stopping
//   the children never stops the journal (`Supervision.scala:425-432`, `Persistence.scala:362-424`).
//   The effector cannot recover inside itself yet, so the aggregate fails instead (#2533). A resume
//   goes on with the state, except after a callback failed: Pekko applies the events before it runs a
//   side effect (`Running.scala:797-833, 1009-1041`), but here only the callback has the next state.
// - `Crash` has no counterpart: a journal call that panics ends the write as a failure.
//
// `StashRead` and `StashPersist` go to the aggregate's own stash, and come back as a `Read` or a
// `Persist`. `StashAgain` goes there whenever it is handled.
//
// One action is one stimulus, and the aggregate then runs until it is idle. A `Persist` command
// stores one event. The continuation of a `Chain` command stores a second one, and the continuation of
// a `PersistFail` command fails.
module persistence_typed_effector {
  type Command = { id: int, kind: str }
  type Entry = { what: str, id: int }
  type Action = Init | Recover | FailRecovery | Send({ kind: str }) | Signal({ kind: str }) | Store | Reject | Fail | Crash

  pure val STASH_CAPACITY = 3
  pure val MAX_COMMANDS = 5
  pure val MAX_SIGNALS = 2
  pure val KINDS = Set("Read", "Persist", "Chain", "Stop", "FailRestart", "FailResume", "PersistFail",
    "StashRead", "StashPersist", "StashAgain", "UnstashAll")
  // The most commands that one stimulus can take from both stashes: three `UnstashAll` that waited, and
  // two `StashAgain` for each of them.
  pure val MAX_TAKES = 9
  // What the handler does with the end of an actor that the aggregate watches.
  pure val REACTIONS = Set("Note", "Stop", "Switch", "Ignore")

  type Aggregate = {
    phase: str,
    waiting: List[Command],
    // The stash of the aggregate, and how many of its commands the last `UnstashAll` still takes.
    kept: List[Command],
    unstashing: int,
    // Meaningful only while persisting.
    writing: Command,
    log: List[Entry],
    journal: List[int],
    // The events that the aggregate's behavior knows, and those that it knew at the last command.
    state: List[int],
    held: List[int],
    // The last command sent before a signal handler returned `stopped` during a write, or 0.
    stopAfter: int,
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
  // The state that the last handled command saw.
  var held: List[int]
  var dropped: int
  var deadLetters: int
  // Commands published as unhandled, and signals sent.
  var unhandled: int
  var signals: int
  var stopped: bool

  pure def keep(a: Aggregate, c: Command, kind: str): Aggregate =
    { ...a, phase: "Ready", kept: a.kept.append({ ...c, kind: kind }) }

  pure def handle(a: Aggregate, c: Command, how: str): Aggregate = {
    val what =
      if (Set("StashRead", "StashPersist", "StashAgain").contains(c.kind)) "stashed"
      else if (c.kind == "UnstashAll") "opened"
      else how
    val handled = { ...a, log: a.log.append({ what: what, id: c.id }), held: a.state, writing: c }
    if (c.kind == "StashRead") keep(handled, c, "Read")
    else if (c.kind == "StashPersist") keep(handled, c, "Persist")
    else if (c.kind == "StashAgain") keep(handled, c, "StashAgain")
    else if (c.kind == "UnstashAll") { ...handled, phase: "Ready", unstashing: a.kept.length() }
    else if (c.kind == "FailRestart") stopAfterFailure(handled)
    else if (c.kind == "FailResume") { ...handled, phase: "Ready" }
    else { ...handled, phase: if (c.kind == "Read") "Ready" else if (c.kind == "Stop") "Stopped" else "Persisting" }
  }

  // The commands that the aggregate unstashes, and then the waiting ones, are handled in order until one
  // of them starts a write or stops the aggregate. A request to stop takes effect after the last of them.
  pure def drain(a: Aggregate): Aggregate = {
    val drained = range(0, MAX_TAKES).foldl(a, (acc, _) => takeNext(acc))
    if (drained.phase == "Stopped") reportOne(drained)
    else if (drained.phase == "Ready" and a.stopAfter > 0) { ...drained, phase: "Stopped" }
    else drained
  }

  pure def takeNext(a: Aggregate): Aggregate =
    if (a.phase == "Ready" and a.unstashing > 0)
      handle({ ...a, kept: a.kept.tail(), unstashing: a.unstashing - 1 }, a.kept.head(), "unstashed")
    else if (a.phase == "Ready" and a.waiting != []) handle({ ...a, waiting: a.waiting.tail() }, a.waiting.head(), "handled")
    else a

  // The command that is next goes to dead letters, and the other waiting ones end without a report. The
  // rest of the aggregate's own stash ends with it.
  pure def reportOne(a: Aggregate): Aggregate =
    if (a.unstashing > 0) {
      ...a, kept: a.kept.tail(), unstashing: 0, deadLetters: a.deadLetters + 1,
      waiting: [], cleared: a.cleared + a.waiting.length(),
    }
    else if (a.waiting != [])
      { ...a, waiting: [], deadLetters: a.deadLetters + 1, cleared: a.cleared + a.waiting.length() - 1 }
    else a

  pure def stored(a: Aggregate): Aggregate = {
    val fired = {
      ...a,
      journal: a.journal.append(a.writing.id),
      log: a.log.append({ what: "fired", id: a.writing.id }),
    }
    val applied = { ...fired, state: a.state.append(a.writing.id) }
    if (a.writing.kind == "PersistFail") stopAfterFailure(fired)
    else if (a.writing.kind == "Chain") { ...applied, writing: { ...a.writing, kind: "Persist" } }
    else drain({ ...applied, phase: "Ready" })
  }

  pure def stopAfterFailure(a: Aggregate): Aggregate = {
    ...a,
    phase: "Failed",
    waiting: [],
    cleared: a.cleared + a.waiting.length(),
  }

  pure def react(a: Aggregate, kind: str, lastSent: int): Aggregate =
    if (kind == "Ignore") stopAfterFailure(a)
    else if (kind == "Switch") stopAfterFailure({ ...a, log: a.log.append({ what: "switched", id: 0 }) })
    else if (kind == "Note") { ...a, log: a.log.append({ what: "noted", id: 0 }) }
    else {
      ...a,
      log: a.log.append({ what: "stopping", id: 0 }),
      phase: if (a.phase == "Ready") "Stopped" else a.phase,
      stopAfter: if (a.phase == "Persisting" and a.stopAfter == 0) lastSent else a.stopAfter,
    }

  pure def ended(a: Aggregate): bool = a.phase == "Stopped" or a.phase == "Failed"

  action become(a: Aggregate): bool = all {
    aggregate' = a,
    log' = a.log,
    journal' = a.journal,
    held' = a.held,
    deadLetters' = a.deadLetters,
    stopped' = ended(a),
  }

  action init = all {
    lastAction' = Init,
    become({
      phase: "Recovering", waiting: [], kept: [], unstashing: 0, writing: { id: 0, kind: "Read" },
      log: [], journal: [], state: [], held: [], stopAfter: 0, deadLetters: 0, cleared: 0,
    }),
    sent' = 0, dropped' = 0, late' = 0, unhandled' = 0, signals' = 0,
  }

  action recover = all {
    aggregate.phase == "Recovering",
    lastAction' = Recover,
    become(drain({ ...aggregate, phase: "Ready" })),
    sent' = sent, dropped' = dropped, late' = late, unhandled' = unhandled, signals' = signals,
  }

  action send(kind: str): bool = {
    val c = { id: sent + 1, kind: kind }
    val waits = aggregate.phase == "Recovering" or aggregate.phase == "Persisting"
    val refuses = aggregate.phase == "Persisting" and aggregate.stopAfter > 0
    val fits = aggregate.waiting.length() < STASH_CAPACITY
    all {
      sent < MAX_COMMANDS,
      lastAction' = Send({ kind: kind }),
      become(
        if (aggregate.phase == "Ready") drain(handle(aggregate, c, "handled"))
        else if (refuses) aggregate
        else if (waits and fits) { ...aggregate, waiting: aggregate.waiting.append(c) }
        else if (ended(aggregate)) { ...aggregate, deadLetters: aggregate.deadLetters + 1 }
        else aggregate
      ),
      sent' = sent + 1,
      dropped' = dropped + (if (waits and not(refuses) and not(fits)) 1 else 0),
      unhandled' = unhandled + (if (refuses) 1 else 0),
      signals' = signals,
      late' = late + (if (ended(aggregate)) 1 else 0),
    }
  }

  // An actor that the aggregate watches ends.
  action signal(kind: str): bool = all {
    aggregate.phase == "Ready" or aggregate.phase == "Persisting",
    signals < MAX_SIGNALS,
    lastAction' = Signal({ kind: kind }),
    become(react(aggregate, kind, sent)),
    sent' = sent, dropped' = dropped, late' = late, unhandled' = unhandled, signals' = signals + 1,
  }

  action store = all {
    aggregate.phase == "Persisting",
    lastAction' = Store,
    become(stored(aggregate)),
    sent' = sent, dropped' = dropped, late' = late, unhandled' = unhandled, signals' = signals,
  }

  // The write or recovery in flight ends without a result: its continuation never fires.
  action end(phase: str, act: Action): bool = all {
    aggregate.phase == phase,
    lastAction' = act,
    become(stopAfterFailure(aggregate)),
    sent' = sent, dropped' = dropped, late' = late, unhandled' = unhandled, signals' = signals,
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
    nondet reaction = oneOf(REACTIONS)
    signal(reaction),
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

  // An aggregate that can handle commands knows every stored event.
  val stateHasStoredEvents = aggregate.phase == "Ready" implies aggregate.state == journal

  pure def ascends(ids: List[int]): bool = ids.indices().forall(i => i == 0 or ids[i - 1] < ids[i])

  // Commands are handled in the order they were sent, and those from the stash among themselves.
  val handledInOrder = ascends(idsOf(log, "handled")) and ascends(idsOf(log, "unstashed"))

  pure val TAKEN = Set("handled", "stashed", "opened", "unstashed")

  // No command that arrived comes before those that the aggregate unstashes.
  val unstashedComesFirst = {
    val commands = log.select(e => TAKEN.contains(e.what))
    commands.indices().forall(i =>
      commands[i].what == "unstashed" implies (i > 0 and commands[i - 1].what != "handled"))
  }

  // An `UnstashAll` takes every command that was in the stash.
  val unstashTakesAll = aggregate.phase == "Ready" implies and {
    aggregate.unstashing == 0,
    log.indices().forall(i => log.indices().forall(j =>
      (log[i].what == "stashed" and log[j].what == "opened" and i < j) implies
        log.indices().exists(k => i < k and log[k].id == log[i].id))),
  }

  // An `UnstashAll` takes each command once, also when it is stashed again.
  val unstashTakesOnce = log.indices().forall(i =>
    log[i].what == "stashed" implies
      log.select(e => e == log[i]).length() <= 1 + log.select(e => e.what == "opened").length())

  // A continuation directly follows its command or its own previous continuation, so no command is
  // handled while a write is in flight.
  val writesAreNotInterleaved = {
    val commands = log.select(e => TAKEN.contains(e.what) or e.what == "fired")
    commands.indices().forall(i =>
      commands[i].what == "fired" implies (i > 0 and commands[i - 1].id == commands[i].id))
  }

  // The aggregate observes each signal at once, unless it ends without handling it.
  val signalsAreHandledAtOnce = {
    val observed = log.select(e => Set("noted", "stopping", "switched").contains(e.what)).length()
    observed == signals or (aggregate.phase == "Failed" and observed == signals - 1)
  }

  // An aggregate whose signal handler returned another behavior has failed.
  val signalsKeepTheBehavior =
    idsOf(log, "switched").length() > 0 implies aggregate.phase == "Failed"

  // A request to stop during a write takes effect, and only the commands sent before it are handled.
  val stopIsKept = aggregate.stopAfter > 0 implies and {
    aggregate.phase != "Ready",
    idsOf(log, "handled").indices().forall(i => idsOf(log, "handled")[i] <= aggregate.stopAfter),
    aggregate.waiting.indices().forall(i => aggregate.waiting[i].id <= aggregate.stopAfter),
  }

  // A stop cuts off neither the write nor the waiting commands.
  val stopFollowsTheWrite = aggregate.phase == "Stopped" implies and {
    aggregate.waiting == [],
    Set("Persist", "Chain").contains(aggregate.writing.kind) implies
      (journal.length() > 0 and journal[journal.length() - 1] == aggregate.writing.id),
  }

  // An aggregate that can handle commands has none waiting.
  val readyLeavesNothingWaiting = aggregate.phase == "Ready" implies aggregate.waiting == []

  // Each command is handled, waits in one of the stashes, is reported, or was waiting when the aggregate ended.
  val eachCommandHasOneFate = sent ==
    log.select(e => Set("handled", "opened", "unstashed").contains(e.what)).length() + aggregate.waiting.length() +
      aggregate.kept.length() + dropped + deadLetters + unhandled + aggregate.cleared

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
    stateHasStoredEvents,
    handledInOrder,
    unstashedComesFirst,
    unstashTakesAll,
    unstashTakesOnce,
    writesAreNotInterleaved,
    signalsAreHandledAtOnce,
    signalsKeepTheBehavior,
    stopIsKept,
    stopFollowsTheWrite,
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

  // The write of an unstashed command ends before the next one leaves the stash.
  run unstashWaitsForWriteTest = init.then(recover).then(send("StashPersist")).then(send("StashRead"))
    .then(send("UnstashAll")).expect(log.length() == 4 and aggregate.kept.length() == 1)
    .then(store).expect(invariant and log.length() == 6 and held == [1] and aggregate.kept == [])

  run unstashBeforeWaitingTest = init.then(recover).then(send("StashPersist")).then(send("StashPersist"))
    .then(send("UnstashAll")).then(send("Read"))
    .then(store).expect(idsOf(log, "unstashed") == [1, 2] and idsOf(log, "handled") == [])
    .then(store).expect(invariant and idsOf(log, "handled") == [4] and held == [1, 2])

  run unstashTakesOnceTest = init.then(recover).then(send("StashAgain")).then(send("StashRead"))
    .then(send("UnstashAll")).expect(idsOf(log, "stashed") == [1, 2, 1] and idsOf(log, "unstashed") == [2])
    .then(send("UnstashAll")).expect(invariant and idsOf(log, "stashed") == [1, 2, 1, 1])

  run unstashDuringUnstashTest = init.then(recover).then(send("StashPersist")).then(send("StashAgain"))
    .then(send("UnstashAll")).then(send("UnstashAll"))
    .then(store).expect(invariant and idsOf(log, "stashed") == [1, 2, 2, 2] and held == [1])

  run stopAfterUnstashTest = init.then(recover).then(send("StashPersist")).then(send("StashRead"))
    .then(send("UnstashAll")).then(signal("Stop")).expect(not(stopped))
    .then(store).expect(invariant and stopped and idsOf(log, "unstashed") == [1, 2] and deadLetters == 0)

  run failedWriteOfUnstashTest = init.then(recover).then(send("StashPersist")).then(send("StashRead"))
    .then(send("UnstashAll")).then(send("Read"))
    .then(reject).expect(invariant and stopped and idsOf(log, "unstashed") == [1] and deadLetters == 0)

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

  run restartInsideTest = init.then(recover).then(send("Persist")).then(store)
    .then(send("FailRestart")).expect(invariant and stopped and held == [1] and log.length() == 3)

  run restartInsideAfterWaitingTest = init.then(recover).then(send("Persist")).then(send("FailRestart"))
    .then(send("Read"))
    .then(store).expect(invariant and stopped and log.length() == 3 and aggregate.cleared == 1)

  run resumeInsideTest = init.then(recover).then(send("Persist")).then(store)
    .then(send("FailResume")).then(send("Read")).expect(invariant and not(stopped) and held == [1])

  run callbackFailureTest = init.then(recover).then(send("PersistFail")).then(send("Read"))
    .then(store).expect(invariant and stopped and journal == [1] and log.length() == 2)

  // The write fails after the aggregate handled the signal.
  run signalDuringWriteTest = init.then(recover).then(signal("Note")).then(send("Persist"))
    .then(signal("Note")).expect(log.length() == 3 and aggregate.phase == "Persisting")
    .then(failWrite).expect(invariant and stopped and log.length() == 3)

  run stopBySignalDuringWriteTest = init.then(recover).then(send("Persist")).then(send("Persist"))
    .then(signal("Stop")).then(send("Read")).expect(unhandled == 1)
    .then(signal("Note")).expect(log.length() == 3)
    .then(store).expect(not(stopped) and log.length() == 5)
    .then(store).expect(invariant and stopped and journal == [1, 2] and deadLetters == 0)

  run stopRequestDuringWriteTest = init.then(recover).then(send("Persist"))
    .then(signal("Stop")).expect(invariant and not(stopped))

  run stopBySignalWhenReadyTest = init.then(recover).then(signal("Stop")).expect(invariant and stopped)

  run unhandledTerminationTest = init.then(recover).then(send("Persist")).then(send("Read"))
    .then(signal("Ignore")).expect(invariant and stopped and journal == [] and aggregate.cleared == 1)

  // The error does not depend on the time: it comes when the aggregate is ready and during a write.
  run switchBySignalTest = init.then(recover).then(signal("Switch"))
    .expect(invariant and stopped and log.length() == 1)

  run switchBySignalDuringWriteTest = init.then(recover).then(send("Persist")).then(send("Read"))
    .then(signal("Switch")).expect(invariant and stopped and journal == [] and deadLetters == 0)
}
