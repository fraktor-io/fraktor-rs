// spec-kind: interface
// An aggregate that persists through `EventSourcedEffector`, seen from outside: `EffectorHost` and
// the hidden `EventSourcedStoreActor` (crates/persistence/typed/src/internal/). It follows Apache
// Pekko v2.0.0 `persistence-typed`:
// - `ReplayingEvents.scala` and `Running.scala:731-765`: commands wait during recovery and a write.
// - `StashManagement.scala:93-105, 142-163` and `Running.scala:831-833, 1034-1036`: `unstashAll` only
//   counts the commands in the user's stash. After each handled command or stored write, one of them is
//   handled, before the commands that arrived during the write. A command that is stashed again waits
//   for the next `unstashAll`.
// - `StashBufferImpl.scala:173-215`: an `unstash` of a number of commands passes each through its `wrap`
//   when it leaves the stash. A handler that unstashes again takes the next commands with its own
//   `wrap`, and the outer `unstash` goes on with the rest. As `StashManagement.scala:162-163` starts the
//   count again, a nested unstash limits the outer one to the commands that the stash held at that
//   time. In an ordinary typed actor the outer one keeps its count.
// - `StashManagement.scala:43-90`: a full stash drops the newest command, and waiting commands are
//   handled in the order of arrival, each before the next one.
// - `Running.scala:841-866`: a rejected or failed write fails the actor without its side effects. The
//   journal may have stored the events of a failed write all the same (`PersistentActor.scala:195-198`).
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
// `Persist`. `StashAgain` goes there whenever it is handled. `StashUnstash` and `StashUnstashOne` come
// back as an `UnstashAll` and an `UnstashOne`, so they unstash while an outer unstash still has
// commands to take. Each kind of unstash has a `wrap` that adds its mark to a command.
//
// One action is one stimulus, and the aggregate then runs until it is idle. `quint verify` checks three
// other modules, where each command that leaves a stash is a step of its own:
// `persistence_typed_effector_writes` here, `persistence_typed_effector_signals_steps` in
// `persistence_typed_effector_signals.qnt`, and `persistence_typed_effector_stash_steps` in
// `persistence_typed_effector_stash.qnt`. None of them has a stash together with a signal, a failure, or a
// `Stop` command. The runs have some of these.
//
// A `Persist` command stores one event. The continuation of a `Chain` command stores a second one, and
// the continuation of a `PersistFail` command fails.
module persistence_typed_effector_model {
  // `mark` is that of the unstash whose `wrap` the command passed through, or empty.
  type Command = { id: int, kind: str, mark: str }
  type Entry = { what: str, id: int }
  type Action = Init | Recover | FailRecovery | Send({ kind: str }) | Signal({ kind: str }) | Store | Reject | Fail | Crash
    | FailStored

  pure val STASH_CAPACITY = 3
  pure val MAX_COMMANDS = 5
  pure val MAX_SIGNALS = 2
  pure val KINDS = Set("Read", "Persist", "Chain", "Stop", "FailRestart", "FailResume", "PersistFail",
    "StashRead", "StashPersist", "StashAgain", "StashUnstash", "StashUnstashOne", "UnstashAll", "UnstashTwo")
  // At least the most commands that one stimulus can take from both stashes, which is 8.
  pure val MAX_TAKES = 9
  // What the handler does with the end of an actor that the aggregate watches.
  pure val REACTIONS = Set("Note", "Stop", "Switch", "Ignore")

  type Aggregate = {
    phase: str,
    waiting: List[Command],
    // The stash of the aggregate, how many of its commands an `UnstashOne` still takes, and how many an
    // `UnstashAll` or an `UnstashTwo` takes after it.
    kept: List[Command],
    inside: int,
    unstashing: int,
    // Meaningful only while persisting.
    writing: Command,
    log: List[Entry],
    journal: List[int],
    // The event that the journal stored although it reported a failure, or 0.
    unconfirmed: int,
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

  pure def wrapped(c: Command, mark: str): Command =
    { ...c, mark: if (c.mark == "") mark else "wrapped again" }

  pure val STASHES = Set("StashRead", "StashPersist", "StashAgain", "StashUnstash", "StashUnstashOne")
  pure val UNSTASHES = Set("UnstashAll", "UnstashTwo", "UnstashOne")
  pure val WRITES = Set("Persist", "Chain", "PersistFail")

  // What a command of the kind `kind` comes back as after it went to the stash.
  pure def stashedAs(kind: str): str =
    if (kind == "StashRead") "Read" else if (kind == "StashPersist") "Persist"
    else if (kind == "StashUnstash") "UnstashAll" else if (kind == "StashUnstashOne") "UnstashOne"
    else kind

  pure def atMost(count: int, limit: int): int = if (count < limit) count else limit

  pure def handle(a: Aggregate, c: Command): Aggregate = {
    val what =
      if (STASHES.contains(c.kind)) "stashed"
      else if (c.kind == "UnstashAll") "opened"
      else if (UNSTASHES.contains(c.kind)) "opened some"
      else if (c.mark == "") "handled" else c.mark
    val inStash = a.kept.length()
    val handled = {
      ...a,
      log: a.log.append({ what: what, id: c.id }),
      held: a.state,
      writing: c,
      kept: if (STASHES.contains(c.kind)) a.kept.append({ ...c, kind: stashedAs(c.kind), mark: "" }) else a.kept,
      // All unstashes together take at most the commands that the stash holds now.
      inside: if (c.kind == "UnstashOne") atMost(1, inStash) else a.inside,
      unstashing:
        if (c.kind == "UnstashAll") inStash
        else if (c.kind == "UnstashTwo") atMost(2, inStash)
        else if (c.kind == "UnstashOne" and inStash > 0) atMost(a.unstashing, inStash - 1)
        else a.unstashing,
      phase: if (WRITES.contains(c.kind)) "Persisting" else if (c.kind == "Stop") "Stopped" else "Ready",
    }
    if (c.kind == "FailRestart") stopAfterFailure(handled) else handled
  }

  pure def unstashes(a: Aggregate): bool = a.inside + a.unstashing > 0 and a.kept != []

  // Whether the aggregate goes on with a command that it unstashes or that waits.
  pure def canTake(a: Aggregate): bool = a.phase == "Ready" and (unstashes(a) or a.waiting != [])

  // The commands that the aggregate unstashes, and then the waiting ones, are handled in order until one
  // of them starts a write or stops the aggregate.
  pure def drain(a: Aggregate): Aggregate = finish(range(0, MAX_TAKES).foldl(a, (acc, _) => takeNext(acc)))

  // A request to stop takes effect after the last of the commands.
  pure def finish(a: Aggregate): Aggregate =
    if (a.phase == "Stopped") reportOne(a)
    else if (a.phase == "Ready" and a.stopAfter > 0) { ...a, phase: "Stopped" }
    else a

  pure def takeNext(a: Aggregate): Aggregate = {
    val left = {
      ...a,
      kept: if (unstashes(a)) a.kept.tail() else a.kept,
      inside: 0,
      unstashing: if (unstashes(a) and a.inside == 0) a.unstashing - 1 else a.unstashing,
      waiting: if (unstashes(a)) a.waiting else a.waiting.tail(),
    }
    val due =
      if (unstashes(a)) wrapped(a.kept.head(), if (a.inside > 0) "unstashed inside" else "unstashed")
      else a.waiting.head()
    if (canTake(a)) handle(left, due) else a
  }

  // The command that is next goes to dead letters, and the other waiting ones end without a report. The
  // rest of the aggregate's own stash ends with it.
  pure def reportOne(a: Aggregate): Aggregate =
    if (unstashes(a)) {
      ...a, kept: a.kept.tail(), inside: 0, unstashing: 0, deadLetters: a.deadLetters + 1,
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
    else { ...applied, phase: "Ready" }
  }

  pure def stopAfterFailure(a: Aggregate): Aggregate = {
    ...a,
    phase: "Failed",
    waiting: [],
    cleared: a.cleared + a.waiting.length(),
  }

  // The journal stores the event, but the write fails.
  pure def failStored(a: Aggregate): Aggregate =
    stopAfterFailure({ ...a, journal: a.journal.append(a.writing.id), unconfirmed: a.writing.id })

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

  pure def recovered(a: Aggregate): Aggregate = { ...a, phase: "Ready" }

  // After a request to stop, a command that arrives during the write is unhandled.
  pure def refuses(a: Aggregate): bool = a.phase == "Persisting" and a.stopAfter > 0

  pure def waits(a: Aggregate): bool =
    a.phase == "Recovering" or (a.phase == "Persisting" and not(refuses(a)))

  pure def drops(a: Aggregate): bool = waits(a) and a.waiting.length() >= STASH_CAPACITY

  // How many commands are published as dropped when one arrives.
  pure def droppedBy(a: Aggregate): int = if (drops(a)) 1 else 0

  // The command `c` arrives.
  pure def arrive(a: Aggregate, c: Command): Aggregate =
    if (a.phase == "Ready") handle(a, c)
    else if (waits(a) and not(drops(a))) { ...a, waiting: a.waiting.append(c) }
    else if (ended(a)) { ...a, deadLetters: a.deadLetters + 1 }
    else a

  action become(a: Aggregate): bool = {
    // A `val` keeps the model checker from expanding the argument at every use.
    val after = a
    all {
      aggregate' = after,
      log' = after.log,
      journal' = after.journal,
      held' = after.held,
      deadLetters' = after.deadLetters,
      stopped' = ended(after),
    }
  }

  pure val START: Aggregate = {
    phase: "Recovering", waiting: [], kept: [], inside: 0, unstashing: 0, writing: { id: 0, kind: "Read", mark: "" },
    log: [], journal: [], unconfirmed: 0, state: [], held: [], stopAfter: 0, deadLetters: 0, cleared: 0,
  }

  action init = all {
    lastAction' = Init,
    become(START),
    sent' = 0, dropped' = 0, late' = 0, unhandled' = 0, signals' = 0,
  }

  action recover = all {
    aggregate.phase == "Recovering",
    lastAction' = Recover,
    become(drain(recovered(aggregate))),
    sent' = sent, dropped' = dropped, late' = late, unhandled' = unhandled, signals' = signals,
  }

  action send(kind: str): bool = {
    val c = { id: sent + 1, kind: kind, mark: "" }
    all {
      sent < MAX_COMMANDS,
      lastAction' = Send({ kind: kind }),
      become(if (aggregate.phase == "Ready") drain(arrive(aggregate, c)) else arrive(aggregate, c)),
      sent' = sent + 1,
      dropped' = dropped + droppedBy(aggregate),
      unhandled' = unhandled + (if (refuses(aggregate)) 1 else 0),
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
    become(drain(stored(aggregate))),
    sent' = sent, dropped' = dropped, late' = late, unhandled' = unhandled, signals' = signals,
  }

  // The write or recovery in flight ends without a result: its continuation never fires.
  action end(phase: str, act: Action, after: Aggregate): bool = all {
    aggregate.phase == phase,
    lastAction' = act,
    become(after),
    sent' = sent, dropped' = dropped, late' = late, unhandled' = unhandled, signals' = signals,
  }

  action failRecovery = end("Recovering", FailRecovery, stopAfterFailure(aggregate))
  action reject = end("Persisting", Reject, stopAfterFailure(aggregate))
  action failWrite = end("Persisting", Fail, stopAfterFailure(aggregate))
  action crash = end("Persisting", Crash, stopAfterFailure(aggregate))
  action failAfterStoring = end("Persisting", FailStored, failStored(aggregate))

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
    failAfterStoring,
  }

  // --- Invariants ---

  pure val UNSTASHED = Set("unstashed", "unstashed inside")
  pure val OPENED = Set("opened", "opened some")
  pure val TAKEN = Set("handled", "stashed").union(OPENED).union(UNSTASHED)
  pure val OBSERVED = Set("noted", "stopping", "switched")

  // What the log tells, one entry after another. Each flag stays false after an entry broke its rule.
  type Seen = {
    // The id of the last command of each kind, and the last command or continuation.
    lastHandled: int,
    lastUnstashed: int,
    last: Entry,
    lastTaken: str,
    // The commands in the stash of the aggregate, and those that were there at an `UnstashAll` and have
    // not left it since.
    kept: Set[int],
    due: Set[int],
    // The commands that went to the stash since it was opened last.
    stashed: Set[int],
    // Commands that were not only stashed, continuations, and signals.
    done: int,
    fired: List[int],
    observed: int,
    switched: bool,
    inOrder: bool,
    unstashedFirst: bool,
    takenOnce: bool,
    wrappedOnce: bool,
    notInterleaved: bool,
  }

  pure val NOTHING_SEEN: Seen = {
    lastHandled: 0, lastUnstashed: 0, last: { what: "", id: 0 }, lastTaken: "",
    kept: Set(), due: Set(), stashed: Set(),
    done: 0, fired: [], observed: 0, switched: false,
    inOrder: true, unstashedFirst: true, takenOnce: true, wrappedOnce: true, notInterleaved: true,
  }

  pure def see(s: Seen, e: Entry): Seen = {
    val isTaken = TAKEN.contains(e.what)
    val isUnstashed = UNSTASHED.contains(e.what)
    val others = s.kept.exclude(Set(e.id))
    {
      lastHandled: if (e.what == "handled") e.id else s.lastHandled,
      lastUnstashed: if (isUnstashed) e.id else s.lastUnstashed,
      last: if (isTaken or e.what == "fired") e else s.last,
      lastTaken: if (isTaken) e.what else s.lastTaken,
      kept: if (e.what == "stashed") s.kept.union(Set(e.id)) else if (e.what == "opened") Set() else others,
      due: (if (e.what == "opened") s.due.union(s.kept) else s.due).exclude(Set(e.id)),
      stashed:
        if (OPENED.contains(e.what)) Set()
        else if (e.what == "stashed") s.stashed.union(Set(e.id))
        else s.stashed,
      done: s.done + (if (isTaken and e.what != "stashed") 1 else 0),
      fired: if (e.what == "fired") s.fired.append(e.id) else s.fired,
      observed: s.observed + (if (OBSERVED.contains(e.what)) 1 else 0),
      switched: s.switched or e.what == "switched",
      // Commands are handled in the order they were sent, and those from the stash among themselves.
      inOrder: s.inOrder and (e.what == "handled" implies s.lastHandled < e.id)
        and (isUnstashed implies s.lastUnstashed < e.id),
      // No command that arrived comes before those that the aggregate unstashes.
      unstashedFirst: s.unstashedFirst and (isUnstashed implies (s.lastTaken != "" and s.lastTaken != "handled")),
      // An unstash takes each command once, also when it is stashed again.
      takenOnce: s.takenOnce and (e.what == "stashed" implies not(s.stashed.contains(e.id))),
      // Each command passes once through the `wrap` of the unstash that takes it.
      wrappedOnce: s.wrappedOnce and e.what != "wrapped again",
      // A continuation directly follows its command or its own previous continuation, so no command is
      // handled while a write is in flight.
      notInterleaved: s.notInterleaved and (e.what == "fired" implies s.last.id == e.id),
    }
  }

  val seen = log.foldl(NOTHING_SEEN, (s, e) => see(s, e))

  val handledInOrder = seen.inOrder
  val unstashedComesFirst = seen.unstashedFirst
  val unstashTakesOnce = seen.takenOnce
  val unstashWrapsOnce = seen.wrappedOnce
  val writesAreNotInterleaved = seen.notInterleaved

  // The rules of the log alone, which hold after every entry.
  pure def logIsRight(s: Seen): bool =
    s.inOrder and s.unstashedFirst and s.takenOnce and s.wrappedOnce and s.notInterleaved

  // A continuation fires once for each event that the journal reported as stored, in the same order, and
  // for nothing else.
  pure def firesFor(s: Seen, a: Aggregate): bool =
    a.journal == (if (a.unconfirmed == 0) s.fired else s.fired.append(a.unconfirmed))
  val firesOncePerEvent = firesFor(seen, aggregate)

  // An aggregate that can handle commands knows every stored event.
  val stateHasStoredEvents = aggregate.phase == "Ready" implies aggregate.state == journal

  // Every unstash ends, and an `UnstashAll` takes every command that was in the stash.
  pure def takesAll(s: Seen, a: Aggregate): bool =
    a.phase == "Ready" implies a.inside + a.unstashing == 0 and s.due == Set()
  val unstashTakesAll = takesAll(seen, aggregate)

  // The unstashes never count more commands than the stash holds.
  val unstashFitsTheStash = aggregate.inside + aggregate.unstashing <= aggregate.kept.length()

  // The aggregate observes each signal at once, unless it ends without handling it.
  pure def observes(s: Seen, a: Aggregate, sentSignals: int): bool =
    s.observed == sentSignals or (a.phase == "Failed" and s.observed == sentSignals - 1)
  val signalsAreHandledAtOnce = observes(seen, aggregate, signals)

  // An aggregate whose signal handler returned another behavior has failed.
  pure def keepsBehavior(s: Seen, a: Aggregate): bool = s.switched implies a.phase == "Failed"
  val signalsKeepTheBehavior = keepsBehavior(seen, aggregate)

  // A request to stop during a write takes effect, and only the commands sent before it are handled.
  pure def keepsStop(s: Seen, a: Aggregate): bool = a.stopAfter > 0 implies and {
    a.phase != "Ready",
    s.lastHandled <= a.stopAfter,
    a.waiting.indices().forall(i => a.waiting[i].id <= a.stopAfter),
  }
  val stopIsKept = keepsStop(seen, aggregate)

  // A stop cuts off neither the write nor the waiting commands.
  val stopFollowsTheWrite = aggregate.phase == "Stopped" implies and {
    aggregate.waiting == [],
    Set("Persist", "Chain").contains(aggregate.writing.kind) implies
      (journal.length() > 0 and journal[journal.length() - 1] == aggregate.writing.id),
  }

  // An aggregate that can handle commands has none waiting.
  val readyLeavesNothingWaiting = aggregate.phase == "Ready" implies aggregate.waiting == []

  // Each command is handled, waits in one of the stashes, is reported, or was waiting when the aggregate ended.
  pure def fates(s: Seen, a: Aggregate, reported: int): int =
    s.done + a.waiting.length() + a.kept.length() + a.deadLetters + a.cleared + reported
  val eachCommandHasOneFate = fates(seen, aggregate, dropped + unhandled) == sent

  // Commands are cleared only by an end, and a failure reports none of them.
  val failureReportsNothing = not(aggregate.phase == "Stopped") implies deadLetters == late

  // A stop reports one waiting command before it clears the others.
  val stopReportsOne = aggregate.phase == "Stopped" implies {
    val reported = deadLetters - late
    reported <= 1 and (aggregate.cleared > 0 implies reported == 1)
  }

  val stashIsBounded = aggregate.waiting.length() <= STASH_CAPACITY

  // The rules that read no log.
  val stateIsRight = all {
    stateHasStoredEvents,
    unstashFitsTheStash,
    stopFollowsTheWrite,
    readyLeavesNothingWaiting,
    failureReportsNothing,
    stopReportsOne,
    stashIsBounded,
  }

  val invariant = all {
    handledInOrder,
    unstashedComesFirst,
    unstashTakesOnce,
    unstashWrapsOnce,
    writesAreNotInterleaved,
    firesOncePerEvent,
    unstashTakesAll,
    signalsAreHandledAtOnce,
    signalsKeepTheBehavior,
    stopIsKept,
    eachCommandHasOneFate,
    stateIsRight,
  }

  pure def idsOf(entries: List[Entry], what: str): List[int] =
    entries.select(e => e.what == what).foldl([], (ids, e) => ids.append(e.id))
}

// The runs of the model. They are not in the module that the other specifications import, because
// `quint test` also takes the runs that a module imports with `.*`.
module persistence_typed_effector {
  import persistence_typed_effector_model.*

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

  // The event is stored, but its continuation never fires.
  run failAfterStoringTest = init.then(recover).then(send("Persist")).then(send("Read"))
    .then(failAfterStoring).expect(invariant and stopped and journal == [1] and log.length() == 1)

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
}

// The same aggregate, with a step of its own for each command that leaves a stash, and for what
// follows the last one. The bounded model checker cannot unroll `drain` in the time that a pull request
// has.
module persistence_typed_effector_steps {
  import persistence_typed_effector_model as whole

  // What the rules have read of the log. A step starts with an empty log and adds at most one entry.
  var seen: whole::Seen
  // Whether the aggregate waits for the next stimulus.
  var idle: bool

  pure def isAtEnd(a: whole::Aggregate): bool = or {
    a.phase == "Stopped" and (whole::unstashes(a) or a.waiting != []),
    a.phase == "Ready" and a.stopAfter > 0 and not(whole::canTake(a)),
  }

  pure def isIdle(a: whole::Aggregate): bool = not(whole::canTake(a)) and not(isAtEnd(a))

  // The invariants do not read `lastAction`, so `Fail` stands for every end without a result that stores
  // nothing.
  def canReceive(a: whole::Aggregate, stimulus: str): bool = or {
    stimulus == "Send" and whole::sent < whole::MAX_COMMANDS,
    stimulus == "Signal" and (a.phase == "Ready" or a.phase == "Persisting") and whole::signals < whole::MAX_SIGNALS,
    Set("Store", "FailStored").contains(stimulus) and a.phase == "Persisting",
    stimulus == "Recover" and a.phase == "Recovering",
    stimulus == "Fail" and (a.phase == "Recovering" or a.phase == "Persisting"),
  }

  action initEmpty = all { whole::init, seen' = whole::NOTHING_SEEN, idle' = true }

  action initRecovered = all {
    whole::become(whole::recovered(whole::START)),
    whole::lastAction' = whole::Init,
    whole::sent' = 0, whole::dropped' = 0, whole::late' = 0, whole::unhandled' = 0, whole::signals' = 0,
    seen' = whole::NOTHING_SEEN,
    idle' = true,
  }

  pure def stash(a: whole::Aggregate, id: int, kind: str): whole::Aggregate =
    whole::handle({ ...a, log: [] }, { id: id, kind: kind, mark: "" })

  // The aggregate recovered and then stashed two or three commands of the kinds `kinds`.
  action initStashed(kinds: Set[str]): bool = {
    nondet first = oneOf(kinds)
    nondet second = oneOf(kinds)
    nondet third = oneOf(kinds)
    nondet count = oneOf(Set(2, 3))
    val two = stash(stash(whole::recovered(whole::START), 1, first), 2, second)
    val ids = if (count == 3) Set(1, 2, 3) else Set(1, 2)
    all {
      whole::become(if (count == 3) stash(two, 3, third) else two),
      whole::lastAction' = whole::Init,
      whole::sent' = count, whole::dropped' = 0, whole::late' = 0, whole::unhandled' = 0, whole::signals' = 0,
      seen' = { ...whole::NOTHING_SEEN, last: { what: "stashed", id: count }, lastTaken: "stashed", kept: ids, stashed: ids },
      idle' = true,
    }
  }

  // One transition for everything, so that the model checker checks each invariant once for a step.
  // It starts from `from` and `read`, which are equal to `whole::aggregate` and `seen`.
  action stepFrom(from: whole::Aggregate, read: whole::Seen, kinds: Set[str], stimuli: Set[str]): bool = {
    nondet stimulus = oneOf(stimuli)
    nondet kind = oneOf(kinds)
    nondet reaction = oneOf(whole::REACTIONS)
    val before = from
    val seenBefore = read
    val after =
      if (whole::canTake(before)) whole::takeNext(before)
      else if (isAtEnd(before)) whole::finish(before)
      else if (stimulus == "Send") whole::arrive(before, { id: whole::sent + 1, kind: kind, mark: "" })
      else if (stimulus == "Signal") whole::react(before, reaction, whole::sent)
      else if (stimulus == "Store") whole::stored(before)
      else if (stimulus == "Recover") whole::recovered(before)
      else if (stimulus == "FailStored") whole::failStored(before)
      else whole::stopAfterFailure(before)
    val sends = idle and stimulus == "Send"
    val isNew = after.log != []
    val entry = if (isNew) after.log.head() else { what: "", id: 0 }
    val seenAfter = whole::see(seenBefore, entry)
    all {
      idle implies canReceive(before, stimulus),
      whole::become(after),
      seen' = if (isNew) seenAfter else seenBefore,
      // Nothing follows the end, so a state after it is checked also if the end changed nothing.
      idle' = (isIdle(after) or isAtEnd(before)),
      whole::lastAction' = whole::Init,
      whole::sent' = whole::sent + (if (sends) 1 else 0),
      whole::dropped' = whole::dropped + (if (sends) whole::droppedBy(before) else 0),
      whole::unhandled' = whole::unhandled + (if (sends and whole::refuses(before)) 1 else 0),
      whole::late' = whole::late + (if (sends and whole::ended(before)) 1 else 0),
      whole::signals' = whole::signals + (if (idle and stimulus == "Signal") 1 else 0),
    }
  }

  action stepWith(kinds: Set[str], stimuli: Set[str]): bool =
    stepFrom({ ...whole::aggregate, log: [] }, seen, kinds, stimuli)

  // The same step for the commands that do not touch the stash. `stashStaysEmpty` allows it to start from
  // a stash that the model checker knows to be empty, which costs it much less.
  action stepWithoutStash(stimuli: Set[str]): bool =
    stepFrom(
      { ...whole::aggregate, log: [], kept: [], inside: 0, unstashing: 0 },
      { ...seen, kept: Set(), due: Set(), stashed: Set() },
      Set("Read", "Persist", "Chain", "Stop", "FailRestart", "FailResume", "PersistFail"),
      stimuli)

  val stashStaysEmpty = and {
    whole::aggregate.kept == [], whole::aggregate.inside == 0, whole::aggregate.unstashing == 0,
    seen.kept == Set(), seen.due == Set(), seen.stashed == Set(),
  }

  val readsRight = and {
    whole::firesFor(seen, whole::aggregate),
    whole::takesAll(seen, whole::aggregate),
    whole::observes(seen, whole::aggregate, whole::signals),
    whole::keepsBehavior(seen, whole::aggregate),
    whole::keepsStop(seen, whole::aggregate),
    whole::fates(seen, whole::aggregate, whole::dropped + whole::unhandled) == whole::sent,
  }

  // The rules of the log hold after every step, and the others whenever the aggregate is idle. Each line
  // is one question for the model checker.
  val rules = and {
    not(whole::log.length() <= 1 and whole::logIsRight(seen)) implies false,
    idle implies whole::stateIsRight and readsRight,
  }
}

// The commands that do not touch the stash of the aggregate. Signals come only after a command was
// dropped: `persistence_typed_effector_signals_steps` has the others, but starts recovered, and at most
// five commands are sent, so it has none left after it dropped one. `persistence_typed_effector_stash_steps`
// has the stash.
module persistence_typed_effector_writes {
  import persistence_typed_effector_model as whole
  import persistence_typed_effector_steps.*

  pure val STIMULI = Set("Send", "Store", "Recover", "Fail", "FailStored")

  action init = initEmpty
  action step = stepWithoutStash(if (whole::dropped > 0) STIMULI.union(Set("Signal")) else STIMULI)
  val invariant = rules and stashStaysEmpty

  // These two must be violated in the 8 steps of the full run. They show that the check reaches a command
  // that arrives after a dropped command and a signal, during a write and after the end.
  val neverRefusesAfterDrop = not(whole::dropped > 0 and whole::signals > 0 and whole::unhandled > 0)
  val neverLateAfterDrop = not(whole::dropped > 0 and whole::signals > 0 and whole::late > 0)
}
