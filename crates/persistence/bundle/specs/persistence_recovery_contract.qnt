// spec-kind: interface

// What the user of a persistent actor and its two stores can rely on while the actor recovers.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f). Scala paths are below
// persistence/src/main/scala/org/apache/pekko/persistence/, test paths below the same package of
// src/test, documentation paths below docs/src/main/paradox/. reference.conf is that of the persistence
// module. "Code only" marks what the code does and no document promises.
//
// What a persistent actor promises while it writes, what a journal and a snapshot store have to do when
// they are called, and which plugins an actor gets are stated in contracts of their own.
//
// What another model imports: the module `persistence_recovery_rules`, and nothing else.
//
//   import persistence_recovery_rules.* from "./persistence_recovery_contract"
//
// 1. Carry one more variable, `var s: Contract`, which starts as `fresh(settings)` with the settings of
//    the system and its two plugins.
// 2. Tell it what happens, with the functions under "What users do", "What the stores are asked and what
//    they answer" and "What Pekko shows". A step in which nothing of this happens keeps `s`.
//    Each start or restart of a persistent actor is one recovery, numbered from 0 in the order in which
//    the actor asks for a recovery permit (`begin`). `passTime` marks one `recovery-event-timeout`
//    interval passing for every recovery that is underway.
//    Pass the actor ids, wishes, sequence numbers, event ids and writer ids of your own system, never
//    those that `s` expects.
// 3. Check `contractHolds(s, quiet)`. `quiet` says that your system has no step left by itself, whatever
//    users, the stores and the clock have still to do.
//
// What Pekko promises to the user of the actor:
//
// - `snapshotComesFirst`. If a snapshot matches the criteria, it is offered once with `SnapshotOffer`
//   before any replayed event: PersistentActor.scala:44-53, SnapshotProtocol.scala:150-154,
//   Eventsourced.scala:671-694. With `SnapshotSelectionCriteria.None` no snapshot is loaded
//   (SnapshotStore.scala:51-55). When loading fails and `snapshot-is-optional` is true, the actor
//   recovers from scratch instead of failing: persistence.md:658-664, reference.conf:196-202,
//   Eventsourced.scala:710-715, SnapshotFailureRobustnessSpec.scala:230-260.
// - `eventsComeInOrder`. Replayed events are given in the order that `ReplayFilter` lets them pass,
//   across all replay batches: journal/ReplayFilter.scala:78-175, journal/ReplayFilterSpec.scala,
//   typed/persistence.md:518-545. In `repair-by-discard-old` and `warn` modes, events held in the
//   filter window are flushed before `RecoverySuccess` or `ReplayMessagesFailure` (ReplayFilter.scala:
//   170-175); in `fail` mode the window is cleared on the first invalid event (188-199).
// - `completedComesLast`. `RecoveryCompleted` is delivered once all requested events have been replayed
//   and no failure occurred, even when nothing is stored or `Recovery.none` is used: persistence.md:
//   205-216, PersistentActor.scala:105-113, Eventsourced.scala:788-804. Only commands, a stop or a
//   restart can follow it.
// - `numberIsTheHighest`. `lastSequenceNr` is set to the snapshot's sequence number if `SnapshotOffer` is
//   handled (staying 0 if `receiveRecover` ignores it: Eventsourced.scala:676-689, code only), updated
//   monotonically on each replayed event (Eventsourced.scala:351-355 and 776), and raised to at least
//   the journal's highest sequence number on `RecoveryCompleted` (791-793), also under `Recovery.none`.
// - `commandsWait`. Incoming commands are stashed throughout permit waiting, snapshot loading and event
//   replay, and are processed only after `RecoveryCompleted`: persistence.md:127-129,
//   Eventsourced.scala:621-622, 730-731, 822-823 and 834-843.
// - `failureIsTheEnd`. When snapshot loading fails (and is not optional), reading the highest number or
//   replaying fails, `ReplayFilter` fails, `receiveRecover` throws on a snapshot or event, or
//   `recovery-event-timeout` expires, `onRecoveryFailure` is called and the actor stops: persistence.md:
//   222-223, Eventsourced.scala:161-178, 682-685, 716-728, 779-783 and 805-817,
//   SnapshotDecodeFailureSpec.scala:62-76, PersistentActorRecoveryTimeoutSpec.scala:98-127. `event` is
//   passed to `onRecoveryFailure` only when `receiveRecover` threw on a replayed event (781). Throwing
//   on `RecoveryCompleted` is not a recovery failure; it throws `ActorInitializationException` to the
//   parent supervisor instead (persistence.md:218-220, Eventsourced.scala:796-803,
//   RecoveryPermitterSpec.scala:192-234).
//
// What Pekko promises to the stores:
//
// - `loadIsBounded`. At most one `loadAsync` call is made per recovery, none when `fromSnapshot` is
//   `SnapshotSelectionCriteria.None`, and its upper sequence number bound is limited by `toSequenceNr`:
//   SnapshotProtocol.scala:183-184, snapshot/SnapshotStore.scala:51-55, Eventsourced.scala:250.
// - `highestIsReadOnce`. `asyncReadHighestSequenceNr` is called once per recovery, with the sequence
//   number of the accepted snapshot (or 0) as `fromSequenceNr`: Eventsourced.scala:693,
//   journal/AsyncWriteJournal.scala:217-225.
// - `partsFollow`. After the highest sequence number is read, `AsyncWriteJournal` replays in sequential
//   batches bounded by `replay-batch-size`, `min(toSequenceNr, highestSequenceNr)` and the remaining
//   `replayMax`, waiting for `ReplayBatchAck` from the actor after it has handled every event that left
//   `ReplayFilter` in the previous batch: persistence.md:139-147, reference.conf:118-121,
//   journal/AsyncWriteJournal.scala:168-199 and 380-411, Eventsourced.scala:785-787.
//
// What concerns several actors:
//
// - `limitIsKept`. At most `max-concurrent-recoveries` recoveries are underway at the same time:
//   persistence.md:131-137, reference.conf:13-17, RecoveryPermitter.scala:44-63,
//   RecoveryPermitterSpec.scala:97-118.
// - `turnsComeInOrder`. Waiting actors receive recovery permits in FIFO order as underway recoveries
//   complete, fail or stop: RecoveryPermitter.scala:54-85, RecoveryPermitterSpec.scala:129-190.
// - `everyRecoveryGoesOn`. No recovery stalls while it has work to do and a permit is available. A
//   failing, completing or stopping actor returns its permit, also when `RecoveryCompleted` throws:
//   Eventsourced.scala:804 and 825-829, RecoveryPermitter.scala:65-85, RecoveryPermitterSpec.scala:
//   148-234.
//
// Where Pekko promises less than one might expect (code only):
//
// - A restart in the middle of a recovery (`isBrokenOff`, e.g. via `AllForOneStrategy`) does not cancel
//   the recovery timer and does not return the recovery permit in `aroundPreRestart`
//   (Eventsourced.scala:280-306, RecoveryPermitter.scala:52-75). Each such restart can leak a permit
//   until the actor stops. Moreover, `LoadSnapshotResult`, `LoadSnapshotFailed` and `RecoveryTick` carry
//   no `instanceId` (unlike `ReplayBatchResponse` at Eventsourced.scala:255-261), so a restarted
//   incarnation can accept an older snapshot answer (with its `toSequenceNr`) or an older timeout.
// - `recovery-event-timeout` is not reset when `asyncReadHighestSequenceNr` finishes
//   (journal/AsyncWriteJournal.scala:380-388, Eventsourced.scala:756-820): only a `ReplayedMessage` or
//   `ReplayBatchReady` sets `eventSeenInInterval`. Once set, `scheduleWithFixedDelay` takes two ticks
//   without further progress to time out (762 and 810-819).
// - `ReplayFilter` can only discard events that are still in its `window-size` buffer
//   (journal/ReplayFilter.scala:82-85). When two events share a sequence number and hit `replay-batch-size`,
//   the later event in that sequence number can be pushed past the batch limit
//   (journal/AsyncWriteJournal.scala:176-191).
//
// The execution model, by its principles. Sequential processing: each persistent actor, the
// `RecoveryPermitter`, the journal, the snapshot store and `ReplayFilter` process messages one at a time
// in their own actor turns. No shared mutable state: recovery coordination uses asynchronous messages
// (`RequestRecoveryPermit`, `LoadSnapshot`, `ReplayMessages`, `ReplayBatchReady`/`ReplayBatchAck`), and
// stale replay responses are filtered by `instanceId` (Eventsourced.scala:255-261). Let it crash: a
// recovery failure calls `onRecoveryFailure`, stops the actor and returns its permit, while a failure in
// `RecoveryCompleted` escalates `ActorInitializationException` to the parent supervisor.
//
// How it was checked. `quint typecheck` and `quint test` pass all 43 runs in this file: 19 scenarios
// covering snapshots, bounds, `Recovery.none`, ignored snapshots, optional/missing snapshots, journal
// failures, handler exceptions, timeouts, all four `ReplayFilter` modes and window/batch boundaries,
// concurrency limits, command stashing and mid-recovery restarts, plus 24 broken versions covering every
// rule in `contractHolds`. TLC, Apalache and published-jar replay verification follow the same policy as
// the other persistence contracts and are deferred to CI / follow-up verification.
//
// Changed on purpose: nothing that a user or store can observe within the modeled scope. Actor ids,
// sequence numbers, event ids and writer ids are small integers. `recovery-event-timeout` is modeled as
// discrete `passTime` ticks rather than wall-clock durations. `ReplayFilter`'s `max-old-writers` cap is
// omitted because the model uses at most 3 writers. Snapshot lower/timestamp bounds, event payloads,
// manifests, event adapters, `onReplaySuccess`, `StashOverflowStrategy`, throwing during `receiveRecover`
// evaluation and non-batched `ReplayMessages` are left out.

// The contract as pure functions. This is the module to import.
module persistence_recovery_rules {
  // The settings: `max-concurrent-recoveries`, `replay-batch-size`, the mode and the window of the replay
  // filter ("repair", "fail", "warn" or "off"), and `snapshot-is-optional`.
  type Settings = { limit: int, batch: int, mode: str, window: int, isOptional: bool }

  // What the actor asks for. A snapshot up to this number, or `Nothing` for none at all. Events up to
  // this number, and how many at most.
  type Wish = { snapshot: int, upTo: int, max: int }
  pure val Nothing = -1

  type Event = { id: int, number: int, writer: int }

  // The calls of the stores. `how` is "open", "done" or "failed".
  type Load = { upTo: int, how: str, found: int }
  type Read = { from: int, how: str, number: int }
  // A part of the replay, and how many events the actor had been given when it was asked for.
  type Part = { from: int, to: int, max: int, how: str, shown: List[Event], given: int }

  // What the actor sees, one entry for each call of a handler. `id` is the number of a "snapshot", an
  // "event", or for "failed" the event whose handler has thrown. `last` is `lastSequenceNr`. `how` says
  // what the handler does: "done", "ignored" or "thrown".
  // The others are "completed", "command", and the end: "stopped" or "restarted". An end is "done" if the
  // actor stops by itself, and "asked" if it comes from outside.
  type Seen = { what: str, id: int, last: int, how: str }

  // One start or restart of a persistent actor.
  type Recovery = {
    actor: int,
    wish: Wish,
    loads: List[Load],
    reads: List[Read],
    parts: List[Part],
    seen: List[Seen],
    // How often `recovery-event-timeout` has passed since the actor has heard of its stores.
    silent: int,
  }

  type Contract = { settings: Settings, recoveries: List[Recovery] }

  pure def fresh(settings: Settings): Contract = { settings: settings, recoveries: List() }

  pure def update(c: Contract, r: int, after: Recovery): Contract =
    { ...c, recoveries: c.recoveries.replaceAt(r, after) }

  pure def places(x: Recovery, what: str): Set[int] =
    x.seen.indices().filter(i => x.seen[i].what == what)
  pure def has(x: Recovery, what: str): bool = places(x, what) != Set()

  pure def isOver(x: Recovery): bool = has(x, "stopped") or has(x, "restarted")
  pure def hadItsTurn(x: Recovery): bool = x.loads.length() + x.reads.length() > 0
  pure def isWaiting(x: Recovery): bool = not(hadItsTurn(x)) and not(isOver(x))
  pure def isUnderway(x: Recovery): bool =
    hadItsTurn(x) and not(has(x, "completed") or has(x, "failed") or isOver(x))

  // The events that the actor has been given, and the number of the snapshot that it has taken, or 0.
  pure def given(x: Recovery): List[int] = x.seen.foldl(List(), (ids, entry) =>
    if (entry.what == "event") ids.append(entry.id) else ids)
  pure def base(x: Recovery): int = x.seen.foldl(0, (number, entry) =>
    if (entry.what == "snapshot" and entry.how != "ignored") entry.id else number)

  // What users do. The new recovery is `c.recoveries.length()`.
  pure def begin(c: Contract, actor: int, wish: Wish): Contract = {
    ...c, recoveries: c.recoveries.append({
      actor: actor, wish: wish, loads: List(), reads: List(), parts: List(), seen: List(), silent: 0 }),
  }
  // One `recovery-event-timeout` has passed.
  pure def passTime(c: Contract): Contract = {
    ...c, recoveries: c.recoveries.foldl(List(), (before, x) => before.append(
      if (isUnderway(x)) { ...x, silent: x.silent + 1 } else x)),
  }

  // What the stores are asked and what they answer.
  pure def askToLoad(c: Contract, r: int, upTo: int): Contract = {
    val x = c.recoveries[r]
    update(c, r, { ...x, loads: x.loads.append({ upTo: upTo, how: "open", found: Nothing }) })
  }
  pure def endLoad(c: Contract, r: int, how: str, found: int): Contract = {
    val x = c.recoveries[r]
    update(c, r, { ...x, loads: x.loads.replaceAt(x.loads.length() - 1,
      { ...x.loads[x.loads.length() - 1], how: how, found: found }) })
  }
  pure def askForTheHighest(c: Contract, r: int, from: int): Contract = {
    val x = c.recoveries[r]
    update(c, r, { ...x, silent: 0, reads: x.reads.append({ from: from, how: "open", number: 0 }) })
  }
  pure def endRead(c: Contract, r: int, how: str, number: int): Contract = {
    val x = c.recoveries[r]
    update(c, r, { ...x, reads: x.reads.replaceAt(x.reads.length() - 1,
      { ...x.reads[x.reads.length() - 1], how: how, number: number }) })
  }
  // The actor has heard of the end of the part before this one, but not of the highest number.
  pure def askToReplay(c: Contract, r: int, from: int, upTo: int, max: int): Contract = {
    val x = c.recoveries[r]
    val part = { from: from, to: upTo, max: max, how: "open", shown: List(), given: given(x).length() }
    update(c, r, { ...x, silent: if (x.parts.length() == 0) x.silent else 0, parts: x.parts.append(part) })
  }
  pure def show(c: Contract, r: int, event: Event): Contract = {
    val x = c.recoveries[r]
    val part = x.parts[x.parts.length() - 1]
    update(c, r, { ...x, parts: x.parts.replaceAt(x.parts.length() - 1,
      { ...part, shown: part.shown.append(event) }) })
  }
  pure def endPart(c: Contract, r: int, how: str): Contract = {
    val x = c.recoveries[r]
    update(c, r, { ...x, parts: x.parts.replaceAt(x.parts.length() - 1,
      { ...x.parts[x.parts.length() - 1], how: how }) })
  }

  // What Pekko shows.
  pure def see(c: Contract, r: int, entry: Seen): Contract = {
    val x = c.recoveries[r]
    val isHeard = entry.what.in(Set("snapshot", "event"))
    update(c, r, { ...x, silent: if (isHeard) 0 else x.silent, seen: x.seen.append(entry) })
  }

  // What the replay filter makes of the events that the journal has shown.
  type Filtered = {
    // It has let these go, and holds these back.
    passed: List[Event], held: List[Event],
    // The writer of the last event, its highest number, and the writers before it.
    writer: int, last: int, old: Set[int],
    // There was an event that should not be there, and the mode is "fail".
    isWrong: bool,
  }
  pure def filtered(settings: Settings, events: List[Event]): Filtered =
    events.foldl(
      { passed: List(), held: List(), writer: Nothing, last: 0, old: Set(), isWrong: false },
      (before, event) => {
        val f = if (before.held.length() < settings.window) before else {
          ...before, passed: before.passed.append(before.held[0]), held: before.held.tail(),
        }
        val isOld = event.writer.in(f.old) or (event.writer == f.writer and event.number < f.last)
        val isNew = not(isOld) and event.writer != f.writer
        // A new writer has written its events after those of the others.
        val valid = if (isNew) f.held.select(other => other.number < event.number) else f.held
        if (settings.mode == "off") { ...before, passed: before.passed.append(event) }
        else if (before.isWrong) before
        else if (settings.mode == "fail" and (isOld or valid != f.held))
          { ...f, held: List(), isWrong: true }
        else if (isOld) { ...f, held: if (settings.mode == "warn") f.held.append(event) else f.held }
        else {
          ...f, writer: event.writer, last: event.number,
          held: (if (settings.mode == "warn") f.held else valid).append(event),
          old: if (isNew and f.writer != Nothing) f.old.union(Set(f.writer)) else f.old,
        }
      })

  pure def lower(a: int, b: int): int = if (a < b) a else b

  // What the journal has shown in the first `n` parts.
  pure def shown(x: Recovery, n: int): List[Event] =
    x.parts.slice(0, n).foldl(List(), (before, part) => before.concat(part.shown))

  // The part that comes after the first `n` ones, once the highest number is known. It is empty if they
  // were all.
  pure def partAfter(c: Contract, x: Recovery, n: int): { from: int, to: int, max: int } = {
    val from = if (n == 0) base(x) + 1 else x.parts[n - 1].to + 1
    {
      from: from,
      to: lower(from + c.settings.batch - 1, lower(x.wish.upTo, x.reads[0].number)),
      max: lower(c.settings.batch, x.wish.max - shown(x, n).length()),
    }
  }
  pure def isLast(c: Contract, x: Recovery, n: int): bool =
    partAfter(c, x, n).from > partAfter(c, x, n).to or partAfter(c, x, n).max <= 0

  // The journal has shown all events that were asked for.
  pure def isReplayed(c: Contract, x: Recovery): bool = and {
    x.reads.indices().exists(i => x.reads[i].how == "done"),
    x.parts.indices().forall(i => x.parts[i].how == "done"),
    isLast(c, x, x.parts.length()),
  }
  pure def isCutOff(x: Recovery): bool = x.parts.indices().exists(i => x.parts[i].how == "failed")

  // The events that the actor is given, as far as it is certain.
  pure def due(c: Contract, x: Recovery): List[int] = {
    val f = filtered(c.settings, shown(x, x.parts.length()))
    (if (isReplayed(c, x) or isCutOff(x)) f.passed.concat(f.held) else f.passed)
      .foldl(List(), (ids, event) => ids.append(event.id))
  }

  pure def hasThrown(x: Recovery): bool = x.seen.indices().exists(i =>
    x.seen[i].how == "thrown" and x.seen[i].what.in(Set("snapshot", "event")))

  // Something has gone wrong that ends the recovery.
  pure def hasToFail(c: Contract, x: Recovery): bool = or {
    hasThrown(x),
    // Without its own answer, the actor has taken an older one.
    x.reads.length() == 0 and not(c.settings.isOptional) and
      x.loads.indices().exists(i => x.loads[i].how == "failed"),
    x.reads.indices().exists(i => x.reads[i].how == "failed"),
    isCutOff(x),
    filtered(c.settings, shown(x, x.parts.length())).isWrong,
  }

  // A restart in the middle of a recovery. The snapshot store and the timer do not know of it, and what
  // they send has no instance id. So it can reach a later recovery of the same actor.
  pure def isBrokenOff(x: Recovery): bool = has(x, "restarted") and not(has(x, "completed"))
  // The recoveries whose answers can reach this one.
  pure def heard(c: Contract, r: int): Set[int] = {
    val earlier = c.recoveries.indices().filter(other =>
      other < r and c.recoveries[other].actor == c.recoveries[r].actor)
    if (earlier.exists(other => isBrokenOff(c.recoveries[other]))) earlier.union(Set(r)) else Set(r)
  }
  pure def hearsOldAnswers(c: Contract, r: int): bool = heard(c, r) != Set(r)

  // What the store has found, and what the actor can have heard of it.
  pure def answers(c: Contract, x: Recovery): Set[int] =
    if (x.wish.snapshot == Nothing) Set(Nothing)
    else x.loads.indices().filter(i =>
      x.loads[i].how == "done" or (x.loads[i].how == "failed" and c.settings.isOptional))
      .map(i => x.loads[i].found)
  pure def possibleAnswers(c: Contract, r: int): Set[int] =
    heard(c, r).map(other => answers(c, c.recoveries[other])).flatten()

  // The last call of a store has no answer yet.
  pure def hasOpenCall(x: Recovery): bool =
    if (x.parts.length() > 0) x.parts[x.parts.length() - 1].how == "open"
    else if (x.reads.length() > 0) x.reads[x.reads.length() - 1].how == "open"
    else x.loads.indices().exists(i => x.loads[i].how == "open")
  // The actor looks after each `recovery-event-timeout` whether it has heard anything in between.
  pure def isOverdue(x: Recovery): bool =
    x.silent >= (if (given(x).length() > 0 or x.parts.length() > 1) 2 else 1)

  // The answer to a load also brings the upper bound of the replay, so it can be that of an older one.
  pure def every(c: Contract, keeps: (int, Recovery) => bool): bool = c.recoveries.indices().forall(r => {
    val x = c.recoveries[r]
    heard(c, r).exists(other => keeps(r, { ...x, wish: { ...x.wish, upTo: c.recoveries[other].wish.upTo } }))
  })
  pure def everyEntry(x: Recovery, keeps: (int, Seen) => bool): bool =
    x.seen.indices().forall(i => keeps(i, x.seen[i]))

  // The promises to the user of the actor.
  pure def snapshotComesFirst(c: Contract): bool = every(c, (r, x) => {
    val offered = x.seen.foldl(Nothing, (number, entry) =>
      if (entry.what == "snapshot") entry.id else number)
    and {
      places(x, "snapshot").forall(i => i == 0),
      (offered != Nothing or x.reads.length() > 0) implies offered.in(possibleAnswers(c, r)),
    }
  })

  pure def eventsComeInOrder(c: Contract): bool = every(c, (r, x) => {
    val n = given(x).length()
    val isAll = has(x, "completed") or
      (has(x, "failed") and not(hasThrown(x)) and x.silent == 0 and not(hearsOldAnswers(c, r)))
    and {
      n <= due(c, x).length(), given(x) == due(c, x).slice(0, n),
      isAll implies n == due(c, x).length(),
    }
  })

  pure def completedComesLast(c: Contract): bool = every(c, (r, x) => {
    places(x, "completed").forall(i => and {
      isReplayed(c, x), not(hasToFail(c, x)),
      everyEntry(x, (j, entry) => j > i implies entry.what.in(Set("command", "stopped", "restarted"))),
    })
  })

  pure def numberIsTheHighest(c: Contract): bool = every(c, (r, x) => {
    val events = shown(x, x.parts.length())
    everyEntry(x, (i, entry) => {
      val before = if (i == 0) 0 else x.seen[i - 1].last
      val numbers =
        if (entry.what == "snapshot") Set(if (entry.how == "ignored") 0 else entry.id)
        else if (entry.what == "event")
          events.indices().filter(e => events[e].id == entry.id).map(e => events[e].number)
        else if (entry.what == "completed") x.reads.indices().map(e => x.reads[e].number)
        else Set()
      entry.what != "command" implies
        entry.last == numbers.fold(before, (highest, number) => if (number > highest) number else highest)
    })
  })

  pure def commandsWait(c: Contract): bool = every(c, (r, x) => {
    places(x, "command").forall(i => places(x, "completed").exists(j => j < i))
  })

  pure def failureIsTheEnd(c: Contract): bool = every(c, (r, x) => {
    everyEntry(x, (i, entry) => and {
      entry.what == "failed" implies and {
        hasToFail(c, x) or x.silent > 0 or hearsOldAnswers(c, r),
        entry.id == (if (i > 0 and x.seen[i - 1].what == "event" and x.seen[i - 1].how == "thrown")
          x.seen[i - 1].id else Nothing),
        x.seen.indices().forall(j => j > i implies x.seen[j].what == "stopped"),
      },
      (entry.what == "stopped" and entry.how == "done") implies places(x, "failed") == Set(i - 1),
      entry.what.in(Set("stopped", "restarted")) implies i == x.seen.length() - 1,
    })
  })

  // The promises to the stores.
  pure def loadIsBounded(c: Contract): bool = every(c, (r, x) => {
    val wish = c.recoveries[r].wish
    x.loads.length() <= 1 and x.loads.indices().forall(i =>
      wish.snapshot != Nothing and x.loads[i].upTo == lower(wish.snapshot, wish.upTo))
  })

  pure def highestIsReadOnce(c: Contract): bool = every(c, (r, x) => {
    x.reads.length() <= 1 and x.reads.indices().forall(i => x.reads[i].from == base(x))
  })

  pure def partsFollow(c: Contract): bool = every(c, (r, x) => {
    x.parts.indices().forall(i => and {
      x.reads.indices().exists(read => x.reads[read].how == "done"),
      not(isLast(c, x, i)),
      partAfter(c, x, i) == { from: x.parts[i].from, to: x.parts[i].to, max: x.parts[i].max },
      i > 0 implies x.parts[i - 1].how == "done",
      x.parts[i].given == filtered(c.settings, shown(x, i)).passed.length(),
    })
  })

  // The promises that concern several actors.
  pure def underway(c: Contract): Set[int] =
    c.recoveries.indices().filter(r => isUnderway(c.recoveries[r]))
  pure def limitIsKept(c: Contract): bool = underway(c).size() <= c.settings.limit

  // Two turns can begin at the same time, so this is judged when nothing is left to do.
  pure def turnsComeInOrder(c: Contract, quiet: bool): bool = quiet implies every(c, (r, x) =>
    (hadItsTurn(x) and not(hearsOldAnswers(c, r))) implies
      c.recoveries.indices().forall(other => other < r implies not(isWaiting(c.recoveries[other]))))

  // A restart in the middle of a recovery can cost a place among those that are underway.
  pure def everyRecoveryGoesOn(c: Contract, quiet: bool): bool = quiet implies every(c, (r, x) => {
    val lost = c.recoveries.indices().filter(other => isBrokenOff(c.recoveries[other]))
    or {
      isOver(x), has(x, "completed"),
      isUnderway(x) and hasOpenCall(x) and not(isOverdue(x)) and not(hasToFail(c, x)) and
        given(x) == due(c, x),
      isWaiting(x) and underway(c).size() + lost.size() >= c.settings.limit,
    }
  })

  pure def contractHolds(c: Contract, quiet: bool): bool = and {
    snapshotComesFirst(c),
    eventsComeInOrder(c),
    completedComesLast(c),
    numberIsTheHighest(c),
    commandsWait(c),
    failureIsTheEnd(c),
    loadIsBounded(c),
    highestIsReadOnce(c),
    partsFollow(c),
    limitIsKept(c),
    turnsComeInOrder(c, quiet),
    everyRecoveryGoesOn(c, quiet),
  }
}

// The simplest actors that keep the contract, and stores that answer whatever they like.
module persistence_recovery_contract {
  import persistence_recovery_rules.*

  pure val MaxRecoveries = 5
  // How many events the journal shows, and how many commands each incarnation gets.
  pure val MaxEvents = 6
  pure val MaxCommands = 2
  pure val MaxNumber = 5
  // No bound: Long.MaxValue in Pekko.
  pure val NoBound = 9

  pure val Default: Wish = { snapshot: NoBound, upTo: NoBound, max: NoBound }
  // `Recovery.none`.
  pure val NoRecovery: Wish = { snapshot: Nothing, upTo: 0, max: NoBound }
  pure val Wishes: Set[Wish] = Set(
    Default, NoRecovery, { ...Default, snapshot: Nothing }, { ...Default, snapshot: 2 },
    { ...Default, upTo: 3 }, { snapshot: 4, upTo: 2, max: 1 }, { ...Default, max: 3 },
  )
  pure val AllSettings: Set[Settings] = tuples(
    Set(1, 2), Set(2, 3), Set("repair", "fail", "warn", "off"), Set(1, 2, 5), Set(false, true),
  ).map(((limit, batch, mode, window, isOptional)) =>
    { limit: limit, batch: batch, mode: mode, window: window, isOptional: isOptional })

  // What users have decided for each recovery: its handlers ignore the snapshot, one throws at this entry
  // of `seen` or never, and so many commands have been sent to this incarnation.
  type User = { ignores: bool, throwsAt: int, commands: int }
  pure val calm: User = { ignores: false, throwsAt: Nothing, commands: 0 }

  var s: Contract
  var users: List[User]

  pure def lastNumber(x: Recovery): int =
    if (x.seen.length() == 0) 0 else x.seen[x.seen.length() - 1].last
  pure def waitingCommands(x: Recovery, user: User): int = user.commands - places(x, "command").size()

  // Something that is no snapshot, no event and not the end of the recovery.
  pure def notes(c: Contract, r: int, what: str, id: int, how: str): Contract =
    see(c, r, { what: what, id: id, last: lastNumber(c.recoveries[r]), how: how })
  // A handler gets something that has this number.
  pure def handles(c: Contract, r: int, user: User, what: str, id: int, number: int): Contract = {
    val last = lastNumber(c.recoveries[r])
    if (what == "snapshot" and user.ignores) notes(c, r, what, id, "ignored")
    else see(c, r, {
      what: what, id: id, last: if (number < last) last else number,
      how: if (user.throwsAt == c.recoveries[r].seen.length()) "thrown" else "done",
    })
  }
  pure def fails(c: Contract, r: int): Contract = {
    val seen = c.recoveries[r].seen
    val i = seen.length() - 1
    val isEvent = i >= 0 and seen[i].what == "event" and seen[i].how == "thrown"
    notes(c, r, "failed", if (isEvent) seen[i].id else Nothing, "done")
  }

  pure def isNextInLine(c: Contract, r: int): bool = underway(c).size() < c.settings.limit and
    c.recoveries.indices().forall(other => other < r implies not(isWaiting(c.recoveries[other])))

  // What the actor and its journal do next, or `c` if they have nothing to do.
  pure def goOn(c: Contract, users: List[User], r: int): Contract = {
    val x = c.recoveries[r]
    val todo = due(c, x)
    val n = given(x).length()
    val part = partAfter(c, x, x.parts.length())
    if (isOver(x)) c
    else if (has(x, "failed")) notes(c, r, "stopped", Nothing, "done")
    else if (has(x, "completed")) {
      // The supervisor stops an actor whose handler of `RecoveryCompleted` has thrown.
      if (places(x, "completed").exists(i => x.seen[i].how == "thrown"))
        notes(c, r, "stopped", Nothing, "asked")
      else if (waitingCommands(x, users[r]) > 0) notes(c, r, "command", Nothing, "done")
      else c
    }
    else if (isWaiting(x)) {
      if (not(isNextInLine(c, r))) c
      else if (x.wish.snapshot == Nothing) askForTheHighest(c, r, 0)
      else askToLoad(c, r, lower(x.wish.snapshot, x.wish.upTo))
    }
    else if (hasThrown(x)) fails(c, r)
    else if (n < todo.length()) {
      val events = shown(x, x.parts.length())
      val number = events.indices().filter(i => events[i].id == todo[n]).map(i => events[i].number)
        .fold(0, (before, one) => one)
      handles(c, r, users[r], "event", todo[n], number)
    }
    else if (hasToFail(c, x)) fails(c, r)
    else if (hasOpenCall(x)) { if (isOverdue(x)) fails(c, r) else c }
    else if (x.reads.length() == 0) {
      if (x.loads[0].found != Nothing and x.seen.length() == 0)
        handles(c, r, users[r], "snapshot", x.loads[0].found, x.loads[0].found)
      else askForTheHighest(c, r, base(x))
    }
    else if (isLast(c, x, x.parts.length()))
      handles(c, r, users[r], "completed", Nothing, x.reads[0].number)
    else askToReplay(c, r, part.from, part.to, part.max)
  }

  // Who goes on within one step: nobody, everybody, or everybody as a broken version does.
  pure val Nobody = "nobody"
  pure val Everybody = "everybody"

  // The same under other settings and with another wish than the real ones.
  pure def goOnAs(c: Contract, users: List[User], r: int, settings: Settings, wish: Wish): Contract = {
    val after = goOn(update({ ...c, settings: settings }, r, { ...c.recoveries[r], wish: wish }), users, r)
    update({ ...after, settings: c.settings }, r, { ...after.recoveries[r], wish: c.recoveries[r].wish })
  }

  // Broken versions of `goOn`. None is part of `step`; each run below names what catches it.
  pure def goOnWrongly(version: str, c: Contract, users: List[User], r: int): Contract = {
    val x = c.recoveries[r]
    val after = goOn(c, users, r)
    val y = after.recoveries[r]
    val sees = if (y.seen.length() > x.seen.length()) y.seen[x.seen.length()].what else ""
    val asksForTheHighest = y.reads.length() > x.reads.length()
    val asksForAPart = y.parts.length() > x.parts.length()
    val part = partAfter(c, x, x.parts.length())
    // The events if the filter begins again with each part.
    val alone = x.parts.foldl(List(), (before, one) => {
      val f = filtered(c.settings, one.shown)
      before.concat(f.passed).concat(if (one.how == "open") List() else f.held)
    })
    if (version == "ignores the limit") goOnAs(c, users, r, { ...c.settings, limit: NoBound }, x.wish)
    else if (version == "replays all at once") goOnAs(c, users, r, { ...c.settings, batch: NoBound }, x.wish)
    else if (version == "trusts every writer") goOnAs(c, users, r, { ...c.settings, mode: "off" }, x.wish)
    else if (version == "needs an optional snapshot")
      goOnAs(c, users, r, { ...c.settings, isOptional: false }, x.wish)
    else if (version == "goes on without the snapshot")
      goOnAs(c, users, r, { ...c.settings, isOptional: true }, x.wish)
    else if (version == "wants a snapshot always")
      goOnAs(c, users, r, c.settings, { ...x.wish, snapshot: NoBound })
    else if (version == "ignores the upper bound")
      goOnAs(c, users, r, c.settings, { ...x.wish, upTo: NoBound })
    else if (version == "ignores the maximum")
      goOnAs(c, users, r, c.settings, { ...x.wish, max: NoBound })
    else if (version == "offers no snapshot" and sees == "snapshot") askForTheHighest(c, r, 0)
    else if (version == "gives no hint" and asksForTheHighest) askForTheHighest(c, r, 0)
    else if (version == "replays all events" and asksForAPart and x.parts.length() == 0)
      askToReplay(c, r, 1, part.to, part.max)
    else if (version == "does not wait for the actor" and sees == "event" and not(hasOpenCall(x)) and
      not(isLast(c, x, x.parts.length()))) askToReplay(c, r, part.from, part.to, part.max)
    else if (version == "filters each part alone" and isUnderway(x) and given(x).length() < alone.length())
      handles(c, r, users[r], "event", alone[given(x).length()].id, alone[given(x).length()].number)
    else if (version == "drops what it has" and sees == "event" and isCutOff(x)) fails(c, r)
    else if (version == "completes after one part" and asksForAPart and x.parts.length() == 1)
      handles(c, r, users[r], "completed", Nothing, x.reads[0].number)
    else if (version == "completes after a failure" and sees == "failed" and x.reads.length() > 0)
      handles(c, r, users[r], "completed", Nothing, x.reads[0].number)
    else if (version == "keeps the number of its last event" and sees == "completed")
      handles(c, r, users[r], "completed", Nothing, 0)
    else if (version == "completes in silence" and sees == "completed" and x.seen.length() == 0) c
    else if (version == "handles commands at once" and isUnderway(x) and waitingCommands(x, users[r]) > 0)
      notes(c, r, "command", Nothing, "done")
    else if (version == "fails in silence" and sees == "failed") notes(c, r, "stopped", Nothing, "done")
    else if (version == "lives on after a failure" and sees == "stopped") c
    else if (version == "waits for ever" and sees == "failed" and hasOpenCall(x)) c
    else if (version == "serves the last one first" and isWaiting(x) and
      underway(c).size() < c.settings.limit) {
      if (c.recoveries.indices().exists(other => other > r and isWaiting(c.recoveries[other]))) c
      else askToLoad(c, r, lower(x.wish.snapshot, x.wish.upTo))
    }
    else if (version == "keeps its place" and isWaiting(x) and
      c.recoveries.indices().exists(other => has(c.recoveries[other], "failed"))) c
    else after
  }

  // They go on until nobody has anything to do, first the recovery that began first.
  pure def settle(c: Contract, users: List[User], who: str): Contract =
    range(0, c.recoveries.length()).foldl(c, (before, r) => range(0, 12).foldl(before, (x, i) =>
      if (who == Everybody) goOn(x, users, r) else goOnWrongly(who, x, users, r)))

  val quiet = s.recoveries.indices().forall(r => goOn(s, users, r) == s)
  val invariant = contractHolds(s, quiet)

  val alive = s.recoveries.indices().filter(r =>
    not(isOver(s.recoveries[r]) or has(s.recoveries[r], "failed")))
  // The recoveries whose stores still have to answer, also if the actor is gone.
  val openLoads = s.recoveries.indices().filter(r =>
    s.recoveries[r].loads.indices().exists(i => s.recoveries[r].loads[i].how == "open"))
  val openReads = s.recoveries.indices().filter(r =>
    s.recoveries[r].reads.indices().exists(i => s.recoveries[r].reads[i].how == "open"))
  val openParts = s.recoveries.indices().filter(r =>
    s.recoveries[r].parts.indices().exists(i => s.recoveries[r].parts[i].how == "open"))
  def lastPart(r: int): Part = s.recoveries[r].parts[s.recoveries[r].parts.length() - 1]
  val events = s.recoveries.indices().fold(0, (n, r) =>
    n + shown(s.recoveries[r], s.recoveries[r].parts.length()).length())

  action happens(after: Contract, users2: List[User], who: str): bool = all {
    after.recoveries.length() <= MaxRecoveries,
    s' = if (who == Nobody) after else settle(after, users2, who), users' = users2,
  }

  // What users do. A new actor has the name of its first recovery.
  action begins(wish: Wish, user: User, who: str): bool =
    happens(begin(s, s.recoveries.length(), wish), users.append(user), who)
  // The failure of another actor restarts this one.
  action isRestarted(r: int, wish: Wish, user: User,
    who: str): bool =
    happens(begin(notes(s, r, "restarted", Nothing, "asked"), s.recoveries[r].actor, wish),
      users.append({ ...user, commands: waitingCommands(s.recoveries[r], users[r]) }), who)
  action isStopped(r: int, who: str): bool =
    happens(notes(s, r, "stopped", Nothing, "asked"), users, who)
  action commandComes(r: int, who: str): bool = all {
    users[r].commands < MaxCommands,
    happens(s, users.replaceAt(r, { ...users[r], commands: users[r].commands + 1 }), who),
  }
  action timePasses(who: str): bool = all {
    underway(s) != Set(),
    happens(passTime(s), users, who),
  }

  // What the stores answer.
  action loadEnds(r: int, how: str, found: int, who: str): bool =
    happens(endLoad(s, r, how, found), users, who)
  action readEnds(r: int, how: str, number: int, who: str): bool =
    happens(endRead(s, r, how, number), users, who)
  action eventIsShown(r: int, number: int, writer: int,
    who: str): bool = all {
    lastPart(r).shown.length() < lastPart(r).max, events < MaxEvents,
    happens(show(s, r, { id: events, number: number, writer: writer }), users, who),
  }
  action partEnds(r: int, how: str, who: str): bool =
    happens(endPart(s, r, how), users, who)

  action init = {
    nondet settings = AllSettings.oneOf()
    all { s' = fresh(settings), users' = List() }
  }

  action usersAct(who: str): bool = {
    nondet wish = Wishes.oneOf()
    nondet ignores = Set(false, true).oneOf()
    nondet throwsAt = Set(Nothing, 0, 1, 2, 3).oneOf()
    any {
      begins(wish, { ignores: ignores, throwsAt: throwsAt, commands: 0 }, who),
      {
        nondet r = alive.filter(r => has(s.recoveries[r], "completed")).oneOf()
        isRestarted(r, wish, { ignores: ignores, throwsAt: throwsAt, commands: 0 }, who)
      },
      { nondet r = alive.oneOf() any { isStopped(r, who), commandComes(r, who) } },
      timePasses(who),
    }
  }
  action storesAnswer(who: str): bool = any {
    {
      nondet r = openLoads.oneOf()
      nondet found = Nothing.to(s.recoveries[r].loads[0].upTo).filter(n => n <= MaxNumber).oneOf()
      any { loadEnds(r, "done", found, who), loadEnds(r, "failed", Nothing, who) }
    },
    {
      nondet r = openReads.oneOf()
      nondet number = 0.to(MaxNumber).oneOf()
      any { readEnds(r, "done", number, who), readEnds(r, "failed", 0, who) }
    },
    {
      nondet r = openParts.oneOf()
      nondet number = lastPart(r).from.to(lastPart(r).to).oneOf()
      nondet writer = Set(1, 2, 3).oneOf()
      any {
        eventIsShown(r, number, writer, who),
        partEnds(r, "done", who), partEnds(r, "failed", who),
      }
    },
  }
  action goesOn(r: int): bool = all {
    goOn(s, users, r) != s,
    happens(goOn(s, users, r), users, Nobody),
  }

  action step = any {
    usersAct(Nobody),
    storesAnswer(Nobody),
    {
      nondet r = alive.filter(r => not(has(s.recoveries[r], "completed"))).oneOf()
      nondet wish = Wishes.oneOf()
      isRestarted(r, wish, calm, Nobody)
    },
    { nondet r = s.recoveries.indices().oneOf() goesOn(r) },
  }
  // The part of the behavior with one possible outcome, for the replay: everybody goes on as far as
  // possible. A restart in the middle of a recovery is not in it.
  action settledStep = any { usersAct(Everybody), storesAnswer(Everybody) }

  // What the runs below begin with and ask for.
  pure val Usual: Settings = { limit: 1, batch: 2, mode: "repair", window: 5, isOptional: false }
  action starts(settings: Settings): bool = all { s' = fresh(settings), users' = List() }

  // What the stores have for one actor. An event of writer 1 has its number as its id.
  type Stored = { snapshot: int, events: List[Event], highest: int }
  pure def event(id: int, number: int, writer: int): Event = { id: id, number: number, writer: writer }
  pure def eventsTo(n: int): List[Event] =
    range(1, n + 1).foldl(List(), (before, i) => before.append(event(i, i, 1)))

  // The stores answer until the actor asks no more.
  pure def answered(c: Contract, all2: List[User], r: int, stored: Stored, who: str): Contract =
    range(0, 8).foldl(settle(c, all2, who), (before, i) => {
      val x = before.recoveries[r]
      if (not(hasOpenCall(x)) or not(isUnderway(x))) before
      else settle(
        if (x.reads.length() == 0) endLoad(before, r, "done", stored.snapshot)
        else if (x.parts.length() == 0) endRead(before, r, "done", stored.highest)
        else {
          val part = x.parts[x.parts.length() - 1]
          val found = stored.events.select(one => part.from <= one.number and one.number <= part.to)
          val shownOnes = found.slice(0, lower(part.max, found.length()))
          endPart(shownOnes.foldl(before, (after, one) => show(after, r, one)), r, "done")
        }, all2, who)
    })
  // A new actor recovers, in one step.
  action recovers(wish: Wish, user: User, stored: Stored, who: str): bool = {
    val all2 = users.append(user)
    all {
      s' = answered(begin(s, s.recoveries.length(), wish), all2, s.recoveries.length(), stored, who),
      users' = all2,
    }
  }

  def seenBy(r: int): List[(str, int)] =
    s.recoveries[r].seen.foldl(List(), (before, entry) => before.append((entry.what, entry.id)))
  def partsOf(r: int): List[(int, int, int)] =
    s.recoveries[r].parts.foldl(List(), (before, part) => before.append((part.from, part.to, part.max)))
  def lastOf(r: int): int = lastNumber(s.recoveries[r])

  run snapshotAndYoungerEventsTest =
    starts(Usual).then(recovers(Default, calm, { snapshot: 2, events: eventsTo(5), highest: 5 }, Everybody))
      .expect(invariant and quiet and lastOf(0) == 5 and partsOf(0) == List((3, 4, 2), (5, 5, 2)) and
        seenBy(0) == List(("snapshot", 2), ("event", 3), ("event", 4), ("event", 5), ("completed", Nothing)))

  // `RecoveryCompleted` always comes.
  run nothingIsStoredTest =
    starts(Usual).then(recovers(Default, calm, { snapshot: Nothing, events: List(), highest: 0 }, Everybody))
      .expect(invariant and quiet and lastOf(0) == 0 and partsOf(0) == List() and
        seenBy(0) == List(("completed", Nothing)))

  // The numbers go on behind the highest one, although the actor has seen none of the events.
  run noRecoveryTest =
    starts(Usual).then(recovers(NoRecovery, calm, { snapshot: 2, events: eventsTo(5), highest: 5 }, Everybody))
      .expect(invariant and quiet and lastOf(0) == 5 and s.recoveries[0].loads == List() and
        seenBy(0) == List(("completed", Nothing)))

  run boundsTest =
    starts(Usual)
      .then(recovers({ ...Default, upTo: 3 }, calm, { snapshot: Nothing, events: eventsTo(5), highest: 5 }, Everybody))
      .expect(invariant and quiet and lastOf(0) == 5 and partsOf(0) == List((1, 2, 2), (3, 3, 2)) and
        s.recoveries[0].loads[0].upTo == 3)
      .then(recovers({ ...Default, max: 3 }, calm, { snapshot: Nothing, events: eventsTo(5), highest: 5 }, Everybody))
      .expect(invariant and quiet and lastOf(1) == 5 and partsOf(1) == List((1, 2, 2), (3, 4, 1)) and
        given(s.recoveries[1]) == List(1, 2, 3))

  run snapshotBehindTheEventsTest =
    starts(Usual).then(recovers(Default, calm, { snapshot: 4, events: eventsTo(2), highest: 2 }, Everybody))
      .expect(invariant and quiet and lastOf(0) == 4 and partsOf(0) == List())

  run ignoredSnapshotTest =
    starts(Usual)
      .then(recovers(Default, { ...calm, ignores: true }, { snapshot: 2, events: eventsTo(3), highest: 3 }, Everybody))
      .expect(invariant and quiet and given(s.recoveries[0]) == List(1, 2, 3))

  run snapshotIsMissingTest =
    starts(Usual).then(begins(Default, calm, Everybody)).then(loadEnds(0, "failed", Nothing, Everybody))
      .expect(invariant and quiet and seenBy(0) == List(("failed", Nothing), ("stopped", Nothing)))
      .then(starts({ ...Usual, isOptional: true })).then(begins(Default, calm, Everybody))
      .then(loadEnds(0, "failed", Nothing, Everybody)).then(readEnds(0, "done", 0, Everybody))
      .expect(invariant and quiet and seenBy(0) == List(("completed", Nothing)))

  // What the journal has shown before it fails is still given to the actor.
  run journalFailsTest =
    starts(Usual).then(begins({ ...Default, snapshot: Nothing }, calm, Everybody))
      .then(readEnds(0, "done", 5, Everybody)).then(eventIsShown(0, 1, 1, Everybody))
      .expect(invariant and quiet and seenBy(0) == List())
      .then(partEnds(0, "failed", Everybody))
      .expect(invariant and quiet and
        seenBy(0) == List(("event", 0), ("failed", Nothing), ("stopped", Nothing)))
      .then(begins(NoRecovery, calm, Everybody)).then(readEnds(1, "failed", 0, Everybody))
      .expect(invariant and quiet and seenBy(1) == List(("failed", Nothing), ("stopped", Nothing)))

  run handlerThrowsTest =
    starts(Usual)
      .then(recovers(Default, { ...calm, throwsAt: 0 }, { snapshot: 2, events: eventsTo(3), highest: 3 }, Everybody))
      .expect(invariant and seenBy(0) == List(("snapshot", 2), ("failed", Nothing), ("stopped", Nothing)))
      .then(recovers(Default, { ...calm, throwsAt: 1 }, { snapshot: 1, events: eventsTo(3), highest: 3 }, Everybody))
      .expect(invariant and
        seenBy(1) == List(("snapshot", 1), ("event", 2), ("failed", 2), ("stopped", Nothing)))
      // This is no failed recovery, and the supervisor decides.
      .then(recovers(NoRecovery, { ...calm, throwsAt: 0 }, { snapshot: Nothing, events: List(), highest: 3 }, Everybody))
      .expect(invariant and quiet and seenBy(2) == List(("completed", Nothing), ("stopped", Nothing)))

  // The clock does not run for an actor that waits for its turn.
  run timeRunsOutTest =
    starts({ ...Usual, mode: "off" }).then(begins(Default, calm, Everybody))
      .then(begins({ ...Default, snapshot: Nothing }, calm, Everybody)).then(timePasses(Everybody))
      .expect(invariant and seenBy(0) == List(("failed", Nothing), ("stopped", Nothing)) and
        seenBy(1) == List() and hasOpenCall(s.recoveries[1]))
      // The highest number is no sign of life for the actor, an event is.
      .then(readEnds(1, "done", 5, Everybody)).then(eventIsShown(1, 1, 1, Everybody))
      .then(timePasses(Everybody)).expect(invariant and seenBy(1) == List(("event", 0)))
      .then(timePasses(Everybody))
      .expect(invariant and seenBy(1) == List(("event", 0), ("failed", Nothing), ("stopped", Nothing)))

  // Writer 2 has begun with number 3, although writer 1 went on for a while.
  pure val Overlap: Stored = {
    snapshot: Nothing, highest: 5, events: List(event(1, 1, 1), event(2, 2, 1), event(3, 3, 1),
      event(13, 3, 2), event(14, 4, 2), event(4, 4, 1)),
  }
  run oldWriterIsLeftOutTest =
    starts({ ...Usual, batch: 6 }).then(recovers(Default, calm, Overlap, Everybody))
      .expect(invariant and quiet and given(s.recoveries[0]) == List(1, 2, 13, 14))

  // The filter remembers the writers of the parts before.
  pure val TurnBack: Stored = {
    snapshot: Nothing, highest: 3, events: List(event(1, 1, 1), event(12, 2, 2), event(3, 3, 1)),
  }
  run filterSpansThePartsTest =
    starts(Usual).then(recovers(Default, calm, TurnBack, Everybody))
      .expect(invariant and partsOf(0) == List((1, 2, 2), (3, 3, 2)) and given(s.recoveries[0]) == List(1, 12))

  // What has left the window of the filter cannot be taken back.
  run windowIsFullTest =
    starts({ ...Usual, batch: 6, window: 1 }).then(recovers(Default, calm, Overlap, Everybody))
      .expect(invariant and quiet and given(s.recoveries[0]) == List(1, 2, 3, 13, 14))

  // Two events with number 3 push the last one of their part out, which is the valid one here.
  run numberIsUsedTwiceTest =
    starts({ ...Usual, batch: 3 }).then(recovers(Default, calm, Overlap, Everybody))
      .expect(invariant and quiet and partsOf(0) == List((1, 3, 3), (4, 5, 3)) and
        given(s.recoveries[0]) == List(1, 2, 3, 14))

  run otherModesTest =
    starts({ ...Usual, batch: 6, mode: "warn" }).then(recovers(Default, calm, Overlap, Everybody))
      .expect(invariant and given(s.recoveries[0]) == List(1, 2, 3, 13, 14, 4))
      .then(starts({ ...Usual, batch: 6, mode: "fail" })).then(recovers(Default, calm, Overlap, Everybody))
      .expect(invariant and seenBy(0) == List(("failed", Nothing), ("stopped", Nothing)))

  run turnsTest =
    starts(Usual).then(begins(Default, calm, Everybody)).then(begins(Default, calm, Everybody))
      .then(begins(NoRecovery, calm, Everybody))
      .expect(invariant and quiet and underway(s) == Set(0))
      // A failed recovery makes room, and a stopped actor too.
      .then(loadEnds(0, "failed", Nothing, Everybody)).expect(invariant and quiet and underway(s) == Set(1))
      .then(isStopped(1, Everybody)).expect(invariant and quiet and underway(s) == Set(2))
      // An answer for an actor that has stopped changes nothing.
      .then(loadEnds(1, "done", 2, Everybody))
      .expect(invariant and quiet and seenBy(1) == List(("stopped", Nothing)))

  run commandsWaitTest =
    starts(Usual).then(begins(Default, calm, Everybody)).then(commandComes(0, Everybody))
      .then(loadEnds(0, "done", 1, Everybody)).expect(invariant and quiet and seenBy(0) == List(("snapshot", 1)))
      .then(readEnds(0, "done", 1, Everybody)).then(commandComes(0, Everybody))
      .expect(invariant and quiet and seenBy(0) ==
        List(("snapshot", 1), ("completed", Nothing), ("command", Nothing), ("command", Nothing)))
      .then(isRestarted(0, NoRecovery, calm, Everybody)).then(readEnds(1, "done", 4, Everybody))
      .expect(invariant and quiet and lastOf(1) == 4 and seenBy(1) == List(("completed", Nothing)))

  // The answer to a load has no instance id. The new incarnation may take that of the former one, or wait
  // for its own.
  run restartInTheMiddleTest = {
    pure def offers(c: Contract, number: int): Contract =
      see(c, 1, { what: "snapshot", id: number, last: number, how: "done" })
    starts({ ...Usual, limit: 2 }).then(begins(Default, calm, Everybody))
      .then(isRestarted(0, Default, calm, Everybody)).expect(invariant and quiet and underway(s) == Set(1))
      .then(loadEnds(0, "done", 1, Nobody)).expect(contractHolds(offers(s, 1), false))
      .then(loadEnds(1, "done", 2, Nobody))
      .expect(contractHolds(offers(s, 1), false) and contractHolds(offers(s, 2), false) and
        not(contractHolds(offers(s, 3), false)))
  }

  // Such a restart can cost a place for good. With `max-concurrent-recoveries = 1` nobody recovers any more.
  run placeIsLostTest =
    starts(Usual).then(begins(Default, calm, Everybody)).then(isRestarted(0, Default, calm, Nobody))
      .then(begins(Default, calm, Nobody)).expect(contractHolds(s, true) and underway(s) == Set())
      .then(starts({ ...Usual, limit: 2 })).then(begins(Default, calm, Everybody))
      .then(isRestarted(0, Default, calm, Nobody)).expect(contractHolds(s, false) and not(contractHolds(s, true)))

  // The broken versions, each with a rule that catches it.
  pure val Some: Stored = { snapshot: 1, events: eventsTo(5), highest: 5 }
  pure val NoSnapshot: Stored = { ...Some, snapshot: Nothing }

  run wantsASnapshotAlwaysTest =
    starts(Usual).then(begins(NoRecovery, calm, "wants a snapshot always")).expect(not(loadIsBounded(s)))

  run ignoresTheUpperBoundTest =
    starts(Usual).then(begins({ ...Default, upTo: 3 }, calm, "ignores the upper bound"))
      .expect(not(loadIsBounded(s))).then(isStopped(0, Nobody))
      .then(recovers({ ...Default, snapshot: Nothing, upTo: 3 }, calm, Some, "ignores the upper bound"))
      .expect(eventsComeInOrder(s) and not(partsFollow(s)))

  run offersNoSnapshotTest =
    starts(Usual).then(recovers(Default, calm, Some, "offers no snapshot")).expect(not(snapshotComesFirst(s)))

  run goesOnWithoutTheSnapshotTest =
    starts(Usual).then(begins(Default, calm, "goes on without the snapshot"))
      .then(loadEnds(0, "failed", Nothing, "goes on without the snapshot"))
      .expect(not(snapshotComesFirst(s)))

  run needsAnOptionalSnapshotTest =
    starts({ ...Usual, isOptional: true }).then(begins(Default, calm, "needs an optional snapshot"))
      .then(loadEnds(0, "failed", Nothing, "needs an optional snapshot"))
      .expect(snapshotComesFirst(s) and not(failureIsTheEnd(s)))

  run givesNoHintTest =
    starts(Usual).then(recovers(Default, calm, Some, "gives no hint"))
      .expect(partsFollow(s) and not(highestIsReadOnce(s)))

  run replaysAllEventsTest =
    starts(Usual).then(recovers(Default, calm, Some, "replays all events"))
      .expect(snapshotComesFirst(s) and not(partsFollow(s)))

  run ignoresTheMaximumTest =
    starts(Usual).then(recovers({ ...Default, max: 1 }, calm, Some, "ignores the maximum"))
      .expect(not(partsFollow(s)))

  run replaysAllAtOnceTest =
    starts(Usual).then(recovers(Default, calm, Some, "replays all at once"))
      .expect(eventsComeInOrder(s) and not(partsFollow(s)))

  run doesNotWaitForTheActorTest = {
    pure val version = "does not wait for the actor"
    starts({ ...Usual, mode: "off" }).then(begins(NoRecovery, calm, version)).then(isStopped(0, Nobody))
      .then(begins({ ...Default, snapshot: Nothing }, calm, version)).then(readEnds(1, "done", 5, version))
      .then(eventIsShown(1, 1, 1, Nobody)).then(partEnds(1, "done", version))
      .expect(eventsComeInOrder(s) and not(partsFollow(s)))
  }

  run trustsEveryWriterTest =
    starts({ ...Usual, batch: 6 }).then(recovers(Default, calm, Overlap, "trusts every writer"))
      .expect(partsFollow(s) and not(eventsComeInOrder(s)))

  run filtersEachPartAloneTest =
    starts(Usual).then(recovers(Default, calm, TurnBack, "filters each part alone"))
      .expect(not(eventsComeInOrder(s)))

  run dropsWhatItHasTest =
    starts(Usual).then(begins({ ...Default, snapshot: Nothing }, calm, "drops what it has"))
      .then(readEnds(0, "done", 5, "drops what it has"))
      .then(eventIsShown(0, 1, 1, "drops what it has")).then(partEnds(0, "failed", "drops what it has"))
      .expect(failureIsTheEnd(s) and not(eventsComeInOrder(s)))

  run completesAfterOnePartTest =
    starts(Usual).then(recovers(Default, calm, NoSnapshot, "completes after one part"))
      .expect(not(completedComesLast(s)))

  run completesAfterAFailureTest =
    starts(Usual).then(recovers(Default, { ...calm, throwsAt: 4 }, NoSnapshot, "completes after a failure"))
      .expect(not(completedComesLast(s)))

  run keepsTheNumberOfItsLastEventTest =
    starts(Usual).then(recovers({ ...Default, upTo: 2 }, calm, Some, "keeps the number of its last event"))
      .expect(completedComesLast(s) and not(numberIsTheHighest(s)))

  run completesInSilenceTest =
    starts(Usual).then(recovers(NoRecovery, calm, NoSnapshot, "completes in silence"))
      .expect(contractHolds(s, false) and not(everyRecoveryGoesOn(s, true)))

  run handlesCommandsAtOnceTest =
    starts(Usual).then(begins(Default, calm, Everybody)).then(commandComes(0, "handles commands at once"))
      .expect(not(commandsWait(s)))

  run failsInSilenceTest =
    starts(Usual).then(begins(Default, calm, Everybody))
      .then(loadEnds(0, "failed", Nothing, "fails in silence")).expect(not(failureIsTheEnd(s)))

  run livesOnAfterAFailureTest =
    starts(Usual).then(begins(Default, calm, Everybody))
      .then(loadEnds(0, "failed", Nothing, "lives on after a failure"))
      .expect(contractHolds(s, false) and not(everyRecoveryGoesOn(s, true)))

  run waitsForEverTest =
    starts(Usual).then(begins(Default, calm, Everybody)).then(timePasses("waits for ever"))
      .expect(contractHolds(s, false) and not(everyRecoveryGoesOn(s, true)))

  run ignoresTheLimitTest =
    starts(Usual).then(begins(Default, calm, Everybody))
      .then(begins(Default, calm, "ignores the limit")).expect(not(limitIsKept(s)))

  run servesTheLastOneFirstTest =
    starts(Usual).then(begins(Default, calm, Everybody)).then(begins(Default, calm, Everybody))
      .then(begins(Default, calm, Everybody)).then(isStopped(0, "serves the last one first"))
      .expect(limitIsKept(s) and not(turnsComeInOrder(s, true)))

  run keepsItsPlaceTest =
    starts(Usual).then(begins(Default, calm, Everybody)).then(begins(Default, calm, Everybody))
      .then(loadEnds(0, "failed", Nothing, "keeps its place"))
      .expect(contractHolds(s, false) and not(everyRecoveryGoesOn(s, true)))
}
