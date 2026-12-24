// spec-kind: interface

// What a journal has to do when it is called.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f). A journal extends AsyncWriteJournal and
// implements four methods: asyncWriteMessages, asyncDeleteMessagesTo, asyncReadHighestSequenceNr and
// asyncReplayMessages. Main sources: persistence/src/main/scala/org/apache/pekko/persistence/journal/
// AsyncWriteJournal.scala:443-528 and AsyncRecovery.scala:24-82, the same methods for Java in
// persistence/src/main/java/org/apache/pekko/persistence/journal/japi/, and the test kit for journals,
// persistence-tck/src/main/scala/org/apache/pekko/persistence/journal/JournalSpec.scala. "Code only"
// marks what the code does and no document promises.
//
// What a persistent actor makes of the answers is stated in the contracts of its writes and of its
// recovery, and the other plugin in that of the snapshot stores.
//
// What another model imports: the module `persistence_journal_plugin_rules`, and nothing else.
//
//   import persistence_journal_plugin_rules.* from "./persistence_journal_plugin_contract"
//
// 1. Carry one more variable, `var s: Contract`, which starts as `fresh`. A model that carries the write
//    contract too imports each under a name: `import persistence_journal_plugin_rules as journal from …`.
// 2. Tell it each call and each answer of your journal, with the functions under "What the journal is
//    asked" and "What the journal answers". A step in which nothing of this happens keeps `s`.
//    A request is named by its first event. The other calls are numbered from 0, each kind by itself, in
//    the order in which they were made. An answer is that of the journal, not that of the circuit
//    breaker, which can give up earlier.
//    An event is its place in `s.events`. That stands for its payload, its manifest and the id of its
//    writer: a replay that shows event 3 has given back all three as they were written
//    (JournalSpec.scala:95-96 and 136-142, Persistent.scala:242-248).
// 3. Check `contractHolds(s, quiet)`. `quiet` says that your journal has no step left by itself.
//
// What a journal has to do:
//
// - `oneResultForEachAtomicWrite`. A write that succeeds has one result for each atomic write, not for
//   each event, or none at all if nothing is rejected: AsyncWriteJournal.scala:474-479. Pekko makes a
//   failure of any other number (lines 263-269).
// - `storedIsShown`. A write succeeds only when all its events are stored, except the rejected ones, and
//   stored means that every later replay shows them. In any doubt it fails: AsyncWriteJournal.scala:
//   464-469. A replay shows all that is stored between its bounds, both included, or it fails:
//   AsyncRecovery.scala:27-31 and 49-50, JournalSpec.scala:136-191 and 253-291. So what a replay has
//   shown once is stored, also when its write had failed.
// - `staysInTheWindow`. It shows nothing else, and nothing of another persistence id:
//   AsyncRecovery.scala:48-50, JournalSpec.scala:143-156 and 196-203.
// - `shownInOrder`. The events come by their sequence numbers, each once: JournalSpec.scala:136-142.
// - `limitIsKept`. It shows at most `max` events, the first ones: AsyncRecovery.scala:51,
//   JournalSpec.scala:157-163 and 171-195.
// - `unitsStayWhole`. The events of one atomic write are stored together or not at all, also when the
//   write fails: AsyncWriteJournal.scala:454-459. A journal that cannot do this rejects them (459-462).
//   When a replay has shown one of them, the others count as stored too.
// - `rejectedIsNeverShown`. A rejected atomic write is not stored: AsyncWriteJournal.scala:474-484,
//   JournalSpec.scala:296-332. Trouble with the connection is a failure, not a rejection.
// - `deletedIsNeverShown`. A deletion that has succeeded holds for all events up to its number, that one
//   included: AsyncWriteJournal.scala:512-520, JournalSpec.scala:204-220 and 264-280.
// - `highestNeverFalls`. The highest sequence number counts every event that was ever stored, also the
//   deleted ones: AsyncWriteJournal.scala:517-518, AsyncRecovery.scala:60-66, JournalSpec.scala:222-251.
//   It is 0 for a persistence id without events (200-203).
// - `highestWasUsed`. It is not above what was written: AsyncRecovery.scala:61. The caller passes a hint
//   where to begin to search, the number of its snapshot, and an answer up to there is allowed (75-78).
// - `endsAfterTheLastEvent`. A replay succeeds when all events have been shown, not earlier:
//   AsyncRecovery.scala:28-29.
// - `everyCallEnds`. Every call ends with success or failure: journal/japi/AsyncWritePlugin.java:74 and
//   85, journal/japi/AsyncRecoveryPlugin.java:40 and 59. A replay has no circuit breaker that would end it
//   for the caller, however slow the store is: AsyncRecovery.scala:42-46.
//
// What a journal can rely on, stated for the caller in the two other contracts:
//
// - Its methods are called one after the other. Their futures overlap: AsyncWriteJournal.scala:489-491,
//   docs/src/main/paradox/persistence-journals.md:47-49.
// - A request is never empty, and its events have no sender: AsyncWriteJournal.scala:248-253 and 497-499.
// - The next write of a persistence id comes after the last one is completed (lines 494-495). After a
//   restart of the actor it can come earlier, and the highest number can be asked for while a write is
//   open (501-506). Two events can then have one number. A journal should wait with that answer.
// - A replay is asked for after the highest number has been read, never for a higher one or an empty range
//   (lines 349-358 and 380-386), and at most `replay-batch-size` events at a time, the next part after the
//   actor has handled the last one: lines 176-199 and 389-411,
//   persistence/src/main/resources/reference.conf:118-121.
// - A deletion is asked for up to the last number of the actor at most, or for all events, as
//   Long.MaxValue: Eventsourced.scala:536-544.
// - A write, a deletion or a read of the highest number that takes longer than `call-timeout` has failed
//   for the caller: AsyncWriteJournal.scala:46-51, 219, 256-259, 349 and 428. The journal can still
//   finish it.
//
// Where the documents of Pekko contradict each other:
//
// - The callback of a replay "must also be called with messages that have been marked as deleted"
//   (AsyncRecovery.scala:33-35). That mark is from Akka 2.3, and Pekko skips such events
//   (AsyncWriteJournal.scala:188 and 359). A deletion is final today, and the test kit refuses a journal
//   that shows a deleted event. The contract follows the test kit.
// - "This call is always preceded by reading the highest sequence number" (AsyncRecovery.scala:39-40). A
//   comment in the code says that a journal shall not rely on it (AsyncWriteJournal.scala:343-347). The
//   code does it, but one read is followed by many replays when the events come in parts (389-411).
// - The Java document says that an actor may have several requests open when it uses `persistAsync`
//   (journal/japi/AsyncWritePlugin.java:68-70). The Scala document and the code know one at a time
//   (AsyncWriteJournal.scala:494-495, Eventsourced.scala:362-367).
//
// Where Pekko asks less than one might expect:
//
// - Two events with one number, from two actors with the same persistence id. It is recommended to show
//   both, so that the replay filter can choose: persistence-journals.md:157-163. But a journal with one
//   row for each number shows the last one only, as Pekko's own for LevelDB does
//   (journal/leveldb/LeveldbStore.scala:183-184). The contract wants one of them. Each can come by its
//   number or at the place of its writing.
// - A journal "should aim to" store the events of a persistence id in order (AsyncWriteJournal.scala:
//   451-452 and 491-493). A replay that overlaps a write may show any of its atomic writes here, and two
//   open requests can be stored in any order.
// - A window that begins with deleted events: the test kit asks for the events behind them only from
//   journals that say so (JournalSpec.scala:405-415, CapabilityFlags.scala:79-87). The method has no such
//   exception, and neither has the contract.
// - A deletion of all events may take those with it that are written before it has ended.
//
// Pekko's own journals do not keep this contract in one case. When the second event of an atomic write
// cannot be serialized, they have stored the first: the one in memory fails (journal/inmem/
// InmemJournal.scala:92-112, seen on the published jar of 2.0.0), the one for LevelDB rejects the write
// (journal/leveldb/LeveldbStore.scala:91-113, read only). `settledStep` does not get there.
//
// The execution model, by its principles. Sequential processing: a journal is an actor on
// `plugin-dispatcher` (reference.conf:107-108), and its methods run in its turns. They return at once and
// complete a future on any thread, also the callback of a replay (AsyncRecovery.scala:52-53). No shared
// mutable state: such a thread must not touch the state of the actor; it can send it a message
// (AsyncWriteJournal.scala:522-528). Let it crash: an exception of a method is a failed call
// (lines 255-259, 218-224).
//
// How it was checked. TLC has searched a system with one persistence id, two events and one call of each
// other method completely (511,146 states, depth 11), and Apalache the sizes below up to depth 2. Pekko's
// journal in memory, from the published jar, has played 600 walks of `settledStep` with up to twelve events
// and eight calls of each kind, compared after every step. 18 broken versions, played the same way, differ
// from it in 51 to 60 of 60 walks each. Other journals that the documents allow are accepted: one that
// finishes failed writes late, one that sorts by number, one that keeps a single event for each number.
// Every exception in the rules is needed: without it, one of these is refused.
//
// Changed on purpose: nothing that a journal or its caller can observe. Sequence numbers, payloads and
// persistence ids are small integers, and the metadata of an event are left out.

// The contract as pure functions. This is the module to import.
module persistence_journal_plugin_rules {
  // An event that the journal is asked to write. `unit` and `write` are the first events of its atomic
  // write and of its request, and `owner` is its persistence id.
  type Event = { owner: int, number: int, unit: int, write: int }

  // What a replay is asked for: the numbers from `from` to `to`, and `max` events at most.
  type Window = { from: int, to: int, max: int }

  // `how` is "open", "done" or "failed" for each call.
  type Deletion = {
    owner: int, upTo: int, how: str,
    // What was stored for certain when it was asked for, and how many events there were when it ended.
    stored: Set[int], until: int,
  }
  type Read = {
    owner: int, from: int, how: str, number: int,
    // The numbers that were in use for certain when it was asked for. An answer up to the hint of its
    // caller says nothing about that.
    used: Set[int],
  }
  type Replay = {
    owner: int, window: Window, how: str, shown: List[int],
    // What was stored and what was deleted for certain when it was asked for.
    stored: Set[int], deleted: Set[int],
    // An event was shown after the replay had succeeded.
    late: bool,
  }

  type Contract = {
    events: List[Event],
    // Requests that are not answered and those that failed, by their first event, and rejected atomic
    // writes, by theirs.
    open: Set[int], failed: Set[int], rejected: Set[int],
    // A request had a wrong number of results.
    miscounted: bool,
    deletions: List[Deletion],
    reads: List[Read],
    replays: List[Replay],
  }

  pure val fresh: Contract = {
    events: List(), open: Set(), failed: Set(), rejected: Set(), miscounted: false,
    deletions: List(), reads: List(), replays: List(),
  }

  // A replay has shown this event or another one of its atomic write.
  pure def wasShown(c: Contract, id: int): bool = c.replays.indices().exists(r =>
    c.replays[r].shown.indices().exists(i =>
      c.events[c.replays[r].shown[i]].unit == c.events[id].unit))

  // The event has certainly been stored. It can be deleted since.
  pure def isStored(c: Contract, id: int): bool = {
    val event = c.events[id]
    not(event.unit.in(c.rejected)) and
      (wasShown(c, id) or not(event.write.in(c.open.union(c.failed))))
  }

  pure def isCovered(event: Event, owner: int, upTo: int): bool =
    event.owner == owner and event.number <= upTo

  // A deletion was asked for that can have taken this event with it, whether it succeeded or not.
  pure def isTouched(c: Contract, id: int): bool = c.deletions.indices().exists(d => {
    val deletion = c.deletions[d]
    isCovered(c.events[id], deletion.owner, deletion.upTo) and
      (deletion.how == "open" or id < deletion.until)
  })

  pure def isDeleted(c: Contract, id: int): bool = c.deletions.indices().exists(d =>
    c.deletions[d].how == "done" and id.in(c.deletions[d].stored))

  // What the journal is asked. `request` has the sequence numbers of its events, atomic write by atomic
  // write. The new events are `c.events.length()` and the following ones, and the first one stands for
  // the request.
  pure def askToWrite(c: Contract, owner: int, request: List[List[int]]): Contract = {
    ...c, open: c.open.union(Set(c.events.length())),
    events: request.foldl(c.events, (before, numbers) => numbers.foldl(before, (events, number) =>
      events.append({ owner: owner, number: number, unit: before.length(), write: c.events.length() }))),
  }

  pure def askToDelete(c: Contract, owner: int, upTo: int): Contract = {
    ...c, deletions: c.deletions.append({
      owner: owner, upTo: upTo, how: "open", until: 0,
      stored: c.events.indices().filter(id => isStored(c, id) and isCovered(c.events[id], owner, upTo)),
    }),
  }

  pure def askForTheHighest(c: Contract, owner: int, from: int): Contract = {
    ...c, reads: c.reads.append({
      owner: owner, from: from, how: "open", number: 0,
      used: c.events.indices().filter(id => isStored(c, id) and c.events[id].owner == owner)
        .map(id => c.events[id].number)
        .union(c.reads.indices().filter(r => and {
          c.reads[r].how == "done", c.reads[r].owner == owner, c.reads[r].from < c.reads[r].number,
        }).map(r => c.reads[r].number)),
    }),
  }

  pure def askToReplay(c: Contract, owner: int, window: Window): Contract = {
    ...c, replays: c.replays.append({
      owner: owner, window: window, how: "open", shown: List(), late: false,
      stored: c.events.indices().filter(id => isStored(c, id) and not(isTouched(c, id))),
      deleted: c.events.indices().filter(id => isDeleted(c, id)),
    }),
  }

  // What the journal answers. A write has one result for each atomic write in their order, true for
  // "stored" and false for "rejected", or no result at all.
  pure def answerWrite(c: Contract, write: int, results: List[bool]): Contract = {
    val units = c.events.indices().filter(id => c.events[id].write == write).map(id => c.events[id].unit)
    val rejected = units.filter(unit => results.indices().exists(i =>
      i == units.filter(other => other < unit).size() and not(results[i])))
    {
      ...c, open: c.open.exclude(Set(write)), rejected: c.rejected.union(rejected),
      miscounted: c.miscounted or not(results.length().in(Set(0, units.size()))),
    }
  }

  pure def failWrite(c: Contract, write: int): Contract =
    { ...c, open: c.open.exclude(Set(write)), failed: c.failed.union(Set(write)) }

  pure def endDeletion(c: Contract, call: int, how: str): Contract =
    { ...c, deletions: c.deletions.replaceAt(call,
      { ...c.deletions[call], how: how, until: c.events.length() }) }

  pure def answerRead(c: Contract, call: int, number: int): Contract =
    { ...c, reads: c.reads.replaceAt(call, { ...c.reads[call], how: "done", number: number }) }
  pure def failRead(c: Contract, call: int): Contract =
    { ...c, reads: c.reads.replaceAt(call, { ...c.reads[call], how: "failed" }) }

  pure def show(c: Contract, call: int, events: List[int]): Contract = {
    val replay = c.replays[call]
    { ...c, replays: c.replays.replaceAt(call,
      { ...replay, shown: replay.shown.concat(events), late: replay.late or replay.how == "done" }) }
  }
  pure def endReplay(c: Contract, call: int, how: str): Contract =
    { ...c, replays: c.replays.replaceAt(call, { ...c.replays[call], how: how }) }

  pure def isInTheWindow(owner: int, window: Window, event: Event): bool =
    event.owner == owner and window.from <= event.number and event.number <= window.to

  // The order of a replay is that of the numbers. An event whose number was used twice can also come at
  // the place of its writing, behind higher ones.
  pure def isUsedTwice(c: Contract, id: int): bool = c.events.indices().exists(other => and {
    other != id, c.events[other].owner == c.events[id].owner,
    c.events[other].number == c.events[id].number,
  })
  pure def mayPrecede(c: Contract, id: int, other: int): bool =
    id != other and (c.events[id].number <= c.events[other].number or isUsedTwice(c, other))

  // The replay has shown an event with this number, or has reached its limit before it.
  pure def isServed(c: Contract, replay: Replay, id: int): bool = or {
    replay.shown.indices().exists(i => c.events[replay.shown[i]].number == c.events[id].number),
    replay.shown.length() >= replay.window.max and
      replay.shown.indices().forall(i => mayPrecede(c, replay.shown[i], id)),
  }

  pure def everyReplay(c: Contract, keeps: Replay => bool): bool =
    c.replays.indices().forall(r => keeps(c.replays[r]))
  pure def everyShown(c: Contract, keeps: (Replay, int) => bool): bool =
    everyReplay(c, replay => replay.shown.indices().forall(i => keeps(replay, replay.shown[i])))

  // The promises of the journal.
  pure def oneResultForEachAtomicWrite(c: Contract): bool = not(c.miscounted)

  pure def storedIsShown(c: Contract): bool = everyReplay(c, replay =>
    replay.how == "done" implies replay.stored.forall(id =>
      (isInTheWindow(replay.owner, replay.window, c.events[id]) and not(isTouched(c, id))) implies
        isServed(c, replay, id)))

  pure def staysInTheWindow(c: Contract): bool =
    everyShown(c, (replay, id) => isInTheWindow(replay.owner, replay.window, c.events[id]))

  pure def shownInOrder(c: Contract): bool = everyReplay(c, replay =>
    replay.shown.indices().forall(i => replay.shown.indices().forall(j =>
      i < j implies mayPrecede(c, replay.shown[i], replay.shown[j]))))

  pure def limitIsKept(c: Contract): bool = everyReplay(c, replay =>
    replay.shown.length() <= replay.window.max)

  pure def unitsStayWhole(c: Contract): bool = everyShown(c, (replay, id) =>
    replay.how == "done" implies c.events.indices().forall(other => and {
      c.events[other].unit == c.events[id].unit, not(isTouched(c, other)),
      isInTheWindow(replay.owner, replay.window, c.events[other]),
    } implies isServed(c, replay, other)))

  pure def rejectedIsNeverShown(c: Contract): bool =
    everyShown(c, (replay, id) => not(c.events[id].unit.in(c.rejected)))

  pure def deletedIsNeverShown(c: Contract): bool =
    everyShown(c, (replay, id) => not(id.in(replay.deleted)))

  pure def highestNeverFalls(c: Contract): bool = c.reads.indices().forall(r =>
    c.reads[r].how == "done" implies c.reads[r].used.forall(number => number <= c.reads[r].number))

  pure def highestWasUsed(c: Contract): bool = c.reads.indices().forall(r => {
    val read = c.reads[r]
    read.how == "done" implies or {
      read.number <= read.from,
      c.events.indices().exists(id => and {
        c.events[id].owner == read.owner, read.number <= c.events[id].number,
        not(c.events[id].unit.in(c.rejected)),
      }),
    }
  })

  pure def endsAfterTheLastEvent(c: Contract): bool = everyReplay(c, replay => not(replay.late))

  pure def everyCallEnds(c: Contract, quiet: bool): bool = quiet implies and {
    c.open == Set(),
    c.deletions.indices().forall(d => c.deletions[d].how != "open"),
    c.reads.indices().forall(r => c.reads[r].how != "open"),
    everyReplay(c, replay => replay.how != "open"),
  }

  pure def contractHolds(c: Contract, quiet: bool): bool = and {
    oneResultForEachAtomicWrite(c),
    storedIsShown(c),
    staysInTheWindow(c),
    shownInOrder(c),
    limitIsKept(c),
    unitsStayWhole(c),
    rejectedIsNeverShown(c),
    deletedIsNeverShown(c),
    highestNeverFalls(c),
    highestWasUsed(c),
    endsAfterTheLastEvent(c),
    everyCallEnds(c, quiet),
  }
}

// The simplest journal that keeps the contract, and callers that ask whatever Pekko can ask.
module persistence_journal_plugin_contract {
  import persistence_journal_plugin_rules.*

  pure val Owners = Set(0, 1)
  pure val MaxEvents = 5
  // How often each other method is called.
  pure val MaxCalls = 3
  // No bound: Long.MaxValue in Pekko.
  pure val NoBound = 9

  // Requests of one event, of one atomic write with two events, and of two atomic writes. They stand for
  // all others.
  pure val Shapes = Set("one", "pair", "two")
  pure def requestOf(shape: str, number: int): List[List[int]] =
    if (shape == "one") List(List(number))
    else if (shape == "pair") List(List(number, number + 1))
    else List(List(number), List(number + 1))

  pure val Windows: Set[Window] = Set(
    { from: 0, to: NoBound, max: NoBound }, { from: 2, to: NoBound, max: NoBound },
    { from: 1, to: 2, max: 2 }, { from: 2, to: 2, max: NoBound }, { from: 2, to: 3, max: 1 },
    { from: 1, to: NoBound, max: 1 }, { from: 1, to: NoBound, max: 0 },
  )
  pure val Bounds = Set(1, 2, NoBound)

  type Store = {
    // The events that it has, and the highest number that it ever had for each persistence id.
    content: Set[int], top: int -> int,
    // Atomic writes of failed requests that it can still finish.
    pending: Set[int],
  }

  var s: Contract
  var store: Store

  pure def highestOf(numbers: Set[int]): int = numbers.fold(0, (a, b) => if (a < b) b else a)
  pure def storing(before: Store, events: List[Event], ids: Set[int]): Store = {
    ...before, content: before.content.union(ids),
    top: before.top.keys().mapBy(owner => highestOf(Set(before.top.get(owner)).union(
      ids.filter(id => events[id].owner == owner).map(id => events[id].number)))),
  }
  pure def without(before: Store, ids: Set[int]): Store =
    { ...before, content: before.content.exclude(ids) }

  // What a replay finds, in the order in which the events were written.
  pure def found(events: List[Event], stored: Set[int], owner: int, window: Window): List[int] =
    range(0, MaxEvents).foldl(List(), (shown, id) =>
      if (id.in(stored) and isInTheWindow(owner, window, events[id]) and shown.length() < window.max)
        shown.append(id)
      else shown)

  def foundFor(owner: int, window: Window): List[int] = found(s.events, store.content, owner, window)
  def coveredBy(owner: int, upTo: int): Set[int] =
    store.content.filter(id => isCovered(s.events[id], owner, upTo))
  def eventsOf(units: Set[int]): Set[int] = s.events.indices().filter(id => s.events[id].unit.in(units))
  def unitsOf(write: int): Set[int] =
    s.events.indices().filter(id => s.events[id].write == write).map(id => s.events[id].unit)
  // One result for each atomic write, or none if nothing is rejected.
  def resultsOf(units: Set[int], rejected: Set[int]): List[bool] =
    if (rejected == Set()) List()
    else range(0, MaxEvents).foldl(List(), (results, id) =>
      if (id.in(units)) results.append(not(id.in(rejected))) else results)

  val openDeletions = s.deletions.indices().filter(d => s.deletions[d].how == "open")
  val openReads = s.reads.indices().filter(r => s.reads[r].how == "open")
  val openReplays = s.replays.indices().filter(r => s.replays[r].how == "open")
  val quiet = and { s.open == Set(), openDeletions == Set(), openReads == Set(), openReplays == Set() }

  action change(after: Contract, kept: Store): bool = all {
    after.events.length() <= MaxEvents, after.deletions.length() <= MaxCalls,
    after.reads.length() <= MaxCalls, after.replays.length() <= MaxCalls,
    s' = after, store' = kept,
  }

  // The calls. Each caller knows the highest number of the store, as an actor does after its recovery: a
  // write continues behind it, and nothing above it is asked for. While another write is open or in doubt,
  // its numbers can be used twice.
  def known(owner: int, window: Window): Window = {
    val top = store.top.get(owner)
    { ...window, to: if (window.to < top) window.to else top }
  }
  pure def isWorthAsking(window: Window): bool = 0 < window.to and window.from <= window.to
  def canBeDeleted(owner: int, upTo: int): bool = upTo == NoBound or upTo <= store.top.get(owner)
  action asksToWrite(owner: int, shape: str): bool =
    change(askToWrite(s, owner, requestOf(shape, store.top.get(owner) + 1)), store)
  action asksToDelete(owner: int, upTo: int): bool =
    all { canBeDeleted(owner, upTo), change(askToDelete(s, owner, upTo), store) }
  action asksForTheHighest(owner: int, from: int): bool =
    change(askForTheHighest(s, owner, from), store)
  action asksToReplay(owner: int, window: Window): bool = all {
    isWorthAsking(known(owner, window)), change(askToReplay(s, owner, known(owner, window)), store),
  }

  // The answers. The store does the work at that moment.
  action writeSucceeds(write: int, rejected: Set[int]): bool =
    change(answerWrite(s, write, resultsOf(unitsOf(write), rejected)),
      storing(store, s.events, eventsOf(unitsOf(write).exclude(rejected))))
  action writeFails(write: int, landed: Set[int]): bool = {
    val after = storing(store, s.events, eventsOf(landed))
    change(failWrite(s, write),
      { ...after, pending: store.pending.union(unitsOf(write).exclude(landed)) })
  }
  action failedWriteLands(unit: int): bool = {
    val after = storing(store, s.events, eventsOf(Set(unit)))
    change(s, { ...after, pending: store.pending.exclude(Set(unit)) })
  }
  action deletionEnds(call: int, how: str, taken: Set[int]): bool =
    change(endDeletion(s, call, how), without(store, taken))
  action readSucceeds(call: int, number: int): bool = change(answerRead(s, call, number), store)
  action readFails(call: int): bool = change(failRead(s, call), store)
  // A replay that fails has shown what was in front of the event that it could not read.
  action replayEnds(call: int, how: str, max: int): bool = {
    val replay = s.replays[call]
    val shown = foundFor(replay.owner, { ...replay.window, max: max })
    change(endReplay(show(s, call, shown), call, how), store)
  }

  def takenBy(call: int): Set[int] = coveredBy(s.deletions[call].owner, s.deletions[call].upTo)

  action init = all {
    s' = fresh,
    store' = { content: Set(), top: Owners.mapBy(owner => 0), pending: Set() },
  }
  action step = any {
    { nondet owner = Owners.oneOf() nondet shape = Shapes.oneOf() asksToWrite(owner, shape) },
    { nondet owner = Owners.oneOf() nondet upTo = Bounds.oneOf() asksToDelete(owner, upTo) },
    { nondet owner = Owners.oneOf() nondet from = Set(0, 2).oneOf() asksForTheHighest(owner, from) },
    { nondet owner = Owners.oneOf() nondet window = Windows.oneOf() asksToReplay(owner, window) },
    {
      nondet write = s.open.oneOf()
      nondet rejected = unitsOf(write).powerset().oneOf()
      writeSucceeds(write, rejected)
    },
    {
      nondet write = s.open.oneOf()
      nondet landed = unitsOf(write).powerset().oneOf()
      writeFails(write, landed)
    },
    { nondet unit = store.pending.oneOf() failedWriteLands(unit) },
    { nondet call = openDeletions.oneOf() deletionEnds(call, "done", takenBy(call)) },
    {
      nondet call = openDeletions.oneOf()
      nondet taken = takenBy(call).powerset().oneOf()
      deletionEnds(call, "failed", taken)
    },
    {
      nondet call = openReads.oneOf()
      val top = store.top.get(s.reads[call].owner)
      nondet number = Set(top, highestOf(Set(top, s.reads[call].from))).oneOf()
      readSucceeds(call, number)
    },
    { nondet call = openReads.oneOf() readFails(call) },
    { nondet call = openReplays.oneOf() replayEnds(call, "done", s.replays[call].window.max) },
    {
      nondet call = openReplays.oneOf()
      nondet max = Set(0, 1).filter(max => max <= s.replays[call].window.max).oneOf()
      replayEnds(call, "failed", max)
    },
  }

  val invariant = contractHolds(s, quiet)

  // A call with its answer in one step: the store does its work at once. `kept` of the new events are
  // stored, the first ones, and `hears` is the answer.
  action writesAs(owner: int, shape: str, kept: int, hears: Contract => Contract): bool = {
    val first = s.events.length()
    val asked = askToWrite(s, owner, requestOf(shape, store.top.get(owner) + 1))
    change(hears(asked), storing(store, asked.events, asked.events.indices().filter(id =>
      first <= id and id < first + kept)))
  }
  action deletesAs(owner: int, upTo: int, kept: Store): bool = all {
    canBeDeleted(owner, upTo),
    change(endDeletion(askToDelete(s, owner, upTo), s.deletions.length(), "done"), kept),
  }
  action tellsAsTheHighest(owner: int, number: int): bool =
    change(answerRead(askForTheHighest(s, owner, 0), s.reads.length(), number), store)
  action replaysAs(owner: int, window: Window, finds: Window => List[int]): bool = {
    val call = s.replays.length()
    val asked = askToReplay(s, owner, known(owner, window))
    all {
      isWorthAsking(known(owner, window)),
      change(endReplay(show(asked, call, finds(known(owner, window))), call, "done"), store),
    }
  }

  action writes(owner: int, shape: str): bool =
    writesAs(owner, shape, 2, asked => answerWrite(asked, s.events.length(), List()))
  action deletes(owner: int, upTo: int): bool =
    deletesAs(owner, upTo, without(store, coveredBy(owner, upTo)))
  action tellsTheHighest(owner: int): bool = tellsAsTheHighest(owner, store.top.get(owner))
  action replays(owner: int, window: Window): bool =
    replaysAs(owner, window, bounded => foundFor(owner, bounded))

  // The part of the behavior with one possible outcome, for the replay on a real journal.
  action settledStep = any {
    { nondet owner = Owners.oneOf() nondet shape = Shapes.oneOf() writes(owner, shape) },
    { nondet owner = Owners.oneOf() nondet upTo = Bounds.oneOf() deletes(owner, upTo) },
    { nondet owner = Owners.oneOf() tellsTheHighest(owner) },
    { nondet owner = Owners.oneOf() nondet window = Windows.oneOf() replays(owner, window) },
  }

  // Broken versions of a call with its answer. None is part of `step`; each run below names what catches
  // it. One is taken only where it makes a difference.
  action writeBugStoresNothing = {
    nondet owner = Owners.oneOf()
    nondet shape = Shapes.oneOf()
    writesAs(owner, shape, 0, asked => answerWrite(asked, s.events.length(), List()))
  }
  // The numbers are in use already, but the events cannot be seen yet.
  action writeBugReportsTooEarly = {
    nondet owner = Owners.oneOf()
    nondet shape = Shapes.oneOf()
    val first = s.events.length()
    val asked = askToWrite(s, owner, requestOf(shape, store.top.get(owner) + 1))
    val done = storing(store, asked.events, asked.events.indices().filter(id => first <= id))
    change(answerWrite(asked, first, List()), { ...done, content: store.content })
  }
  // It stores the events one by one. One of the two fails, and so does the write.
  action writeBugStoresTheFirst = {
    nondet owner = Owners.oneOf()
    writesAs(owner, "pair", 1, asked => failWrite(asked, s.events.length()))
  }
  action writeBugStoresTheSecond = {
    nondet owner = Owners.oneOf()
    val second = s.events.length() + 1
    val asked = askToWrite(s, owner, requestOf("pair", store.top.get(owner) + 1))
    change(failWrite(asked, second - 1), storing(store, asked.events, Set(second)))
  }
  action writeBugStoresTheRejected = {
    nondet owner = Owners.oneOf()
    writesAs(owner, "two", 2, asked => answerWrite(asked, s.events.length(), List(false, true)))
  }
  action writeBugCountsTheEvents = {
    nondet owner = Owners.oneOf()
    writesAs(owner, "pair", 2, asked => answerWrite(asked, s.events.length(), List(true, true)))
  }

  // The events are stored, but the caller does not hear of it.
  action writeBugNeverEnds = {
    nondet owner = Owners.oneOf()
    nondet shape = Shapes.oneOf()
    writesAs(owner, shape, 2, asked => asked)
  }

  action deletesWrongly(takes: (int, int) => Set[int]): bool = {
    nondet owner = Owners.oneOf()
    nondet upTo = Bounds.oneOf()
    all {
      takes(owner, upTo) != coveredBy(owner, upTo),
      deletesAs(owner, upTo, without(store, takes(owner, upTo))),
    }
  }
  action deletionBugKeepsTheLast = deletesWrongly((owner, upTo) => coveredBy(owner, upTo - 1))
  action deletionBugTakesOneMore = deletesWrongly((owner, upTo) => coveredBy(owner, upTo + 1))
  action deletionBugIgnoresTheOwner =
    deletesWrongly((owner, upTo) => Owners.map(other => coveredBy(other, upTo)).flatten())
  // The highest number is that of the events that are left.
  action deletionBugLowersTheHighest = {
    nondet owner = Owners.oneOf()
    nondet upTo = Bounds.oneOf()
    val left = without(store, coveredBy(owner, upTo))
    val highest = highestOf(left.content.filter(id => s.events[id].owner == owner)
      .map(id => s.events[id].number))
    all {
      highest < store.top.get(owner),
      deletesAs(owner, upTo, { ...left, top: left.top.set(owner, highest) }),
    }
  }

  action tellsWrongly(numberFor: int => int): bool = {
    nondet owner = Owners.oneOf()
    all {
      numberFor(owner) != store.top.get(owner),
      tellsAsTheHighest(owner, numberFor(owner)),
    }
  }
  action readBugCountsTheEvents = tellsWrongly(owner => coveredBy(owner, NoBound).size())
  action readBugIgnoresTheOwner =
    tellsWrongly(owner => highestOf(Owners.map(other => store.top.get(other))))

  action replaysWrongly(finds: (int, Window) => List[int]): bool = {
    nondet owner = Owners.oneOf()
    nondet window = Windows.oneOf()
    all {
      finds(owner, known(owner, window)) != foundFor(owner, known(owner, window)),
      replaysAs(owner, window, bounded => finds(owner, bounded)),
    }
  }
  action replayBugLeavesOutTheFirst =
    replaysWrongly((owner, window) => foundFor(owner, { ...window, from: window.from + 1 }))
  // It cannot read the last event, and does not say so.
  action replayBugHidesAnEvent = replaysWrongly((owner, window) =>
    foundFor(owner, { ...window, max: foundFor(owner, window).length() - 1 }))
  action replayBugIgnoresTheUpperBound =
    replaysWrongly((owner, window) => foundFor(owner, { ...window, to: NoBound }))
  action replayBugIgnoresTheOwner =
    replaysWrongly((owner, window) => foundFor(owner, window).concat(foundFor(1 - owner, window)))
  action replayBugIgnoresTheLimit =
    replaysWrongly((owner, window) => foundFor(owner, { ...window, max: NoBound }))
  action replayBugNewestFirst = replaysWrongly((owner, window) =>
    foundFor(owner, window).foldl(List(), (shown, id) => List(id).concat(shown)))
  action replayBugShowsOneTwice = replaysWrongly((owner, window) =>
    foundFor(owner, window).foldl(List(), (shown, id) => shown.concat(List(id, id))))
  // An event that is only marked as deleted, as in Akka 2.3.
  action replayBugShowsTheDeleted = replaysWrongly((owner, window) =>
    found(s.events, s.events.indices(), owner, window))
  action replayBugEndsTooEarly = {
    nondet owner = Owners.oneOf()
    nondet window = Windows.map(window => known(owner, window)).filter(isWorthAsking).oneOf()
    val call = s.replays.length()
    all {
      foundFor(owner, window) != List(),
      change(show(endReplay(askToReplay(s, owner, window), call, "done"), call, foundFor(owner, window)),
        store),
    }
  }
  action replayBugNeverEnds = {
    nondet owner = Owners.oneOf()
    nondet window = Windows.map(window => known(owner, window)).filter(isWorthAsking).oneOf()
    change(show(askToReplay(s, owner, window), s.replays.length(), foundFor(owner, window)), store)
  }

  // What the runs below ask for.
  pure val Everything: Window = { from: 1, to: NoBound, max: NoBound }
  def lastShown: List[int] = s.replays[s.replays.length() - 1].shown
  def lastHighest: int = s.reads[s.reads.length() - 1].number
  action recovers = any { replays(0, Everything), replays(1, Everything) }

  run storedEventsComeBackTest =
    init.then(writes(0, "one")).then(writes(1, "one")).then(writes(0, "two")).then(writes(0, "one"))
      .then(replays(0, Everything))
      .expect(invariant and lastShown == List(0, 2, 3, 4))
      .then(replays(0, { from: 2, to: 3, max: NoBound }))
      .expect(invariant and lastShown == List(2, 3))
      .then(replays(0, { from: 2, to: NoBound, max: 1 }))
      .expect(invariant and lastShown == List(2))

  run nothingIsNoFailureTest =
    init.then(writes(0, "pair")).then(tellsTheHighest(1)).expect(invariant and lastHighest == 0)
      .then(replays(0, { from: 1, to: NoBound, max: 0 })).expect(invariant and lastShown == List())
      .then(deletes(0, NoBound)).then(replays(0, Everything))
      .expect(invariant and lastShown == List())

  run deletionKeepsTheHighestNumberTest =
    init.then(writes(0, "two")).then(writes(0, "one")).then(deletes(0, 2)).then(replays(0, Everything))
      .expect(invariant and lastShown == List(2))
      .then(replays(0, { from: 1, to: 2, max: NoBound }))
      .expect(invariant and lastShown == List())
      .then(deletes(0, NoBound)).then(tellsTheHighest(0))
      .expect(invariant and lastHighest == 3 and store.content == Set())
      // A deletion without a bound takes nothing that is written later.
      .then(writes(0, "one")).then(replays(0, Everything))
      .expect(invariant and lastShown == List(3) and s.events[3].number == 4)

  run rejectedWriteIsLeftOutTest =
    init.then(asksToWrite(0, "two")).then(writeSucceeds(0, Set(0))).then(replays(0, Everything))
      .expect(invariant and lastShown == List(1) and s.rejected == Set(0))
      .then(asksToWrite(0, "pair")).then(writeSucceeds(2, Set(2))).then(replays(0, Everything))
      .expect(invariant and lastShown == List(1))

  // A failed write can be stored, at once or later. What was shown once is stored for certain.
  run failedWriteCanBeStoredTest =
    init.then(asksToWrite(0, "two")).then(writeFails(0, Set(1))).then(replays(0, Everything))
      .expect(invariant and lastShown == List(1) and not(isStored(s, 0)) and isStored(s, 1))
      .then(failedWriteLands(0)).then(replays(0, Everything))
      .expect(invariant and lastShown == List(0, 1) and isStored(s, 0))

  // An actor that recovers while its last write is open can use a number again. A journal may show both
  // events, by their numbers or as they were written, or one of them.
  run numberIsUsedTwiceTest =
    init.then(asksToWrite(0, "two")).then(asksForTheHighest(0, 0)).then(readSucceeds(0, 0))
      .then(asksToWrite(0, "two")).then(writeSucceeds(2, Set())).then(writeSucceeds(0, Set()))
      .then(replays(0, Everything))
      .expect(invariant and lastShown == List(0, 1, 2, 3))
      .then(replaysAs(0, Everything, _ => List(2, 0, 1, 3))).expect(invariant)
      .then(replaysAs(0, Everything, _ => List(2, 3))).expect(invariant)

  run failedReplayShowsAPartTest =
    init.then(writes(0, "two")).then(asksToReplay(0, Everything)).then(replayEnds(0, "failed", 1))
      .expect(invariant and quiet and lastShown == List(0))

  // A replay that overlaps a deletion may show its events or not.
  run callsOverlapTest =
    init.then(writes(0, "one")).then(asksToReplay(0, Everything)).then(asksToDelete(0, 1))
      .then(asksToReplay(0, Everything)).then(replayEnds(0, "done", NoBound))
      .then(deletionEnds(0, "done", takenBy(0))).then(replayEnds(1, "done", NoBound))
      .expect(invariant and quiet and s.replays[0].shown == List(0) and lastShown == List())

  // The caller has a snapshot with a higher number than any event that is left in the journal.
  run hintIsNoNumberInUseTest =
    init.then(writes(0, "one")).then(asksForTheHighest(0, 2)).then(readSucceeds(0, 2))
      .then(tellsTheHighest(0))
      .expect(invariant and s.reads[0].number == 2 and lastHighest == 1)

  run writeBugStoresNothingTest =
    init.then(writeBugStoresNothing).then(tellsTheHighest(0)).then(tellsTheHighest(1))
      .expect(highestWasUsed(s) and not(highestNeverFalls(s)))

  run writeBugReportsTooEarlyTest =
    init.then(writeBugReportsTooEarly).then(recovers)
      .expect(unitsStayWhole(s) and not(storedIsShown(s)))

  // The replay ends at the highest number, so half of the atomic write looks like all of it. But it has
  // shown one of the events, and the next read does not count the other.
  run writeBugStoresTheFirstTest =
    init.then(writeBugStoresTheFirst).then(recovers).expect(invariant)
      .then(tellsTheHighest(0)).then(tellsTheHighest(1))
      .expect(highestWasUsed(s) and not(highestNeverFalls(s)))

  run writeBugStoresTheSecondTest =
    init.then(writeBugStoresTheSecond).then(recovers)
      .expect(storedIsShown(s) and not(unitsStayWhole(s)))

  run writeBugStoresTheRejectedTest =
    init.then(writeBugStoresTheRejected).then(recovers)
      .expect(storedIsShown(s) and not(rejectedIsNeverShown(s)))

  run writeBugCountsTheEventsTest =
    init.then(writeBugCountsTheEvents).then(recovers)
      .expect(storedIsShown(s) and not(oneResultForEachAtomicWrite(s)))

  run writeBugNeverEndsTest =
    init.then(writeBugNeverEnds).then(recovers).expect(invariant and not(everyCallEnds(s, true)))

  run deletionBugKeepsTheLastTest =
    init.then(writes(0, "two")).then(deletionBugKeepsTheLast).then(replays(0, Everything))
      .expect(storedIsShown(s) and not(deletedIsNeverShown(s)))

  run deletionBugTakesOneMoreTest =
    init.then(writes(0, "two")).then(deletionBugTakesOneMore).then(replays(0, Everything))
      .expect(deletedIsNeverShown(s) and not(storedIsShown(s)))

  run deletionBugIgnoresTheOwnerTest =
    init.then(writes(0, "one")).then(writes(1, "one")).then(deletionBugIgnoresTheOwner)
      .then(replays(0, Everything)).then(replays(1, Everything))
      .expect(deletedIsNeverShown(s) and not(storedIsShown(s)))

  run deletionBugLowersTheHighestTest =
    init.then(writes(0, "one")).then(deletionBugLowersTheHighest).then(tellsTheHighest(0))
      .expect(highestWasUsed(s) and not(highestNeverFalls(s)))

  run readBugCountsTheEventsTest =
    init.then(writes(0, "two")).then(deletes(0, 1)).then(readBugCountsTheEvents)
      .expect(highestWasUsed(s) and not(highestNeverFalls(s)))

  run readBugIgnoresTheOwnerTest =
    init.then(writes(0, "one")).then(readBugIgnoresTheOwner)
      .expect(highestNeverFalls(s) and not(highestWasUsed(s)))

  run replayBugLeavesOutTheFirstTest =
    init.then(writes(0, "two")).then(writes(0, "two")).then(replayBugLeavesOutTheFirst)
      .expect(shownInOrder(s) and not(storedIsShown(s)))

  run replayBugHidesAnEventTest =
    init.then(writes(0, "two")).then(writes(0, "two")).then(replayBugHidesAnEvent)
      .expect(shownInOrder(s) and not(storedIsShown(s)))

  run replayBugIgnoresTheUpperBoundTest =
    init.then(writes(0, "two")).then(writes(0, "two")).then(replayBugIgnoresTheUpperBound)
      .expect(shownInOrder(s) and not(staysInTheWindow(s)))

  run replayBugIgnoresTheOwnerTest =
    init.then(writes(0, "one")).then(writes(1, "one")).then(replayBugIgnoresTheOwner)
      .expect(rejectedIsNeverShown(s) and not(staysInTheWindow(s)))

  run replayBugIgnoresTheLimitTest =
    init.then(writes(0, "two")).then(writes(0, "two")).then(replayBugIgnoresTheLimit)
      .expect(staysInTheWindow(s) and not(limitIsKept(s)))

  run replayBugNewestFirstTest =
    init.then(writes(0, "two")).then(writes(0, "two")).then(replayBugNewestFirst)
      .expect(storedIsShown(s) and not(shownInOrder(s)))

  run replayBugShowsOneTwiceTest =
    init.then(writes(0, "two")).then(replayBugShowsOneTwice)
      .expect(storedIsShown(s) and not(shownInOrder(s)))

  run replayBugShowsTheDeletedTest =
    init.then(writes(0, "two")).then(deletes(0, 2)).then(replayBugShowsTheDeleted)
      .expect(storedIsShown(s) and not(deletedIsNeverShown(s)))

  run replayBugEndsTooEarlyTest =
    init.then(writes(0, "two")).then(replayBugEndsTooEarly)
      .expect(storedIsShown(s) and not(endsAfterTheLastEvent(s)))

  run replayBugNeverEndsTest =
    init.then(writes(0, "two")).then(replayBugNeverEnds)
      .expect(storedIsShown(s) and not(everyCallEnds(s, true)))
}
