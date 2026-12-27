// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Metadata that remote instruments attach to a message (#446).
//
// The encoder asks every instrument for metadata and writes one entry for each that answers, sorted by
// identifier. The decoder walks the entries and its own instruments, also sorted, in one pass. What one
// side lacks, a failure of an instrument, and an entry cut by the frame are logged; the message goes on.
// Metadata that the frame has no room for counts as a failure of its instrument alone.
//
// The actions say by identifier what has to happen. They do not follow the pass of Pekko, so that the
// replay checks the pass against them. `remote_instrument_calls_contract.qnt` models when a connection
// calls the instruments.
//
// Model bounds: three identifiers, which are enough to put an unknown one before, between, and after two
// known ones.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:213-272, remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:284-341, remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:412-421
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/RemoteInstrumentsSerializationSpec.scala:47-137
// Differences: none.
module remote_instruments_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:436-439
  pure val IDS: Set[int] = Set(1, 2, 3)

  // What the instruments of the receiver and the frame made of the entries: `usable` are the entries that
  // the frame lets them read, `locals` the instruments.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:291-341
  type Section = Unread | Walked({ usable: Set[int], locals: Set[int] })

  // `entries` are the identifiers in the message, `read` the instruments that were given their metadata,
  // and `failed` those of them that failed on it. `noData`, `noLocalMatch`, `unread` and `malformed` are
  // what the walk logs.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:291-341
  type State = {
    sent: bool,
    section: Section,
    entries: List[int],
    read: List[int],
    failed: List[int],
    noData: List[int],
    noLocalMatch: List[int],
    unread: List[int],
    malformed: bool,
  }

  // fraktor-added: how a sender writes the entries. All but the first break a rule.
  type Writing = WritesSorted | WritesInCallOrder | WritesFailedEntry | WritesNothingAfterLargeEntry

  // fraktor-added: how a receiver walks the entries. All but the first break a rule.
  type Walk = WalksAll | StopsAtUnknownEntry | StopsAtFailedRead | SkipsCutEntry | ReadsOnAfterCutEntry

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:199
  pure def sorted(identifiers: Set[int]): List[int] = [1, 2, 3].select(id => identifiers.contains(id))

  // fraktor-added: the identifiers of a list.
  pure def ids(list: List[int]): Set[int] = list.foldl(Set(), (found, id) => found.union(Set(id)))

  // fraktor-added: a message with `entries` that nobody has read.
  pure def unreadMessage(sent: bool, entries: List[int]): State = {
    sent: sent, section: Unread, entries: entries, read: [], failed: [], noData: [], noLocalMatch: [],
    unread: [], malformed: false,
  }

  // The instruments in `broken` fail, and those in `large` write more than the frame has room for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:213-272
  pure def written(writing: Writing, writers: Set[int], broken: Set[int], large: Set[int]): List[int] = {
    val fitting = writers.exclude(broken).exclude(large)
    match writing {
      | WritesSorted => sorted(fitting)
      | WritesInCallOrder => [3, 2, 1].select(id => fitting.contains(id))
      | WritesFailedEntry => sorted(writers.exclude(large))
      | WritesNothingAfterLargeEntry => if (large == Set()) sorted(fitting) else []
    }
  }

  // The section holds the first `intact` entries whole and ends inside the one after them, if any. That
  // entry is the last one read: whole if the frame goes on behind the section, else as far as it goes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:291-341
  pure def walked(
    entries: List[int], walk: Walk, readers: Set[int], broken: Set[int], intact: int, frameGoesOn: bool,
  ): State = {
    val cut = intact < length(entries)
    val usable = ids(if (cut) entries.slice(0, intact + 1) else entries)
    val reached = match walk {
      | SkipsCutEntry => ids(entries.slice(0, intact))
      | ReadsOnAfterCutEntry => ids(entries)
      | _ => usable
    }
    val lost = cut and not(frameGoesOn) and (readers == Set() or readers.exists(r => r >= entries[intact]))
    val skipped = reached.filter(e => not(readers.contains(e)) and readers.exists(r => r > e))
    val stops = match walk {
      | StopsAtUnknownEntry => skipped
      | StopsAtFailedRead => reached.intersect(broken)
      | _ => Set()
    }
    val matched = reached.intersect(readers).filter(id => stops.forall(e => e >= id))
    {
      sent: false,
      section: Walked({ usable: usable, locals: readers }),
      entries: entries,
      read: sorted(matched),
      failed: sorted(matched.intersect(broken)),
      noData: sorted(readers.filter(r => not(reached.contains(r)) and reached.exists(e => e > r))),
      noLocalMatch: sorted(skipped),
      unread: if (readers == Set() and not(lost)) sorted(reached) else [],
      malformed: lost,
    }
  }

  // fraktor-added: nothing was sent yet.
  action init: bool = state' = unreadMessage(false, [])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:213-272
  action sendWith(writing: Writing, writers: Set[int], broken: Set[int], large: Set[int]): bool = all {
    not(state.sent),
    state' = unreadMessage(true, written(writing, writers, broken, large)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:291-341
  action receiveWith(walk: Walk, readers: Set[int], broken: Set[int], intact: int, frameGoesOn: bool): bool = all {
    state.sent and state.entries != [] and intact <= length(state.entries),
    state' = walked(state.entries, walk, readers, broken, intact, frameGoesOn),
  }

  // fraktor-added: any instruments write, each of which may fail or write too much.
  action sendBy(writing: Writing): bool = {
    nondet writers = IDS.powerset().oneOf()
    nondet brokenWriters = writers.powerset().oneOf()
    nondet largeWriters = writers.powerset().oneOf()
    sendWith(writing, writers, brokenWriters, largeWriters)
  }

  // fraktor-added: any instruments read a section that is whole or cut.
  action receiveBy(walk: Walk): bool = {
    nondet readers = IDS.powerset().oneOf()
    nondet brokenReaders = readers.powerset().oneOf()
    nondet intact = 0.to(3).oneOf()
    nondet frameGoesOn = Set(false, true).oneOf()
    receiveWith(walk, readers, brokenReaders, intact, frameGoesOn)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:213-272
  action send: bool = sendBy(WritesSorted)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:291-341
  action receive: bool = receiveBy(WalksAll)

  // A message without metadata has no section to read.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:284-289
  action receivePlain: bool = all {
    state.sent and state.entries == [],
    state' = unreadMessage(false, []),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { send, receive, receivePlain }

  // fraktor-added: negative control, the entries stay in the order of the instruments.
  action mutantKeepsCallOrder: bool = sendBy(WritesInCallOrder)

  // fraktor-added: negative control, the entry of a failed instrument stays in the message.
  action mutantKeepsFailedEntry: bool = sendBy(WritesFailedEntry)

  // fraktor-added: negative control, an entry without room takes the others with it.
  action mutantLargeEntryDropsAll: bool = sendBy(WritesNothingAfterLargeEntry)

  // fraktor-added: negative control, an entry that nobody reads ends the walk.
  action mutantStopsAtUnknownEntry: bool = receiveBy(StopsAtUnknownEntry)

  // fraktor-added: negative control, a failed instrument ends the walk.
  action mutantStopsAtFailedRead: bool = receiveBy(StopsAtFailedRead)

  // fraktor-added: negative control, the entry that the section cuts is not read.
  action mutantSkipsCutEntry: bool = receiveBy(SkipsCutEntry)

  // fraktor-added: negative control, the walk goes on behind the section.
  action mutantReadsOnAfterCutEntry: bool = receiveBy(ReadsOnAfterCutEntry)

  // fraktor-added: next-state relation with this negative control.
  action mutantKeepsCallOrderStep: bool = any { step, mutantKeepsCallOrder }

  // fraktor-added: next-state relation with this negative control.
  action mutantKeepsFailedEntryStep: bool = any { step, mutantKeepsFailedEntry }

  // fraktor-added: next-state relation with this negative control.
  action mutantLargeEntryDropsAllStep: bool = any { step, mutantLargeEntryDropsAll }

  // fraktor-added: next-state relation with this negative control.
  action mutantStopsAtUnknownEntryStep: bool = any { step, mutantStopsAtUnknownEntry }

  // fraktor-added: next-state relation with this negative control.
  action mutantStopsAtFailedReadStep: bool = any { step, mutantStopsAtFailedRead }

  // fraktor-added: next-state relation with this negative control.
  action mutantSkipsCutEntryStep: bool = any { step, mutantSkipsCutEntry }

  // fraktor-added: next-state relation with this negative control.
  action mutantReadsOnAfterCutEntryStep: bool = any { step, mutantReadsOnAfterCutEntry }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:199
  val entriesAreSorted: bool =
    state.entries.indices().forall(i => i > 0 implies state.entries[i - 1] < state.entries[i])

  // Neither an unknown entry nor a failure keeps metadata from the instrument it was written for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:301-311
  val metadataReachesItsReader: bool = match state.section {
    | Unread => state.read == []
    | Walked(section) => ids(state.read) == section.usable.intersect(section.locals)
  }

  // An entry that nobody read is reported, unless every local instrument was served before it. Where
  // there is no instrument, a section that cannot be listed is reported as malformed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:312-341
  val everyLossIsReported: bool = match state.section {
    | Unread => true
    | Walked(section) => section.usable.exclude(section.locals).forall(e => or {
        ids(state.noLocalMatch).contains(e),
        ids(state.unread).contains(e),
        section.locals == Set() and state.malformed,
        section.locals != Set() and section.locals.forall(r => r < e),
      })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:213-341
  val invariant: bool = and { entriesAreSorted, metadataReachesItsReader, everyLossIsReported }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteInstrumentsSerializationSpec.scala:62-68
  run sameInstrumentsReadEverythingTest = init
    .then(sendWith(WritesSorted, Set(1, 2, 3), Set(), Set())).expect(state.entries == [1, 2, 3])
    .then(receiveWith(WalksAll, Set(1, 2, 3), Set(), 3, false))
    .expect(state.read == [1, 2, 3] and state.noData == [] and state.noLocalMatch == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteInstrumentsSerializationSpec.scala:106-118
  run failedWriterLeavesNoEntryTest = init
    .then(sendWith(WritesSorted, Set(1, 2, 3), Set(1), Set())).expect(state.entries == [2, 3])
    .then(receiveWith(WalksAll, Set(1, 2, 3), Set(), 2, false))
    .expect(state.read == [2, 3] and state.noData == [1] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:222-234
  run largeEntryLeavesTheOthersTest = init
    .then(sendWith(WritesSorted, Set(1, 2, 3), Set(), Set(2))).expect(state.entries == [1, 3] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteInstrumentsSerializationSpec.scala:120-137
  run failedReaderDoesNotStopTheNextTest = init
    .then(sendWith(WritesSorted, Set(1, 2, 3), Set(), Set()))
    .then(receiveWith(WalksAll, Set(1, 2, 3), Set(1, 3), 3, false))
    .expect(state.read == [1, 2, 3] and state.failed == [1, 3] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteInstrumentsSerializationSpec.scala:82-92
  run unknownEntryIsSkippedTest = init
    .then(sendWith(WritesSorted, Set(1, 2, 3), Set(), Set()))
    .then(receiveWith(WalksAll, Set(1, 3), Set(), 3, false))
    .expect(state.read == [1, 3] and state.noLocalMatch == [2] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteInstrumentsSerializationSpec.scala:94-104
  run noInstrumentReportsAllEntriesTest = init
    .then(sendWith(WritesSorted, Set(1, 3), Set(), Set()))
    .then(receiveWith(WalksAll, Set(), Set(), 2, false))
    .expect(state.read == [] and state.unread == [1, 3] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:296-337
  run entryCutByTheFrameIsTheLastOneReadTest = init
    .then(sendWith(WritesSorted, Set(1, 2, 3), Set(), Set()))
    .then(receiveWith(WalksAll, Set(1, 2, 3), Set(), 1, false))
    .expect(state.read == [1, 2] and state.malformed and state.noData == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:296-337
  run entryBehindTheSectionIsTheLastOneReadTest = init
    .then(sendWith(WritesSorted, Set(1, 2, 3), Set(), Set()))
    .then(receiveWith(WalksAll, Set(1, 2, 3), Set(), 1, true))
    .expect(state.read == [1, 2] and not(state.malformed) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:412-421
  run cutSectionWithoutInstrumentIsNotListedTest = init
    .then(sendWith(WritesSorted, Set(1, 2), Set(), Set()))
    .then(receiveWith(WalksAll, Set(), Set(), 1, false))
    .expect(state.unread == [] and state.malformed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:296-337
  run cutBehindTheLastReaderIsNotNoticedTest = init
    .then(sendWith(WritesSorted, Set(1, 2), Set(), Set()))
    .then(receiveWith(WalksAll, Set(1), Set(), 1, false))
    .expect(state.read == [1] and not(state.malformed) and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantKeepsCallOrderTest = init
    .then(sendWith(WritesInCallOrder, Set(1, 2), Set(), Set())).expect(not(entriesAreSorted))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStopsAtUnknownEntryTest = init
    .then(sendWith(WritesSorted, Set(1, 2), Set(), Set()))
    .then(receiveWith(StopsAtUnknownEntry, Set(2), Set(), 2, false)).expect(not(metadataReachesItsReader))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStopsAtFailedReadTest = init
    .then(sendWith(WritesSorted, Set(1, 2), Set(), Set()))
    .then(receiveWith(StopsAtFailedRead, Set(1, 2), Set(1), 2, false)).expect(not(metadataReachesItsReader))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSkipsCutEntryTest = init
    .then(sendWith(WritesSorted, Set(1, 2), Set(), Set()))
    .then(receiveWith(SkipsCutEntry, Set(2), Set(), 1, false)).expect(not(metadataReachesItsReader))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadsOnAfterCutEntryTest = init
    .then(sendWith(WritesSorted, Set(1, 2, 3), Set(), Set()))
    .then(receiveWith(ReadsOnAfterCutEntry, Set(3), Set(), 1, false)).expect(not(metadataReachesItsReader))
}
