// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Metadata that remote instruments attach to a message (#446).
//
// The encoder asks every instrument for metadata and writes one entry for each that answers, sorted by
// identifier. The decoder walks the entries and its own instruments, also sorted, in one pass. What one
// side lacks, a failure of an instrument, and a malformed rest are logged; the message goes on. Metadata
// that the frame has no room for counts as a failure of its instrument alone.
//
// Pekko v2.0.0 sources (RemoteInstrument.scala):
// - 199, 213-272 -> `send`
// - 291-341      -> `receive`
// - 412-421      -> `unread`
// `receivePlain` is the flag check of 284-289.
//
// Deliberate differences from Pekko:
// - An instrument is not called for an entry that runs past the section, and a word with its top bit set
//   is malformed. Pekko calls the instrument with the rest of the buffer, and reads the top bit as part
//   of the identifier. An instrument here gets a slice of its own entry, which such an entry does not
//   have. See docs/pekko-differences/446-malformed-instrument-metadata.yaml.
// - A full frame is a flag of the writer (`large`), not a buffer position.
// - The actions say by identifier what has to happen. They do not follow Pekko's pass, so that the
//   replay checks the pass against them.
// - `mutant`, `sent`, `usable` and `locals` exist only to observe the walk, and `read` to `malformed`
//   stand for calls and log lines. Pekko has no such state.
//
// Actions and the production code they replay on:
// - `send`         -> `RemoteInstruments::serialize`, the entries read back from the bytes
// - `receive`      -> `RemoteInstruments::deserialize`, on a section cut inside entry `intact`
// - `receivePlain` -> no call, as the message has no section
//
// Model bounds: three identifiers, which are enough to put an unknown one before, between, and after
// two known ones.
module remote_instruments {
  pure val IDS = Set(1, 2, 3)

  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  var sent: bool
  // Identifiers of the entries in the message.
  var entries: List[int]
  // Instruments that were given their metadata, and those of them that failed on it.
  var read: List[int]
  var failed: List[int]
  // Local instruments skipped because a later entry shows that they have none.
  var noData: List[int]
  // Entries skipped because a later local instrument shows that nobody reads them.
  var noLocalMatch: List[int]
  // Entries of a message that arrives where there is no instrument.
  var unread: List[int]
  var malformed: bool
  // What the last `receive` had to work with.
  var usable: Set[int]
  var locals: Set[int]

  pure def sorted(ids: Set[int]): List[int] = range(1, 4).select(id => ids.contains(id))
  pure def ids(list: List[int]): Set[int] = list.foldl(Set(), (found, id) => found.union(Set(id)))

  action initWith(broken: str): bool = all {
    mutant' = broken,
    sent' = false,
    entries' = [],
    nothingRead,
  }

  action nothingRead = all {
    read' = [],
    failed' = [],
    noData' = [],
    noLocalMatch' = [],
    unread' = [],
    malformed' = false,
    usable' = Set(),
    locals' = Set(),
  }

  action init = initWith("none")
  action initKeepsCallOrder = initWith("keepsCallOrder")
  action initKeepsFailedEntry = initWith("keepsFailedEntry")
  action initLargeEntryDropsAll = initWith("largeEntryDropsAll")
  action initStopsAtUnknownEntry = initWith("stopsAtUnknownEntry")
  action initStopsAtFailedRead = initWith("stopsAtFailedRead")
  action initReadsCutEntry = initWith("readsCutEntry")

  // The encoder holds its instruments in descending order. Those in `large` write more than fits.
  action sendWith(writers: Set[int], broken: Set[int], large: Set[int]): bool = all {
    not(sent),
    mutant' = mutant,
    sent' = true,
    entries' = {
      val written =
        if (mutant == "keepsFailedEntry") writers.exclude(large)
        else if (mutant == "largeEntryDropsAll" and large != Set()) Set()
        else writers.exclude(broken).exclude(large)
      if (mutant == "keepsCallOrder") [3, 2, 1].select(id => written.contains(id)) else sorted(written)
    },
    nothingRead,
  }

  // The first `intact` entries arrive whole; the one after them, if any, is cut.
  action receiveWith(readers: Set[int], broken: Set[int], intact: int): bool = all {
    sent,
    intact <= length(entries),
    mutant' = mutant,
    sent' = false,
    entries' = entries,
    val whole = ids(entries.slice(0, if (mutant == "readsCutEntry") length(entries) else intact))
    val skipped = whole.filter(e => not(readers.contains(e)) and readers.exists(r => r > e))
    val matched = whole.intersect(readers).filter(id => and {
      mutant == "stopsAtUnknownEntry" implies skipped.forall(e => e > id),
      mutant == "stopsAtFailedRead" implies whole.intersect(broken).forall(e => e >= id),
    })
    all {
      read' = sorted(matched),
      failed' = sorted(matched.intersect(broken)),
      noData' = sorted(readers.filter(r => not(whole.contains(r)) and whole.exists(e => e > r))),
      noLocalMatch' = sorted(skipped),
      unread' = if (readers == Set()) sorted(whole) else [],
      malformed' = (intact < length(entries) and readers.exists(r => whole.forall(e => e < r))),
      usable' = ids(entries.slice(0, intact)),
      locals' = readers,
    },
  }

  action send = {
    nondet writers = IDS.powerset().oneOf()
    nondet brokenWriters = writers.powerset().oneOf()
    nondet largeWriters = writers.powerset().oneOf()
    sendWith(writers, brokenWriters, largeWriters)
  }

  action receive = {
    nondet readers = IDS.powerset().oneOf()
    nondet brokenReaders = readers.powerset().oneOf()
    nondet intact = 0.to(3).oneOf()
    all { length(entries) > 0, receiveWith(readers, brokenReaders, intact) }
  }

  // A message without metadata has no section to read.
  action receivePlain = all {
    sent,
    length(entries) == 0,
    mutant' = mutant,
    sent' = false,
    entries' = entries,
    nothingRead,
  }

  action step = any { send, receive, receivePlain }

  val entriesAreSorted = entries.indices().forall(i => i > 0 implies entries[i - 1] < entries[i])
  // Neither an unknown entry nor a failure keeps metadata from the instrument it was written for.
  val metadataReachesItsReader = ids(read) == usable.intersect(locals)
  // An entry that nobody read is reported, unless every local instrument was served before it.
  val everyLossIsReported = usable.exclude(locals).forall(e => or {
    ids(noLocalMatch).contains(e),
    ids(unread).contains(e),
    locals != Set() and locals.forall(r => r < e),
  })
  val invariant = and { entriesAreSorted, metadataReachesItsReader, everyLossIsReported }

  run sameInstrumentsReadEverythingTest = init
    .then(sendWith(Set(1, 2, 3), Set(), Set())).expect(entries == [1, 2, 3])
    .then(receiveWith(Set(1, 2, 3), Set(), 3))
    .expect(read == [1, 2, 3] and noData == [] and noLocalMatch == [])

  run failedWriterLeavesNoEntryTest = init
    .then(sendWith(Set(1, 2, 3), Set(1), Set())).expect(entries == [2, 3])
    .then(receiveWith(Set(1, 2, 3), Set(), 2)).expect(read == [2, 3] and noData == [1])

  run largeEntryLeavesTheOthersTest = init
    .then(sendWith(Set(1, 2, 3), Set(), Set(2))).expect(entries == [1, 3])

  run failedReaderDoesNotStopTheNextTest = init
    .then(sendWith(Set(1, 2, 3), Set(), Set()))
    .then(receiveWith(Set(1, 2, 3), Set(1, 3), 3)).expect(read == [1, 2, 3] and failed == [1, 3])

  run unknownEntryIsSkippedTest = init
    .then(sendWith(Set(1, 2, 3), Set(), Set()))
    .then(receiveWith(Set(1, 3), Set(), 3)).expect(read == [1, 3] and noLocalMatch == [2])

  run noInstrumentReportsAllEntriesTest = init
    .then(sendWith(Set(1, 3), Set(), Set()))
    .then(receiveWith(Set(), Set(), 2)).expect(read == [] and unread == [1, 3])

  run cutEntryEndsTheSectionTest = init
    .then(sendWith(Set(1, 2, 3), Set(), Set()))
    .then(receiveWith(Set(1, 2, 3), Set(), 1)).expect(read == [1] and malformed and noData == [])

  run cutBehindTheLastReaderIsNotNoticedTest = init
    .then(sendWith(Set(1, 2), Set(), Set()))
    .then(receiveWith(Set(1), Set(), 1)).expect(read == [1] and not(malformed))

  run bugKeepsCallOrderTest = initKeepsCallOrder
    .then(sendWith(Set(1, 2), Set(), Set())).expect(not(entriesAreSorted))

  run bugStopsAtUnknownEntryTest = initStopsAtUnknownEntry
    .then(sendWith(Set(1, 2), Set(), Set())).then(receiveWith(Set(2), Set(), 2))
    .expect(not(metadataReachesItsReader))

  run bugReadsCutEntryTest = initReadsCutEntry
    .then(sendWith(Set(1, 2), Set(), Set())).then(receiveWith(Set(2), Set(), 1))
    .expect(not(metadataReachesItsReader))
}
