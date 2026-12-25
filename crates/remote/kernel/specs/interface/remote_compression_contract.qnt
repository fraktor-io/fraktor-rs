// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_compression {
  // InboundCompressions.scala:305-374,422-487,523-592 and ArteryTransport.scala:528-578.
  // One ActorRef or manifest table per direction and peer UID. Symbols stand for table entries.
  type Table = { version: int, entries: List[int] }
  type Tables = { active: Table, old: List[Table], nextVersion: int, advertising: bool, next: Table, resends: int }
  type Lookup = { uid: int, version: int, index: int }
  // Missing: another UID or an unknown version. Unknown: an id a known table did not allocate,
  // which DecompressionTable.scala:25-30 rejects with IllegalArgumentException.
  type Read = NoRead | Missing(Lookup) | Unknown(Lookup) | Resolved({ query: Lookup, value: int })
  type Write = NoWrite | Written({ symbol: int, version: int, index: int })
  type Compression = {
    uid: int, tablesUid: int, inbound: Tables, outbound: Table, installing: bool, offered: Table,
    acked: int, read: Read, written: Write,
  }

  var compression: Compression

  pure val disabled = { version: -1, entries: List() }
  pure val empty = { version: 0, entries: List() }
  pure val retain = 3
  pure val maxEntries = 2
  pure val maxResends = 3
  pure val uidA = 10
  pure val uidB = 20

  pure def nextVersion(version: int): int = (version + 1) % 128

  pure def initial(uid: int): Compression = {
    uid: uid, tablesUid: uid, inbound: { active: empty, old: List(disabled), nextVersion: 1,
      advertising: false, next: disabled, resends: 0 },
    outbound: empty, installing: false, offered: disabled, acked: -1, read: NoRead, written: NoWrite,
  }

  pure val beforeWrap = {
    active: { version: 126, entries: List(46) },
    old: List({ version: 125, entries: List(45) }, { version: 124, entries: List(44) },
      { version: 123, entries: List(43) }),
    nextVersion: 127, advertising: false, next: disabled, resends: 0,
  }

  // This second initial state represents a session that already completed 126 advertisements.
  action initFresh = compression' = initial(uidA)
  action initBeforeWrap = compression' = { ...initial(uidA), inbound: beforeWrap }
  action init = any { initFresh, initBeforeWrap }

  pure def entryIndex(entries: List[int], symbol: int): int =
    entries.indices().fold(-1, (found, i) => if (entries.nth(i) == symbol) i else found)

  pure def isGapless(mapping: int -> int): bool = {
    val ids = mapping.keys().map(value => mapping.get(value))
    ids.size() == mapping.keys().size() and ids.forall(id => 0 <= id and id < ids.size())
  }

  pure def bucket(hash1: int, hash2: int, row: int): int =
    ((hash1 + row * hash2) % 1024 + 1024) % 1024

  pure def selectTable(tables: Tables, version: int): Table =
    if (tables.active.version == version) tables.active
    else tables.old.foldl(disabled, (found, table) => if (table.version == version) table else found)

  pure def promote(tables: Tables, oldLimit: int, wrap: bool): Tables = {
    val old = List(tables.active).concat(tables.old)
    val kept = if (old.length() > oldLimit) old.slice(0, oldLimit) else old
    {
      active: tables.next, old: kept,
      nextVersion: if (wrap) nextVersion(tables.next.version) else tables.next.version + 1,
      advertising: false, next: disabled, resends: 0,
    }
  }

  action advertise(entries: List[int]): bool = {
    val tables = compression.inbound
    all {
      not(tables.advertising),
      entries.length() <= maxEntries,
      compression' = { ...compression, read: NoRead,
        inbound: { ...tables, advertising: true, next: { version: tables.nextVersion, entries: entries } },
      },
    }
  }

  action confirmWith(version: int, oldLimit: int, wrap: bool): bool = {
    val tables = compression.inbound
    all {
      tables.advertising,
      compression' = { ...compression, read: NoRead,
        inbound: if (tables.next.version == version) promote(tables, oldLimit, wrap) else tables,
      },
    }
  }

  action acknowledge(version: int): bool = confirmWith(version, retain, true)

  action retryAdvertisement = {
    val tables = compression.inbound
    all {
      tables.advertising,
      compression' = { ...compression, read: NoRead,
        inbound: if (tables.resends < maxResends) { ...tables, resends: tables.resends + 1 }
          else promote(tables, retain, true),
      },
    }
  }

  pure def decompress(table: Table, query: Lookup, checkIndex: bool): Read =
    if (table.version == -1) Missing(query)
    else if (checkIndex and (query.index < 0 or query.index >= table.entries.length())) Unknown(query)
    else Resolved({ query: query,
      value: if (0 <= query.index and query.index < table.entries.length()) table.entries.nth(query.index) else -1,
    })

  action readWith(query: Lookup, checkUid: bool, checkIndex: bool, promoteEarly: bool): bool = {
    val tables = compression.inbound
    val sameUid = query.uid == compression.uid or not(checkUid)
    val isEarly = sameUid and tables.advertising and query.version == tables.next.version
    val current = if (isEarly and promoteEarly) promote(tables, retain, true) else tables
    val table = if (isEarly) tables.next else selectTable(current, query.version)
    compression' = {
      ...compression, inbound: current,
      read: if (sameUid) decompress(table, query, checkIndex) else Missing(query),
    }
  }

  action readFrame(query: Lookup): bool = readWith(query, true, true, true)

  action beginInstall(peer: int, forLocalUid: bool, table: Table): bool = all {
    not(compression.installing),
    compression' =
      if (peer == compression.uid and forLocalUid)
        { ...compression, installing: true, offered: table, acked: -1, written: NoWrite }
      else compression,
  }

  action finishInstall = all {
    compression.installing,
    compression' = { ...compression, outbound: compression.offered, installing: false,
      offered: disabled, acked: compression.offered.version, written: NoWrite,
    },
  }

  action writeWith(symbol: int, snapshotVersion: bool): bool = {
    val table = compression.outbound
    val version = if (snapshotVersion or not(compression.installing)) table.version else compression.offered.version
    compression' = {
      ...compression, written: Written({ symbol: symbol, version: version, index: entryIndex(table.entries, symbol) }),
    }
  }

  action writeFrame(symbol: int): bool = writeWith(symbol, true)

  action changePeerWith(uid: int, clear: bool): bool = all {
    uid != compression.uid,
    compression' = if (clear) initial(uid) else { ...compression, uid: uid },
  }

  action changePeer(uid: int): bool = changePeerWith(uid, true)

  action step = {
    val tables = compression.inbound
    nondet peer = Set(uidA, uidB).oneOf()
    nondet version = Set(-1, tables.active.version, tables.nextVersion, 0, 126, 127).oneOf()
    nondet index = Set(-1, 0, 1, 2).oneOf()
    nondet symbol = Set(40, 41, 42).oneOf()
    nondet entries = Set(List(), List(40), List(41, 42)).oneOf()
    nondet forLocalUid = Bool.oneOf()
    any {
      advertise(entries), acknowledge(version), retryAdvertisement,
      readFrame({ uid: peer, version: version, index: index }),
      beginInstall(peer, forLocalUid, { version: 1, entries: entries }),
      finishInstall, writeFrame(symbol), changePeer(peer),
    }
  }

  val tableWindow =
    compression.inbound.old.length() <= retain

  val cyclicVersions =
    compression.inbound.active.version >= 0 and compression.inbound.active.version <= 127 and
      compression.inbound.nextVersion == nextVersion(compression.inbound.active.version)

  val lookupMatchesTable =
    match compression.read {
      | Resolved(result) => {
          val query = result.query
          val selected = selectTable(compression.inbound, query.version)
          query.version != -1 and selected.version == query.version and
            query.index >= 0 and query.index < selected.entries.length() and
            result.value == selected.entries.nth(query.index)
        }
      | _ => true
    }

  val currentUidOnly =
    match compression.read {
      | Resolved(result) => result.query.uid == compression.uid
      | _ => true
    }

  // A failed lookup names its query: Missing for another UID or a table not held, Unknown for an
  // id a held table did not allocate.
  val failureMatchesQuery =
    match compression.read {
      | Missing(query) =>
          query.uid != compression.uid or query.version == -1 or
            selectTable(compression.inbound, query.version).version != query.version
      | Unknown(query) => {
          val selected = selectTable(compression.inbound, query.version)
          query.uid == compression.uid and query.version != -1 and selected.version == query.version and
            (query.index < 0 or query.index >= selected.entries.length())
        }
      | _ => true
    }

  val tablesBelongToPeer = compression.tablesUid == compression.uid

  val outboundSnapshot =
    match compression.written {
      | Written(result) =>
          result.version == compression.outbound.version and
            result.index == entryIndex(compression.outbound.entries, result.symbol)
      | NoWrite => true
    }

  val ackAfterInstall =
    compression.acked != -1 implies not(compression.installing) and compression.acked == compression.outbound.version

  val invariant = and {
    tableWindow, cyclicVersions, lookupMatchesTable, currentUidOnly, tablesBelongToPeer,
    outboundSnapshot, ackAfterInstall, failureMatchesQuery,
  }

  action mutantRetainStep = any { step, confirmWith(compression.inbound.nextVersion, retain + 1, true) }
  action mutantWrapStep = any { step, confirmWith(compression.inbound.nextVersion, retain, false) }
  action mutantEarlyFrameStep = any {
    step,
    readWith({ uid: compression.uid, version: compression.inbound.nextVersion, index: 0 }, true, true, false),
  }
  action mutantIndexStep = any {
    step,
    readWith({ uid: compression.uid, version: compression.inbound.active.version, index: maxEntries }, true, false, true),
  }
  action mutantOldUidStep = any {
    step, readWith({ uid: uidA, version: compression.inbound.active.version, index: 0 }, false, true, true),
  }
  action mutantInstallStep = any { step, writeWith(40, false) }
  action mutantResetStep = any { step, changePeerWith(uidB, false) }

  run dictionaryRoundTripTest = {
    val entries = List(42, 40, 41)
    val dictionary = entries.indices().map(i => entries.nth(i)).mapBy(symbol => entryIndex(entries, symbol))
    and {
      isGapless(dictionary),
      entries.indices().forall(i => dictionary.get(entries.nth(i)) == i),
      entryIndex(entries, 90) == -1,
      not(isGapless(Map(42 -> 1))),
      not(isGapless(Map(42 -> 0, 40 -> 2))),
    }
  }

  run bucketBoundsTest = and {
    0.to(15).forall(row => {
      val index = bucket(2147483647, -2147483648, row)
      0 <= index and index < 1024
    }),
    bucket(-1, 0, 0) == 1023,
  }

  run advertiseAndReadNewTableTest =
    initFresh.then(advertise(List(40, 41))).then(acknowledge(2))
      .expect(compression.inbound.advertising and compression.inbound.active.version == 0)
      .then(readFrame({ uid: uidA, version: 1, index: 1 })).expect(and {
        compression.inbound.active.version == 1,
        not(compression.inbound.advertising),
        compression.read == Resolved({ query: { uid: uidA, version: 1, index: 1 }, value: 41 }),
      })

  run retainedTablesAndWrapTest =
    initBeforeWrap.then(advertise(List(47))).then(acknowledge(127)).then(advertise(List(48))).then(acknowledge(0))
      .expect(compression.inbound.active.version == 0 and compression.inbound.nextVersion == 1)
      .then(readFrame({ uid: uidA, version: 127, index: 0 }))
      .expect(compression.read == Resolved({ query: { uid: uidA, version: 127, index: 0 }, value: 47 }))
      .then(readFrame({ uid: uidA, version: 125, index: 0 }))
      .expect(compression.read == Resolved({ query: { uid: uidA, version: 125, index: 0 }, value: 45 }))
      .then(readFrame({ uid: uidA, version: 124, index: 0 })).expect(compression.read == Missing({ uid: uidA, version: 124, index: 0 }))
      .then(readFrame({ uid: uidA, version: -1, index: 0 })).expect(compression.read == Missing({ uid: uidA, version: -1, index: 0 }))
      .then(readFrame({ uid: uidA, version: 0, index: -1 })).expect(compression.read == Unknown({ uid: uidA, version: 0, index: -1 }))
      .then(readFrame({ uid: uidA, version: 0, index: 1 })).expect(compression.read == Unknown({ uid: uidA, version: 0, index: 1 }))

  run advertisementRetryTest =
    initFresh.then(advertise(List(40)))
      .then(retryAdvertisement).then(retryAdvertisement).then(retryAdvertisement)
      .expect(compression.inbound.advertising and compression.inbound.resends == 3)
      .then(retryAdvertisement)
      .expect(not(compression.inbound.advertising) and compression.inbound.active.version == 1)

  run installSnapshotTest =
    initFresh.then(beginInstall(uidB, true, { version: 7, entries: List(40) }))
      .expect(not(compression.installing))
      .then(beginInstall(uidA, false, { version: 7, entries: List(40) }))
      .expect(not(compression.installing))
      .then(beginInstall(uidA, true, { version: 7, entries: List(40) })).then(writeFrame(40))
      .expect(compression.acked == -1 and compression.written == Written({ symbol: 40, version: 0, index: -1 }))
      .then(finishInstall).then(writeFrame(40))
      .expect(compression.acked == 7 and compression.written == Written({ symbol: 40, version: 7, index: 0 }))
      .then(writeFrame(41)).expect(compression.written == Written({ symbol: 41, version: 7, index: -1 }))

  run newPeerClearsTablesTest =
    initBeforeWrap.then(advertise(List(47))).then(beginInstall(uidA, true, { version: 7, entries: List(40) }))
      .then(finishInstall).then(changePeer(uidB))
      .expect(compression == initial(uidB))
      .then(advertise(List(49))).then(acknowledge(1))
      .then(readFrame({ uid: uidA, version: 1, index: 0 })).expect(compression.read == Missing({ uid: uidA, version: 1, index: 0 }))
      .then(readFrame({ uid: uidB, version: 1, index: 0 }))
      .expect(compression.read == Resolved({ query: { uid: uidB, version: 1, index: 0 }, value: 49 }))

  run bugKeepFourthOldTableTest =
    initBeforeWrap.then(advertise(List(47))).then(confirmWith(127, retain + 1, true)).expect(not(tableWindow))

  run bugSkipVersionWrapTest =
    initBeforeWrap.then(advertise(List(47))).then(confirmWith(127, retain, false)).expect(not(cyclicVersions))

  run bugDecodeWithoutPromotingTest =
    initFresh.then(advertise(List(40))).then(readWith({ uid: uidA, version: 1, index: 0 }, true, true, false))
      .expect(not(lookupMatchesTable))

  run bugDecodeUnknownIndexTest =
    initBeforeWrap.then(readWith({ uid: uidA, version: 126, index: 2 }, true, false, true))
      .expect(not(lookupMatchesTable))

  run bugDecodeOldUidTest =
    initBeforeWrap.then(changePeer(uidB)).then(advertise(List(49))).then(acknowledge(1))
      .then(readWith({ uid: uidA, version: 1, index: 0 }, false, true, true)).expect(not(currentUidOnly))

  run bugMixVersionAndDictionaryTest =
    initFresh.then(beginInstall(uidA, true, { version: 7, entries: List(40) })).then(writeWith(40, false))
      .expect(not(outboundSnapshot))

  run bugKeepTablesWhenPeerChangesTest =
    initBeforeWrap.then(advertise(List(47))).then(changePeerWith(uidB, false)).expect(not(tablesBelongToPeer))
}
