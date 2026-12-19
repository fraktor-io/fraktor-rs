// spec-kind: impl
// Index (crates/fraktor-actor-kernel/src/kernel/collections/index/index_value.rs), #1283, #1875.
//
// The index is a concurrent multi-map (Pekko v2.0.0 Index.scala:39-188) that
// publishes immutable tables; its lock guards only the pointer to the current
// table. An outer put or remove(k, v) takes a snapshot under the lock, releases
// it, runs user code (the comparator) on the snapshot when the key is present,
// and publishes its next table only if it changes the table and no other write
// was published since the snapshot; otherwise a changing write takes a new
// snapshot and retries. User code may read or write the same index meanwhile.
//
// `entries` is the set of `(key, value)` pairs currently stored (keys with no
// values are absent), and `version` counts published tables.
module index_reentry {
  type Phase = Idle | InUserCode
  type OpKind = Put | Remove
  type LastAction =
    | ActInit
    | ActOther
    | ActFinishPut
    | ActFinishRemove
    | ActRemoveKey
    | ActNestedRemoveKey
    | ActFindValue
    | ActClear

  pure val Keys = Set(1, 2)
  pure val Values = Set(1, 2)
  pure val Kinds = Set(Put, Remove)

  pure def hasKey(t: Set[(int, int)], k: int): bool =
    t.contains((k, 1)) or t.contains((k, 2))

  pure def valuesOf(t: Set[(int, int)], k: int): Set[int] =
    Values.filter(v => t.contains((k, v)))

  pure def removeAllForKey(t: Set[(int, int)], k: int): Set[(int, int)] =
    t.exclude(Set((k, 1), (k, 2)))

  // First value of `k` in comparator order (1 < 2) satisfying `v >= target`,
  // or 0 when none matches.
  pure def expectedFindValue(t: Set[(int, int)], k: int, target: int): int =
    if (t.contains((k, 1)) and 1 >= target) 1
    else if (t.contains((k, 2)) and 2 >= target) 2
    else 0

  var entries: Set[(int, int)]
  var version: int
  var phase: Phase
  var opKind: OpKind
  var opKey: int
  var opVal: int
  // The version and the table of the outer write's snapshot.
  var seen: int
  var seenEntries: Set[(int, int)]
  // Whether the outer caller holds the lock while its user code runs.
  var holdsLock: bool
  // What the last finished outer write, nested write, nested read,
  // remove(key) and findValue answered.
  var lastResult: bool
  var lastNested: bool
  var lastRead: bool
  var lastRemoved: Set[int]
  var lastFound: int
  var lastAction: LastAction
  var lastKey: int
  var lastTarget: int

  def willChange: bool =
    match opKind {
      | Put => not(seenEntries.contains((opKey, opVal)))
      | Remove => seenEntries.contains((opKey, opVal))
    }

  action init = all {
    entries' = Set(),
    version' = 0,
    phase' = Idle,
    opKind' = Put,
    opKey' = 1,
    opVal' = 1,
    seen' = 0,
    seenEntries' = Set(),
    holdsLock' = false,
    lastResult' = false,
    lastNested' = false,
    lastRead' = false,
    lastRemoved' = Set(),
    lastFound' = 0,
    lastAction' = ActInit,
    lastKey' = 1,
    lastTarget' = 1,
  }

  // An outer write takes a snapshot that holds its key, releases the lock
  // and calls the comparator.
  action enterUserCode(kind: OpKind, key: int, value: int): bool = all {
    phase' = InUserCode,
    opKind' = kind,
    opKey' = key,
    opVal' = value,
    seen' = version,
    seenEntries' = entries,
    holdsLock' = false,
    entries' = entries,
    version' = version,
    lastResult' = lastResult,
    lastAction' = ActOther,
  }

  // An outer write whose key is absent from its snapshot calls no user code:
  // a put publishes at once, and a remove answers false.
  action writeWithoutUserCode(kind: OpKind, key: int, value: int): bool = all {
    phase' = Idle,
    opKind' = kind,
    opKey' = key,
    opVal' = value,
    seen' = seen,
    seenEntries' = seenEntries,
    holdsLock' = holdsLock,
    lastAction' = ActOther,
    match kind {
      | Put => all { entries' = entries.union(Set((key, value))), version' = version + 1, lastResult' = true }
      | Remove => all { entries' = entries, version' = version, lastResult' = false }
    },
  }

  action begin(kind: OpKind, key: int, value: int): bool = all {
    phase == Idle,
    if (hasKey(entries, key)) enterUserCode(kind, key, value) else writeWithoutUserCode(kind, key, value),
    lastNested' = lastNested,
    lastRead' = lastRead,
    lastRemoved' = lastRemoved,
    lastFound' = lastFound,
    lastKey' = lastKey,
    lastTarget' = lastTarget,
  }

  action unchangedOuter: bool = all {
    phase' = phase,
    opKind' = opKind,
    opKey' = opKey,
    opVal' = opVal,
    seen' = seen,
    seenEntries' = seenEntries,
    holdsLock' = holdsLock,
    lastResult' = lastResult,
  }

  // Outer remove(key): removes all values associated with `key`.
  action removeKey(key: int): bool = all {
    phase == Idle,
    entries' = removeAllForKey(entries, key),
    version' = if (hasKey(entries, key)) version + 1 else version,
    lastRemoved' = valuesOf(entries, key),
    lastResult' = hasKey(entries, key),
    lastAction' = ActRemoveKey,
    lastKey' = key,
    phase' = phase,
    opKind' = opKind,
    opKey' = opKey,
    opVal' = opVal,
    seen' = seen,
    seenEntries' = seenEntries,
    holdsLock' = holdsLock,
    lastNested' = lastNested,
    lastRead' = lastRead,
    lastFound' = lastFound,
    lastTarget' = lastTarget,
  }

  // Outer findValue(key)(v => v >= target): reads snapshot without lock.
  action findValue(key: int, target: int): bool = all {
    phase == Idle,
    lastFound' = expectedFindValue(entries, key, target),
    lastAction' = ActFindValue,
    lastKey' = key,
    lastTarget' = target,
    entries' = entries,
    version' = version,
    lastNested' = lastNested,
    lastRead' = lastRead,
    lastRemoved' = lastRemoved,
    unchangedOuter,
  }

  // Outer clear(): removes every key and value and publishes an empty table.
  action clear: bool = all {
    phase == Idle,
    entries' = Set(),
    version' = version + 1,
    lastAction' = ActClear,
    lastNested' = lastNested,
    lastRead' = lastRead,
    lastRemoved' = lastRemoved,
    lastFound' = lastFound,
    lastKey' = lastKey,
    lastTarget' = lastTarget,
    unchangedOuter,
  }

  // The comparator reads the same index. It would spin forever if its caller
  // held the lock.
  action nestedRead(key: int): bool = all {
    phase == InUserCode,
    not(holdsLock),
    lastRead' = hasKey(entries, key),
    entries' = entries,
    version' = version,
    lastNested' = lastNested,
    lastRemoved' = lastRemoved,
    lastFound' = lastFound,
    lastAction' = ActOther,
    lastKey' = lastKey,
    lastTarget' = lastTarget,
    unchangedOuter,
  }

  // The comparator writes to the same index. The nested write is a whole
  // write of its own; it publishes when it changes the table.
  action nestedPut(key: int, value: int): bool = all {
    phase == InUserCode,
    not(holdsLock),
    entries' = entries.union(Set((key, value))),
    version' = if (entries.contains((key, value))) version else version + 1,
    lastNested' = not(entries.contains((key, value))),
    lastRead' = lastRead,
    lastRemoved' = lastRemoved,
    lastFound' = lastFound,
    lastAction' = ActOther,
    lastKey' = lastKey,
    lastTarget' = lastTarget,
    unchangedOuter,
  }

  action nestedRemove(key: int, value: int): bool = all {
    phase == InUserCode,
    not(holdsLock),
    entries' = entries.exclude(Set((key, value))),
    version' = if (entries.contains((key, value))) version + 1 else version,
    lastNested' = entries.contains((key, value)),
    lastRead' = lastRead,
    lastRemoved' = lastRemoved,
    lastFound' = lastFound,
    lastAction' = ActOther,
    lastKey' = lastKey,
    lastTarget' = lastTarget,
    unchangedOuter,
  }

  action nestedRemoveKey(key: int): bool = all {
    phase == InUserCode,
    not(holdsLock),
    entries' = removeAllForKey(entries, key),
    version' = if (hasKey(entries, key)) version + 1 else version,
    lastNested' = hasKey(entries, key),
    lastRemoved' = valuesOf(entries, key),
    lastRead' = lastRead,
    lastFound' = lastFound,
    lastAction' = ActNestedRemoveKey,
    lastKey' = key,
    lastTarget' = lastTarget,
    unchangedOuter,
  }

  action nestedClear: bool = all {
    phase == InUserCode,
    not(holdsLock),
    entries' = Set(),
    version' = version + 1,
    lastNested' = lastNested,
    lastRead' = lastRead,
    lastRemoved' = lastRemoved,
    lastFound' = lastFound,
    lastAction' = ActClear,
    lastKey' = lastKey,
    lastTarget' = lastTarget,
    unchangedOuter,
  }

  // The comparator returns and the outer write ends. A no-op (duplicate put or
  // remove of a missing value) changes nothing and answers false whatever was
  // published meanwhile. A changing write publishes its next table only when
  // the snapshot is still the current table.
  action finish: bool = all {
    phase == InUserCode,
    not(willChange) or seen == version,
    phase' = Idle,
    if (not(willChange)) all {
      entries' = entries,
      version' = version,
      lastResult' = false,
      lastAction' = match opKind {
        | Put => ActFinishPut
        | Remove => ActFinishRemove
      },
    } else match opKind {
      | Put => all {
        entries' = seenEntries.union(Set((opKey, opVal))),
        version' = version + 1,
        lastResult' = true,
        lastAction' = ActFinishPut,
      }
      | Remove => all {
        entries' = seenEntries.exclude(Set((opKey, opVal))),
        version' = version + 1,
        lastResult' = true,
        lastAction' = ActFinishRemove,
      }
    },
    opKind' = opKind,
    opKey' = opKey,
    opVal' = opVal,
    seen' = seen,
    seenEntries' = seenEntries,
    holdsLock' = holdsLock,
    lastNested' = lastNested,
    lastRead' = lastRead,
    lastRemoved' = lastRemoved,
    lastFound' = lastFound,
    lastKey' = lastKey,
    lastTarget' = lastTarget,
  }

  // A changing outer write whose snapshot is no longer the current table takes
  // a new snapshot and runs again.
  action retry: bool = all {
    phase == InUserCode,
    willChange,
    seen != version,
    if (hasKey(entries, opKey)) enterUserCode(opKind, opKey, opVal)
    else writeWithoutUserCode(opKind, opKey, opVal),
    lastNested' = lastNested,
    lastRead' = lastRead,
    lastRemoved' = lastRemoved,
    lastFound' = lastFound,
    lastKey' = lastKey,
    lastTarget' = lastTarget,
  }

  // --- Broken transitions for negative-control tests (not wired into `step`) ---

  // Defect 1 (#1283): an outer write keeps the lock while it calls the comparator.
  action beginBugUnderTheLock(kind: OpKind, key: int, value: int): bool = all {
    phase == Idle,
    hasKey(entries, key),
    holdsLock' = true,
    phase' = InUserCode,
    opKind' = kind,
    opKey' = key,
    opVal' = value,
    seen' = version,
    seenEntries' = entries,
    entries' = entries,
    version' = version,
    lastResult' = lastResult,
    lastNested' = lastNested,
    lastRead' = lastRead,
    lastRemoved' = lastRemoved,
    lastFound' = lastFound,
    lastAction' = ActOther,
    lastKey' = lastKey,
    lastTarget' = lastTarget,
  }

  // Defect 2: a multi-value put overwrites existing values of the key instead
  // of adding to the key's value set.
  action finishPutBugOverwritesKey: bool = all {
    phase == InUserCode,
    opKind == Put,
    willChange,
    seen == version,
    phase' = Idle,
    entries' = removeAllForKey(seenEntries, opKey).union(Set((opKey, opVal))),
    version' = version + 1,
    lastResult' = true,
    lastAction' = ActFinishPut,
    opKind' = opKind,
    opKey' = opKey,
    opVal' = opVal,
    seen' = seen,
    seenEntries' = seenEntries,
    holdsLock' = holdsLock,
    lastNested' = lastNested,
    lastRead' = lastRead,
    lastRemoved' = lastRemoved,
    lastFound' = lastFound,
    lastKey' = lastKey,
    lastTarget' = lastTarget,
  }

  // Defect 3: a remove publishes its stale snapshot over a newer table written
  // by user code.
  action finishRemoveBugPublishesStale: bool = all {
    phase == InUserCode,
    opKind == Remove,
    willChange,
    seen != version,
    phase' = Idle,
    entries' = seenEntries.exclude(Set((opKey, opVal))),
    version' = version + 1,
    lastResult' = true,
    lastAction' = ActFinishRemove,
    opKind' = opKind,
    opKey' = opKey,
    opVal' = opVal,
    seen' = seen,
    seenEntries' = seenEntries,
    holdsLock' = holdsLock,
    lastNested' = lastNested,
    lastRead' = lastRead,
    lastRemoved' = lastRemoved,
    lastFound' = lastFound,
    lastKey' = lastKey,
    lastTarget' = lastTarget,
  }

  // Defect 4: remove(key) removes only one value instead of all values of key.
  action removeKeyBugLeavesValue(key: int): bool = all {
    phase == Idle,
    entries' = entries.exclude(Set((key, 1))),
    version' = if (entries.contains((key, 1))) version + 1 else version,
    lastRemoved' = if (entries.contains((key, 1))) Set(1) else Set(),
    lastResult' = entries.contains((key, 1)),
    lastAction' = ActRemoveKey,
    lastKey' = key,
    phase' = phase,
    opKind' = opKind,
    opKey' = opKey,
    opVal' = opVal,
    seen' = seen,
    seenEntries' = seenEntries,
    holdsLock' = holdsLock,
    lastNested' = lastNested,
    lastRead' = lastRead,
    lastFound' = lastFound,
    lastTarget' = lastTarget,
  }

  // Defect 5: findValue returns the largest matching value instead of the
  // first in comparator order.
  action findValueBugReturnsMax(key: int, target: int): bool = all {
    phase == Idle,
    lastFound' =
      if (entries.contains((key, 2)) and 2 >= target) 2
      else if (entries.contains((key, 1)) and 1 >= target) 1
      else 0,
    lastAction' = ActFindValue,
    lastKey' = key,
    lastTarget' = target,
    entries' = entries,
    version' = version,
    lastNested' = lastNested,
    lastRead' = lastRead,
    lastRemoved' = lastRemoved,
    unchangedOuter,
  }

  // Defect 6: clear() leaves existing entries in the table.
  action clearBugLeavesEntries: bool = all {
    phase == Idle,
    entries' = entries,
    version' = version + 1,
    lastAction' = ActClear,
    lastNested' = lastNested,
    lastRead' = lastRead,
    lastRemoved' = lastRemoved,
    lastFound' = lastFound,
    lastKey' = lastKey,
    lastTarget' = lastTarget,
    unchangedOuter,
  }

  action step = {
    nondet kind = Kinds.oneOf()
    nondet key = Keys.oneOf()
    nondet value = Values.oneOf()
    any {
      begin(kind, key, value),
      removeKey(key),
      findValue(key, value),
      clear,
      nestedRead(key),
      nestedPut(key, value),
      nestedRemove(key, value),
      nestedRemoveKey(key),
      nestedClear,
      finish,
      retry,
    }
  }

  // User code never runs while its caller holds the lock (#1283).
  val noUserCodeUnderTheLock = phase == InUserCode implies not(holdsLock)
  // While no write was published since the snapshot, the snapshot is the
  // current table.
  val snapshotIsCurrentUntilAWrite = (phase == InUserCode and seen == version) implies seenEntries == entries
  // An outer write in user code has its key in its snapshot.
  val userCodeSeesItsKey = phase == InUserCode implies hasKey(seenEntries, opKey)
  // Publishing finish of Put preserves all snapshot entries, adds (opKey, opVal),
  // and only publishes against a current snapshot.
  val putFinishPreservesSnapshot =
    (lastAction == ActFinishPut and lastResult) implies
      (entries == seenEntries.union(Set((opKey, opVal))) and version == seen + 1)
  // Publishing finish of Remove drops only (opKey, opVal) from the snapshot,
  // preserving sibling values, and only publishes against a current snapshot.
  val removeFinishMatchesSnapshot =
    (lastAction == ActFinishRemove and lastResult) implies
      (entries == seenEntries.exclude(Set((opKey, opVal))) and version == seen + 1)
  // remove(key) disassociates all values of `lastKey` and reports presence accurately.
  val removeKeyClearsKey =
    (lastAction == ActRemoveKey implies (not(hasKey(entries, lastKey)) and (lastRemoved != Set()) == lastResult))
      and (lastAction == ActNestedRemoveKey implies (not(hasKey(entries, lastKey)) and (lastRemoved != Set()) == lastNested))
  // findValue returns the first matching value in comparator order, or 0 (None).
  val findValueMatchesEntries =
    lastAction == ActFindValue implies lastFound == expectedFindValue(entries, lastKey, lastTarget)
  // clear removes all keys and values.
  val clearEmptiesIndex =
    lastAction == ActClear implies entries == Set()

  val invariant =
    noUserCodeUnderTheLock
      and snapshotIsCurrentUntilAWrite
      and userCodeSeesItsKey
      and putFinishPreservesSnapshot
      and removeFinishMatchesSnapshot
      and removeKeyClearsKey
      and findValueMatchesEntries
      and clearEmptiesIndex

  // --- Positive witness tests ---

  run nestedReadFromTheComparatorReturnsTest =
    init
      .then(begin(Put, 1, 1))
      .then(begin(Put, 1, 1))
      .then(all { assert(phase == InUserCode and not(holdsLock)), nestedRead(1) })
      .then(all { assert(lastRead), finish })
      .expect(phase == Idle and not(lastResult) and entries == Set((1, 1)) and invariant)

  run removeRunsAgainAfterANestedPutTest =
    init
      .then(begin(Put, 1, 1))
      .then(begin(Remove, 1, 1))
      .then(nestedPut(2, 1))
      .then(all { assert(lastNested and seen != version), retry })
      .then(all { assert(phase == InUserCode), finish })
      .expect(phase == Idle and lastResult and entries == Set((2, 1)) and invariant)

  run removeAnswersFalseAfterANestedRemoveTest =
    init
      .then(begin(Put, 1, 1))
      .then(begin(Remove, 1, 1))
      .then(nestedRemove(1, 1))
      .then(all { assert(lastNested), retry })
      .expect(phase == Idle and not(lastResult) and entries == Set() and invariant)

  run putOfAnAbsentKeyCallsNoUserCodeTest =
    init
      .then(begin(Put, 2, 1))
      .then(begin(Remove, 1, 1))
      .expect(phase == Idle and not(lastResult) and entries == Set((2, 1)) and invariant)

  run multiValuePutAndRemovePreservesSiblingTest =
    init
      .then(begin(Put, 1, 1))
      .then(begin(Put, 1, 2))
      .then(all { assert(phase == InUserCode), finish })
      .expect(phase == Idle and lastResult and entries == Set((1, 1), (1, 2)) and invariant)
      .then(begin(Remove, 1, 1))
      .then(all { assert(phase == InUserCode), finish })
      .expect(phase == Idle and lastResult and entries == Set((1, 2)) and invariant)

  run removeKeyRemovesAllValuesTest =
    init
      .then(begin(Put, 1, 1))
      .then(begin(Put, 1, 2))
      .then(finish)
      .then(begin(Put, 2, 1))
      .then(removeKey(1))
      .expect(phase == Idle and lastResult and lastRemoved == Set(1, 2) and entries == Set((2, 1)) and invariant)
      .then(removeKey(1))
      .expect(phase == Idle and not(lastResult) and lastRemoved == Set() and entries == Set((2, 1)) and invariant)

  run findValueReturnsFirstMatchingInOrderTest =
    init
      .then(begin(Put, 1, 2))
      .then(begin(Put, 1, 1))
      .then(finish)
      .then(findValue(1, 1))
      .expect(lastFound == 1 and invariant)
      .then(findValue(1, 2))
      .expect(lastFound == 2 and invariant)
      .then(findValue(2, 1))
      .expect(lastFound == 0 and invariant)

  run clearEmptiesAllKeysAndForcesRetryTest =
    init
      .then(begin(Put, 1, 1))
      .then(begin(Put, 2, 2))
      .then(begin(Remove, 1, 1))
      .then(nestedClear)
      .then(all { assert(entries == Set() and seen != version), retry })
      .expect(phase == Idle and not(lastResult) and entries == Set() and invariant)

  // --- Negative-control tests ---

  run bugUserCodeUnderTheLockTest =
    init
      .then(begin(Put, 1, 1))
      .then(beginBugUnderTheLock(Put, 1, 1))
      .expect(phase == InUserCode and holdsLock and not(noUserCodeUnderTheLock) and not(invariant))

  run bugPutOverwritesExistingValueTest =
    init
      .then(begin(Put, 1, 1))
      .then(begin(Put, 1, 2))
      .then(finishPutBugOverwritesKey)
      .expect(entries == Set((1, 2)) and not(putFinishPreservesSnapshot) and not(invariant))

  run bugPublishStaleSnapshotTest =
    init
      .then(begin(Put, 1, 1))
      .then(begin(Remove, 1, 1))
      .then(nestedPut(2, 1))
      .then(finishRemoveBugPublishesStale)
      .expect(entries == Set() and not(removeFinishMatchesSnapshot) and not(invariant))

  run bugRemoveKeyLeavesValueTest =
    init
      .then(begin(Put, 1, 1))
      .then(begin(Put, 1, 2))
      .then(finish)
      .then(removeKeyBugLeavesValue(1))
      .expect(entries == Set((1, 2)) and not(removeKeyClearsKey) and not(invariant))

  run bugFindValueReturnsWrongOrderTest =
    init
      .then(begin(Put, 1, 1))
      .then(begin(Put, 1, 2))
      .then(finish)
      .then(findValueBugReturnsMax(1, 1))
      .expect(lastFound == 2 and not(findValueMatchesEntries) and not(invariant))

  run bugClearLeavesEntriesTest =
    init
      .then(begin(Put, 1, 1))
      .then(clearBugLeavesEntries)
      .expect(entries == Set((1, 1)) and not(clearEmptiesIndex) and not(invariant))
}
