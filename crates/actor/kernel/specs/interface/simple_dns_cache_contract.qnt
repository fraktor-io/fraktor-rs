// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What `SimpleDnsCache` answers after answers were put, the clock moved and expired entries were swept.
//
// After each step the state shows the answer of `cached` for every key. A key is a name together with a
// request type. Times are milliseconds. The clock can be set back, as SimpleDnsCacheSpec does to tell an
// entry that is expired from one that is gone.
//
// The entries that a sweep looks at are in a set that is ordered by the deadline alone, and a set keeps the
// element that it has when an equal one is added. So of two keys with one deadline only the first is swept.
//
// Name each intermediate state before passing it on. Otherwise Apalache inlines the whole preceding
// sequence at every field read, even in the negative controls.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:35-141
// spec: actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala:30-74
// Differences: none.
module simple_dns_cache_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:99
  pure val FOREVER_UNTIL = 9223372036854775807

  // fraktor-added: bound of the clock in one run of the model.
  pure val MAX_TIME = 4

  // fraktor-added: Never at time zero gives -1. Later deadlines than MAX_TIME cannot be swept.
  pure val SWEEP_TIMES = (-1).to(MAX_TIME)

  // fraktor-added: a request with no writes or pending deadlines.
  pure val EMPTY_SLOT: Slot = { deadlines: Set(), cached: Empty, written: Empty }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:48
  type Key = FirstIp | FirstSrv | SecondIp

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:98-102
  type Policy = Never | Forever | Ttl(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:122-124
  type Entry = Empty | Stored({ value: int, until: int })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:47
  type Answer = Miss | Hit(int)

  // fraktor-added: partition the index by key. Old deadlines still belong to their first key after
  // a replacement. Only a sweep clears them. Keep the last write independently of the cached entry.
  type Slot = { deadlines: Set[int], cached: Entry, written: Entry }

  // fraktor-added: one fixed slot per request, the observed answers and the latest clock reading.
  type State = {
    now: int,
    puts: int,
    firstIp: Slot,
    firstSrv: Slot,
    secondIp: Slot,
    shown: { firstIp: Answer, firstSrv: Answer, secondIp: Answer },
    latest: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:39-43
  pure val initial: State = {
    now: 0,
    puts: 0,
    firstIp: EMPTY_SLOT,
    firstSrv: EMPTY_SLOT,
    secondIp: EMPTY_SLOT,
    shown: { firstIp: Miss, firstSrv: Miss, secondIp: Miss },
    latest: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:123
  pure def isValid(until: int, now: int): bool = now < until

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:98-102
  pure def deadline(policy: Policy, now: int): int = match policy {
    | Forever => FOREVER_UNTIL
    | Never => now - 1
    | Ttl(millis) => now + millis
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:90-95
  pure def answerOf(slot: Slot, now: int): Answer = match slot.cached {
    | Empty => Miss
    | Stored(entry) => if (isValid(entry.until, now)) Hit(entry.value) else Miss
  }

  // fraktor-added: asks `cached` for every key.
  pure def asked(s: State): State = {
    ...s,
    shown: {
      firstIp: answerOf(s.firstIp, s.now),
      firstSrv: answerOf(s.firstSrv, s.now),
      secondIp: answerOf(s.secondIp, s.now),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:104
  pure def putSlot(slot: Slot, value: int, until: int, index: bool): Slot = {
    pure val entry = Stored({ value: value, until: until })
    {
      deadlines: SWEEP_TIMES.filter(t => slot.deadlines.contains(t) or (index and t == until)),
      cached: entry,
      written: entry,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:97-105
  pure def withPut(s: State, key: Key, policy: Policy): State = {
    pure val until = deadline(policy, s.now)
    pure val index = not(or {
      s.firstIp.deadlines.contains(until),
      s.firstSrv.deadlines.contains(until),
      s.secondIp.deadlines.contains(until),
    })
    pure val updated = {
      ...s,
      puts: s.puts + 1,
      firstIp: if (key == FirstIp) putSlot(s.firstIp, s.puts + 1, until, index) else s.firstIp,
      firstSrv: if (key == FirstSrv) putSlot(s.firstSrv, s.puts + 1, until, index) else s.firstSrv,
      secondIp: if (key == SecondIp) putSlot(s.secondIp, s.puts + 1, until, index) else s.secondIp,
    }
    asked(updated)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala:63-66
  pure def withClock(s: State, time: int): State = {
    pure val moved = { ...s, now: time, latest: if (time > s.latest) time else s.latest }
    asked(moved)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:111-117
  pure def sweepSlot(slot: Slot, now: int): Slot = {
    pure val due = slot.deadlines.exists(t => not(isValid(t, now)))
    pure val expired = match slot.cached {
      | Empty => false
      | Stored(entry) => not(isValid(entry.until, now))
    }
    {
      ...slot,
      deadlines: slot.deadlines.filter(t => isValid(t, now)),
      cached: if (due and expired) Empty else slot.cached,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:107-119
  pure def swept(s: State): State = {
    pure val cleaned = {
      ...s,
      firstIp: sweepSlot(s.firstIp, s.now),
      firstSrv: sweepSlot(s.firstSrv, s.now),
      secondIp: sweepSlot(s.secondIp, s.now),
    }
    asked(cleaned)
  }

  // fraktor-added: two keys with one deadline, a sweep at the deadline, and the clock set back.
  pure def withEqualDeadlinesSwept(s: State): State = {
    pure val first = s.withPut(FirstIp, Ttl(1))
    pure val both = first.withPut(SecondIp, Ttl(1))
    pure val due = both.withClock(1)
    pure val cleaned = due.swept()
    cleaned.withClock(0)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala:43-47
  pure def validHit(answer: Answer, written: Entry, now: int): bool = match answer {
    | Hit(value) => match written {
        | Empty => false
        | Stored(entry) => entry.value == value and now < entry.until
    }
    | Miss => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:115
  pure def answered(answer: Answer, written: Entry, latest: int): bool = match written {
    | Empty => true
    | Stored(entry) => latest < entry.until implies answer == Hit(entry.value)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:39-43
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:66-70
  action putAnswer: bool = {
    nondet key = Set(FirstIp, FirstSrv, SecondIp).oneOf()
    nondet policy = Set(Never, Forever, Ttl(0), Ttl(1), Ttl(2)).oneOf()
    state' = withPut(state, key, policy)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala:63-66
  action setClock: bool = {
    nondet time = 0.to(MAX_TIME).oneOf()
    state' = withClock(state, time)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:73-77
  action cleanup: bool = state' = swept(state)

  // fraktor-added: next-state relation of the model.
  action step: bool = any { putAnswer, setClock, cleanup }

  // fraktor-added: negative control, an entry is still answered at its deadline.
  action mutantHitAtDeadline: bool = {
    pure val first = initial.withPut(FirstIp, Ttl(2))
    pure val due = first.withClock(2)
    state' = { ...due, shown: { ...due.shown, firstIp: Hit(1) } }
  }

  // fraktor-added: negative control, a sweep removes the key of an old deadline and not only an expired entry.
  action mutantSweepLiveEntry: bool = {
    pure val first = initial.withPut(FirstIp, Ttl(1))
    pure val renewed = first.withPut(FirstIp, Ttl(2))
    pure val due = renewed.withClock(1)
    pure val cleaned = due.swept()
    pure val lost = { ...cleaned, firstIp: { ...cleaned.firstIp, cached: Empty } }
    state' = asked(lost)
  }

  // fraktor-added: negative control, `Never` leaves the entry that was there.
  action mutantNeverKeepsEntry: bool = {
    pure val kept = initial.withPut(FirstIp, Forever)
    pure val replaced = kept.withPut(FirstIp, Never)
    pure val stale = { ...replaced, firstIp: { ...replaced.firstIp, cached: kept.firstIp.cached } }
    state' = asked(stale)
  }

  // fraktor-added: negative control, a request type is not part of the key.
  action mutantRequestTypeIgnored: bool = {
    pure val first = initial.withPut(FirstIp, Forever)
    state' = { ...first, shown: { ...first.shown, firstSrv: Hit(1) } }
  }

  // fraktor-added: negative control, the index has every key of a deadline.
  action mutantSweepEveryKeyOfDeadline: bool = {
    pure val after = withEqualDeadlinesSwept(initial)
    pure val lost = { ...after, secondIp: { ...after.secondIp, cached: Empty } }
    state' = asked(lost)
  }

  // fraktor-added: negative control, the index has the last key of a deadline in place of the first.
  action mutantIndexKeepsLastKey: bool = {
    pure val after = withEqualDeadlinesSwept(initial)
    pure val swapped = {
      ...after,
      firstIp: { ...after.firstIp, cached: after.firstIp.written },
      secondIp: { ...after.secondIp, cached: Empty },
    }
    state' = asked(swapped)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala:43-47
  val hitIsLastPutAndNotExpired: bool = and {
    validHit(state.shown.firstIp, state.firstIp.written, state.now),
    validHit(state.shown.firstSrv, state.firstSrv.written, state.now),
    validHit(state.shown.secondIp, state.secondIp.written, state.now),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:115
  val neverExpiredEntryIsAnswered: bool = and {
    answered(state.shown.firstIp, state.firstIp.written, state.latest),
    answered(state.shown.firstSrv, state.firstSrv.written, state.latest),
    answered(state.shown.secondIp, state.secondIp.written, state.latest),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:104-117
  val invariant: bool = and {
    hitIsLastPutAndNotExpired,
    neverExpiredEntryIsAnswered,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala:32-48
  run expiredEntryIsNotAnsweredTest = init
    .then(state' = state.withPut(FirstIp, Ttl(2))).expect(state.shown.firstIp == Hit(1) and invariant)
    .then(state' = state.withClock(1)).expect(state.shown.firstIp == Hit(1) and invariant)
    .then(state' = state.withClock(2)).expect(state.shown.firstIp == Miss and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala:50-72
  run cleanupSweepsExpiredEntriesTest = init
    .then(state' = state.withPut(FirstIp, Ttl(2)).withClock(2)).expect(state.shown.firstIp == Miss)
    .then(state' = state.withClock(0)).expect(state.shown.firstIp == Hit(1) and invariant)
    .then(state' = state.withClock(2)).then(cleanup).expect(state.shown.firstIp == Miss)
    .then(state' = state.withClock(0)).expect(state.shown.firstIp == Miss and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:139-140
  run onlyFirstKeyOfDeadlineIsSweptTest = init
    .then(state' = withEqualDeadlinesSwept(initial))
    .expect(state.shown.firstIp == Miss and state.shown.secondIp == Hit(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:98-105
  run policiesTest = init
    .then(state' = state.withPut(FirstIp, Forever).withClock(MAX_TIME)).then(cleanup)
    .expect(state.shown.firstIp == Hit(1) and state.shown.firstSrv == Miss and invariant)
    .then(state' = state.withPut(FirstIp, Never)).expect(state.shown.firstIp == Miss and invariant)
    .then(state' = state.withPut(FirstIp, Ttl(0))).expect(state.shown.firstIp == Miss and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantHitAtDeadlineTest = init.then(mutantHitAtDeadline).expect(not(hitIsLastPutAndNotExpired))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSweepLiveEntryTest = init.then(mutantSweepLiveEntry).expect(not(neverExpiredEntryIsAnswered))

  // fraktor-added: the negative control breaks the invariant.
  run mutantNeverKeepsEntryTest = init.then(mutantNeverKeepsEntry).expect(not(hitIsLastPutAndNotExpired))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRequestTypeIgnoredTest = init.then(mutantRequestTypeIgnored).expect(not(hitIsLastPutAndNotExpired))

  // fraktor-added: the negative control leaves other entries than Pekko, which shows with the clock set back.
  run mutantSweepEveryKeyOfDeadlineTest = init
    .then(mutantSweepEveryKeyOfDeadline).expect(state.shown != withEqualDeadlinesSwept(initial).shown)

  // fraktor-added: the negative control leaves other entries than Pekko, which shows with the clock set back.
  run mutantIndexKeepsLastKeyTest = init
    .then(mutantIndexKeepsLastKey).expect(state.shown != withEqualDeadlinesSwept(initial).shown)
}
