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
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:35-141
// spec: actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala:30-74
// Differences: none.
module simple_dns_cache_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:99
  pure val FOREVER_UNTIL = 2^63 - 1

  // fraktor-added: bound of the clock in one run of the model.
  pure val MAX_TIME = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:48
  type Key = FirstIp | FirstSrv | SecondIp

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:98-102
  type Policy = Never | Forever | Ttl(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:122-124
  type Entry = { value: int, until: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:47
  type Answer = Miss | Hit(int)

  // fraktor-added: the cache, what it answers for every key, and what a user of it knows: the last entry
  // that was put for each key, and the latest time that the clock has shown.
  type State = {
    now: int,
    puts: int,
    queue: int -> Key,
    entries: Key -> Entry,
    shown: Key -> Answer,
    written: Key -> Entry,
    latest: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:39-43
  pure val initial: State = {
    now: 0,
    puts: 0,
    queue: Map(),
    entries: Map(),
    shown: Set(FirstIp, FirstSrv, SecondIp).mapBy(_ => Miss),
    written: Map(),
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
  pure def answerOf(s: State, key: Key): Answer =
    if (s.entries.keys().contains(key) and isValid(s.entries.get(key).until, s.now)) Hit(s.entries.get(key).value)
    else Miss

  // fraktor-added: asks `cached` for every key.
  pure def asked(s: State): State = { ...s, shown: s.shown.keys().mapBy(key => answerOf(s, key)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:104
  pure def indexed(queue: int -> Key, until: int, key: Key): int -> Key =
    if (queue.keys().contains(until)) queue else queue.put(until, key)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:97-105
  pure def withPut(s: State, key: Key, policy: Policy): State = {
    pure val entry = { value: s.puts + 1, until: deadline(policy, s.now) }
    asked({
      ...s,
      puts: s.puts + 1,
      queue: indexed(s.queue, entry.until, key),
      entries: s.entries.put(key, entry),
      written: s.written.put(key, entry),
    })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala:63-66
  pure def withClock(s: State, time: int): State =
    asked({ ...s, now: time, latest: if (time > s.latest) time else s.latest })

  // fraktor-added: the cache without the entries of `gone`.
  pure def without(entries: Key -> Entry, gone: Set[Key]): Key -> Entry =
    entries.keys().exclude(gone).mapBy(key => entries.get(key))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:107-119
  pure def swept(s: State): State = {
    pure val due = s.queue.keys().filter(until => not(isValid(until, s.now)))
    pure val dueKeys = due.map(until => s.queue.get(until))
    pure val gone = s.entries.keys().filter(key =>
      dueKeys.contains(key) and not(isValid(s.entries.get(key).until, s.now)))
    asked({
      ...s,
      queue: s.queue.keys().exclude(due).mapBy(until => s.queue.get(until)),
      entries: without(s.entries, gone),
    })
  }

  // fraktor-added: two keys with one deadline, a sweep at the deadline, and the clock set back.
  pure def withEqualDeadlinesSwept(s: State): State =
    s.withPut(FirstIp, Ttl(1)).withPut(SecondIp, Ttl(1)).withClock(1).swept().withClock(0)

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
    pure val due = initial.withPut(FirstIp, Ttl(2)).withClock(2)
    state' = { ...due, shown: due.shown.set(FirstIp, Hit(1)) }
  }

  // fraktor-added: negative control, a sweep removes the key of an old deadline and not only an expired entry.
  action mutantSweepLiveEntry: bool = {
    pure val renewed = initial.withPut(FirstIp, Ttl(1)).withPut(FirstIp, Ttl(2)).withClock(1).swept()
    state' = asked({ ...renewed, entries: without(renewed.entries, Set(FirstIp)) })
  }

  // fraktor-added: negative control, `Never` leaves the entry that was there.
  action mutantNeverKeepsEntry: bool = {
    pure val kept = initial.withPut(FirstIp, Forever)
    state' = asked({ ...kept.withPut(FirstIp, Never), entries: kept.entries })
  }

  // fraktor-added: negative control, a request type is not part of the key.
  action mutantRequestTypeIgnored: bool = {
    pure val first = initial.withPut(FirstIp, Forever)
    state' = { ...first, shown: first.shown.set(FirstSrv, Hit(1)) }
  }

  // fraktor-added: negative control, the index has every key of a deadline.
  action mutantSweepEveryKeyOfDeadline: bool =
    state' = asked({ ...withEqualDeadlinesSwept(initial), entries: Map() })

  // fraktor-added: negative control, the index has the last key of a deadline in place of the first.
  action mutantIndexKeepsLastKey: bool = state' = asked({
    ...withEqualDeadlinesSwept(initial),
    entries: without(withEqualDeadlinesSwept(initial).written, Set(SecondIp)),
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala:43-47
  val hitIsLastPutAndNotExpired: bool = state.shown.keys().forall(key => match state.shown.get(key) {
    | Hit(value) => and {
        state.written.keys().contains(key),
        state.written.get(key).value == value,
        state.now < state.written.get(key).until,
      }
    | Miss => true
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:115
  val neverExpiredEntryIsAnswered: bool = state.written.keys().forall(key =>
    state.latest < state.written.get(key).until
      implies state.shown.get(key) == Hit(state.written.get(key).value))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:104-117
  val invariant: bool = and {
    hitIsLastPutAndNotExpired,
    neverExpiredEntryIsAnswered,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala:32-48
  run expiredEntryIsNotAnsweredTest = init
    .then(state' = state.withPut(FirstIp, Ttl(2))).expect(state.shown.get(FirstIp) == Hit(1) and invariant)
    .then(state' = state.withClock(1)).expect(state.shown.get(FirstIp) == Hit(1) and invariant)
    .then(state' = state.withClock(2)).expect(state.shown.get(FirstIp) == Miss and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala:50-72
  run cleanupSweepsExpiredEntriesTest = init
    .then(state' = state.withPut(FirstIp, Ttl(2)).withClock(2)).expect(state.shown.get(FirstIp) == Miss)
    .then(state' = state.withClock(0)).expect(state.shown.get(FirstIp) == Hit(1) and invariant)
    .then(state' = state.withClock(2)).then(cleanup).expect(state.shown.get(FirstIp) == Miss)
    .then(state' = state.withClock(0)).expect(state.shown.get(FirstIp) == Miss and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:139-140
  run onlyFirstKeyOfDeadlineIsSweptTest = init
    .then(state' = withEqualDeadlinesSwept(initial))
    .expect(state.shown.get(FirstIp) == Miss and state.shown.get(SecondIp) == Hit(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:98-105
  run policiesTest = init
    .then(state' = state.withPut(FirstIp, Forever).withClock(MAX_TIME)).then(cleanup)
    .expect(state.shown.get(FirstIp) == Hit(1) and state.shown.get(FirstSrv) == Miss and invariant)
    .then(state' = state.withPut(FirstIp, Never)).expect(state.shown.get(FirstIp) == Miss and invariant)
    .then(state' = state.withPut(FirstIp, Ttl(0))).expect(state.shown.get(FirstIp) == Miss and invariant)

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
