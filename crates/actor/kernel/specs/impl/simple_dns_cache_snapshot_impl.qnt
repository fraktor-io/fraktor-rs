// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// One put and one cleanup race in SimpleDnsCache::update. The first call takes a
// snapshot at 2 ms, when the old key expires. The other publishes at 3 ms. The
// first call must reject its edit and read again before it can publish.
//
// Each winner changes one of the two answers, so these two probes distinguish
// the snapshots in this race. The put has a TTL of 2 ms. A stale deadline misses
// at 4 ms. Rewinding the clock to 0 exposes a lost cleanup.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:65-77, actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:97-119
// spec: actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala:62-71
// Differences: none.
module simple_dns_cache_snapshot_impl {
  import simple_dns_cache_snapshot_rules as contract from "../boundary/simple_dns_cache_snapshot_rules"

  // fraktor-added: the only entry initially expires at 2 ms.
  pure val SEEDED = { oldAtZero: true, newAtFour: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:65-77
  type Writer = Put | Cleanup

  // fraktor-added: progress of the call that took the first snapshot.
  type Phase = Ready | Reading | Retrying | Published

  // fraktor-added: two probes of the immutable cache.
  type Snapshot = { oldAtZero: bool, newAtFour: bool }

  // fraktor-added: base is the snapshot held across the clock read. Only the delayed call counts reads.
  type State = {
    phase: Phase, delayed: Writer, base: Snapshot, current: Snapshot, reads: int, seen: contract::Contract,
  }

  // fraktor-added: one race.
  var state: State

  // fraktor-added: neither call has started.
  pure val initial: State = {
    phase: Ready, delayed: Put, base: SEEDED, current: SEEDED, reads: 0, seen: { put: false, cleaned: false },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:97-119
  pure def edit(base: Snapshot, writer: Writer, now: int): Snapshot = match writer {
    | Put => { ...base, newAtFour: 4 < now + 2 }
    | Cleanup => { ...base, oldAtZero: base.oldAtZero and now < 2 }
  }

  // fraktor-added: record the completion independently of which snapshot the caller used.
  pure def completed(c: contract::Contract, writer: Writer): contract::Contract = match writer {
    | Put => { ...c, put: true }
    | Cleanup => { ...c, cleaned: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:65-77
  pure def reading(s: State, writer: Writer): State =
    { ...s, phase: Reading, delayed: writer, base: s.current, reads: s.reads + 1 }

  // fraktor-added: the other call runs to completion while the first holds its snapshot.
  pure def competed(s: State, winner: Writer): State =
    { ...s, current: edit(s.current, winner, 3), seen: completed(s.seen, winner) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:65-77
  pure def published(s: State, now: int): State =
    { ...s, phase: Published, current: edit(s.base, s.delayed, now), seen: completed(s.seen, s.delayed) }

  // fraktor-added: seed the old key with a TTL of 2 ms at time 0.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:67
  action readPut: bool = all { state.phase == Ready, state' = reading(state, Put) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:74
  action readCleanup: bool = all { state.phase == Ready, state' = reading(state, Cleanup) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:66-69
  action competingPut: bool = all {
    state.phase == Reading, state.delayed == Cleanup, state.base == state.current,
    state' = competed(state, Put),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:73-76
  action competingCleanup: bool = all {
    state.phase == Reading, state.delayed == Put, state.base == state.current,
    state' = competed(state, Cleanup),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:65-77
  action rejectStale: bool = all {
    state.phase == Reading, state.base != state.current,
    state' = { ...state, phase: Retrying, base: state.current, reads: state.reads + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:65-77
  action publishRetry: bool = all {
    state.phase == Retrying, state.base == state.current,
    state' = published(state, 3),
  }

  // fraktor-added: both orders finish in four steps.
  action step: bool = any { readPut, readCleanup, competingPut, competingCleanup, rejectStale, publishRetry }

  // fraktor-added: cleanup overwrites the winning put with the sweep it computed at 2 ms.
  action mutantPublishStale: bool = all {
    state.phase == Reading, state.delayed == Cleanup, state.base != state.current,
    state' = published(state, 2),
  }

  // fraktor-added: the same race up to the failed comparison.
  action mutantStep: bool = any { readCleanup, competingPut, mutantPublishStale }

  // fraktor-added: each completed call has its effect, and the loser reads twice.
  val invariant: bool = and {
    contract::contractHolds(state.seen, state.current.oldAtZero, state.current.newAtFour),
    state.phase == Published implies (state.reads == 2 and state.seen.put and state.seen.cleaned),
  }

  // fraktor-added: witness that the put tried a second time.
  val putRetried: bool = state.phase == Published and state.delayed == Put

  // fraktor-added: witness that cleanup tried a second time.
  val cleanupRetried: bool = state.phase == Published and state.delayed == Cleanup

  // fraktor-added: a retried put keeps the sweep and takes a new deadline.
  run putRetriesTest = init.then(readPut).then(competingCleanup).then(rejectStale)
    .expect(state.reads == 2 and not(state.current.oldAtZero) and not(state.current.newAtFour))
    .then(publishRetry).expect(putRetried and invariant)

  // fraktor-added: a retried cleanup keeps the winning put.
  run cleanupRetriesTest = init.then(readCleanup).then(competingPut).then(rejectStale)
    .expect(state.reads == 2 and state.current.oldAtZero and state.current.newAtFour)
    .then(publishRetry).expect(cleanupRetried and invariant)

  // fraktor-added: the stale sweep loses the new key.
  run mutantLosesPutTest = init.then(readCleanup).then(competingPut).then(mutantPublishStale)
    .expect(state.seen.put and not(state.current.newAtFour) and not(invariant))
}
