// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Where each buffer of a `BufferPool` is after buffers were acquired and released.
//
// The pool keeps released buffers up to its limit and gives the one released last again first. The limit
// says nothing about the buffers that are out. Buffers are numbered in the order they are allocated.
//
// Pekko lets the garbage collector end a pool and the buffers that nobody returns. Rust has none, so the
// contract says what `shutdown`, the drop of a lease and a refused allocation do. They change nothing that
// a caller of `acquire` and `release` sees: a pool after `shutdown` answers like one with the limit 0.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:38-82
// spec: no counterpart.
// Differences: none.
module io_buffer_pool_contract {
  // fraktor-added: the largest limit of a pool in the model.
  pure val MAX_LIMIT = 2

  // fraktor-added: bound of the leases that are out at one time.
  pure val MAX_LEASES = 3

  // fraktor-added: bound of the allocations in one run of the model.
  pure val MAX_BUFFERS = 6

  // fraktor-added: the numbers of the buffers.
  pure val BUFFERS = 1.to(MAX_BUFFERS)

  // What the last call did, with the number of its buffer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:50-82
  type Outcome = NoCall | Reused(int) | Allocated(int) | AllocationRefused | Cached(int) | Dropped(int) | Emptied(int)

  // `idle` has the buffer released last at its end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:38-40
  type State = {
    limit: int,
    allocates: bool,
    isShutdown: bool,
    allocated: int,
    idle: List[int],
    held: Set[int],
    freed: Set[int],
    outcome: Outcome,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:38-40
  pure def created(limit: int, allocates: bool): State = {
    limit: limit,
    allocates: allocates,
    isShutdown: false,
    allocated: 0,
    idle: List(),
    held: Set(),
    freed: Set(),
    outcome: NoCall,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:51-55
  pure def withReused(s: State): State = {
    pure val last = s.idle[s.idle.length() - 1]
    {
      ...s,
      idle: s.idle.slice(0, s.idle.length() - 1),
      held: s.held.union(Set(last)),
      outcome: Reused(last),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:58-59
  pure def withAllocated(s: State): State =
    if (s.allocates) {
      ...s,
      allocated: s.allocated + 1,
      held: s.held.union(Set(s.allocated + 1)),
      outcome: Allocated(s.allocated + 1),
    }
    else { ...s, outcome: AllocationRefused }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:50-64
  pure def withAcquired(s: State): State =
    if (s.idle.length() > 0) withReused(s) else withAllocated(s)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:69-72
  pure def withCached(s: State, buffer: int): State = {
    ...s,
    idle: s.idle.append(buffer),
    held: s.held.exclude(Set(buffer)),
    outcome: Cached(buffer),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:73-81
  pure def withDropped(s: State, buffer: int): State = {
    ...s,
    held: s.held.exclude(Set(buffer)),
    freed: s.freed.union(Set(buffer)),
    outcome: Dropped(buffer),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:69
  pure def hasRoom(s: State): bool = not(s.isShutdown) and s.idle.length() < s.limit

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:66-82
  pure def withReleased(s: State, buffer: int): State =
    if (hasRoom(s)) withCached(s, buffer) else withDropped(s, buffer)

  // fraktor-added: frees every idle buffer. The leases that are out stay valid.
  pure def withShutdown(s: State): State = {
    ...s,
    isShutdown: true,
    idle: List(),
    freed: s.freed.union(s.idle.indices().map(i => s.idle[i])),
    outcome: Emptied(s.idle.length()),
  }

  // fraktor-added: whether the bounds of the model leave room for one more lease.
  pure def mayAcquire(s: State): bool = s.held.size() < MAX_LEASES and s.allocated < MAX_BUFFERS

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:38-40
  action init: bool = {
    nondet limit = 0.to(MAX_LIMIT).oneOf()
    nondet allocates = Set(true, false).oneOf()
    state' = created(limit, allocates)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:41-42
  action acquire: bool = all { mayAcquire(state), state' = withAcquired(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:44-45
  action release: bool = {
    nondet buffer = BUFFERS.oneOf()
    all { state.held.contains(buffer), state' = withReleased(state, buffer) }
  }

  // fraktor-added: a lease that is dropped, as in an unwind, gives its buffer back like `release`.
  action dropLease: bool = {
    nondet buffer = BUFFERS.oneOf()
    all { state.held.contains(buffer), state' = withReleased(state, buffer) }
  }

  // fraktor-added: the owner of the pool ends it. A second call finds nothing to free.
  action shutdown: bool = state' = withShutdown(state)

  // fraktor-added: next-state relation of the model.
  action step: bool = any { acquire, release, dropLease, shutdown }

  // fraktor-added: the steps of a pool that ends only when the model has no more buffers for it.
  action leaseStep: bool = any { acquire, release, dropLease, all { not(mayAcquire(state)), shutdown } }

  // fraktor-added: negative control, a buffer is kept though the pool is full.
  action mutantCacheWhenFull: bool = {
    nondet buffer = BUFFERS.oneOf()
    all { state.held.contains(buffer), not(hasRoom(state)), not(state.isShutdown), state' = withCached(state, buffer) }
  }

  // fraktor-added: negative control, a buffer is kept though the pool has ended.
  action mutantCacheAfterShutdown: bool = {
    nondet buffer = BUFFERS.oneOf()
    all { state.held.contains(buffer), state.isShutdown, state.limit > 0, state' = withCached(state, buffer) }
  }

  // fraktor-added: negative control, an allocation that failed still counts as a lease.
  action mutantFailureKeepsLease: bool = all {
    mayAcquire(state),
    not(state.allocates),
    state' = { ...state, held: state.held.union(Set(state.allocated + 1)), outcome: AllocationRefused },
  }

  // fraktor-added: negative control, the buffer that has waited longest is given again first.
  action mutantReuseOldest: bool = all {
    mayAcquire(state),
    state.idle.length() == 2,
    state' = {
      ...state,
      idle: state.idle.slice(1, 2),
      held: state.held.union(Set(state.idle[0])),
      outcome: Reused(state.idle[0]),
    },
  }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepCacheWhenFull: bool = any { leaseStep, mutantCacheWhenFull }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepCacheAfterShutdown: bool = any { step, mutantCacheAfterShutdown }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepFailureKeepsLease: bool = any { step, mutantFailureKeepsLease }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepReuseOldest: bool = any { leaseStep, mutantReuseOldest }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:69
  val idleWithinLimit: bool = state.idle.length() <= state.limit

  // Every buffer is out, idle or freed, and in one of these places only.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:51-81
  val buffersAreConserved: bool = and {
    state.held.size() + state.idle.length() + state.freed.size() == state.allocated,
    state.held.intersect(state.freed) == Set(),
    state.idle.indices().forall(i => not(state.held.contains(state.idle[i])) and not(state.freed.contains(state.idle[i]))),
  }

  // fraktor-added: nothing stays in a pool that has ended.
  val shutdownKeepsNothing: bool = state.isShutdown implies state.idle.length() == 0

  // fraktor-added: every rule of the contract.
  val invariant: bool = and { idleWithinLimit, buffersAreConserved, shutdownKeepsNothing }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:51-72
  run lastReleasedIsReusedFirstTest = (state' = created(2, true))
    .then(acquire).then(acquire).expect(state.outcome == Allocated(2) and invariant)
    .then(state' = withReleased(state, 1)).then(state' = withReleased(state, 2))
    .expect(state.outcome == Cached(2) and invariant)
    .then(acquire).expect(state.outcome == Reused(2) and invariant)
    .then(acquire).expect(state.outcome == Reused(1) and state.allocated == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:69-81
  run fullPoolDropsTest = (state' = created(2, true))
    .then(3.reps(_ => acquire)).expect(state.held.size() == 3 and invariant)
    .then(state' = withReleased(state, 1)).then(state' = withReleased(state, 2))
    .then(state' = withReleased(state, 3))
    .expect(state.outcome == Dropped(3) and state.idle == [1, 2] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:69-81
  run zeroLimitNeverReusesTest = (state' = created(0, true))
    .then(acquire).then(release).expect(state.outcome == Dropped(1) and invariant)
    .then(acquire).expect(state.outcome == Allocated(2) and invariant)

  // fraktor-added: a refused allocation leaves no lease behind.
  run refusedAllocationTest = (state' = created(2, false))
    .then(acquire).expect(state.outcome == AllocationRefused and state.held == Set() and invariant)

  // fraktor-added: a lease outlives the end of its pool, and its buffer is freed then.
  run shutdownTest = (state' = created(2, true))
    .then(acquire).then(acquire).then(state' = withReleased(state, 2)).then(shutdown)
    .expect(state.outcome == Emptied(1) and state.held == Set(1) and invariant)
    .then(dropLease).expect(state.outcome == Dropped(1) and invariant)
    .then(shutdown).expect(state.outcome == Emptied(0) and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantCacheWhenFullTest = (state' = created(0, true))
    .then(acquire).then(mutantCacheWhenFull).expect(not(idleWithinLimit))

  // fraktor-added: the negative control breaks the invariant.
  run mutantCacheAfterShutdownTest = (state' = created(2, true))
    .then(acquire).then(shutdown).then(mutantCacheAfterShutdown).expect(not(shutdownKeepsNothing))

  // fraktor-added: the negative control breaks the invariant.
  run mutantFailureKeepsLeaseTest = (state' = created(2, false))
    .then(mutantFailureKeepsLease).expect(not(buffersAreConserved))

  // fraktor-added: the negative control keeps the invariant and gives another buffer than Pekko.
  run mutantReuseOldestTest = (state' = created(2, true))
    .then(acquire).then(acquire).then(state' = withReleased(state, 1)).then(state' = withReleased(state, 2))
    .then(mutantReuseOldest).expect(state.outcome == Reused(1) and invariant)
}
