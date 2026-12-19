// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room boundary specification of `ThreadPoolExecutorFactory`
// (`crates/fraktor-actor-adaptor-std/src/thread_pool/executor_factory.rs`),
// the factory that makes the thread pool of each dispatcher (#1212).
//
// Contract (Pekko v2.0.0 `ThreadPoolExecutorConfigurator` with
// `fixed-pool-size`, `reference.conf`, and the port
// `DispatcherExecutorFactory`):
//   - `new(n)` makes a factory of `n` threads, and `threads` reads `n` back.
//   - `default_blocking_io_dispatcher` makes a factory of 16 threads
//     (`default-blocking-io-dispatcher`, `fixed-pool-size = 16`).
//   - `create` makes a pool that runs `threads` tasks at once, and no more.
//   - `create_pinned` makes a pool of one thread, whatever the factory has.
//   - `create_with_settings` with a `fixed-pool-size` of `k` makes a pool of
//     `k` threads; with no executor setting it inherits `threads`.
//
// `capacity` is how many tasks of the last pool run at once: the replay
// starts one task more than the model expects and counts the ones that run
// before it lets them go.
//
// Rust-specific transitions:
//   (1) in-flight : tasks that block on a pool's threads while the replay
//       counts them.
//   (2) shutdown before completion : each pool is shut down with the tasks
//       of the count still queued behind the blocked ones.
//
// Broken modes (negative controls):
//   ThreadsOffByOne      : `new(n)` reads back `n + 1`
//   BlockingIoEight      : the blocking-io factory has 8 threads
//   CreateOneThread      : `create` makes a pool of one thread
//   PinnedKeepsThreads   : `create_pinned` keeps the factory's threads
//   SettingsIgnored      : `create_with_settings` ignores `fixed-pool-size`
//   EmptySettingsPinned  : `create_with_settings` with no setting makes one thread
module std_thread_pool_factory {
  type Mode =
    | Fixed
    | ThreadsOffByOne
    | BlockingIoEight
    | CreateOneThread
    | PinnedKeepsThreads
    | SettingsIgnored
    | EmptySettingsPinned

  type State = {
    mode: Mode,
    threads: int,
    pools: int,
    capacity: int,
    // Ghost: the factory's threads and the last pool's capacity under the
    // contract, whatever the mode.
    ownThreads: int,
    ownCapacity: int,
  }

  pure val SIZES = Set(1, 2, 3)

  var s: State

  action initWith(mode: Mode, n: int): bool =
    s' = {
      mode: mode,
      threads: if (mode == ThreadsOffByOne) n + 1 else n,
      pools: 0,
      capacity: 0,
      ownThreads: n,
      ownCapacity: 0,
    }

  action initBlockingIo(mode: Mode): bool =
    s' = {
      mode: mode,
      threads: if (mode == BlockingIoEight) 8 else 16,
      pools: 0,
      capacity: 0,
      ownThreads: 16,
      ownCapacity: 0,
    }

  action init = nondet n = SIZES.oneOf() any { initWith(Fixed, n), initBlockingIo(Fixed) }

  action made(capacity: int, own: int): bool = all {
    s.pools < 4,
    s' = { ...s, pools: s.pools + 1, capacity: capacity, ownCapacity: own },
  }

  action create = made(if (s.mode == CreateOneThread) 1 else s.threads, s.ownThreads)

  action createPinned = made(if (s.mode == PinnedKeepsThreads) s.threads else 1, 1)

  action createWithFixedSize(k: int): bool = made(if (s.mode == SettingsIgnored) s.threads else k, k)

  action createWithEmptySettings = made(if (s.mode == EmptySettingsPinned) 1 else s.threads, s.ownThreads)

  action idle = s' = s

  action step = nondet k = SIZES.oneOf() any {
    create,
    createPinned,
    createWithFixedSize(k),
    createWithEmptySettings,
    idle,
  }

  val threadsReadBack = s.threads == s.ownThreads
  val poolsHaveTheirSize = s.capacity == s.ownCapacity

  val invariant = threadsReadBack and poolsHaveTheirSize

  run aFactoryMakesPoolsOfItsThreadsTest =
    initWith(Fixed, 3)
      .then(create)
      .expect(s.capacity == 3 and invariant)
      .then(createWithEmptySettings)
      .expect(s.capacity == 3 and invariant)

  run aPinnedPoolHasOneThreadTest =
    initWith(Fixed, 3)
      .then(createPinned)
      .expect(s.capacity == 1 and invariant)
      .then(create)
      .expect(s.capacity == 3 and invariant)

  run aFixedPoolSizeSetsThePoolTest =
    initWith(Fixed, 1)
      .then(createWithFixedSize(2))
      .expect(s.capacity == 2 and invariant)
      .then(createWithFixedSize(3))
      .expect(s.capacity == 3 and invariant)

  run theBlockingIoFactoryHasSixteenThreadsTest =
    initBlockingIo(Fixed)
      .then(create)
      .expect(s.threads == 16 and s.capacity == 16 and invariant)
      .then(createPinned)
      .expect(s.capacity == 1 and invariant)

  // Negative controls: each broken run reaches a size the real factory does
  // not have.
  run threadsOffByOneViolatesInvariantTest =
    initWith(ThreadsOffByOne, 2)
      .expect(s.threads == 3 and not(invariant))

  run blockingIoEightViolatesInvariantTest =
    initBlockingIo(BlockingIoEight)
      .expect(s.threads == 8 and not(invariant))

  run createOneThreadViolatesInvariantTest =
    initWith(CreateOneThread, 3)
      .then(create)
      .expect(s.capacity == 1 and not(invariant))

  run pinnedKeepsThreadsViolatesInvariantTest =
    initWith(PinnedKeepsThreads, 3)
      .then(createPinned)
      .expect(s.capacity == 3 and not(invariant))

  run settingsIgnoredViolatesInvariantTest =
    initWith(SettingsIgnored, 1)
      .then(createWithFixedSize(3))
      .expect(s.capacity == 1 and not(invariant))

  run emptySettingsPinnedViolatesInvariantTest =
    initWith(EmptySettingsPinned, 2)
      .then(createWithEmptySettings)
      .expect(s.capacity == 1 and not(invariant))
}
