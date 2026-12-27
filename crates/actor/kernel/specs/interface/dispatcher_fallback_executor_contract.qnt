// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Lazy fallback executor allocation and own-settings precedence for config-only
// dispatchers and deployment `pool-dispatcher` sections (#1753, #1754, #88).
// The code is in crates/actor/kernel/src/kernel/executor/:
// `resolve_dispatcher_id_in`, `fallback_settings` and `ensure_fallback_pool` in
// dispatcher_mailbox.rs, `site_in` and `build_mailbox` in
// dispatcher_mailbox/plan.rs.
//
// In Pekko v2.0.0 (`Dispatchers.scala:157, 182-183, 218-232`), any configured
// dispatcher without an explicit `executor` merges its own config ahead of
// `defaultDispatcherConfig` (`appConfig.withFallback(defaultDispatcherConfig)`)
// and lazily gets its own `<system>-<dispatcher-id>` pool on first use. A
// deployment section with `pool_dispatcher_given = true` or `pool_dispatcher`
// settings also configures `pekko.actor.deployment.<path>.pool-dispatcher`.
//
// Deliberate differences: the slots have no original in Pekko. There every
// dispatcher keeps its own executor service and makes it on first use
// (`LazyExecutorServiceDelegate`, `Dispatcher.scala:52-63`). Here one pool
// holds the executors of all dispatchers of a system by number, and a mailbox
// keeps the number of its executor. The model gives the numbers in the order
// in which the executors are made. 0 stands for a dispatcher that has none
// yet.
//
// Before #1753, a config-only dispatcher (such as `myapp.balancing-dispatcher`)
// received no slot (`balancingSlot = 0`) and fell back to the manual queue.
// Before #1754, a deployment `pool-dispatcher` failed lookup (`lastLookupOk = false`).
// Before #88, config-only dispatchers and `pool-dispatcher` blindly inherited
// the default dispatcher's parallelism (2) and throughput (5) instead of
// applying their own settings first.
//
// CAUTION (2026-12-27, #2298): Pekko runs the default dispatcher on a pool of 8 to 64 threads without any
// setting (`reference.conf:388-400, 478-486`). `spawn_system` on a Tokio runtime with one worker gives it no
// executor unless the setup registers one: the driver runs its actors one at a time on Tokio's blocking threads,
// so that an actor that blocks does not stop the only worker. A dispatcher that would inherit the executor of the
// default one has none there either. This model is of a system whose default dispatcher has an executor
// (`defaultHasPool`). Recorded in docs/pekko-differences/2298-tokio-single-worker-spawn-system.yaml.
module dispatcher_fallback_executor {
  pure val DEFAULT_PARALLELISM = 2
  pure val DEFAULT_THROUGHPUT = 5
  pure val BALANCING_OWN_PARALLELISM = 4
  pure val BALANCING_OWN_THROUGHPUT = 17
  pure val POOL_DISP_OWN_PARALLELISM = 3
  pure val POOL_DISP_OWN_THROUGHPUT = 11

  var defaultHasPool: bool
  var balancingConfigured: bool
  var poolDispatcherGiven: bool
  var plainConfigured: bool
  var balancingSlot: int
  var poolDispSlot: int
  var plainSlot: int
  var nextSlot: int
  var lastLookupOk: bool
  var lastPoolSlot: int
  var lastParallelism: int
  var lastThroughput: int

  action init = all {
    defaultHasPool' = true,
    balancingConfigured' = true,
    poolDispatcherGiven' = true,
    plainConfigured' = true,
    balancingSlot' = 0,
    poolDispSlot' = 0,
    plainSlot' = 0,
    nextSlot' = 2,
    lastLookupOk' = true,
    lastPoolSlot' = 0,
    lastParallelism' = 0,
    lastThroughput' = 0,
  }

  // Spawning an actor on a config-only balancing dispatcher with its own
  // executor settings lazily allocates a dedicated pool slot using its own
  // parallelism (4) and throughput (17) ahead of defaults (#1753, #88).
  action spawnBalancing = all {
    balancingConfigured,
    nextSlot <= 5,
    defaultHasPool' = defaultHasPool,
    balancingConfigured' = balancingConfigured,
    poolDispatcherGiven' = poolDispatcherGiven,
    plainConfigured' = plainConfigured,
    poolDispSlot' = poolDispSlot,
    plainSlot' = plainSlot,
    lastLookupOk' = true,
    lastParallelism' = BALANCING_OWN_PARALLELISM,
    lastThroughput' = BALANCING_OWN_THROUGHPUT,
    if (balancingSlot == 0 and defaultHasPool) all {
      balancingSlot' = nextSlot,
      nextSlot' = nextSlot + 1,
      lastPoolSlot' = nextSlot,
    } else all {
      balancingSlot' = balancingSlot,
      nextSlot' = nextSlot,
      lastPoolSlot' = balancingSlot,
    },
  }

  // Spawning a routee on a deployment `pool-dispatcher` resolves it from the
  // deployment section and lazily allocates a dedicated pool slot using its
  // own parallelism (3) and throughput (11) ahead of defaults (#1754, #88).
  action spawnPoolDispatcher = all {
    poolDispatcherGiven,
    nextSlot <= 5,
    defaultHasPool' = defaultHasPool,
    balancingConfigured' = balancingConfigured,
    poolDispatcherGiven' = poolDispatcherGiven,
    plainConfigured' = plainConfigured,
    balancingSlot' = balancingSlot,
    plainSlot' = plainSlot,
    lastLookupOk' = true,
    lastParallelism' = POOL_DISP_OWN_PARALLELISM,
    lastThroughput' = POOL_DISP_OWN_THROUGHPUT,
    if (poolDispSlot == 0 and defaultHasPool) all {
      poolDispSlot' = nextSlot,
      nextSlot' = nextSlot + 1,
      lastPoolSlot' = nextSlot,
    } else all {
      poolDispSlot' = poolDispSlot,
      nextSlot' = nextSlot,
      lastPoolSlot' = poolDispSlot,
    },
  }

  // Spawning an actor on a config-only dispatcher with no custom executor
  // settings continues inheriting the default dispatcher's parallelism (2)
  // and throughput (5) (#88).
  action spawnPlainConfig = all {
    plainConfigured,
    nextSlot <= 5,
    defaultHasPool' = defaultHasPool,
    balancingConfigured' = balancingConfigured,
    poolDispatcherGiven' = poolDispatcherGiven,
    plainConfigured' = plainConfigured,
    balancingSlot' = balancingSlot,
    poolDispSlot' = poolDispSlot,
    lastLookupOk' = true,
    lastParallelism' = DEFAULT_PARALLELISM,
    lastThroughput' = DEFAULT_THROUGHPUT,
    if (plainSlot == 0 and defaultHasPool) all {
      plainSlot' = nextSlot,
      nextSlot' = nextSlot + 1,
      lastPoolSlot' = nextSlot,
    } else all {
      plainSlot' = plainSlot,
      nextSlot' = nextSlot,
      lastPoolSlot' = plainSlot,
    },
  }

  // Negative control: looking up a `pool-dispatcher` whose deployment section
  // does not set `pool_dispatcher_given` or `pool_dispatcher` is refused.
  action lookupUnconfiguredPoolDispatcher = all {
    defaultHasPool' = defaultHasPool,
    balancingConfigured' = balancingConfigured,
    poolDispatcherGiven' = poolDispatcherGiven,
    plainConfigured' = plainConfigured,
    balancingSlot' = balancingSlot,
    poolDispSlot' = poolDispSlot,
    plainSlot' = plainSlot,
    nextSlot' = nextSlot,
    lastLookupOk' = false,
    lastPoolSlot' = 0,
    lastParallelism' = 0,
    lastThroughput' = 0,
  }

  action idle = all {
    defaultHasPool' = defaultHasPool,
    balancingConfigured' = balancingConfigured,
    poolDispatcherGiven' = poolDispatcherGiven,
    plainConfigured' = plainConfigured,
    balancingSlot' = balancingSlot,
    poolDispSlot' = poolDispSlot,
    plainSlot' = plainSlot,
    nextSlot' = nextSlot,
    lastLookupOk' = lastLookupOk,
    lastPoolSlot' = lastPoolSlot,
    lastParallelism' = lastParallelism,
    lastThroughput' = lastThroughput,
  }

  action step = any {
    spawnBalancing,
    spawnPoolDispatcher,
    spawnPlainConfig,
    lookupUnconfiguredPoolDispatcher,
    idle,
  }

  val invariant = all {
    balancingSlot >= 0,
    poolDispSlot >= 0,
    plainSlot >= 0,
    balancingSlot > 0 implies balancingSlot < nextSlot,
    poolDispSlot > 0 implies poolDispSlot < nextSlot,
    plainSlot > 0 implies plainSlot < nextSlot,
    (balancingSlot > 0 and poolDispSlot > 0) implies balancingSlot != poolDispSlot,
    (balancingSlot > 0 and plainSlot > 0) implies balancingSlot != plainSlot,
    (poolDispSlot > 0 and plainSlot > 0) implies poolDispSlot != plainSlot,
    (balancingSlot > 0 or poolDispSlot > 0 or plainSlot > 0) implies defaultHasPool,
    (lastLookupOk and lastPoolSlot > 0) implies (lastParallelism > 0 and lastThroughput > 0),
  }

  run balancingInheritsDefaultExecutorTest = init
    .then(spawnBalancing)
    .then(spawnBalancing)
    .expect(
      balancingSlot == 2 and lastPoolSlot == 2 and lastLookupOk
      and lastParallelism == 4 and lastThroughput == 17 and nextSlot == 3 and invariant
    )

  run poolDispatcherResolvesAndInheritsTest = init
    .then(spawnPoolDispatcher)
    .then(spawnPoolDispatcher)
    .then(lookupUnconfiguredPoolDispatcher)
    .expect(
      poolDispSlot == 2 and not(lastLookupOk) and lastPoolSlot == 0
      and lastParallelism == 0 and lastThroughput == 0 and nextSlot == 3 and invariant
    )

  run plainConfigInheritsDefaultsTest = init
    .then(spawnPlainConfig)
    .then(spawnPlainConfig)
    .expect(
      plainSlot == 2 and lastPoolSlot == 2 and lastLookupOk
      and lastParallelism == 2 and lastThroughput == 5 and nextSlot == 3 and invariant
    )
}
