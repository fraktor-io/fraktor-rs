// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The thread pools that `ThreadPoolExecutorFactory`
// (`crates/actor/adaptor-std/src/thread_pool/thread_pool_executor_factory.rs`)
// makes for a dispatcher, and those that `ForkJoinExecutorFactory`
// (`fork_join_executor_factory.rs`) makes when the settings name the
// `thread-pool-executor`. Both compute them in `ThreadPoolConfig::with_settings`
// (#1212, #2399).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko, and
// actor/src/main/resources/reference.conf:
//   - dispatch/Dispatchers.scala:218-232 lets the section of a dispatcher fall back
//     to the section of the default dispatcher, key by key.
//   - dispatch/AbstractDispatcher.scala:410-448 reads the section of the executor that
//     a dispatcher names, and of no other one.
//   - dispatch/AbstractDispatcher.scala:558-594 reads `thread-pool-executor`: the
//     keep-alive time in whole milliseconds and whether the core times out
//     (564-565), and the size (582-593). 513-549 makes the pool.
//   - dispatch/ThreadPoolBuilder.scala:51-52 computes a size from its bounds.
//   - dispatch/Dispatcher.scala:52-54 makes the pool when it is first used, so a
//     setting that the pool refuses stops nothing before that.
//   - dispatch/PinnedDispatcher.scala:39-41 makes the pool of one thread.
//   - reference.conf:535-581 has the keys, and 655-676 the size of
//     `default-blocking-io-dispatcher`.
//
// The pool of the published `pekko-actor` 2.0.0 answers what its sources leave to
// the platform: it refuses a size of 0, and a core that times out after a time of
// 0, when it is made. A core of 0 with a larger maximum runs its tasks on one thread.
//
// No counterpart in Pekko: the configuration of a factory. It stands for the section
// of the default dispatcher whose executor the factory makes, so it has the defaults
// of `reference.conf` until a program gives it another one.
//
// The model gives `core-pool-size-min` and `core-pool-size-max` the same number, and
// `parallelism-min` and `parallelism-max` too, so that the number of processors of the
// machine does not matter.
//
// Not yet as in Pekko (#2399, recorded in `docs/pekko-differences/`): a pinned
// dispatcher keeps its thread whatever its settings say.
//
// `max-pool-size-*`, `task-queue-size`, `task-queue-type`, scaling
// `reference.conf` defaults (8, 3.0, 64) when `core-pool-size-*` is set without
// `max-pool-size-*`, and rejecting `maximumPoolSize <= 0` are implemented in
// `#2399` (`AbstractDispatcher.scala:527-537,567-593`,
// `ThreadPoolBuilder.scala:175-185`) and checked by `effectiveMaxPoolSize` below.
//
// One step reaches every state, so `quint verify` needs one step only. `mode`,
// `factory` and `threads` keep the values of the start, and each action writes all
// the other fields without reading them. An action that keeps one of those fields
// needs more steps in `quint-verify/std_thread_pool_factory_contract.json`.
//
// Rust-specific transitions:
//   (1) unwinding : a refused setting unwinds out of the factory, and the next
//       pool is made as if nothing had happened.
//   (2) in-flight : the replay counts tasks that block on a pool's threads.
//   (3) `Drop` : the replay drops each pool while its idle threads sleep.
module std_thread_pool_factory {
  // The broken modes are the negative controls.
  type Mode =
    | Fixed
    | ThreadsOffByOne    // `new(n)` reads back `n + 1`
    | BlockingIoEight    // the blocking-io factory has 8 threads
    | CreateOneThread    // `create` makes a pool of one thread
    | PinnedKeepsThreads // `create_pinned` keeps the factory's threads
    | PinnedThreadEnds   // the thread of `create_pinned` times out
    | SettingsIgnored    // `create_with_settings` makes the factory's own pool
    | SizeNotInherited   // settings without a size make a pool of one thread
    | FallbackGoesFirst  // the section of the default dispatcher hides the own one
    | OffIsUnset         // an own `off` leaves the fixed size of the fallback
    | BoundsGoFirst      // the bounds of the core hide a fixed size
    | ZeroIsOff          // a fixed size of 0 counts as `off`
    | ZeroMaxPoolTaken   // a maximum pool size of 0 is accepted
    | ZeroTimeTaken      // a core may time out after a time of 0
    | MicrosKept         // a time below a millisecond is not 0
    | TimeIgnored        // the pool keeps the factory's keep-alive time
    | CoreTimeoutIgnored // the pool keeps the factory's core timeout
    | OtherKeysRead      // the keys count although the settings name another executor
    | NameIgnored        // settings that name another executor leave the factory's life

  // The value of a key, or that a section does not have it. A time is in
  // microseconds.
  type Value = Unset | Off | On | At(int)
  type Section = { fixed: Value, core: Value, maxPool: Value, keepAlive: Value, coreTimeout: Value }

  type Config = { core: int, maxPool: int, keepAlive: int, coreTimeout: bool }
  // The constructor of a `ThreadPoolExecutorFactory`: `new`, `with_config`, or
  // `default_blocking_io_dispatcher`.
  type Origin = New | WithConfig | BlockingIo
  // Who gets the settings: a `ThreadPoolExecutorFactory`, with settings that name no
  // executor, the `thread-pool-executor`, or the `fork-join-executor`, or a
  // `ForkJoinExecutorFactory`, with settings that name the `thread-pool-executor`.
  type Maker = Unnamed | Named | NamedOther | ForkJoin

  // The last pool: how many tasks it runs at once, and whether its idle threads
  // end while the replay watches.
  type Made = { refused: bool, capacity: int, threadsEnd: bool }

  type State = {
    mode: Mode, factory: Config, threads: int, made: Made,
    // Ghosts: what the last pool was asked for.
    pinned: bool, base: Config, own: Section, fallback: Section,
  }

  // The replay sees a thread end after `SHORT`, and never waits as long as `MINUTE`.
  pure val SHORT = 1000
  pure val MINUTE = 60000000
  // The size that the settings of a `fork-join-executor` ask for. Its threads stay
  // for a minute (`dispatch/ForkJoinPoolConstants.scala:22`), whatever the factory says.
  pure val PARALLELISM = 2
  pure val NOTHING: Section = { fixed: Unset, core: Unset, maxPool: Unset, keepAlive: Unset, coreTimeout: Unset }

  pure def first(own: Value, fallback: Value): Value = if (own == Unset) fallback else own
  pure def numberIn(value: Value, otherwise: int): int = match value {
    | At(n) => n
    | _ => otherwise
  }
  pure def capacityOf(core: int): int = if (core == 0) 1 else core
  pure def effectiveMaxPoolSize(core: int, maxPool: int): int =
    if (maxPool > core) maxPool else core
  pure def refusesZeroMaxPool(core: int, maxPool: int): bool =
    effectiveMaxPoolSize(core, maxPool) <= 0

  // ---- What the factories do

  pure def over(own: Section, fallback: Section): Section = {
    fixed: first(own.fixed, fallback.fixed),
    core: first(own.core, fallback.core),
    maxPool: first(own.maxPool, fallback.maxPool),
    keepAlive: first(own.keepAlive, fallback.keepAlive),
    coreTimeout: first(own.coreTimeout, fallback.coreTimeout),
  }

  // `ExecutorSettings::with_fallback`
  pure def merged(mode: Mode, own: Section, fallback: Section): Section =
    if (mode == FallbackGoesFirst) over(fallback, own)
    else if (mode == OffIsUnset and own.fixed == Off) over({ ...own, fixed: Unset }, fallback)
    else over(own, fallback)

  // `ThreadPoolConfig::check`, and the pool
  pure def poolOf(mode: Mode, config: Config): Made =
    if (refusesZeroMaxPool(config.core, config.maxPool) and mode != ZeroMaxPoolTaken)
      { refused: true, capacity: 0, threadsEnd: false }
    else if (config.coreTimeout and config.keepAlive == 0 and mode != ZeroTimeTaken)
      { refused: true, capacity: 0, threadsEnd: false }
    else {
      refused: false, capacity: capacityOf(config.core),
      threadsEnd: (config.coreTimeout or config.core == 0) and config.keepAlive <= SHORT,
    }

  // `ExecutorSettings::resolve_core_pool_size`
  pure def coreOf(mode: Mode, base: Config, section: Section): int =
    if (mode == SizeNotInherited and section.fixed == Unset and section.core == Unset) 1
    else if (mode == BoundsGoFirst) numberIn(section.core, numberIn(section.fixed, base.core))
    else if (section.fixed == At(0)) numberIn(section.core, base.core)
    else numberIn(section.fixed, numberIn(section.core, base.core))

  // `ExecutorSettings::resolve_max_pool_size`
  pure def maxPoolOf(base: Config, section: Section, core: int): int =
    if (numberIn(section.fixed, -1) > 0) effectiveMaxPoolSize(core, numberIn(section.fixed, 0))
    else if (section.maxPool != Unset) effectiveMaxPoolSize(core, numberIn(section.maxPool, 0))
    else if (section.core != Unset or section.fixed == Off) effectiveMaxPoolSize(core, 8)
    else effectiveMaxPoolSize(core, base.maxPool)

  // `ThreadPoolConfig::with_settings`
  pure def withSettings(mode: Mode, base: Config, section: Section): Config = {
    val core = coreOf(mode, base, section)
    {
      core: core,
      maxPool: maxPoolOf(base, section, core),
      keepAlive:
        if (mode == TimeIgnored) base.keepAlive
        else if (mode == MicrosKept) numberIn(section.keepAlive, base.keepAlive)
        else numberIn(section.keepAlive, base.keepAlive) / 1000 * 1000,
      coreTimeout:
        if (mode == CoreTimeoutIgnored or section.coreTimeout == Unset) base.coreTimeout else section.coreTimeout == On,
    }
  }

  pure def makeWith(mode: Mode, base: Config, section: Section): Made =
    if (mode == SettingsIgnored) poolOf(mode, base)
    else if (section.fixed == At(0) and mode != ZeroIsOff) { refused: true, capacity: 0, threadsEnd: false }
    else poolOf(mode, withSettings(mode, base, section))

  // ---- Actions

  var s: State

  // `ThreadPoolConfig::new`
  pure def defaults(core: int): Config = { core: core, maxPool: capacityOf(core), keepAlive: MINUTE, coreTimeout: true }

  action startWith(mode: Mode, origin: Origin, config: Config): bool = {
    val factory = match origin {
      | New => defaults(config.core)
      | WithConfig => config
      | BlockingIo => defaults(if (mode == BlockingIoEight) 8 else 16)
    }
    val threads = capacityOf(factory.core)
    s' = {
      mode: mode, factory: factory, threads: if (mode == ThreadsOffByOne) threads + 1 else threads,
      made: { refused: false, capacity: 0, threadsEnd: false },
      pinned: false, base: if (origin == BlockingIo) defaults(16) else factory, own: NOTHING, fallback: NOTHING,
    }
  }

  action start(mode: Mode): bool = {
    nondet origin = Set(New, WithConfig, BlockingIo).oneOf()
    nondet core = Set(0, 1, 3).oneOf()
    nondet maxPool = Set(0, 1, 3).oneOf()
    nondet keepAlive = Set(0, SHORT, MINUTE).oneOf()
    nondet coreTimeout = Set(true, false).oneOf()
    all {
      // `new` takes no 0.
      origin == New implies core > 0,
      startWith(mode, origin, { core: core, maxPool: maxPool, keepAlive: keepAlive, coreTimeout: coreTimeout }),
    }
  }
  action init = start(Fixed)
  action initBroken = {
    nondet mode = Set(
      ThreadsOffByOne, BlockingIoEight, CreateOneThread, PinnedKeepsThreads, PinnedThreadEnds, SettingsIgnored,
      SizeNotInherited, FallbackGoesFirst, OffIsUnset, BoundsGoFirst, ZeroIsOff, ZeroMaxPoolTaken, ZeroTimeTaken,
      MicrosKept, TimeIgnored, CoreTimeoutIgnored, OtherKeysRead, NameIgnored,
    ).oneOf()
    start(mode)
  }

  // What the factory was asked for, which only `BlockingIoEight` gets wrong.
  val wanted: Config = if (s.mode == BlockingIoEight) defaults(16) else s.factory

  action create = {
    val config = if (s.mode == CreateOneThread) { ...s.factory, core: 1 } else s.factory
    s' = { ...s, made: poolOf(s.mode, config), pinned: false, base: wanted, own: NOTHING, fallback: NOTHING }
  }

  action createPinned = s' = {
    ...s,
    made: {
      refused: false, capacity: if (s.mode == PinnedKeepsThreads) capacityOf(s.factory.core) else 1,
      threadsEnd: s.mode == PinnedThreadEnds,
    },
    pinned: true, base: wanted, own: NOTHING, fallback: NOTHING,
  }

  // The configuration that a maker lays the settings over. The name in the settings
  // chooses the executor (`AbstractDispatcher.scala:410-448`), so the factory has no
  // part in another one.
  pure def baseOf(mode: Mode, maker: Maker, factory: Config): Config = match maker {
    | ForkJoin => defaults(3)
    | NamedOther =>
      if (mode == NameIgnored)
        { ...factory, core: PARALLELISM, maxPool: effectiveMaxPoolSize(PARALLELISM, factory.maxPool) }
      else defaults(PARALLELISM)
    | _ => factory
  }

  action createWith(maker: Maker, ownKeys: Section, fallbackKeys: Section): bool = {
    val section = over(ownKeys, fallbackKeys)
    // The keys of a thread pool that count.
    val own = if (maker == NamedOther) NOTHING else ownKeys
    val fallback = if (maker == NamedOther) NOTHING else fallbackKeys
    val read = if (s.mode == OtherKeysRead) section else merged(s.mode, own, fallback)
    all {
      // The size of a named thread pool without a size, or without bounds, comes from
      // the number of processors.
      maker == Unnamed or numberIn(section.fixed, -1) >= 0 or section.core != Unset,
      section.fixed == Off implies section.core != Unset,
      s' = {
        ...s, made: makeWith(s.mode, baseOf(s.mode, maker, s.factory), read),
        pinned: false, base: baseOf(Fixed, maker, wanted), own: own, fallback: fallback,
      },
    }
  }

  action createWithSettings = {
    nondet maker = Set(Unnamed, Named, NamedOther, ForkJoin).oneOf()
    nondet ownFixed = Set(Unset, Off, At(0), At(2)).oneOf()
    nondet ownCore = Set(Unset, At(0), At(1)).oneOf()
    nondet ownMaxPool = Set(Unset, At(0), At(2)).oneOf()
    nondet ownKeepAlive = Set(Unset, At(0), At(300), At(SHORT), At(MINUTE)).oneOf()
    nondet ownCoreTimeout = Set(Unset, Off, On).oneOf()
    nondet fallbackFixed = Set(Unset, Off, At(4)).oneOf()
    nondet fallbackCore = Set(Unset, At(2)).oneOf()
    nondet fallbackMaxPool = Set(Unset, At(0), At(2)).oneOf()
    nondet fallbackKeepAlive = Set(Unset, At(SHORT), At(MINUTE)).oneOf()
    nondet fallbackCoreTimeout = Set(Unset, Off, On).oneOf()
    createWith(
      maker,
      { fixed: ownFixed, core: ownCore, maxPool: ownMaxPool, keepAlive: ownKeepAlive, coreTimeout: ownCoreTimeout },
      {
        fixed: fallbackFixed, core: fallbackCore, maxPool: fallbackMaxPool,
        keepAlive: fallbackKeepAlive, coreTimeout: fallbackCoreTimeout,
      }
    )
  }

  // Settings that leave the size to the factory.
  action createWithLife = {
    nondet ownKeepAlive = Set(Unset, At(0), At(300), At(SHORT), At(MINUTE)).oneOf()
    nondet ownCoreTimeout = Set(Unset, Off, On).oneOf()
    createWith(Unnamed, { ...NOTHING, keepAlive: ownKeepAlive, coreTimeout: ownCoreTimeout }, NOTHING)
  }

  action step = any { create, createPinned, createWithLife, createWithSettings }

  // ---- Invariants

  // What the last call asked for. The own section goes first in every mode.
  val askedSection = over(s.own, s.fallback)
  val askedSize = askedSection.fixed
  val askedCore = numberIn(askedSection.core, s.base.core)
  val askedMax = maxPoolOf(s.base, askedSection, askedCore)
  val askedTime = numberIn(askedSection.keepAlive, s.base.keepAlive)
  val askedTimeout = askedSection.coreTimeout
  val coreTimesOut = askedTimeout == On or (askedTimeout == Unset and s.base.coreTimeout)
  val zeroMaxPool = refusesZeroMaxPool(askedCore, askedMax)
  // The last call made a pool that is not pinned.
  val hasPool = not(s.pinned) and s.made.capacity > 0

  val threadsReadBack = s.threads == capacityOf(wanted.core)
  // The pinned pool has one thread, which stays.
  val pinnedKeepsOneThread = s.pinned implies s.made == { refused: false, capacity: 1, threadsEnd: false }
  // A fixed size is the size of the pool.
  val fixedSizeCounts = hasPool and numberIn(askedSize, 0) > 0 implies askedSize == At(s.made.capacity)
  // Without one, the bounds of the core count, or else the size of the factory.
  val boundsCountNext = hasPool and numberIn(askedSize, -1) < 0 implies s.made.capacity == capacityOf(askedCore)
  // A fixed size of 0 is refused, a maximum pool size of 0 is refused, and a
  // core that times out after less than a millisecond. Nothing else is.
  val refusedReason = askedSize == At(0) or zeroMaxPool or (coreTimesOut and askedTime < 1000)
  val refusedForAReason =
    if (hasPool) not(refusedReason)
    else s.made.refused implies refusedReason
  // An idle thread ends when its time is over, unless it is one of a core that stays.
  val idleThreadsEndInTime = hasPool implies s.made.threadsEnd == (
    askedTime <= SHORT and (coreTimesOut or (askedCore == 0 and numberIn(askedSize, 0) == 0))
  )

  val invariant = and {
    threadsReadBack, pinnedKeepsOneThread, fixedSizeCounts, boundsCountNext, refusedForAReason, idleThreadsEndInTime,
  }

  // ---- Runs

  pure def pool(capacity: int, threadsEnd: bool): Made =
    { refused: false, capacity: capacity, threadsEnd: threadsEnd }
  action byNumber(mode: Mode, core: int): bool = startWith(mode, New, defaults(core))
  action configured(mode: Mode, core: int, keepAlive: int, coreTimeout: bool): bool =
    startWith(mode, WithConfig, { core: core, maxPool: capacityOf(core), keepAlive: keepAlive, coreTimeout: coreTimeout })
  action configuredMax(mode: Mode, core: int, maxPool: int, keepAlive: int, coreTimeout: bool): bool =
    startWith(mode, WithConfig, { core: core, maxPool: maxPool, keepAlive: keepAlive, coreTimeout: coreTimeout })

  run aFactoryMakesPoolsAsItIsConfiguredTest =
    byNumber(Fixed, 3).then(create).expect(s.made == pool(3, false) and invariant)
      .then(createWith(Unnamed, NOTHING, NOTHING)).expect(s.made == pool(3, false) and invariant)
      .then(configured(Fixed, 2, SHORT, true)).then(create).expect(s.made == pool(2, true) and invariant)

  run aPinnedPoolKeepsItsOneThreadTest =
    configured(Fixed, 3, SHORT, true).then(createPinned).expect(s.made == pool(1, false) and invariant)

  run theBlockingIoFactoryHasSixteenThreadsTest =
    startWith(Fixed, BlockingIo, defaults(1)).then(create)
      .expect(s.threads == 16 and s.made == pool(16, false) and invariant)

  run aFixedSizeSetsThePoolTest =
    byNumber(Fixed, 1)
      .then(createWith(Unnamed, { ...NOTHING, fixed: At(2), core: At(3) }, { ...NOTHING, fixed: At(4) }))
      .expect(s.made == pool(2, false) and invariant)
      .then(createWith(ForkJoin, NOTHING, { ...NOTHING, fixed: At(4) })).expect(s.made == pool(4, false) and invariant)

  // `off` of the own section goes back to the bounds of the core.
  run offReadsTheBoundsTest =
    byNumber(Fixed, 1).then(createWith(Named, { ...NOTHING, fixed: Off }, { ...NOTHING, fixed: At(4), core: At(2) }))
      .expect(s.made == pool(2, false) and invariant)

  // A key about the life of the threads leaves the size to the factory.
  run lifeKeysLeaveTheSizeTest =
    byNumber(Fixed, 3).then(createWith(Unnamed, { ...NOTHING, keepAlive: At(SHORT) }, NOTHING))
      .expect(s.made == pool(3, true) and invariant)
      .then(createWith(Unnamed, { ...NOTHING, coreTimeout: Off }, { ...NOTHING, keepAlive: At(0) }))
      .expect(s.made == pool(3, false) and invariant)

  // A core of 0 runs its tasks on a thread above the core, which always ends.
  run aCoreOfZeroHasOneThreadTest =
    byNumber(Fixed, 3)
      .then(createWith(Named, { ...NOTHING, core: At(0), keepAlive: At(0), coreTimeout: Off }, NOTHING))
      .expect(s.made == pool(1, true) and invariant)

  // The settings of another executor give the size, and nothing here the life.
  run anotherExecutorReadsNoKeyOfAThreadPoolTest =
    configured(Fixed, 3, SHORT, true)
      .then(createWith(NamedOther, { ...NOTHING, fixed: At(0), core: At(1), keepAlive: At(0), coreTimeout: Off }, NOTHING))
      .expect(s.made == pool(PARALLELISM, false) and invariant)

  run aSizeOfZeroIsRefusedTest =
    byNumber(Fixed, 3).then(createWith(Named, { ...NOTHING, fixed: At(0), core: At(1) }, NOTHING))
      .expect(s.made.refused and invariant)
      .then(create).expect(s.made == pool(3, false) and invariant)

  run aCoreThatTimesOutNeedsATimeTest =
    configured(Fixed, 3, 0, true).then(create).expect(s.made.refused and invariant)
      .then(byNumber(Fixed, 3))
      .then(createWith(Unnamed, { ...NOTHING, keepAlive: At(300) }, NOTHING)).expect(s.made.refused and invariant)

  run zeroMaxPoolSizeIsRefusedTest =
    configuredMax(Fixed, 0, 0, MINUTE, false).then(create).expect(s.made.refused and invariant)
      .then(configuredMax(Fixed, 0, 2, MINUTE, false)).then(create).expect(s.made == pool(1, false) and invariant)
      .then(byNumber(Fixed, 3))
      .then(createWith(Named, { ...NOTHING, core: At(0), maxPool: At(0) }, NOTHING))
      .expect(s.made.refused and invariant)
      .then(createWith(Named, { ...NOTHING, core: At(0), maxPool: At(2) }, NOTHING))
      .expect(s.made == pool(1, false) and invariant)

  // Negative controls

  run threadsOffByOneViolatesTest = byNumber(ThreadsOffByOne, 2).expect(s.threads == 3 and not(threadsReadBack))
  run blockingIoEightViolatesTest =
    startWith(BlockingIoEight, BlockingIo, defaults(1)).expect(s.threads == 8 and not(threadsReadBack))
      .then(create).expect(s.made.capacity == 8 and not(boundsCountNext))
  run createOneThreadViolatesTest =
    byNumber(CreateOneThread, 3).then(create).expect(s.made == pool(1, false) and not(boundsCountNext))
  run pinnedKeepsThreadsViolatesTest =
    byNumber(PinnedKeepsThreads, 3).then(createPinned)
      .expect(s.made == pool(3, false) and not(pinnedKeepsOneThread))
  run pinnedThreadEndsViolatesTest =
    byNumber(PinnedThreadEnds, 3).then(createPinned).expect(s.made == pool(1, true) and not(pinnedKeepsOneThread))
  run settingsIgnoredViolatesTest =
    byNumber(SettingsIgnored, 1).then(createWith(Named, { ...NOTHING, fixed: At(2) }, NOTHING))
      .expect(s.made == pool(1, false) and not(fixedSizeCounts))
  run sizeNotInheritedViolatesTest =
    byNumber(SizeNotInherited, 3).then(createWith(Unnamed, { ...NOTHING, keepAlive: At(SHORT) }, NOTHING))
      .expect(s.made == pool(1, true) and not(boundsCountNext))
  run fallbackGoesFirstViolatesTest =
    byNumber(FallbackGoesFirst, 1)
      .then(createWith(Named, { ...NOTHING, fixed: At(2) }, { ...NOTHING, fixed: At(4) }))
      .expect(s.made == pool(4, false) and not(fixedSizeCounts))
  run offIsUnsetViolatesTest =
    byNumber(OffIsUnset, 1)
      .then(createWith(Named, { ...NOTHING, fixed: Off }, { ...NOTHING, fixed: At(4), core: At(2) }))
      .expect(s.made == pool(4, false) and not(boundsCountNext))
  run boundsGoFirstViolatesTest =
    byNumber(BoundsGoFirst, 3).then(createWith(Named, { ...NOTHING, fixed: At(2), core: At(1) }, NOTHING))
      .expect(s.made == pool(1, false) and not(fixedSizeCounts))
  run zeroIsOffViolatesTest =
    byNumber(ZeroIsOff, 3).then(createWith(Named, { ...NOTHING, fixed: At(0), core: At(1) }, NOTHING))
      .expect(s.made == pool(1, false) and not(refusedForAReason))
  run zeroMaxPoolTakenViolatesTest =
    configuredMax(ZeroMaxPoolTaken, 0, 0, MINUTE, false).then(create)
      .expect(s.made == pool(1, false) and not(refusedForAReason))
  run zeroTimeTakenViolatesTest =
    configured(ZeroTimeTaken, 3, 0, true).then(create)
      .expect(s.made == pool(3, true) and not(refusedForAReason))
  run microsKeptViolatesTest =
    byNumber(MicrosKept, 3).then(createWith(Unnamed, { ...NOTHING, keepAlive: At(300) }, NOTHING))
      .expect(s.made == pool(3, true) and not(refusedForAReason))
  run timeIgnoredViolatesTest =
    byNumber(TimeIgnored, 3).then(createWith(Unnamed, { ...NOTHING, keepAlive: At(SHORT) }, NOTHING))
      .expect(s.made == pool(3, false) and not(idleThreadsEndInTime))
  run coreTimeoutIgnoredViolatesTest =
    configured(CoreTimeoutIgnored, 3, SHORT, true)
      .then(createWith(Unnamed, { ...NOTHING, coreTimeout: Off }, NOTHING))
      .expect(s.made == pool(3, true) and not(idleThreadsEndInTime))
  run otherKeysReadViolatesTest =
    byNumber(OtherKeysRead, 3).then(createWith(NamedOther, { ...NOTHING, core: At(1), keepAlive: At(0) }, NOTHING))
      .expect(s.made.refused and not(refusedForAReason))
      .then(createWith(NamedOther, { ...NOTHING, core: At(1), keepAlive: At(SHORT) }, NOTHING))
      .expect(s.made == pool(1, true) and not(boundsCountNext) and not(idleThreadsEndInTime))
  run nameIgnoredViolatesTest =
    configured(NameIgnored, 3, SHORT, true).then(createWith(NamedOther, { ...NOTHING, core: At(1) }, NOTHING))
      .expect(s.made == pool(PARALLELISM, true) and not(idleThreadsEndInTime))
}
