// -*- mode: Bluespec; -*-
// spec-kind: interface
//
// Specification of Pekko v2.0.0 default-dispatcher `PinnedDispatcher` support
// (Issue #1566).
//
// Pekko v2.0.0 references:
// - `Dispatchers.scala:270` (`PinnedDispatcherConfigurator` accepts any id,
//   including `pekko.actor.default-dispatcher`)
// - `Dispatchers.scala:139` (`defaultGlobalDispatcher`)
// - `Dispatchers.scala:364-386` (`PinnedDispatcherConfigurator.dispatcher()`
//   creates a dedicated pinned dispatcher per actor)
//
// Rust abnormal transitions modeled:
// 1. In-flight actor execution (`inFlightActor`) while another actor spawns/stops.
// 2. Build failure / Drop rollback (`failBuildAndRollback`) releasing the allocated
//    pinned slot from `allocatedSlots` without leaving unowned slots behind.
// 3. Re-entrant actor spawn from an in-flight callback (`reenterSpawnActor2`).

module default_pinned_dispatcher {

  pure val THROUGHPUT_DEFAULT: int = 5
  pure val THROUGHPUT_PINNED: int = 999

  type PinnedDefaultState = {
    defaultMode: str,
    kindOfDefault: str,
    bootstrapPresent: bool,
    bootstrapActive: bool,
    defaultThroughput: int,
    guardianSlot: int,
    deadLetterSlot: int,
    actor1Slot: int,
    actor2Slot: int,
    nextSlot: int,
    allocatedSlots: Set[int],
    inFlightActor: int,
    rollbackCount: int,
    reentryCount: int,
    balancingKind: str,
    unregisteredCustomKind: str,
    reregisteredPlacement: str,
    lastAction: str
  }

  pure def isPinnedMode(mode: str): bool =
    mode == "Pinned" or mode == "AliasedPinned"

  pure def ownedSlots(s: PinnedDefaultState): Set[int] =
    (if (s.guardianSlot > 0) Set(s.guardianSlot) else Set())
      .union(if (s.deadLetterSlot > 0) Set(s.deadLetterSlot) else Set())
      .union(if (s.actor1Slot > 0) Set(s.actor1Slot) else Set())
      .union(if (s.actor2Slot > 0) Set(s.actor2Slot) else Set())

  // Pure policy operators (translated 1:1 to `tools/lean/product/DispatcherResolution/Spec.lean`).
  // Kind tags: "None" | "Default" | "ForkJoin" | "Pinned" | "Balancing" | "Manual" | "CallingThread"
  // Placements: "SharedPoolSlot" | "DedicatedPinnedExecutor" | "Manual"

  pure def kindAfterRegistration(isDefaultId: bool, existing: str, pinned: bool): str =
    if (pinned) "Pinned"
    else if (existing == "None" or existing == "Pinned")
      if (isDefaultId) "Default" else "ForkJoin"
    else existing

  pure def resolveKind(isDefaultId: bool, isBuiltinNonDefault: bool, configured: str): str =
    if (configured != "None") configured
    else if (isDefaultId) "Default"
    else if (isBuiltinNonDefault) "ForkJoin"
    else "None"

  pure def allowsBootstrapOverride(isDefaultId: bool, hasShared: bool, hasPinned: bool): bool =
    if (hasPinned) false
    else if (isDefaultId) true
    else not(hasShared)

  pure def actorPlacement(hasShared: bool, hasPinned: bool): str =
    if (hasShared) "SharedPoolSlot"
    else if (hasPinned) "DedicatedPinnedExecutor"
    else "Manual"

  var state: PinnedDefaultState

  action init: bool = {
    state' = {
      defaultMode: "Default",
      kindOfDefault: resolveKind(true, false, "None"),
      bootstrapPresent: false,
      bootstrapActive: false,
      defaultThroughput: THROUGHPUT_DEFAULT,
      guardianSlot: 0,
      deadLetterSlot: 0,
      actor1Slot: 0,
      actor2Slot: 0,
      nextSlot: 2,
      allocatedSlots: Set(),
      inFlightActor: 0,
      rollbackCount: 0,
      reentryCount: 0,
      balancingKind: "None",
      unregisteredCustomKind: "None",
      reregisteredPlacement: "None",
      lastAction: "init"
    }
  }

  action configureDefaultPinned(withBootstrap: bool): bool = all {
    state.defaultMode == "Default",
    state.deadLetterSlot == 0,
    state.actor1Slot == 0,
    state.actor2Slot == 0,
    val nextKind = kindAfterRegistration(true, "None", true)
    state' = {
      ...state,
      defaultMode: "Pinned",
      kindOfDefault: resolveKind(true, false, nextKind),
      bootstrapPresent: withBootstrap,
      bootstrapActive: withBootstrap and allowsBootstrapOverride(true, false, true),
      defaultThroughput: THROUGHPUT_PINNED,
      guardianSlot: 1,
      allocatedSlots: Set(1),
      lastAction: "configureDefaultPinned"
    }
  }

  action configureAliasedPinned(withBootstrap: bool): bool = all {
    state.defaultMode == "Default",
    state.deadLetterSlot == 0,
    state.actor1Slot == 0,
    state.actor2Slot == 0,
    val nextKind = kindAfterRegistration(false, "None", true)
    state' = {
      ...state,
      defaultMode: "AliasedPinned",
      kindOfDefault: resolveKind(false, false, nextKind),
      bootstrapPresent: withBootstrap,
      bootstrapActive: withBootstrap and allowsBootstrapOverride(false, false, true),
      defaultThroughput: THROUGHPUT_PINNED,
      guardianSlot: 1,
      allocatedSlots: Set(1),
      lastAction: "configureAliasedPinned"
    }
  }

  action configureDefaultShared(withBootstrap: bool): bool = all {
    state.defaultMode == "Default",
    state.deadLetterSlot == 0,
    state.actor1Slot == 0,
    state.actor2Slot == 0,
    val nextKind = kindAfterRegistration(true, "None", false)
    state' = {
      ...state,
      defaultMode: "Shared",
      kindOfDefault: resolveKind(true, false, nextKind),
      bootstrapPresent: withBootstrap,
      bootstrapActive: withBootstrap and allowsBootstrapOverride(true, true, false),
      defaultThroughput: THROUGHPUT_DEFAULT,
      guardianSlot: 1,
      allocatedSlots: Set(1),
      lastAction: "configureDefaultShared"
    }
  }

  action reregisterDefaultShared: bool = all {
    state.defaultMode == "Pinned",
    state.deadLetterSlot == 0,
    state.actor1Slot == 0,
    state.actor2Slot == 0,
    state.inFlightActor == 0,
    val nextKind = kindAfterRegistration(true, "Pinned", false)
    state' = {
      ...state,
      defaultMode: "Shared",
      kindOfDefault: resolveKind(true, false, nextKind),
      bootstrapActive: state.bootstrapPresent and allowsBootstrapOverride(true, true, false),
      defaultThroughput: THROUGHPUT_DEFAULT,
      guardianSlot: 1,
      allocatedSlots: Set(1),
      lastAction: "reregisterDefaultShared"
    }
  }

  // Re-registering an existing Balancing dispatcher with a shared executor preserves Balancing.
  action reregisterBalancingShared: bool = all {
    state' = {
      ...state,
      balancingKind: kindAfterRegistration(false, "Balancing", false),
      lastAction: "reregisterBalancingShared"
    }
  }

  // Querying an unregistered custom dispatcher ID resolves to None.
  action queryUnregisteredCustom: bool = all {
    state' = {
      ...state,
      unregisteredCustomKind: resolveKind(false, false, "None"),
      lastAction: "queryUnregisteredCustom"
    }
  }

  // After re-registering a pinned default dispatcher as shared, actor placement is SharedPoolSlot.
  action evaluateReregisteredSharedPlacement: bool = all {
    state' = {
      ...state,
      reregisteredPlacement: actorPlacement(true, false),
      lastAction: "evaluateReregisteredSharedPlacement"
    }
  }

  action startDeadLetterListener: bool = all {
    state.defaultMode != "Default",
    state.deadLetterSlot == 0,
    val placement = actorPlacement(not(isPinnedMode(state.defaultMode)), isPinnedMode(state.defaultMode))
    if (placement == "DedicatedPinnedExecutor") {
      state' = {
        ...state,
        deadLetterSlot: state.nextSlot,
        nextSlot: state.nextSlot + 1,
        allocatedSlots: state.allocatedSlots.union(Set(state.nextSlot)),
        lastAction: "startDeadLetterListener"
      }
    } else {
      state' = {
        ...state,
        deadLetterSlot: 1,
        lastAction: "startDeadLetterListener"
      }
    }
  }

  action spawnActor1: bool = all {
    state.defaultMode != "Default",
    state.actor1Slot == 0,
    val placement = actorPlacement(not(isPinnedMode(state.defaultMode)), isPinnedMode(state.defaultMode))
    if (placement == "DedicatedPinnedExecutor") {
      state' = {
        ...state,
        actor1Slot: state.nextSlot,
        nextSlot: state.nextSlot + 1,
        allocatedSlots: state.allocatedSlots.union(Set(state.nextSlot)),
        lastAction: "spawnActor1"
      }
    } else {
      state' = {
        ...state,
        actor1Slot: 1,
        lastAction: "spawnActor1"
      }
    }
  }

  action spawnActor2: bool = all {
    state.defaultMode != "Default",
    state.actor2Slot == 0,
    val placement = actorPlacement(not(isPinnedMode(state.defaultMode)), isPinnedMode(state.defaultMode))
    if (placement == "DedicatedPinnedExecutor") {
      state' = {
        ...state,
        actor2Slot: state.nextSlot,
        nextSlot: state.nextSlot + 1,
        allocatedSlots: state.allocatedSlots.union(Set(state.nextSlot)),
        lastAction: "spawnActor2"
      }
    } else {
      state' = {
        ...state,
        actor2Slot: 1,
        lastAction: "spawnActor2"
      }
    }
  }

  // Rust abnormal transition 1: in-flight actor turn.
  action beginInFlight(actorIdx: int): bool = all {
    state.inFlightActor == 0,
    (actorIdx == 1 and state.actor1Slot > 0)
      or (actorIdx == 2 and state.actor2Slot > 0)
      or (actorIdx == 3 and state.deadLetterSlot > 0),
    state' = {
      ...state,
      inFlightActor: actorIdx,
      lastAction: "beginInFlight"
    }
  }

  action completeInFlight: bool = all {
    state.inFlightActor != 0,
    state' = {
      ...state,
      inFlightActor: 0,
      lastAction: "completeInFlight"
    }
  }

  // Rust abnormal transition 2: mailbox build fails / drops and removes its allocated pinned slot.
  action failBuildAndRollback: bool = all {
    isPinnedMode(state.defaultMode),
    val allocated = state.allocatedSlots.union(Set(state.nextSlot))
    state' = {
      ...state,
      nextSlot: state.nextSlot + 1,
      allocatedSlots: allocated.exclude(Set(state.nextSlot)),
      rollbackCount: state.rollbackCount + 1,
      lastAction: "failBuildAndRollback"
    }
  }

  // Rust abnormal transition 3: callback re-entry spawns actor2 while actor1 is in-flight.
  action reenterSpawnActor2: bool = all {
    isPinnedMode(state.defaultMode),
    state.inFlightActor == 1,
    state.actor2Slot == 0,
    state' = {
      ...state,
      actor2Slot: state.nextSlot,
      nextSlot: state.nextSlot + 1,
      allocatedSlots: state.allocatedSlots.union(Set(state.nextSlot)),
      reentryCount: state.reentryCount + 1,
      lastAction: "reenterSpawnActor2"
    }
  }

  action stopActor1: bool = all {
    state.actor1Slot > 0,
    state.inFlightActor != 1,
    state' = {
      ...state,
      actor1Slot: 0,
      allocatedSlots:
        if (state.actor1Slot >= 2) state.allocatedSlots.exclude(Set(state.actor1Slot))
        else state.allocatedSlots,
      lastAction: "stopActor1"
    }
  }

  action stopActor2: bool = all {
    state.actor2Slot > 0,
    state.inFlightActor != 2,
    state' = {
      ...state,
      actor2Slot: 0,
      allocatedSlots:
        if (state.actor2Slot >= 2) state.allocatedSlots.exclude(Set(state.actor2Slot))
        else state.allocatedSlots,
      lastAction: "stopActor2"
    }
  }

  action stopDeadLetterListener: bool = all {
    state.deadLetterSlot > 0,
    state.inFlightActor != 3,
    state' = {
      ...state,
      deadLetterSlot: 0,
      allocatedSlots:
        if (state.deadLetterSlot >= 2) state.allocatedSlots.exclude(Set(state.deadLetterSlot))
        else state.allocatedSlots,
      lastAction: "stopDeadLetterListener"
    }
  }

  action step: bool = any {
    nondet withBootstrap = oneOf(Set(false, true))
    any {
      configureDefaultPinned(withBootstrap),
      configureAliasedPinned(withBootstrap),
      configureDefaultShared(withBootstrap),
    },
    reregisterDefaultShared,
    reregisterBalancingShared,
    queryUnregisteredCustom,
    evaluateReregisteredSharedPlacement,
    startDeadLetterListener,
    spawnActor1,
    spawnActor2,
    nondet actorIdx = oneOf(Set(1, 2, 3))
    beginInFlight(actorIdx),
    completeInFlight,
    failBuildAndRollback,
    reenterSpawnActor2,
    stopActor1,
    stopActor2,
    stopDeadLetterListener,
  }

  // --- Invariants ---

  val kindMatchesRegistration: bool =
    if (isPinnedMode(state.defaultMode)) {
      state.kindOfDefault == "Pinned"
        and state.defaultThroughput == THROUGHPUT_PINNED
        and not(state.bootstrapActive)
    } else {
      state.kindOfDefault == "Default"
        and state.defaultThroughput == THROUGHPUT_DEFAULT
        and (state.bootstrapActive == (state.defaultMode == "Shared" and state.bootstrapPresent))
    }

  val guardianHasDefaultSlotWhenConfigured: bool =
    if (state.defaultMode == "Default") state.guardianSlot == 0
    else state.guardianSlot == 1

  val pinnedDefaultActorsHaveDedicatedDistinctSlots: bool =
    if (isPinnedMode(state.defaultMode)) {
      (state.deadLetterSlot == 0 or state.deadLetterSlot >= 2)
        and (state.actor1Slot == 0 or state.actor1Slot >= 2)
        and (state.actor2Slot == 0 or state.actor2Slot >= 2)
        and (state.deadLetterSlot == 0 or state.actor1Slot == 0 or state.deadLetterSlot != state.actor1Slot)
        and (state.deadLetterSlot == 0 or state.actor2Slot == 0 or state.deadLetterSlot != state.actor2Slot)
        and (state.actor1Slot == 0 or state.actor2Slot == 0 or state.actor1Slot != state.actor2Slot)
    } else {
      (state.deadLetterSlot == 0 or state.deadLetterSlot == 1)
        and (state.actor1Slot == 0 or state.actor1Slot == 1)
        and (state.actor2Slot == 0 or state.actor2Slot == 1)
    }

  // Every allocated slot in the pool must have a live owner (guardian or live actor/listener).
  val noLeakedSlotsOnStopOrRollback: bool =
    state.allocatedSlots == ownedSlots(state)

  val inFlightSlotIsLive: bool =
    (state.inFlightActor == 0)
      or (state.inFlightActor == 1 and state.actor1Slot > 0)
      or (state.inFlightActor == 2 and state.actor2Slot > 0)
      or (state.inFlightActor == 3 and state.deadLetterSlot > 0)

  val purePolicyConsistency: bool = all {
    state.balancingKind == "None" or state.balancingKind == "Balancing",
    state.unregisteredCustomKind == "None",
    state.reregisteredPlacement == "None" or state.reregisteredPlacement == "SharedPoolSlot",
    kindAfterRegistration(false, "Balancing", false) == "Balancing",
    resolveKind(false, false, "None") == "None",
    actorPlacement(true, true) == "SharedPoolSlot",
  }

  val invariant: bool = all {
    kindMatchesRegistration,
    guardianHasDefaultSlotWhenConfigured,
    pinnedDefaultActorsHaveDedicatedDistinctSlots,
    noLeakedSlotsOnStopOrRollback,
    inFlightSlotIsLive,
    purePolicyConsistency,
  }

  // --- Positive scenario runs for 1:1 Rust MBT ---

  run defaultPinnedWithDeadLetterAndActorsTest =
    init
      .then(configureDefaultPinned(false))
      .then(startDeadLetterListener)
      .then(spawnActor1)
      .then(spawnActor2)
      .then(beginInFlight(1))
      .then(completeInFlight)
      .then(stopActor1)

  run defaultPinnedWithBootstrapRunsPinnedTest =
    init
      .then(configureDefaultPinned(true))
      .then(startDeadLetterListener)
      .then(spawnActor1)
      .then(stopActor1)

  run defaultPinnedIgnoresBootstrapAndReregisterTest =
    init
      .then(configureDefaultPinned(true))
      .then(reregisterDefaultShared)
      .then(startDeadLetterListener)
      .then(spawnActor1)

  run aliasedPinnedWithDeadLetterTest =
    init
      .then(configureAliasedPinned(true))
      .then(startDeadLetterListener)
      .then(spawnActor1)
      .then(stopDeadLetterListener)

  run abnormalInFlightReentryAndRollbackTest =
    init
      .then(configureDefaultPinned(false))
      .then(spawnActor1)
      .then(beginInFlight(1))
      .then(reenterSpawnActor2)
      .then(completeInFlight)
      .then(failBuildAndRollback)
      .then(stopActor2)

  run purePolicyEdgeCasesTest =
    init
      .then(reregisterBalancingShared)
      .then(queryUnregisteredCustom)
      .then(evaluateReregisteredSharedPlacement)

  // --- Negative-control mutants (Apalache [violation] + Rust MBT rejection) ---

  // Mutant 1 (pre-#1566): kind_of(default_id) returns "Default" even when pinned.
  action bugDefaultKindAlwaysDefault: bool = all {
    state.defaultMode == "Default",
    state' = {
      ...state,
      defaultMode: "Pinned",
      kindOfDefault: "Default",
      bootstrapPresent: false,
      bootstrapActive: false,
      defaultThroughput: THROUGHPUT_PINNED,
      guardianSlot: 1,
      allocatedSlots: Set(1),
      lastAction: "configureDefaultPinned"
    }
  }

  action stepBugDefaultKindAlwaysDefault: bool = any {
    step,
    bugDefaultKindAlwaysDefault,
  }

  run bugDefaultKindAlwaysDefaultTest =
    init.then(bugDefaultKindAlwaysDefault)

  // Mutant 2 (pre-#1566): deadLetterListener uses shared slot 1 instead of a dedicated pinned slot.
  action bugDeadLetterNotPinned: bool = all {
    isPinnedMode(state.defaultMode),
    state.deadLetterSlot == 0,
    state' = {
      ...state,
      deadLetterSlot: 1,
      lastAction: "startDeadLetterListener"
    }
  }

  action stepBugDeadLetterNotPinned: bool = any {
    step,
    bugDeadLetterNotPinned,
  }

  run bugDeadLetterNotPinnedTest =
    init
      .then(configureDefaultPinned(false))
      .then(bugDeadLetterNotPinned)

  // Mutant 3 (abnormal transition 2): failed build omits `.exclude(Set(state.nextSlot))`,
  // leaving an unowned slot in `allocatedSlots`.
  action bugFailedBuildLeaksSlot: bool = all {
    isPinnedMode(state.defaultMode),
    state' = {
      ...state,
      nextSlot: state.nextSlot + 1,
      allocatedSlots: state.allocatedSlots.union(Set(state.nextSlot)),
      rollbackCount: state.rollbackCount + 1,
      lastAction: "failBuildAndRollback"
    }
  }

  action stepBugFailedBuildLeaksSlot: bool = any {
    step,
    bugFailedBuildLeaksSlot,
  }

  run bugFailedBuildLeaksSlotTest =
    init
      .then(configureDefaultPinned(false))
      .then(bugFailedBuildLeaksSlot)

  // Mutant 4: re-registering Balancing as shared overwrites Balancing with ForkJoin.
  action bugBalancingOverwrittenToForkJoin: bool = all {
    state' = {
      ...state,
      balancingKind: "ForkJoin",
      lastAction: "reregisterBalancingShared"
    }
  }

  action stepBugBalancingOverwrittenToForkJoin: bool = any {
    step,
    bugBalancingOverwrittenToForkJoin,
  }

  run bugBalancingOverwrittenToForkJoinTest =
    init.then(bugBalancingOverwrittenToForkJoin)
}
