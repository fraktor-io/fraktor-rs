// -*- mode: Bluespec; -*-
// SPDX-License-Identifier: Apache-2.0
//
// Named dispatcher execution context selection (#1750):
// `ActorSystem::dispatcher_execution_context(id)` selects where tasks run for
// a dispatcher id, following aliases, `CallingThread` precedence (even on the
// default dispatcher or when an executor is also registered), explicit slot
// precedence over lazy fallbacks, built-in dedicated factories
// (`internal-dispatcher`, `default-blocking-io-dispatcher`) over the default
// executor factory, and lookup-order independence (before vs after actor spawn
// caches the slot).
//
// Pekko v2.0.0 compatibility:
// - `PinnedDispatcherConfigurator.dispatcher()` runs tasks on a dedicated
//   single-thread executor (`pinned_dedicated`, #154).
//
// Broken modes (negative controls):
// - `skipBuiltinFactory`: built-in non-default dispatchers skip the boundary's
//   dedicated factory and fall back to the default factory or fail.
// - `slotBeforeCallingThread`: a `CallingThread` dispatcher with an explicit
//   executor slot runs on the pool instead of the calling thread.
// - `rejectPinned`: a non-default pinned dispatcher without an explicit slot
//   rejects execution context lookup instead of selecting `pinned_dedicated`.
module named_execution_context {
  var mode: str
  var builtinCached: bool
  var lastId: str
  var lastTarget: str
  var lastOrderMismatch: bool

  action initWith(m: str): bool = all {
    mode' = m,
    builtinCached' = false,
    lastId' = "",
    lastTarget' = "",
    lastOrderMismatch' = false,
  }

  action init = initWith("fixed")
  action initSkipBuiltinFactory = initWith("skipBuiltinFactory")
  action initSlotBeforeCallingThread = initWith("slotBeforeCallingThread")
  action initRejectPinned = initWith("rejectPinned")

  // Pure target selection matching `DefaultDispatcherPolicy::execution_context_target`
  // (`crates/fraktor-actor-kernel-domain/src/dispatch/default_dispatcher_policy.rs`),
  // with Pekko v2.0.0's `pinned_dedicated` semantics for pinned dispatchers.
  pure def selectExecutionContextTarget(
    m: str,
    kind: str,
    isDefault: bool,
    hasSlot: bool,
    hasBuiltinFactory: bool,
    hasDefaultFactory: bool,
    hasPool: bool,
  ): str =
    if (m == "slotBeforeCallingThread" and hasSlot and not(isDefault)) "pool_slot"
    else if (kind == "calling") "calling_thread"
    else if (isDefault) "default_context"
    else if (hasSlot) "pool_slot"
    else if (kind == "pinned")
      if (m == "rejectPinned") "pinned_unsupported"
      else "pinned_dedicated"
    else if (kind != "manual" and hasPool)
      if (hasBuiltinFactory and m != "skipBuiltinFactory") "builtin_slot"
      else if (hasDefaultFactory) "default_fallback_slot"
      else "no_executor"
    else "no_executor"

  pure def resolveTarget(m: str, id: str, cached: bool): str =
    if (id == "calling")
      selectExecutionContextTarget(m, "calling", false, false, false, false, true)
    else if (id == "calling_with_slot")
      selectExecutionContextTarget(m, "calling", false, true, false, false, true)
    else if (id == "default_calling")
      selectExecutionContextTarget(m, "calling", true, false, false, false, true)
    else if (id == "default")
      selectExecutionContextTarget(m, "default", true, false, false, false, true)
    else if (id == "pooled" or id == "alias_to_pooled")
      selectExecutionContextTarget(m, "fork_join", false, true, false, false, true)
    else if (id == "internal" or id == "blocking_io")
      if (cached) "builtin_slot"
      else selectExecutionContextTarget(m, "default", false, false, true, false, true)
    else if (id == "pinned")
      selectExecutionContextTarget(m, "pinned", false, false, false, false, true)
    else "not_configured"

  // Spawning an actor on a built-in dispatcher caches its dedicated slot.
  action spawnOnBuiltin = all {
    not(builtinCached),
    builtinCached' = true,
    mode' = mode,
    lastId' = lastId,
    lastTarget' = lastTarget,
    lastOrderMismatch' = lastOrderMismatch,
  }

  action query(id: str): bool = all {
    val target = resolveTarget(mode, id, builtinCached)
    val expectedFixed = resolveTarget("fixed", id, true)
    all {
      lastId' = id,
      lastTarget' = target,
      builtinCached' = if ((id == "internal" or id == "blocking_io") and target == "builtin_slot") true else builtinCached,
      lastOrderMismatch' = (lastOrderMismatch or ((id == "internal" or id == "blocking_io") and target != expectedFixed)),
      mode' = mode,
    }
  }

  action queryDefault = query("default")
  action queryPooled = query("pooled")
  action queryAliasToPooled = query("alias_to_pooled")
  action queryCalling = query("calling")
  action queryCallingWithSlot = query("calling_with_slot")
  action queryDefaultCalling = query("default_calling")
  action queryInternal = query("internal")
  action queryBlockingIo = query("blocking_io")
  action queryPinned = query("pinned")
  action queryUnknown = query("unknown")

  action step = any {
    spawnOnBuiltin,
    queryDefault,
    queryPooled,
    queryAliasToPooled,
    queryCalling,
    queryCallingWithSlot,
    queryDefaultCalling,
    queryInternal,
    queryBlockingIo,
    queryPinned,
    queryUnknown,
  }

  val callingThreadAlwaysInline: bool =
    not(lastId == "calling" or lastId == "calling_with_slot" or lastId == "default_calling")
      or lastTarget == "calling_thread"

  val builtinIndependentOfOrder: bool = not(lastOrderMismatch)

  val aliasMatchesPooled: bool =
    lastId != "alias_to_pooled" or lastTarget == "pool_slot"

  val pinnedRunsDedicated: bool =
    lastId != "pinned" or lastTarget == "pinned_dedicated"

  // Pure precedence invariants mirrored in `tools/lean/DispatcherResolution/Proofs.lean`:
  val callingThreadPrecedence: bool =
    Set(false, true).forall(isDef =>
      Set(false, true).forall(slot =>
        Set(false, true).forall(builtin =>
          Set(false, true).forall(defFac =>
            Set(false, true).forall(pool =>
              selectExecutionContextTarget(mode, "calling", isDef, slot, builtin, defFac, pool) == "calling_thread"
            )
          )
        )
      )
    )

  val explicitSlotPrecedence: bool =
    Set("none", "default", "fork_join", "pinned", "balancing", "manual").forall(k =>
      Set(false, true).forall(builtin =>
        Set(false, true).forall(defFac =>
          Set(false, true).forall(pool =>
            selectExecutionContextTarget(mode, k, false, true, builtin, defFac, pool) == "pool_slot"
          )
        )
      )
    )

  val builtinFactoryPrecedence: bool =
    Set("none", "default", "fork_join", "balancing").forall(k =>
      Set(false, true).forall(defFac =>
        selectExecutionContextTarget(mode, k, false, false, true, defFac, true) == "builtin_slot"
      )
    )

  val invariant: bool = all {
    callingThreadAlwaysInline,
    builtinIndependentOfOrder,
    aliasMatchesPooled,
    pinnedRunsDedicated,
    callingThreadPrecedence,
    explicitSlotPrecedence,
    builtinFactoryPrecedence,
  }

  run builtinBeforeSpawnTest =
    init.then(queryInternal).then(queryBlockingIo)
      .expect(lastTarget == "builtin_slot" and invariant)

  run builtinAfterSpawnTest =
    init.then(spawnOnBuiltin).then(queryInternal).then(queryBlockingIo)
      .expect(lastTarget == "builtin_slot" and invariant)

  run callingThreadPrecedenceTest =
    init.then(queryCalling).then(queryCallingWithSlot).then(queryDefaultCalling)
      .expect(lastTarget == "calling_thread" and invariant)

  run aliasAndUnknownTest =
    init.then(queryPooled).then(queryAliasToPooled).then(queryUnknown)
      .expect(lastTarget == "not_configured" and invariant)

  run pinnedDedicatedTest =
    init.then(queryPinned)
      .expect(lastTarget == "pinned_dedicated" and invariant)

  run skipBuiltinFactoryTest =
    initSkipBuiltinFactory.then(queryInternal)
      .expect(not(invariant))

  run slotBeforeCallingThreadTest =
    initSlotBeforeCallingThread.then(queryCallingWithSlot)
      .expect(not(invariant))

  run rejectPinnedTest =
    initRejectPinned.then(queryPinned)
      .expect(not(invariant))
}
