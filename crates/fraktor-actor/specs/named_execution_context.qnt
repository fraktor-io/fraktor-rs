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
// - `skipPinnedDropShutdown`: dropping the final pinned context handle (or
//   finishing its last task after drop) fails to shut down the dedicated
//   executor (`pinnedExecutorNeedsOwner`).
// - `shutdownWhileTaskRunning`: dropping the pinned context handle while an
//   accepted task still runs shuts down the executor immediately instead of
//   keeping it alive until the task finishes (`pinnedTaskKeepsExecutorAlive`).
module named_execution_context {
  var mode: str
  var builtinCached: bool
  var lastId: str
  var lastTarget: str
  var lastOrderMismatch: bool
  var pinnedContextLive: bool
  var pinnedExecutorLive: bool
  var pinnedTaskRunning: bool
  var pinnedShutdowns: int

  action initWith(m: str): bool = all {
    mode' = m,
    builtinCached' = false,
    lastId' = "",
    lastTarget' = "",
    lastOrderMismatch' = false,
    pinnedContextLive' = false,
    pinnedExecutorLive' = false,
    pinnedTaskRunning' = false,
    pinnedShutdowns' = 0,
  }

  action init = initWith("fixed")
  action initSkipBuiltinFactory = initWith("skipBuiltinFactory")
  action initSlotBeforeCallingThread = initWith("slotBeforeCallingThread")
  action initRejectPinned = initWith("rejectPinned")
  action initSkipPinnedDropShutdown = initWith("skipPinnedDropShutdown")
  action initShutdownWhileTaskRunning = initWith("shutdownWhileTaskRunning")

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
    pinnedContextLive' = pinnedContextLive,
    pinnedExecutorLive' = pinnedExecutorLive,
    pinnedTaskRunning' = pinnedTaskRunning,
    pinnedShutdowns' = pinnedShutdowns,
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
      pinnedContextLive' = pinnedContextLive,
      pinnedExecutorLive' = pinnedExecutorLive,
      pinnedTaskRunning' = pinnedTaskRunning,
      pinnedShutdowns' = pinnedShutdowns,
    }
  }

  // Acquires a dedicated pinned execution context handle without creating its
  // single-thread executor until a task is submitted.
  action openPinnedContext = all {
    not(pinnedContextLive),
    not(pinnedExecutorLive),
    not(pinnedTaskRunning),
    pinnedContextLive' = true,
    pinnedExecutorLive' = false,
    pinnedTaskRunning' = false,
    pinnedShutdowns' = pinnedShutdowns,
    mode' = mode,
    builtinCached' = builtinCached,
    lastId' = lastId,
    lastTarget' = lastTarget,
    lastOrderMismatch' = lastOrderMismatch,
  }

  // Submits a task to the live pinned context, lazily creating the dedicated
  // executor and holding a keep-alive reference until the task finishes.
  action submitPinnedTask = all {
    pinnedContextLive,
    not(pinnedTaskRunning),
    pinnedContextLive' = true,
    pinnedExecutorLive' = true,
    pinnedTaskRunning' = true,
    pinnedShutdowns' = pinnedShutdowns,
    mode' = mode,
    builtinCached' = builtinCached,
    lastId' = lastId,
    lastTarget' = lastTarget,
    lastOrderMismatch' = lastOrderMismatch,
  }

  // Drops the final pinned context handle (`LazyDispatcherExecutor::drop`).
  // An active task keeps the executor alive until it finishes; an idle live
  // executor shuts down immediately when the final handle is dropped.
  action dropPinnedContext = all {
    pinnedContextLive,
    val shutsDown =
      if (pinnedTaskRunning) mode == "shutdownWhileTaskRunning"
      else pinnedExecutorLive and mode != "skipPinnedDropShutdown"
    all {
      pinnedContextLive' = false,
      pinnedExecutorLive' = if (shutsDown) false else pinnedExecutorLive,
      pinnedTaskRunning' = pinnedTaskRunning,
      pinnedShutdowns' = if (shutsDown) pinnedShutdowns + 1 else pinnedShutdowns,
      mode' = mode,
      builtinCached' = builtinCached,
      lastId' = lastId,
      lastTarget' = lastTarget,
      lastOrderMismatch' = lastOrderMismatch,
    }
  }

  // The active pinned task completes and drops its keep-alive reference.
  // If the context handle was already dropped, this drops the final reference
  // and shuts down the dedicated executor.
  action finishPinnedTask = all {
    pinnedTaskRunning,
    val shutsDown = not(pinnedContextLive) and pinnedExecutorLive and mode != "skipPinnedDropShutdown"
    all {
      pinnedContextLive' = pinnedContextLive,
      pinnedExecutorLive' = if (shutsDown) false else pinnedExecutorLive,
      pinnedTaskRunning' = false,
      pinnedShutdowns' = if (shutsDown) pinnedShutdowns + 1 else pinnedShutdowns,
      mode' = mode,
      builtinCached' = builtinCached,
      lastId' = lastId,
      lastTarget' = lastTarget,
      lastOrderMismatch' = lastOrderMismatch,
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
    openPinnedContext,
    submitPinnedTask,
    dropPinnedContext,
    finishPinnedTask,
  }

  val callingThreadAlwaysInline: bool =
    not(lastId == "calling" or lastId == "calling_with_slot" or lastId == "default_calling")
      or lastTarget == "calling_thread"

  val builtinIndependentOfOrder: bool = not(lastOrderMismatch)

  val aliasMatchesPooled: bool =
    lastId != "alias_to_pooled" or lastTarget == "pool_slot"

  val pinnedRunsDedicated: bool =
    lastId != "pinned" or lastTarget == "pinned_dedicated"

  // An accepted pinned task keeps its dedicated executor alive until it finishes.
  val pinnedTaskKeepsExecutorAlive: bool =
    pinnedTaskRunning implies pinnedExecutorLive

  // Once both the context handle and active task are gone, no pinned executor remains live.
  val pinnedExecutorNeedsOwner: bool =
    pinnedExecutorLive implies (pinnedContextLive or pinnedTaskRunning)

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
    pinnedTaskKeepsExecutorAlive,
    pinnedExecutorNeedsOwner,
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

  run pinnedDropIdleShutsDownTest =
    init.then(openPinnedContext).then(submitPinnedTask).then(finishPinnedTask)
      .expect(pinnedContextLive and pinnedExecutorLive and not(pinnedTaskRunning) and pinnedShutdowns == 0 and invariant)
      .then(dropPinnedContext)
      .expect(not(pinnedContextLive) and not(pinnedExecutorLive) and pinnedShutdowns == 1 and invariant)

  run pinnedTaskKeepsExecutorAliveUntilFinishTest =
    init.then(openPinnedContext).then(submitPinnedTask).then(dropPinnedContext)
      .expect(not(pinnedContextLive) and pinnedExecutorLive and pinnedTaskRunning and pinnedShutdowns == 0 and invariant)
      .then(finishPinnedTask)
      .expect(not(pinnedContextLive) and not(pinnedExecutorLive) and not(pinnedTaskRunning) and pinnedShutdowns == 1 and invariant)

  run skipBuiltinFactoryTest =
    initSkipBuiltinFactory.then(queryInternal)
      .expect(not(invariant))

  run slotBeforeCallingThreadTest =
    initSlotBeforeCallingThread.then(queryCallingWithSlot)
      .expect(not(invariant))

  run rejectPinnedTest =
    initRejectPinned.then(queryPinned)
      .expect(not(invariant))

  run skipPinnedDropShutdownTest =
    initSkipPinnedDropShutdown.then(openPinnedContext).then(submitPinnedTask).then(finishPinnedTask).then(dropPinnedContext)
      .expect(not(invariant))

  run shutdownWhileTaskRunningTest =
    initShutdownWhileTaskRunning.then(openPinnedContext).then(submitPinnedTask).then(dropPinnedContext)
      .expect(not(invariant))
}
