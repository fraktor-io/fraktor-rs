// spec-kind: interface
// Real-system typed ActorContext message adapters and ask (#1942),
// from Pekko v2.0.0 only:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala`
//   (`ask` lines 230-234, `pipeToSelf` lines 281-283, `internalMessageAdapter` lines 316-333)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorContextAdapter.scala`
//   (`stop` lines 85-99, `internalSpawnMessageAdapter` lines 142-148)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala`
//   (`AdaptMessage` / `AdaptWithRegisteredMessageAdapter` lines 108-116, `adaptAndHandle` lines 186-200)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/AskPattern.scala`
//   (`PromiseRef` lines 144-165: terminated recipient, non-positive timeout, one-shot completion)
//
// Scope & check size:
// - 2 message classes ("A", "B"), 1 actor lifecycle flag (`actorAlive`), 1
//   spawned adapter lifecycle (`spawnedAdapterVersion`, `spawnedAdapterAlive`),
//   up to 3 asks (local and cross-system), bounded by `max_steps = 5`
//   (`full_max_steps = 6`) in `quint-verify/actor_context_adapter_real_system.json`.
// - Every action (`registerAdapter`, `deliverRegistered`, `spawnAdapter`,
//   `stopAdapter`, `deliverSpawned`, `stopActor`, `askLive`, `askTerminated`,
//   `askRemoteLive`, `askRemoteTerminated`, `askZeroTimeout`, `replyAsk`,
//   `timeoutAsk`, `ignoreLateCompletion`) is exercised by the `run` tests and
//   reachable from `init`.
// - What is NOT modeled here: `askWithStatus` (out of scope for #1942),
//   dispatcher thread names, and Scala `ClassTag` subtype hierarchies.
module actor_context_adapter_real_system {
  pure val Classes = Set("A", "B")
  pure val MaxAsks = 3

  var actorAlive: bool
  // 0 = unregistered; >= 1 = adapter version
  var adapterA: int
  var adapterB: int
  var sharedRefCreated: bool
  // 0 = not spawned; >= 1 = spawned adapter version
  var spawnedAdapterVersion: int
  var spawnedAdapterAlive: bool
  var nextFnId: int
  var lastAdapted: int
  var unhandledCount: int
  // Messages to the adapters of the stopped actor or to a stopped adapter; the
  // requests of asks are in `zeroRequests` and `terminatedRequests`.
  var deadLetterCount: int

  // Ask states by 1-based id: 0 = none, 1 = pending, 2 = replied, 3 = timed_out
  var ask1: int
  var ask2: int
  var ask3: int
  var askCount: int
  var deliveredReplies: int
  var deliveredTimeouts: int
  var zeroRequests: int
  var terminatedRequests: int
  var immediateFailures: int
  var ignoredLateCompletions: int

  // Last action parameters for MBT replay projection
  var lastClass: str
  var lastAskId: int

  pure def askState(id: int, a1: int, a2: int, a3: int): int =
    if (id == 1) a1 else if (id == 2) a2 else a3

  pure def isAllocated(s: int): int = if (s != 0) 1 else 0
  pure def isReplied(s: int): int = if (s == 2) 1 else 0
  pure def isTimedOut(s: int): int = if (s == 3) 1 else 0

  action keepAsks = all {
    ask1' = ask1,
    ask2' = ask2,
    ask3' = ask3,
    askCount' = askCount,
    deliveredReplies' = deliveredReplies,
    deliveredTimeouts' = deliveredTimeouts,
    immediateFailures' = immediateFailures,
    ignoredLateCompletions' = ignoredLateCompletions,
    zeroRequests' = zeroRequests,
    terminatedRequests' = terminatedRequests,
  }

  action keepAdapters = all {
    actorAlive' = actorAlive,
    adapterA' = adapterA,
    adapterB' = adapterB,
    sharedRefCreated' = sharedRefCreated,
    spawnedAdapterVersion' = spawnedAdapterVersion,
    spawnedAdapterAlive' = spawnedAdapterAlive,
    nextFnId' = nextFnId,
    lastAdapted' = lastAdapted,
    unhandledCount' = unhandledCount,
    deadLetterCount' = deadLetterCount,
  }

  action init = all {
    actorAlive' = true,
    adapterA' = 0,
    adapterB' = 0,
    sharedRefCreated' = false,
    spawnedAdapterVersion' = 0,
    spawnedAdapterAlive' = false,
    nextFnId' = 1,
    lastAdapted' = 0,
    unhandledCount' = 0,
    deadLetterCount' = 0,
    ask1' = 0,
    ask2' = 0,
    ask3' = 0,
    askCount' = 0,
    deliveredReplies' = 0,
    deliveredTimeouts' = 0,
    immediateFailures' = 0,
    ignoredLateCompletions' = 0,
    zeroRequests' = 0,
    terminatedRequests' = 0,
    lastClass' = "",
    lastAskId' = 0,
  }

  // `context.messageAdapter[U](f)`: replaces any existing adapter for `cls`
  // and lazily creates one shared adapter ref.
  action registerAdapter(cls: str): bool = all {
    actorAlive,
    cls == "A" or cls == "B",
    actorAlive' = actorAlive,
    adapterA' = if (cls == "A") nextFnId else adapterA,
    adapterB' = if (cls == "B") nextFnId else adapterB,
    sharedRefCreated' = true,
    spawnedAdapterVersion' = spawnedAdapterVersion,
    spawnedAdapterAlive' = spawnedAdapterAlive,
    nextFnId' = nextFnId + 1,
    lastAdapted' = lastAdapted,
    unhandledCount' = unhandledCount,
    deadLetterCount' = deadLetterCount,
    lastClass' = cls,
    lastAskId' = 0,
    keepAsks,
  }

  // Sending a message of class `cls` to the shared adapter ref:
  // - after termination -> dead letters
  // - while alive with registered adapter -> adapts with latest version
  // - while alive without adapter for `cls` -> unhandled (actor stays alive)
  action deliverRegistered(cls: str): bool = all {
    sharedRefCreated,
    cls == "A" or cls == "B",
    val version = if (cls == "A") adapterA else adapterB
    all {
      actorAlive' = actorAlive,
      adapterA' = adapterA,
      adapterB' = adapterB,
      sharedRefCreated' = sharedRefCreated,
      spawnedAdapterVersion' = spawnedAdapterVersion,
      spawnedAdapterAlive' = spawnedAdapterAlive,
      nextFnId' = nextFnId,
      lastAdapted' = if (actorAlive and version > 0) version else lastAdapted,
      unhandledCount' = if (actorAlive and version == 0) unhandledCount + 1 else unhandledCount,
      deadLetterCount' = if (not(actorAlive)) deadLetterCount + 1 else deadLetterCount,
      lastClass' = cls,
      lastAskId' = 0,
      keepAsks,
    }
  }

  // `context.spawnMessageAdapter(f)`: spawns a direct-child FunctionRef adapter.
  action spawnAdapter: bool = all {
    actorAlive,
    spawnedAdapterVersion == 0,
    actorAlive' = actorAlive,
    adapterA' = adapterA,
    adapterB' = adapterB,
    sharedRefCreated' = sharedRefCreated,
    spawnedAdapterVersion' = nextFnId,
    spawnedAdapterAlive' = true,
    nextFnId' = nextFnId + 1,
    lastAdapted' = lastAdapted,
    unhandledCount' = unhandledCount,
    deadLetterCount' = deadLetterCount,
    lastClass' = "",
    lastAskId' = 0,
    keepAsks,
  }

  // `context.stop(&adapter)`: removes the spawned FunctionRef while the actor stays alive (#2010).
  action stopAdapter: bool = all {
    actorAlive,
    spawnedAdapterAlive,
    actorAlive' = actorAlive,
    adapterA' = adapterA,
    adapterB' = adapterB,
    sharedRefCreated' = sharedRefCreated,
    spawnedAdapterVersion' = spawnedAdapterVersion,
    spawnedAdapterAlive' = false,
    nextFnId' = nextFnId,
    lastAdapted' = lastAdapted,
    unhandledCount' = unhandledCount,
    deadLetterCount' = deadLetterCount,
    lastClass' = "",
    lastAskId' = 0,
    keepAsks,
  }

  // Sending a message to the spawned adapter ref:
  // - while actor and adapter are alive -> adapts with spawnedAdapterVersion
  // - after `context.stop(&adapter)` or actor stop -> dead letters
  action deliverSpawned: bool = all {
    spawnedAdapterVersion > 0,
    val live = actorAlive and spawnedAdapterAlive
    all {
      actorAlive' = actorAlive,
      adapterA' = adapterA,
      adapterB' = adapterB,
      sharedRefCreated' = sharedRefCreated,
      spawnedAdapterVersion' = spawnedAdapterVersion,
      spawnedAdapterAlive' = spawnedAdapterAlive,
      nextFnId' = nextFnId,
      lastAdapted' = if (live) spawnedAdapterVersion else lastAdapted,
      unhandledCount' = unhandledCount,
      deadLetterCount' = if (not(live)) deadLetterCount + 1 else deadLetterCount,
      lastClass' = "",
      lastAskId' = 0,
      keepAsks,
    }
  }

  // Actor stops; its FunctionRefs stop and future sends go to dead letters.
  action stopActor: bool = all {
    actorAlive,
    actorAlive' = false,
    adapterA' = adapterA,
    adapterB' = adapterB,
    sharedRefCreated' = sharedRefCreated,
    spawnedAdapterVersion' = spawnedAdapterVersion,
    spawnedAdapterAlive' = false,
    nextFnId' = nextFnId,
    lastAdapted' = lastAdapted,
    unhandledCount' = unhandledCount,
    deadLetterCount' = deadLetterCount,
    lastClass' = "",
    lastAskId' = 0,
    keepAsks,
  }

  // A stopped actor takes no more steps; this keeps a state after `stopActor`
  // so the bounded check does not end in a deadlock.
  action idle: bool = all {
    not(actorAlive),
    keepAdapters,
    keepAsks,
    lastClass' = lastClass,
    lastAskId' = lastAskId,
  }

  // `context.ask` to a live target with positive timeout allocates a pending ask.
  action askLive: bool = all {
    actorAlive,
    askCount < MaxAsks,
    val id = askCount + 1
    all {
      ask1' = if (id == 1) 1 else ask1,
      ask2' = if (id == 2) 1 else ask2,
      ask3' = if (id == 3) 1 else ask3,
      askCount' = id,
      deliveredReplies' = deliveredReplies,
      deliveredTimeouts' = deliveredTimeouts,
      immediateFailures' = immediateFailures,
      ignoredLateCompletions' = ignoredLateCompletions,
      zeroRequests' = zeroRequests,
      terminatedRequests' = terminatedRequests,
      lastClass' = "",
      lastAskId' = id,
      keepAdapters,
    }
  }

  // `context.ask` to a terminated target / deadLetters fails immediately, and
  // its request still goes to dead letters (AskPattern.scala:144-183).
  action askTerminated: bool = all {
    actorAlive,
    ask1' = ask1,
    ask2' = ask2,
    ask3' = ask3,
    askCount' = askCount,
    deliveredReplies' = deliveredReplies,
    deliveredTimeouts' = deliveredTimeouts,
    immediateFailures' = immediateFailures + 1,
    ignoredLateCompletions' = ignoredLateCompletions,
    zeroRequests' = zeroRequests,
    terminatedRequests' = terminatedRequests + 1,
    lastClass' = "",
    lastAskId' = 0,
    keepAdapters,
  }

  // `context.ask` to a live target in another ActorSystem checks target.isTerminated
  // on the target itself and allocates a pending ask (#2010).
  action askRemoteLive: bool = all {
    actorAlive,
    askCount < MaxAsks,
    val id = askCount + 1
    all {
      ask1' = if (id == 1) 1 else ask1,
      ask2' = if (id == 2) 1 else ask2,
      ask3' = if (id == 3) 1 else ask3,
      askCount' = id,
      deliveredReplies' = deliveredReplies,
      deliveredTimeouts' = deliveredTimeouts,
      immediateFailures' = immediateFailures,
      ignoredLateCompletions' = ignoredLateCompletions,
      zeroRequests' = zeroRequests,
      terminatedRequests' = terminatedRequests,
      lastClass' = "",
      lastAskId' = id,
      keepAdapters,
    }
  }

  // `context.ask` to a stopped target in another ActorSystem fails immediately (#2010),
  // and its request goes to the dead letters of that system.
  action askRemoteTerminated: bool = all {
    actorAlive,
    ask1' = ask1,
    ask2' = ask2,
    ask3' = ask3,
    askCount' = askCount,
    deliveredReplies' = deliveredReplies,
    deliveredTimeouts' = deliveredTimeouts,
    immediateFailures' = immediateFailures + 1,
    ignoredLateCompletions' = ignoredLateCompletions,
    zeroRequests' = zeroRequests,
    terminatedRequests' = terminatedRequests + 1,
    lastClass' = "",
    lastAskId' = 0,
    keepAdapters,
  }

  // AskPattern.scala:144-183 sends even with a failed future. Dead letters
  // receive any reply, so there is no pending slot, callback or timer to cancel.
  // Count the request and the mapped failure after the caller drains its mailbox.
  action askZeroTimeout: bool = all {
    actorAlive,
    ask1' = ask1,
    ask2' = ask2,
    ask3' = ask3,
    askCount' = askCount,
    deliveredReplies' = deliveredReplies,
    deliveredTimeouts' = deliveredTimeouts,
    immediateFailures' = immediateFailures + 1,
    ignoredLateCompletions' = ignoredLateCompletions,
    zeroRequests' = zeroRequests + 1,
    terminatedRequests' = terminatedRequests,
    lastClass' = "",
    lastAskId' = 0,
    keepAdapters,
  }

  // A reply arrives for pending ask `id` and completes it once.
  action replyAsk(id: int): bool = all {
    actorAlive,
    id >= 1 and id <= askCount,
    askState(id, ask1, ask2, ask3) == 1,
    ask1' = if (id == 1) 2 else ask1,
    ask2' = if (id == 2) 2 else ask2,
    ask3' = if (id == 3) 2 else ask3,
    askCount' = askCount,
    deliveredReplies' = deliveredReplies + 1,
    deliveredTimeouts' = deliveredTimeouts,
    immediateFailures' = immediateFailures,
    ignoredLateCompletions' = ignoredLateCompletions,
    zeroRequests' = zeroRequests,
    terminatedRequests' = terminatedRequests,
    lastClass' = "",
    lastAskId' = id,
    keepAdapters,
  }

  // Timeout fires for pending ask `id` and completes it once.
  action timeoutAsk(id: int): bool = all {
    actorAlive,
    id >= 1 and id <= askCount,
    askState(id, ask1, ask2, ask3) == 1,
    ask1' = if (id == 1) 3 else ask1,
    ask2' = if (id == 2) 3 else ask2,
    ask3' = if (id == 3) 3 else ask3,
    askCount' = askCount,
    deliveredReplies' = deliveredReplies,
    deliveredTimeouts' = deliveredTimeouts + 1,
    immediateFailures' = immediateFailures,
    ignoredLateCompletions' = ignoredLateCompletions,
    zeroRequests' = zeroRequests,
    terminatedRequests' = terminatedRequests,
    lastClass' = "",
    lastAskId' = id,
    keepAdapters,
  }

  // A late reply or timeout after ask `id` already completed is ignored.
  action ignoreLateCompletion(id: int): bool = all {
    id >= 1 and id <= askCount,
    askState(id, ask1, ask2, ask3) != 1,
    ask1' = ask1,
    ask2' = ask2,
    ask3' = ask3,
    askCount' = askCount,
    deliveredReplies' = deliveredReplies,
    deliveredTimeouts' = deliveredTimeouts,
    immediateFailures' = immediateFailures,
    ignoredLateCompletions' = ignoredLateCompletions + 1,
    zeroRequests' = zeroRequests,
    terminatedRequests' = terminatedRequests,
    lastClass' = "",
    lastAskId' = id,
    keepAdapters,
  }

  action step = any {
    nondet cls = Classes.oneOf()
    registerAdapter(cls),
    nondet cls = Classes.oneOf()
    deliverRegistered(cls),
    spawnAdapter,
    stopAdapter,
    deliverSpawned,
    stopActor,
    idle,
    askLive,
    askTerminated,
    askRemoteLive,
    askRemoteTerminated,
    askZeroTimeout,
    nondet id = Set(1, 2, 3).oneOf()
    replyAsk(id),
    nondet id = Set(1, 2, 3).oneOf()
    timeoutAsk(id),
    nondet id = Set(1, 2, 3).oneOf()
    ignoreLateCompletion(id),
  }

  // Invariants (no Set.size() so Apalache verification stays fast).
  val sharedRefMatchesRegistration: bool =
    sharedRefCreated implies (nextFnId > 1)

  val spawnedAdapterBounded: bool =
    spawnedAdapterVersion >= 0 and spawnedAdapterVersion < nextFnId and
    (spawnedAdapterAlive implies (actorAlive and spawnedAdapterVersion > 0))

  val adapterVersionsBounded: bool =
    adapterA >= 0 and adapterA < nextFnId and adapterB >= 0 and adapterB < nextFnId

  val askAllocationConsistent: bool =
    askCount >= 0 and askCount <= MaxAsks and
    isAllocated(ask1) + isAllocated(ask2) + isAllocated(ask3) == askCount

  val askOneShotConsistent: bool =
    deliveredReplies == isReplied(ask1) + isReplied(ask2) + isReplied(ask3) and
    deliveredTimeouts == isTimedOut(ask1) + isTimedOut(ask2) + isTimedOut(ask3) and
    deliveredReplies + deliveredTimeouts <= askCount

  val deadLettersOnlyAfterStop: bool =
    (actorAlive and (spawnedAdapterVersion == 0 or spawnedAdapterAlive)) implies deadLetterCount == 0

  val failedAsksStillSend: bool =
    immediateFailures == terminatedRequests + zeroRequests

  val invariant: bool = all {
    sharedRefMatchesRegistration,
    spawnedAdapterBounded,
    adapterVersionsBounded,
    askAllocationConsistent,
    askOneShotConsistent,
    failedAsksStillSend,
    deadLettersOnlyAfterStop,
  }

  // Deterministic runs for MBT replay and negative-control mutation tests.
  run adapterReplaceAndUnhandledTest =
    init
      .then(registerAdapter("A"))
      .then(deliverRegistered("B"))
      .then(registerAdapter("A"))
      .then(deliverRegistered("A"))

  run adapterDeadLetterAfterStopTest =
    init
      .then(registerAdapter("A"))
      .then(stopActor)
      .then(deliverRegistered("A"))

  run spawnedAdapterStopRedirectsToDeadLettersTest =
    init
      .then(spawnAdapter)
      .then(deliverSpawned)
      .then(stopAdapter)
      .then(deliverSpawned)

  run askReplyTimeoutAndImmediateFailuresTest =
    init
      .then(askZeroTimeout)
      .then(askTerminated)
      .then(askLive)
      .then(replyAsk(1))
      .then(ignoreLateCompletion(1))
      .then(askLive)
      .then(timeoutAsk(2))
      .then(ignoreLateCompletion(2))

  run crossSystemAskLiveAndTerminatedTest =
    init
      .then(askRemoteLive)
      .then(replyAsk(1))
      .then(askRemoteTerminated)

  run crossSystemAskDispatchTest =
    init
      .then(askRemoteLive)
      .then(askRemoteTerminated)
}
