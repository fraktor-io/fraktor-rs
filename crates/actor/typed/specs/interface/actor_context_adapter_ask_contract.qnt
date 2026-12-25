// spec-kind: interface
// Typed ActorContext message adapters and ask in BehaviorTestKit (#1334),
// from Pekko v2.0.0 only:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala`
//   (`internalMessageAdapter`, lines 316-333)
// - `actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala`
//   (`ask`, `spawnMessageAdapter`, `messageAdapter`, lines 46-128)
// - `actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/Effect.scala`
//   (`AskInitiated`, `SpawnedAdapter`, `SpawnedAnonymousAdapter`, `MessageAdapter`, lines 55-92, 186-225)
//
// Scope & check size:
// - 2 message classes ("A", "B"), up to 3 asks, bounded by `max_steps = 5`
//   (`full_max_steps = 6`) in `quint-verify/actor_context_adapter_ask.json`.
// - Every action (`registerMessageAdapter`, `deliverViaAdapter`,
//   `spawnNamedAdapter`, `spawnAnonymousAdapter`, `initiateAsk`,
//   `rejectZeroTimeoutAsk`, `respondAsk`, `timeoutAsk`,
//   `rejectDoubleCompleteAsk`) is exercised by the `run` tests and reachable
//   from `init`.
// - What is NOT modeled here: real runtime `ActorContextAdapter` threading /
//   mailbox scheduling (#1942) and Scala `ClassTag`
//   subtype hierarchies (Rust `TypeId` matches exact types).
module actor_context_adapter_ask {
  pure val Classes = Set("A", "B")
  pure val MaxAsks = 3
  pure val MaxEffects = 6

  // 0 means unregistered; >= 1 is the monotonically increasing adapter version.
  var adapterA: int
  var adapterB: int
  var sharedRefCreated: bool
  var lastAdapted: int

  var messageAdapterCalls: int
  var spawnedNamedCalls: int
  var spawnedAnonCalls: int

  // Ask states by 1-based id: 0 = none, 1 = pending, 2 = responded, 3 = timed_out.
  var ask1: int
  var ask2: int
  var ask3: int
  var askCount: int
  var completedAsks: int
  var rejectedZeroTimeouts: int
  var rejectedDoubleCompletions: int

  var nextFnId: int
  // Recorded effect tags in emission order:
  // "MessageAdapter:A", "MessageAdapter:B", "SpawnedAdapter",
  // "SpawnedAnonymousAdapter", "AskInitiated".
  var effects: List[str]
  // Last action parameters for MBT replay projection.
  var lastClass: str
  var lastAskId: int

  pure def askState(id: int, a1: int, a2: int, a3: int): int =
    if (id == 1) a1 else if (id == 2) a2 else a3

  pure def isCompleted(state: int): int =
    if (state == 2 or state == 3) 1 else 0

  pure def isAllocated(state: int): int =
    if (state != 0) 1 else 0

  action keepAsks = all {
    ask1' = ask1,
    ask2' = ask2,
    ask3' = ask3,
    askCount' = askCount,
    completedAsks' = completedAsks,
    rejectedZeroTimeouts' = rejectedZeroTimeouts,
    rejectedDoubleCompletions' = rejectedDoubleCompletions,
  }

  action keepAdapters = all {
    adapterA' = adapterA,
    adapterB' = adapterB,
    sharedRefCreated' = sharedRefCreated,
    lastAdapted' = lastAdapted,
    messageAdapterCalls' = messageAdapterCalls,
    spawnedNamedCalls' = spawnedNamedCalls,
    spawnedAnonCalls' = spawnedAnonCalls,
    nextFnId' = nextFnId,
  }

  action init = all {
    adapterA' = 0,
    adapterB' = 0,
    sharedRefCreated' = false,
    lastAdapted' = 0,
    messageAdapterCalls' = 0,
    spawnedNamedCalls' = 0,
    spawnedAnonCalls' = 0,
    ask1' = 0,
    ask2' = 0,
    ask3' = 0,
    askCount' = 0,
    completedAsks' = 0,
    rejectedZeroTimeouts' = 0,
    rejectedDoubleCompletions' = 0,
    nextFnId' = 1,
    effects' = [],
    lastClass' = "",
    lastAskId' = 0,
  }

  // `context.messageAdapter[U](f)`:
  // Replaces any previous adapter for `cls`, lazily creates one shared ref,
  // and emits `Effect.MessageAdapter`.
  action registerMessageAdapter(cls: str): bool = all {
    cls == "A" or cls == "B",
    effects.length() < MaxEffects,
    adapterA' = if (cls == "A") nextFnId else adapterA,
    adapterB' = if (cls == "B") nextFnId else adapterB,
    sharedRefCreated' = true,
    lastAdapted' = lastAdapted,
    messageAdapterCalls' = messageAdapterCalls + 1,
    spawnedNamedCalls' = spawnedNamedCalls,
    spawnedAnonCalls' = spawnedAnonCalls,
    nextFnId' = nextFnId + 1,
    effects' = effects.append(if (cls == "A") "MessageAdapter:A" else "MessageAdapter:B"),
    lastClass' = cls,
    lastAskId' = 0,
    keepAsks,
  }

  // Delivering a message of class `cls` through the shared adapter ref invokes
  // the latest registered adapter for `cls`.
  action deliverViaAdapter(cls: str): bool = all {
    sharedRefCreated,
    (cls == "A" and adapterA > 0) or (cls == "B" and adapterB > 0),
    adapterA' = adapterA,
    adapterB' = adapterB,
    sharedRefCreated' = sharedRefCreated,
    lastAdapted' = if (cls == "A") adapterA else adapterB,
    messageAdapterCalls' = messageAdapterCalls,
    spawnedNamedCalls' = spawnedNamedCalls,
    spawnedAnonCalls' = spawnedAnonCalls,
    nextFnId' = nextFnId,
    effects' = effects,
    lastClass' = cls,
    lastAskId' = 0,
    keepAsks,
  }

  // `context.spawnMessageAdapter(f, name)` emits `Effect.SpawnedAdapter`.
  action spawnNamedAdapter: bool = all {
    effects.length() < MaxEffects,
    adapterA' = adapterA,
    adapterB' = adapterB,
    sharedRefCreated' = sharedRefCreated,
    lastAdapted' = lastAdapted,
    messageAdapterCalls' = messageAdapterCalls,
    spawnedNamedCalls' = spawnedNamedCalls + 1,
    spawnedAnonCalls' = spawnedAnonCalls,
    nextFnId' = nextFnId,
    effects' = effects.append("SpawnedAdapter"),
    lastClass' = "",
    lastAskId' = 0,
    keepAsks,
  }

  // `context.spawnMessageAdapter(f)` emits `Effect.SpawnedAnonymousAdapter`.
  action spawnAnonymousAdapter: bool = all {
    effects.length() < MaxEffects,
    adapterA' = adapterA,
    adapterB' = adapterB,
    sharedRefCreated' = sharedRefCreated,
    lastAdapted' = lastAdapted,
    messageAdapterCalls' = messageAdapterCalls,
    spawnedNamedCalls' = spawnedNamedCalls,
    spawnedAnonCalls' = spawnedAnonCalls + 1,
    nextFnId' = nextFnId,
    effects' = effects.append("SpawnedAnonymousAdapter"),
    lastClass' = "",
    lastAskId' = 0,
    keepAsks,
  }

  // `context.ask` with positive timeout records `Effect.AskInitiated` and
  // allocates a pending ask.
  action initiateAsk: bool = all {
    askCount < MaxAsks,
    effects.length() < MaxEffects,
    val id = askCount + 1
    all {
      ask1' = if (id == 1) 1 else ask1,
      ask2' = if (id == 2) 1 else ask2,
      ask3' = if (id == 3) 1 else ask3,
      askCount' = id,
      completedAsks' = completedAsks,
      rejectedZeroTimeouts' = rejectedZeroTimeouts,
      rejectedDoubleCompletions' = rejectedDoubleCompletions,
      effects' = effects.append("AskInitiated"),
      lastClass' = "",
      lastAskId' = id,
      keepAdapters,
    }
  }

  // `context.ask` with zero timeout throws `IllegalArgumentException` without
  // recording an effect or allocating an ask.
  action rejectZeroTimeoutAsk: bool = all {
    ask1' = ask1,
    ask2' = ask2,
    ask3' = ask3,
    askCount' = askCount,
    completedAsks' = completedAsks,
    rejectedZeroTimeouts' = rejectedZeroTimeouts + 1,
    rejectedDoubleCompletions' = rejectedDoubleCompletions,
    effects' = effects,
    lastClass' = "",
    lastAskId' = 0,
    keepAdapters,
  }

  // `AskInitiated.respondWith` completes a pending ask once.
  action respondAsk(id: int): bool = all {
    id >= 1 and id <= askCount,
    askState(id, ask1, ask2, ask3) == 1,
    ask1' = if (id == 1) 2 else ask1,
    ask2' = if (id == 2) 2 else ask2,
    ask3' = if (id == 3) 2 else ask3,
    askCount' = askCount,
    completedAsks' = completedAsks + 1,
    rejectedZeroTimeouts' = rejectedZeroTimeouts,
    rejectedDoubleCompletions' = rejectedDoubleCompletions,
    effects' = effects,
    lastClass' = "",
    lastAskId' = id,
    keepAdapters,
  }

  // `AskInitiated.timeout` completes a pending ask once.
  action timeoutAsk(id: int): bool = all {
    id >= 1 and id <= askCount,
    askState(id, ask1, ask2, ask3) == 1,
    ask1' = if (id == 1) 3 else ask1,
    ask2' = if (id == 2) 3 else ask2,
    ask3' = if (id == 3) 3 else ask3,
    askCount' = askCount,
    completedAsks' = completedAsks + 1,
    rejectedZeroTimeouts' = rejectedZeroTimeouts,
    rejectedDoubleCompletions' = rejectedDoubleCompletions,
    effects' = effects,
    lastClass' = "",
    lastAskId' = id,
    keepAdapters,
  }

  // Calling `respondWith` or `timeout` on an already-completed ask fails
  // without mutating ask state or completed count.
  action rejectDoubleCompleteAsk(id: int): bool = all {
    id >= 1 and id <= askCount,
    askState(id, ask1, ask2, ask3) != 1,
    ask1' = ask1,
    ask2' = ask2,
    ask3' = ask3,
    askCount' = askCount,
    completedAsks' = completedAsks,
    rejectedZeroTimeouts' = rejectedZeroTimeouts,
    rejectedDoubleCompletions' = rejectedDoubleCompletions + 1,
    effects' = effects,
    lastClass' = "",
    lastAskId' = id,
    keepAdapters,
  }

  action step = any {
    nondet cls = Classes.oneOf()
    registerMessageAdapter(cls),
    nondet cls = Classes.oneOf()
    deliverViaAdapter(cls),
    spawnNamedAdapter,
    spawnAnonymousAdapter,
    initiateAsk,
    rejectZeroTimeoutAsk,
    nondet id = Set(1, 2, 3).oneOf()
    respondAsk(id),
    nondet id = Set(1, 2, 3).oneOf()
    timeoutAsk(id),
    nondet id = Set(1, 2, 3).oneOf()
    rejectDoubleCompleteAsk(id),
  }

  // Invariants (no Set.size() so Apalache verification stays fast).
  val sharedRefMatchesRegistration: bool =
    sharedRefCreated == (messageAdapterCalls > 0)

  val adapterVersionsBounded: bool =
    adapterA >= 0 and adapterA < nextFnId and adapterB >= 0 and adapterB < nextFnId

  val lastAdaptedValid: bool =
    lastAdapted == 0 or lastAdapted < nextFnId

  val askAllocationConsistent: bool =
    askCount >= 0 and askCount <= MaxAsks and
    isAllocated(ask1) + isAllocated(ask2) + isAllocated(ask3) == askCount

  val askOneShotConsistent: bool =
    completedAsks >= 0 and completedAsks <= askCount and
    isCompleted(ask1) + isCompleted(ask2) + isCompleted(ask3) == completedAsks

  val effectsCountMatchesOperations: bool =
    effects.length() == messageAdapterCalls + spawnedNamedCalls + spawnedAnonCalls + askCount

  val invariant: bool = all {
    sharedRefMatchesRegistration,
    adapterVersionsBounded,
    lastAdaptedValid,
    askAllocationConsistent,
    askOneShotConsistent,
    effectsCountMatchesOperations,
  }

  // Deterministic runs for MBT replay and negative-control mutation tests.
  run messageAdapterOverwriteTest =
    init
      .then(registerMessageAdapter("A"))
      .then(deliverViaAdapter("A"))
      .then(registerMessageAdapter("A"))
      .then(deliverViaAdapter("A"))
      .then(registerMessageAdapter("B"))
      .then(deliverViaAdapter("B"))

  run spawnAdapterEffectsOrderTest =
    init
      .then(spawnAnonymousAdapter)
      .then(spawnNamedAdapter)
      .then(registerMessageAdapter("A"))

  run askRespondAndRejectDoubleCompleteTest =
    init
      .then(initiateAsk)
      .then(respondAsk(1))
      .then(rejectDoubleCompleteAsk(1))

  run askTimeoutAndZeroTimeoutRejectedTest =
    init
      .then(rejectZeroTimeoutAsk)
      .then(initiateAsk)
      .then(timeoutAsk(1))
      .then(rejectDoubleCompleteAsk(1))
}
