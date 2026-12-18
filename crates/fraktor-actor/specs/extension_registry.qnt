// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0 sources: ActorSystem.scala:722-741,1090-1112,1199-1290
// and ExtensionSpec.scala:71-110,123-162. Typed ExtensionsImpl.scala:88-137
// describes the same publication and wake protocol. The classic latch and
// CreationTimeout come from ActorSystem.scala:1208-1222. Fraktor's separate
// re-entry check follows crates/fraktor-actor-kernel-domain/src/extension/extension_caller.rs:28-39.
// Typed loads the receptionist eagerly as a library extension (actor-typed
// reference.conf:20-21, ActorSystemAdapter.scala:173-185); #2598 prepares it
// only for systems whose typed use is fixed at creation.
module extension_registry {
  type Entry = Empty | Creating(str) | Ready(int) | Failed(int)
  type Caller = KnownClassic(int) | AnonymousClassic | KnownWeak(int) | AnonymousWeak
  type Reply = NoReply | Instance(int) | InitError(int) | Unwound | InProgress | TimedOut | Unregistered | Present | Absent
  type Registry = {
    entry: Entry,
    factories: int,
    owner: Reply,
    reentry: Reply,
    joiner: str,
    queued: str,
    contender: Reply,
    observed: Reply,
    classicDeadline: Reply,
  }
  type Startup = {
    attempted: List[int], failure: bool, terminated: bool, outcome: str, reported: str, selected: List[int],
  }
  type Wasm = { collected: List[int], declared: bool, expected: List[int], result: str, evaluated: List[int] }
  type State = { wasm: Wasm, mode: str, registry: Registry, startup: Startup }

  var state: State

  pure val reentryError = 2
  pure val coordinatorSystemMismatch = 3

  action init = state' = {
    mode: "fresh",
    wasm: { collected: [], declared: false, expected: [], result: "pending", evaluated: [] },
    registry: {
      entry: Empty, factories: 0, owner: NoReply, reentry: NoReply,
      joiner: "none", queued: "none", contender: NoReply, observed: NoReply, classicDeadline: NoReply,
    },
    startup: { attempted: [], failure: false, terminated: false, outcome: "none", reported: "none", selected: [] },
  }

  action open = all {
    state.mode == "fresh",
    state' = { ...state, mode: "live" },
  }

  action begin(creator: str): bool = all {
    state.mode == "live",
    state.registry.entry == Empty,
    state' = { ...state, registry: {
      ...state.registry, entry: Creating(creator), factories: state.registry.factories + 1, observed: NoReply,
    } },
  }

  pure def reply(entry: Entry, request: str): Reply = match entry {
    | Empty => if (request == "has") Absent else Unregistered
    | Creating(_) => if (request == "has") Absent else InProgress
    | Ready(instance) => if (request == "has") Present else Instance(instance)
    | Failed(error) => InitError(error)
  }

  pure def creating(entry: Entry): bool = match entry {
    | Creating(_) => true
    | _ => false
  }

  pure def reenters(caller: Caller, owner: Caller): bool = match caller {
    | KnownClassic(id) => owner == KnownClassic(id) or owner == KnownWeak(id)
    | AnonymousClassic => owner == AnonymousClassic
    | KnownWeak(id) => owner == KnownClassic(id) or owner == KnownWeak(id)
    | AnonymousWeak => false
  }

  // The model only needs two distinct known IDs. The factory and its nested
  // registration use 1, while an independent named waiter uses 2.
  pure def ownerCaller(creator: str): Caller =
    if (creator == "classic" or creator == "classicWithReentry") KnownClassic(1)
    else if (creator == "anonymousClassic") AnonymousClassic
    else if (creator == "anonymous") AnonymousWeak
    else KnownWeak(1)

  pure def joiningCaller(caller: str): Caller =
    if (caller == "classic" or caller == "lookup" or caller == "has") KnownClassic(2)
    else if (caller == "anonymousClassic") AnonymousClassic
    else if (caller == "anonymous") AnonymousWeak
    else KnownWeak(2)

  pure def mayWaitTyped(caller: Caller, owner: Caller): bool = match caller {
    | KnownWeak(id) => match owner {
        | KnownClassic(ownerId) => id != ownerId
        | KnownWeak(ownerId) => id != ownerId
        | _ => false
      }
    | _ => false
  }

  pure def mayWait(entry: Entry, caller: str): bool = match entry {
    | Creating(creator) => and {
        caller != "noSignal", caller != "typedNoSignal", caller != "none",
        caller == "typed" implies mayWaitTyped(joiningCaller(caller), ownerCaller(creator)),
        not(reenters(joiningCaller(caller), ownerCaller(creator))),
      }
    | _ => false
  }

  action queue(caller: str): bool = all {
    creating(state.registry.entry),
    state.registry.joiner == "none",
    val waits = mayWait(state.registry.entry, caller)
    state' = { ...state, registry: {
      ...state.registry,
      joiner: caller,
      queued: if (waits) "waiting" else "none",
      contender: if (waits) NoReply else InProgress,
    } },
  }

  pure def notified(queued: str): str = if (queued == "waiting") "notified" else queued

  action reenter = all {
    match state.registry.entry {
      | Creating(creator) => reenters(KnownWeak(1), ownerCaller(creator))
      | _ => false
    },
    state.registry.reentry == NoReply,
    val fails = Set(
      Creating("namedWithReentry"), Creating("typedWithReentry"), Creating("classicWithReentry"),
    ).contains(state.registry.entry)
    val queued = if (fails) notified(state.registry.queued) else state.registry.queued
    state' = { ...state, registry: {
      ...state.registry,
      entry: if (fails) Failed(reentryError) else state.registry.entry,
      reentry: if (fails) InitError(reentryError) else InProgress,
      observed: NoReply,
      queued: queued,
    } },
  }

  // Publication notifies a waiter even if the factory never returns a result.
  action finish(entry: Entry, owner: Reply): bool = {
    val saved = state.registry.reentry == InitError(reentryError)
    all {
      state.registry.owner == NoReply,
      creating(state.registry.entry) or saved,
      state' = { ...state, registry: {
        ...state.registry,
        entry: if (saved) state.registry.entry else entry,
        owner: if (saved and owner != Unwound) state.registry.reentry else owner,
        observed: NoReply,
        queued: notified(state.registry.queued),
      } },
    }
  }

  action complete(succeeds: bool): bool = all {
    val token = state.registry.factories
    val entry = if (succeeds) Ready(token) else Failed(token)
    finish(entry, reply(entry, "register")),
  }

  // Zero denotes the error recorded by unwinding the reservation. A classic
  // creation keeps the failure as well (ActorSystem.scala:1240-1245).
  action unwind = finish(Failed(0), Unwound)

  pure def resolveRequest(joiner: str): str =
    if (joiner == "has") "has"
    else if (joiner == "lookup") "lookup"
    else "register"

  action resolve = all {
    state.registry.queued == "notified",
    state' = { ...state, registry: {
      ...state.registry,
      contender: reply(state.registry.entry, resolveRequest(state.registry.joiner)),
      queued: "none",
    } },
  }

  action expire = all {
    state.registry.queued == "waiting",
    state.registry.joiner != "typed",
    state' = { ...state, registry: { ...state.registry, queued: "none", contender: TimedOut } },
  }

  // A classic caller using the configured deadline can expire while the
  // typed caller keeps waiting for the same reservation.
  action tickClassicDeadline = all {
    state.registry.queued == "waiting",
    state.registry.joiner == "typed",
    state.registry.classicDeadline == NoReply,
    state' = { ...state, registry: { ...state.registry, classicDeadline: TimedOut } },
  }

  action call(request: str): bool = all {
    state.mode == "live",
    request == "register" implies not(creating(state.registry.entry) or state.registry.entry == Empty),
    state' = { ...state, registry: { ...state.registry, observed: reply(state.registry.entry, request) } },
  }

  action registerCoordinator(owned: bool): bool = all {
    state.mode == "fresh",
    val entry = if (owned) Ready(1) else Failed(coordinatorSystemMismatch)
    state' = { ...state,
      mode: if (owned) "localCoordinator" else "foreignCoordinator",
      registry: { ...state.registry, entry: entry, factories: 1, owner: reply(entry, "register") },
    },
  }

  action retryCoordinator = all {
    state.mode == "localCoordinator" or state.mode == "foreignCoordinator",
    state' = { ...state, registry: { ...state.registry, observed: reply(state.registry.entry, "register") } },
  }

  // 1 is the shared ID, 2 fails, and 3 and 4 distinguish the two columns.
  pure val startupPlans = Set(
    ([], [1]), ([1, 1, 3], [1, 4]), ([1, 1, 3], [1, 2, 4]), ([1, 2, 3], [1, 4]),
  )

  pure def countId(ids: List[int], id: int): int =
    ids.foldl(0, (count, other) => if (id == other) count + 1 else count)

  pure def createAtStartup(attempted: List[int], id: int): List[int] =
    if (countId(attempted, 2) > 0 or countId(attempted, id) > 0) attempted else attempted.append(id)

  action boot(libraryIds: List[int], listedIds: List[int]): bool = all {
    state.mode == "fresh",
    val attempted = libraryIds.concat(listedIds).foldl([], (history, id) => createAtStartup(history, id))
    val failed = countId(attempted, 2) > 0
    state' = { ...state, mode: "startup", startup: {
      attempted: attempted, failure: failed, terminated: failed, outcome: "none", reported: "none", selected: [],
    } },
  }

  action bootLinked = boot([1, 1], [])

  // Events of the startup callbacks: 1 the prepared extension's factory,
  // 2 logging filter, 3 library extension, 4 user guardian, 5 configured
  // logger, 6 a run of the prepared extension's preparation, 7 a run of a
  // second extension's preparation. A system whose
  // typed use is fixed at creation prepares on every host, waitable or not,
  // after the filter, which cannot reach the system, and before the first
  // user actor. `outcome` is what the factory does and `reported` what the
  // creator of the system observes: a returned error fails the creation, a
  // panic unwinds out of it, and either ends the half-started system.
  action bootPrepared(outcome: str, waitable: bool): bool = all {
    state.mode == "fresh",
    val prepares = true
    val succeeds = outcome == "ok"
    val attempted = if (not(prepares)) [2, 5, 3, 4] else if (succeeds) [2, 6, 1, 5, 3, 4] else [2, 6, 1]
    state' = { ...state, mode: "preparedStartup", startup: {
      attempted: attempted, failure: not(succeeds), terminated: not(succeeds), outcome: outcome, reported: outcome,
      selected: [],
    } },
  }

  // A joined system's preparations: 6 and 8 prepare the extension of the
  // factory 1 in two different ways, 7 prepares a second extension and 9 a
  // third one, whose preparation fails.
  pure def extensionOf(event: int): int = if (event == 6 or event == 8) 1 else if (event == 7) 2 else 3

  pure def prepares(order: List[int], extension: int): bool =
    order.foldl(false, (found, other) => found or extensionOf(other) == extension)

  // Fraktor's preparation order keeps the first preparation of an extension
  // and drops a later one for the same extension.
  pure def keepFirst(order: List[int], event: int): List[int] =
    if (prepares(order, extensionOf(event))) order else order.append(event)

  pure def joinPreparations(first: List[int], later: List[int]): List[int] = later.foldl(first, (order, event) => keepFirst(order, event))

  // A preparation of the factory's extension creates it once, and a failing
  // preparation stops the system before the rest run.
  pure def runPreparations(order: List[int]): List[int] =
    order.foldl([], (events, event) =>
      if (countId(events, 9) > 0) events
      else if (extensionOf(event) == 1 and countId(events, 1) == 0) events.concat([event, 1])
      else events.append(event))

  // A typed constructor joins its own preparations with `then` and prepends
  // them to those the caller selected, which the caller also joined with `then`.
  action bootJoined(waitable: bool, typed: List[int], callers: List[int]): bool = all {
    state.mode == "fresh",
    val order = joinPreparations(joinPreparations([], typed), joinPreparations([], callers))
    val events = runPreparations(order)
    val stopped = countId(events, 9) > 0
    val outcome = if (stopped) "error" else "ok"
    state' = { ...state, mode: "joinedStartup", startup: {
      attempted: [2].concat(events).concat(if (stopped) [] else [5, 3]),
      failure: stopped, terminated: stopped, reported: outcome, outcome: outcome, selected: typed.concat(callers),
    } },
  }

  // The typed constructor's and the caller's preparations: a repeated one,
  // the same extension prepared in another way after a second extension, the
  // second extension first, and a failure in the middle.
  pure val joinedPlans = Set(([6], [7, 6, 7]), ([6], [7, 8]), ([7], [8, 6]), ([6], [9, 7]))

  // A classic system linked with typed keeps its order on every host.
  action bootClassic(waitable: bool): bool = all {
    state.mode == "fresh",
    state' = { ...state, mode: "classicStartup", startup: {
      attempted: [2, 5, 3], failure: false, terminated: false, outcome: "none", reported: "none", selected: [],
    } },
  }

  // The startup caller can observe its result and the termination
  // notification again once the system has started or failed to start.
  action observeStartup = all {
    Set("startup", "preparedStartup", "joinedStartup", "classicStartup").contains(state.mode),
    state' = state,
  }

  // Numbers identify distinct static addresses, not the extension IDs they evaluate.
  val collecting = Set("fresh", "wasm").contains(state.mode) and state.wasm.result == "pending"
  action collect(id: int): bool = all {
    collecting,
    val seen = state.wasm.collected
    val entries = if (countId(seen, id) == 0) seen.append(id) else seen
    state' = { ...state, mode: "wasm", wasm: { ...state.wasm, collected: entries } },
  }

  action expectEntries(entries: List[int]): bool = all {
    collecting,
    not(state.wasm.declared) or state.wasm.expected == entries,
    state' = { ...state, mode: "wasm", wasm: { ...state.wasm, declared: true, expected: entries } },
  }

  val manifestMatches = all {
    state.wasm.declared,
    state.wasm.expected.length() == state.wasm.collected.length(),
    state.wasm.collected.indices().forall(i => countId(state.wasm.expected, state.wasm.collected.nth(i)) == 1),
  }

  action validateWasm = all {
    collecting,
    state' = { ...state, mode: "wasm", wasm: { ...state.wasm,
      result: if (manifestMatches) "loaded" else "rejected",
      evaluated: if (manifestMatches) state.wasm.collected else [],
    } },
  }

  val wasmBeforeIds = all {
    Set(1, 2).forall(id => countId(state.wasm.collected, id) <= 1),
    (state.wasm.result == "loaded") implies manifestMatches,
    (state.wasm.result == "rejected") implies not(manifestMatches),
    state.wasm.evaluated == (if (state.wasm.result == "loaded") state.wasm.collected else []),
  }

  action step = any {
    { nondet id = Set(1, 2).oneOf()
      collect(id) },
    { nondet entries = Set([], [1], [1, 1], [1, 2]).oneOf()
      expectEntries(entries) },
    validateWasm,
    all { state.mode == "wasm", state.wasm.result != "pending", state' = state },
    open,
    {
      nondet creator = Set("classic", "classicWithReentry", "named", "namedWithReentry", "anonymous").oneOf()
      begin(creator)
    },
    {
      nondet caller = Set("classic", "other", "anonymous", "noSignal", "typed", "typedNoSignal", "lookup", "has").oneOf()
      queue(caller)
    },
    reenter,
    {
      nondet succeeds = Set(true, false).oneOf()
      complete(succeeds)
    },
    unwind, resolve, expire, tickClassicDeadline,
    {
      nondet request = Set("register", "lookup", "has").oneOf()
      call(request)
    },
    {
      nondet plan = startupPlans.oneOf()
      boot(plan._1, plan._2)
    },
    bootLinked, observeStartup,
    {
      nondet waitable = Set(true, false).oneOf()
      bootClassic(waitable)
    },
    {
      nondet waitable = Set(true, false).oneOf()
      nondet plan = joinedPlans.oneOf()
      bootJoined(waitable, plan._1, plan._2)
    },
    {
      nondet outcome = Set("ok", "error", "panic").oneOf()
      nondet waitable = Set(true, false).oneOf()
      bootPrepared(outcome, waitable)
    },
    {
      nondet owned = Set(true, false).oneOf()
      registerCoordinator(owned)
    },
    retryCoordinator,
  }

  val singleFactory = state.registry.factories == (if (state.registry.entry == Empty) 0 else 1)
  val unpublishedWhileCreating = creating(state.registry.entry) implies all {
    state.registry.owner == NoReply,
    Set(NoReply, InProgress, TimedOut).contains(state.registry.contender),
  }
  val distinctCallersWait = match state.registry.entry {
    | Creating(creator) =>
        (Set("classic", "other", "anonymous", "lookup", "has").contains(state.registry.joiner)
          or (Set("classic", "classicWithReentry", "named", "namedWithReentry", "typed", "typedWithReentry").contains(creator)
              and state.registry.joiner == "typed"))
          implies state.registry.contender != InProgress
    | _ => true
  }
  val completionNotifiesWaiter =
    state.registry.queued == "waiting" implies creating(state.registry.entry)
  val reentryFailureIsRetained = state.registry.reentry == InitError(reentryError)
    implies state.registry.entry == Failed(reentryError)
  val callersAgree = match state.registry.entry {
    | Empty => state.registry.owner == NoReply
    | Creating(_) => state.registry.owner == NoReply
    | Ready(instance) => all {
      state.registry.owner == Instance(instance),
      Set(NoReply, InProgress, TimedOut, Instance(instance), Present).contains(state.registry.contender),
    }
    | Failed(error) => all {
      if (error == reentryError) Set(NoReply, InitError(error), Unwound).contains(state.registry.owner)
        else state.registry.owner == (if (error == 0) Unwound else InitError(error)),
      Set(NoReply, InProgress, TimedOut, InitError(error)).contains(state.registry.contender),
    }
  }
  val readsAgree = {
    val observed = state.registry.observed
    observed == NoReply or match state.registry.entry {
      | Empty => observed == Unregistered or observed == Absent
      | Creating(_) => observed == InProgress or observed == Absent
      | Ready(instance) => observed == Instance(instance) or observed == Present
      | Failed(error) => observed == InitError(error)
    }
  }
  val coordinatorOwnership = all {
    state.mode == "localCoordinator" implies state.registry.entry == Ready(1),
    state.mode == "foreignCoordinator" implies state.registry.entry == Failed(coordinatorSystemMismatch),
  }
  val startupCreatesEachIdOnce =
    Set(1, 2, 3, 4).forall(id => countId(state.startup.attempted, id) <= 1)
  val startupStopsAtFailure = if (state.mode == "startup" and state.startup.failure)
    state.startup.attempted.nth(state.startup.attempted.length() - 1) == 2
    else true
  val startupResultMatchesFactory = state.mode == "startup" implies
    state.startup.failure == (countId(state.startup.attempted, 2) > 0)
  val startupFailureTerminates = state.startup.failure == state.startup.terminated
  val typedDoesNotExpire = state.registry.joiner == "typed" implies state.registry.contender != TimedOut
  val preparationPrecedesUserActors = state.mode == "preparedStartup" implies
    state.startup.attempted == (if (state.startup.failure) [2, 6, 1] else [2, 6, 1, 5, 3, 4])
  val preparationPanicStaysPanic = state.mode == "preparedStartup" implies
    state.startup.reported == state.startup.outcome
  // The first preparation of each selected extension, in selection order.
  pure def firstPreparations(selected: List[int]): List[int] =
    selected.foldl({ firsts: [], seen: Set() }, (acc, event) =>
      if (acc.seen.contains(extensionOf(event))) acc
      else { firsts: acc.firsts.append(event), seen: acc.seen.union(Set(extensionOf(event))) }).firsts
  pure def throughFailure(events: List[int]): List[int] =
    events.foldl([], (ran, event) => if (countId(ran, 9) > 0) ran else ran.append(event))
  val joinedRunsFirstPreparations = state.mode == "joinedStartup" implies all {
    state.startup.attempted.select(event => event >= 6) == throughFailure(firstPreparations(state.startup.selected)),
    state.startup.failure == (countId(state.startup.attempted, 9) > 0),
    state.startup.attempted.nth(0) == 2,
    countId(state.startup.attempted, 1) == (if (prepares(state.startup.attempted, 1)) 1 else 0),
  }
  val classicDoesNotPrepare = state.mode == "classicStartup" implies state.startup.attempted == [2, 5, 3]
  val invariant = all {
    singleFactory, unpublishedWhileCreating, distinctCallersWait, completionNotifiesWaiter,
    reentryFailureIsRetained, callersAgree, readsAgree, coordinatorOwnership,
    startupCreatesEachIdOnce, startupStopsAtFailure, startupResultMatchesFactory, startupFailureTerminates,
    typedDoesNotExpire, preparationPrecedesUserActors, preparationPanicStaysPanic, joinedRunsFirstPreparations,
    classicDoesNotPrepare, wasmBeforeIds,
  }

  run concurrentRegistrationTest = init
    .then(open).then(call("has")).expect(state.registry.observed == Absent)
    .then(call("lookup")).expect(state.registry.observed == Unregistered)
    .then(begin("named")).then(queue("other")).expect(state.registry.queued == "waiting")
    .then(complete(true)).then(resolve).expect(state.registry.contender == Instance(1) and invariant)
    .then(call("register")).expect(state.registry.observed == Instance(1))
    .then(call("lookup")).expect(state.registry.observed == Instance(1))
    .then(call("has")).expect(state.registry.observed == Present and invariant)

  run failedRegistrationTest = init
    .then(open).then(begin("named")).then(queue("other")).then(complete(false))
    .then(resolve).expect(state.registry.contender == InitError(1) and invariant)
    .then(call("register")).expect(state.registry.observed == InitError(1) and invariant)
    .then(call("lookup")).expect(state.registry.observed == InitError(1))
    .then(call("has")).expect(state.registry.observed == InitError(1) and invariant)

  run concurrentLookupTest = init
    .then(open).then(begin("named")).then(queue("lookup")).expect(state.registry.queued == "waiting")
    .then(complete(true)).then(resolve).expect(state.registry.contender == Instance(1) and invariant)
    .then(call("lookup")).expect(state.registry.observed == Instance(1) and invariant)

  run concurrentMembershipTest = init
    .then(open).then(begin("named")).then(queue("has")).expect(state.registry.queued == "waiting")
    .then(complete(false)).then(resolve).expect(state.registry.contender == InitError(1) and invariant)
    .then(call("has")).expect(state.registry.observed == InitError(1) and invariant)

  run anonymousRegistrationTest = init
    .then(open).then(begin("anonymous")).then(queue("anonymous")).expect(state.registry.queued == "waiting")
    .then(complete(true)).then(resolve).expect(state.registry.contender == Instance(1) and invariant)

  run anonymousWaiterWithNamedOwnerTest = init
    .then(open).then(begin("named")).then(queue("anonymous")).expect(state.registry.queued == "waiting")
    .then(complete(true)).then(resolve).expect(state.registry.contender == Instance(1) and invariant)

  run unwoundRegistrationTest = init
    .then(open).then(begin("anonymous")).then(queue("other")).then(unwind)
    .expect(state.registry.owner == Unwound and state.registry.queued == "notified")
    .then(resolve).expect(state.registry.contender == InitError(0))
    .then(call("register")).expect(state.registry.observed == InitError(0) and invariant)
    .then(call("lookup")).expect(state.registry.observed == InitError(0))

  run timedOutRegistrationTest = init
    .then(open).then(begin("named")).then(queue("other")).then(expire)
    .expect(state.registry.contender == TimedOut and state.registry.entry == Creating("named"))
    .then(complete(true)).then(call("register")).expect(state.registry.observed == Instance(1) and invariant)

  run reenteredRegistrationTest = init
    .then(open).then(begin("named")).then(reenter).expect(state.registry.reentry == InProgress)
    .then(complete(true)).then(call("register")).expect(state.registry.observed == Instance(1) and invariant)

  run reentryCallerTest = all {
    reenters(KnownClassic(1), KnownClassic(1)),
    not(reenters(KnownClassic(2), KnownClassic(1))),
    reenters(AnonymousClassic, AnonymousClassic),
    not(reenters(KnownClassic(1), AnonymousClassic)),
    not(reenters(AnonymousClassic, KnownClassic(1))),
    reenters(KnownWeak(1), KnownWeak(1)),
    not(reenters(KnownWeak(2), KnownWeak(1))),
    reenters(KnownWeak(1), KnownClassic(1)),
    reenters(KnownClassic(1), KnownWeak(1)),
    not(reenters(KnownWeak(2), KnownClassic(1))),
    not(reenters(KnownClassic(2), KnownWeak(1))),
    not(reenters(AnonymousWeak, KnownWeak(1))),
    not(reenters(KnownWeak(1), AnonymousWeak)),
    not(reenters(AnonymousWeak, AnonymousWeak)),
    not(reenters(AnonymousWeak, KnownClassic(1))),
    not(reenters(KnownClassic(1), AnonymousWeak)),
    mayWaitTyped(KnownWeak(2), KnownClassic(1)),
    not(mayWaitTyped(KnownWeak(1), KnownClassic(1))),
    not(mayWaitTyped(KnownWeak(2), AnonymousClassic)),
  }

  run reentryFailureWakesWaiterTest = init
    .then(open).then(begin("namedWithReentry")).then(queue("other")).then(reenter)
    .expect(state.registry.reentry == InitError(reentryError) and state.registry.queued == "notified" and invariant)
    .then(resolve).expect(state.registry.owner == NoReply and state.registry.contender == InitError(reentryError))
    .then(call("lookup")).expect(state.registry.observed == InitError(reentryError))
    .then(complete(true)).expect(state.registry.owner == InitError(reentryError) and invariant)
    .then(call("register")).expect(state.registry.observed == InitError(reentryError) and invariant)

  run reentryFailureSurvivesUnwindTest = init
    .then(open).then(begin("namedWithReentry")).then(queue("other")).then(reenter).then(unwind)
    .expect(state.registry.owner == Unwound and invariant)
    .then(resolve).expect(state.registry.contender == InitError(reentryError))
    .then(call("lookup")).expect(state.registry.observed == InitError(reentryError) and invariant)

  // A weak caller waits for classic creation; if classic unwinds, the waiter
  // is woken and receives the kept failure along with every later request (#151, #152).
  run classicUnwindTest = init
    .then(open).then(begin("classic")).then(queue("other")).expect(state.registry.queued == "waiting")
    .then(unwind).expect(
      state.registry.owner == Unwound and state.registry.entry == Failed(0)
        and state.registry.queued == "notified" and invariant
    )
    .then(resolve).expect(state.registry.contender == InitError(0) and invariant)
    .then(call("register")).expect(state.registry.observed == InitError(0) and invariant)
    .then(call("lookup")).expect(state.registry.observed == InitError(0))
    .then(call("has")).expect(state.registry.observed == InitError(0) and invariant)

  run classicAgainstWeakTest = init
    .then(open).then(begin("named")).then(queue("classic")).expect(state.registry.queued == "waiting")
    .then(complete(true)).then(resolve).expect(state.registry.contender == Instance(1) and invariant)
    .then(call("lookup")).expect(state.registry.observed == Instance(1) and invariant)

  run weakAgainstClassicTest = init
    .then(open).then(begin("classic")).then(queue("other")).expect(state.registry.queued == "waiting")
    .then(complete(true)).then(resolve).expect(state.registry.contender == Instance(1) and invariant)
    .then(call("lookup")).expect(state.registry.observed == Instance(1) and invariant)

  run typedAgainstClassicTest = init
    .then(open).then(begin("classic")).then(queue("typed")).then(tickClassicDeadline)
    .expect(state.registry.classicDeadline == TimedOut and state.registry.queued == "waiting")
    .then(complete(true)).then(resolve).expect(state.registry.contender == Instance(1) and invariant)

  run classicReentryTest = init
    .then(open).then(begin("classic")).then(reenter).expect(state.registry.reentry == InProgress)
    .then(complete(true)).then(call("register")).expect(state.registry.observed == Instance(1) and invariant)

  run classicReentryFailureWakesWaiterTest = init
    .then(open).then(begin("classicWithReentry")).then(queue("other")).then(reenter)
    .expect(state.registry.reentry == InitError(reentryError) and state.registry.queued == "notified" and invariant)
    .then(resolve).expect(state.registry.owner == NoReply and state.registry.contender == InitError(reentryError))
    .then(complete(true)).expect(state.registry.owner == InitError(reentryError) and invariant)
    .then(call("register")).expect(state.registry.observed == InitError(reentryError) and invariant)

  run classicConcurrentLookupTest = init
    .then(open).then(begin("classic")).then(queue("lookup")).expect(state.registry.queued == "waiting")
    .then(complete(true)).then(resolve).expect(state.registry.contender == Instance(1) and invariant)
    .then(call("lookup")).expect(state.registry.observed == Instance(1) and invariant)

  run classicConcurrentMembershipTest = init
    .then(open).then(begin("classic")).then(queue("has")).expect(state.registry.queued == "waiting")
    .then(complete(true)).then(resolve).expect(state.registry.contender == Present and invariant)
    .then(call("has")).expect(state.registry.observed == Present and invariant)

  run noWaitSignalTest = init
    .then(open).then(begin("named")).then(queue("noSignal")).expect(state.registry.contender == InProgress)
    .then(complete(true)).then(call("register")).expect(state.registry.observed == Instance(1) and invariant)

  run localCoordinatorRegistrationTest = init
    .then(registerCoordinator(true)).expect(state.registry.owner == Instance(1) and invariant)
    .then(retryCoordinator).expect(state.registry.observed == Instance(1) and invariant)

  run foreignCoordinatorRegistrationTest = init
    .then(registerCoordinator(false)).expect(state.registry.owner == InitError(coordinatorSystemMismatch) and invariant)
    .then(retryCoordinator).expect(state.registry.observed == InitError(coordinatorSystemMismatch) and invariant)

  run wasmRepeatedTest = init.then(collect(2)).then(collect(1)).then(collect(2))
    .then(expectEntries([1, 2])).then(expectEntries([1, 2])).then(validateWasm)
    .expect(state.wasm.evaluated == [2, 1] and invariant)
  run wasmLostTest = init.then(collect(1)).then(expectEntries([1, 2])).then(validateWasm)
    .expect(state.wasm.result == "rejected" and invariant)
  run wasmDuplicateTest = init.then(collect(1)).then(collect(2)).then(expectEntries([1, 1])).then(validateWasm)
    .expect(state.wasm.result == "rejected" and invariant)
  run wasmOmittedTest = init.then(validateWasm).expect(state.wasm.result == "rejected" and invariant)
  run wasmEmptyTest = init.then(expectEntries([])).then(validateWasm)
    .expect(state.wasm.result == "loaded" and invariant)

  run autoloadLibraryTest = init.then(bootLinked)
    .expect(state.startup == { attempted: [1], failure: false, terminated: false, outcome: "none", reported: "none", selected: [] })

  run autoloadListedTest = init.then(boot([], [1]))
    .expect(state.startup == { attempted: [1], failure: false, terminated: false, outcome: "none", reported: "none", selected: [] })

  run duplicateStartupTest = init.then(boot([1, 1, 3], [1, 4]))
    .expect(state.startup == { attempted: [1, 3, 4], failure: false, terminated: false, outcome: "none", reported: "none", selected: [] })

  run listedStartupFailureTest = init.then(boot([1, 1, 3], [1, 2, 4])).then(observeStartup)
    .expect(state.startup == { attempted: [1, 3, 2], failure: true, terminated: true, outcome: "none", reported: "none", selected: [] })

  run libraryStartupFailureTest = init.then(boot([1, 2, 3], [1, 4])).then(observeStartup)
    .expect(state.startup == { attempted: [1, 2], failure: true, terminated: true, outcome: "none", reported: "none", selected: [] })

  run typedPastDeadlineTest = init
    .then(open).then(begin("typed")).then(queue("typed")).then(tickClassicDeadline)
    .expect(state.registry.classicDeadline == TimedOut and state.registry.queued == "waiting")
    .then(complete(true)).then(resolve).expect(state.registry.contender == Instance(1) and invariant)

  run typedFailureAfterDeadlineTest = init
    .then(open).then(begin("typed")).then(queue("typed")).then(tickClassicDeadline)
    .expect(state.registry.classicDeadline == TimedOut and invariant)
    .then(complete(false)).then(resolve).expect(state.registry.contender == InitError(1) and invariant)

  run typedReentryTest = init
    .then(open).then(begin("typedWithReentry")).then(queue("typed")).then(reenter)
    .then(resolve).then(complete(true)).expect(state.registry.contender == InitError(reentryError) and invariant)

  run typedUnwindTest = init
    .then(open).then(begin("typed")).then(queue("typed")).then(unwind).then(resolve)
    .expect(state.registry.contender == InitError(0) and invariant)

  // A system that did not prepare and runs on a host that cannot wait without
  // a deadline: a typed caller that meets the creation in progress gets the
  // in-progress error instead of the shared result (#2598, unresolved).
  run unpreparedNoSignalTypedTest = init
    .then(open).then(begin("typed")).then(queue("typedNoSignal")).expect(state.registry.contender == InProgress)
    .then(complete(true)).then(call("register")).expect(state.registry.observed == Instance(1) and invariant)

  run preparedStartupTest = init.then(bootPrepared("ok", true)).then(observeStartup).expect(invariant)
  run preparedNoSignalStartupTest = init.then(bootPrepared("ok", false)).then(observeStartup).expect(invariant)
  run failedPreparationTest = init.then(bootPrepared("error", false)).then(observeStartup).expect(invariant)
  run panickedPreparationTest = init.then(bootPrepared("panic", true)).then(observeStartup)
    .expect(state.startup.reported == "panic" and state.startup.terminated and invariant)
  run joinedPreparationStartupTest = init.then(bootJoined(false, [6], [7, 6, 7])).then(observeStartup)
    .expect(state.startup.attempted == [2, 6, 1, 7, 5, 3] and invariant)
  run joinedSameExtensionTest = init.then(bootJoined(true, [6], [7, 8])).then(observeStartup)
    .expect(state.startup.attempted == [2, 6, 1, 7, 5, 3] and invariant)
  run joinedReversedOrderTest = init.then(bootJoined(false, [7], [8, 6])).then(observeStartup)
    .expect(state.startup.attempted == [2, 7, 8, 1, 5, 3] and invariant)
  run joinedFailureTest = init.then(bootJoined(true, [6], [9, 7])).then(observeStartup)
    .expect(state.startup.attempted == [2, 6, 1, 9] and state.startup.terminated and invariant)
  run unpreparedClassicStartupTest = init.then(bootClassic(true)).then(observeStartup).expect(invariant)
  run unpreparedNoSignalClassicStartupTest = init.then(bootClassic(false)).then(observeStartup).expect(invariant)
}
