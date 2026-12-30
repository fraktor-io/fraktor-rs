// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0 sources: ActorSystem.scala:722-741,1090-1112,1199-1290
// and ExtensionSpec.scala:71-110,123-162. Typed ExtensionsImpl.scala:88-137
// describes the same publication and wake protocol. The classic latch and
// CreationTimeout come from ActorSystem.scala:1208-1222. Fraktor's separate
// re-entry check follows crates/actor/domain/src/extension/extension_caller.rs:28-39.
// Typed loads the receptionist eagerly as a library extension (actor-typed
// reference.conf:20-21, ActorSystemAdapter.scala:173-185); #2598 prepares it
// only for systems whose typed use is fixed at creation. The behavior of the user
// guardian of such a system begins when the system has started (typed
// ActorSystem.scala:313-323, GuardianStartupBehavior.scala:37-54,
// GuardianStartupSpec.scala:53-71).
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

  // Split independent state variables so Apalache prunes untouched invariants
  // per transition and avoids rebuilding records on every step.
  var mode: str
  var wasm: Wasm
  var entry: Entry
  var factories: int
  var owner: Reply
  var reentry: Reply
  var joiner: str
  var queued: str
  var contender: Reply
  var observed: Reply
  var classicDeadline: Reply
  var startup: Startup

  // Derived combined views for `run` tests; `step` and invariants read variables directly.
  val registry: Registry = {
    entry: entry, factories: factories, owner: owner, reentry: reentry,
    joiner: joiner, queued: queued, contender: contender,
    observed: observed, classicDeadline: classicDeadline,
  }
  val state: State = { wasm: wasm, mode: mode, registry: registry, startup: startup }

  pure val reentryError = 2
  pure val coordinatorSystemMismatch = 3

  action init = all {
    mode' = "fresh",
    wasm' = { collected: [], declared: false, expected: [], result: "pending", evaluated: [] },
    entry' = Empty,
    factories' = 0,
    owner' = NoReply,
    reentry' = NoReply,
    joiner' = "none",
    queued' = "none",
    contender' = NoReply,
    observed' = NoReply,
    classicDeadline' = NoReply,
    startup' = { attempted: [], failure: false, terminated: false, outcome: "none", reported: "none", selected: [] },
  }

  action keepWasmStartup = all { wasm' = wasm, startup' = startup }
  action keepModeWasmStartup = all { mode' = mode, wasm' = wasm, startup' = startup }
  action keepReg = all {
    entry' = entry, factories' = factories, owner' = owner, reentry' = reentry,
    joiner' = joiner, queued' = queued, contender' = contender,
    observed' = observed, classicDeadline' = classicDeadline,
  }

  action open = all {
    mode == "fresh",
    mode' = "live",
    keepReg,
    keepWasmStartup,
  }

  action begin(creator: str): bool = all {
    mode == "live",
    entry == Empty,
    entry' = Creating(creator),
    factories' = factories + 1,
    owner' = owner,
    reentry' = reentry,
    joiner' = joiner,
    queued' = queued,
    contender' = contender,
    observed' = NoReply,
    classicDeadline' = classicDeadline,
    keepModeWasmStartup,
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
    creating(entry),
    joiner == "none",
    val waits = mayWait(entry, caller)
    all {
      entry' = entry,
      factories' = factories,
      owner' = owner,
      reentry' = reentry,
      joiner' = caller,
      queued' = if (waits) "waiting" else "none",
      contender' = if (waits) NoReply else InProgress,
      observed' = observed,
      classicDeadline' = classicDeadline,
      keepModeWasmStartup,
    },
  }

  pure def notified(q: str): str = if (q == "waiting") "notified" else q

  action reenter = all {
    match entry {
      | Creating(creator) => reenters(KnownWeak(1), ownerCaller(creator))
      | _ => false
    },
    reentry == NoReply,
    val fails = entry == Creating("namedWithReentry")
      or entry == Creating("typedWithReentry")
      or entry == Creating("classicWithReentry")
    val nextQueued = if (fails) notified(queued) else queued
    all {
      entry' = if (fails) Failed(reentryError) else entry,
      factories' = factories,
      owner' = owner,
      reentry' = if (fails) InitError(reentryError) else InProgress,
      joiner' = joiner,
      queued' = nextQueued,
      contender' = contender,
      observed' = NoReply,
      classicDeadline' = classicDeadline,
      keepModeWasmStartup,
    },
  }

  // Publication notifies a waiter even if the factory never returns a result.
  action finish(nextEntry: Entry, nextOwner: Reply): bool = {
    val saved = reentry == InitError(reentryError)
    all {
      owner == NoReply,
      creating(entry) or saved,
      entry' = if (saved) entry else nextEntry,
      factories' = factories,
      owner' = if (saved and nextOwner != Unwound) reentry else nextOwner,
      reentry' = reentry,
      joiner' = joiner,
      queued' = notified(queued),
      contender' = contender,
      observed' = NoReply,
      classicDeadline' = classicDeadline,
      keepModeWasmStartup,
    }
  }

  action complete(succeeds: bool): bool = all {
    val token = factories
    val nextEntry = if (succeeds) Ready(token) else Failed(token)
    finish(nextEntry, reply(nextEntry, "register")),
  }

  // Zero denotes the error recorded by unwinding the reservation. A classic
  // creation keeps the failure as well (ActorSystem.scala:1240-1245).
  action unwind = finish(Failed(0), Unwound)

  pure def resolveRequest(j: str): str =
    if (j == "has") "has"
    else if (j == "lookup") "lookup"
    else "register"

  pure def resolveFactories(f: int): int = f

  action resolve = all {
    queued == "notified",
    entry' = entry,
    factories' = resolveFactories(factories),
    owner' = owner,
    reentry' = reentry,
    joiner' = joiner,
    queued' = "none",
    contender' = reply(entry, resolveRequest(joiner)),
    observed' = observed,
    classicDeadline' = classicDeadline,
    keepModeWasmStartup,
  }

  action expire = all {
    queued == "waiting",
    joiner != "typed",
    entry' = entry,
    factories' = factories,
    owner' = owner,
    reentry' = reentry,
    joiner' = joiner,
    queued' = "none",
    contender' = TimedOut,
    observed' = observed,
    classicDeadline' = classicDeadline,
    keepModeWasmStartup,
  }

  // A classic caller using the configured deadline can expire while the
  // typed caller keeps waiting for the same reservation.
  action tickClassicDeadline = all {
    queued == "waiting",
    joiner == "typed",
    classicDeadline == NoReply,
    entry' = entry,
    factories' = factories,
    owner' = owner,
    reentry' = reentry,
    joiner' = joiner,
    queued' = queued,
    contender' = contender,
    observed' = observed,
    classicDeadline' = TimedOut,
    keepModeWasmStartup,
  }

  pure def callFactories(e: Entry, req: str, f: int): int = f
  pure def callObserved(e: Entry, req: str, f: int): Reply = reply(e, req)

  action call(request: str): bool = all {
    mode == "live",
    request == "register" implies not(creating(entry) or entry == Empty),
    entry' = entry,
    factories' = callFactories(entry, request, factories),
    owner' = owner,
    reentry' = reentry,
    joiner' = joiner,
    queued' = queued,
    contender' = contender,
    observed' = callObserved(entry, request, factories),
    classicDeadline' = classicDeadline,
    keepModeWasmStartup,
  }

  action registerCoordinator(owned: bool): bool = all {
    mode == "fresh",
    val nextEntry = if (owned) Ready(1) else Failed(coordinatorSystemMismatch)
    all {
      mode' = if (owned) "localCoordinator" else "foreignCoordinator",
      entry' = nextEntry,
      factories' = 1,
      owner' = reply(nextEntry, "register"),
      reentry' = reentry,
      joiner' = joiner,
      queued' = queued,
      contender' = contender,
      observed' = observed,
      classicDeadline' = classicDeadline,
      keepWasmStartup,
    },
  }

  action retryCoordinator = all {
    mode == "localCoordinator" or mode == "foreignCoordinator",
    entry' = entry,
    factories' = factories,
    owner' = owner,
    reentry' = reentry,
    joiner' = joiner,
    queued' = queued,
    contender' = contender,
    observed' = reply(entry, "register"),
    classicDeadline' = classicDeadline,
    keepModeWasmStartup,
  }

  // 1 is the shared ID, 2 fails, and 3 and 4 distinguish the two columns.
  pure val startupPlans = Set(
    ([], [1]), ([1, 1], []), ([1, 1, 3], [1, 4]), ([1, 1, 3], [1, 2, 4]), ([1, 2, 3], [1, 4]),
  )

  pure def countId(ids: List[int], id: int): int =
    ids.foldl(0, (count, other) => if (id == other) count + 1 else count)

  pure def createAtStartup(attempted: List[int], id: int): List[int] =
    if (countId(attempted, 2) > 0 or countId(attempted, id) > 0) attempted else attempted.append(id)

  action boot(libraryIds: List[int], listedIds: List[int]): bool = all {
    mode == "fresh",
    val attempted = libraryIds.concat(listedIds).foldl([], (history, id) => createAtStartup(history, id))
    val failed = countId(attempted, 2) > 0
    all {
      mode' = "startup",
      startup' = {
        attempted: attempted, failure: failed, terminated: failed, outcome: "none", reported: "none", selected: [],
      },
      wasm' = wasm,
      keepReg,
    },
  }

  action bootLinked = boot([1, 1], [])

  // Events of the startup callbacks: 1 the prepared extension's factory,
  // 2 logging filter, 3 library extension, 4 the behavior of the user
  // guardian, 5 configured logger, 6 a run of the prepared extension's
  // preparation, 7 a run of a second extension's preparation. A system whose
  // typed use is fixed at creation prepares on every host, waitable or not,
  // after the filter, which cannot reach the system, and before the configured
  // loggers and the behavior of the user guardian. The cell of that guardian
  // starts before the loggers (ActorRefProvider.scala:620-628) and only waits,
  // so 4 is no event of it; `system_start_contract.qnt` has the start of the
  // cell. `outcome` is what the factory does and `reported` what the
  // creator of the system observes: a returned error fails the creation, a
  // panic unwinds out of it, and either ends the half-started system.
  action bootPrepared(outcome: str, waitable: bool): bool = all {
    mode == "fresh",
    val prepares = true
    val succeeds = outcome == "ok"
    val attempted = if (not(prepares)) [2, 5, 3, 4] else if (succeeds) [2, 6, 1, 5, 3, 4] else [2, 6, 1]
    all {
      mode' = "preparedStartup",
      startup' = {
        attempted: attempted, failure: not(succeeds), terminated: not(succeeds), outcome: outcome, reported: outcome,
        selected: [],
      },
      wasm' = wasm,
      keepReg,
    },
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
    mode == "fresh",
    val order = joinPreparations(joinPreparations([], typed), joinPreparations([], callers))
    val events = runPreparations(order)
    val stopped = countId(events, 9) > 0
    val outcome = if (stopped) "error" else "ok"
    all {
      mode' = "joinedStartup",
      startup' = {
        attempted: [2].concat(events).concat(if (stopped) [] else [5, 3]),
        failure: stopped, terminated: stopped, reported: outcome, outcome: outcome, selected: typed.concat(callers),
      },
      wasm' = wasm,
      keepReg,
    },
  }

  // The typed constructor's and the caller's preparations: a repeated one,
  // the same extension prepared in another way after a second extension, the
  // second extension first, and a failure in the middle.
  pure val joinedPlans = Set(([6], [7, 6, 7]), ([6], [7, 8]), ([7], [8, 6]), ([6], [9, 7]))

  // A classic system linked with typed keeps its order on every host.
  action bootClassic(waitable: bool): bool = all {
    mode == "fresh",
    mode' = "classicStartup",
    startup' = {
      attempted: [2, 5, 3], failure: false, terminated: false, outcome: "none", reported: "none", selected: [],
    },
    wasm' = wasm,
    keepReg,
  }

  // The startup caller can observe its result and the termination
  // notification again once the system has started or failed to start.
  action observeStartup = all {
    mode == "startup" or mode == "preparedStartup" or mode == "joinedStartup" or mode == "classicStartup",
    mode' = mode,
    wasm' = wasm,
    keepReg,
    startup' = startup,
  }

  // Numbers identify distinct static addresses, not the extension IDs they evaluate.
  val collecting = (mode == "fresh" or mode == "wasm") and wasm.result == "pending"

  pure def nextWasmCollected(seen: List[int], id: int): List[int] =
    if (countId(seen, id) == 0) seen.append(id) else seen

  pure def nextWasmEvaluated(matched: bool, collected: List[int]): List[int] =
    if (matched) collected else []

  action collect(id: int): bool = all {
    collecting,
    mode' = "wasm",
    wasm' = { ...wasm, collected: nextWasmCollected(wasm.collected, id) },
    keepReg,
    startup' = startup,
  }

  action expectEntries(entries: List[int]): bool = all {
    collecting,
    not(wasm.declared) or wasm.expected == entries,
    mode' = "wasm",
    wasm' = { ...wasm, declared: true, expected: entries },
    keepReg,
    startup' = startup,
  }

  val manifestMatches = all {
    wasm.declared,
    wasm.expected.length() == wasm.collected.length(),
    (wasm.collected.length() == 0)
      or (wasm.collected.length() == 1 and wasm.expected[0] == wasm.collected[0])
      or (wasm.collected.length() == 2 and wasm.collected[0] != wasm.collected[1] and (
        (wasm.expected[0] == wasm.collected[0] and wasm.expected[1] == wasm.collected[1])
          or (wasm.expected[0] == wasm.collected[1] and wasm.expected[1] == wasm.collected[0])
      )),
  }

  action validateWasm = all {
    collecting,
    mode' = "wasm",
    wasm' = { ...wasm,
      result: if (manifestMatches) "loaded" else "rejected",
      evaluated: nextWasmEvaluated(manifestMatches, wasm.collected),
    },
    keepReg,
    startup' = startup,
  }

  val wasmBeforeIds = all {
    wasm.collected.length() <= 2,
    wasm.collected.length() < 2 or wasm.collected[0] != wasm.collected[1],
    (wasm.result == "loaded") implies manifestMatches,
    (wasm.result == "rejected") implies not(manifestMatches),
    wasm.evaluated == (if (wasm.result == "loaded") wasm.collected else []),
  }

  // Separate Step-1 Wasm start (`mode == "fresh" -> "wasm"`) from steady-state
  // `wasmStep` (`mode == "wasm"`, `mode' = mode`) so Apalache prunes startup and
  // coordinator invariants on every subsequent Wasm transition.
  action startWasm = {
    // 0: collect(1), 1: collect(2), 2..5: expectEntries, 6: validateWasm
    nondet op = 0.to(6).oneOf()
    val isCollect = op <= 1
    val isExpect = op >= 2 and op <= 5
    val isValidate = op == 6
    val id = if (op == 0) 1 else 2
    val entries = if (op == 2) [] else if (op == 3) [1] else if (op == 4) [1, 1] else [1, 2]
    val ok = manifestMatches
    all {
      mode == "fresh",
      mode' = "wasm",
      wasm' = {
        collected: if (isCollect) nextWasmCollected(wasm.collected, id) else wasm.collected,
        declared: if (isExpect) true else wasm.declared,
        expected: if (isExpect) entries else wasm.expected,
        result: if (isValidate) (if (ok) "loaded" else "rejected") else wasm.result,
        evaluated: if (isValidate) nextWasmEvaluated(ok, wasm.collected) else wasm.evaluated,
      },
      keepReg,
      startup' = startup,
    }
  }

  action wasmStep = {
    // 0: collect(1), 1: collect(2), 2..5: expectEntries, 6: validateWasm, 7: stutter
    nondet op = 0.to(7).oneOf()
    val isCollect = op <= 1
    val isExpect = op >= 2 and op <= 5
    val isValidate = op == 6
    val isStutter = op == 7
    val id = if (op == 0) 1 else 2
    val entries = if (op == 2) [] else if (op == 3) [1] else if (op == 4) [1, 1] else [1, 2]
    val ok = manifestMatches
    all {
      mode == "wasm",
      if (isStutter) wasm.result != "pending"
      else (wasm.result == "pending" and (not(isExpect) or not(wasm.declared) or wasm.expected == entries)),
      mode' = mode,
      wasm' = if (isStutter) wasm else {
        collected: if (isCollect) nextWasmCollected(wasm.collected, id) else wasm.collected,
        declared: if (isExpect) true else wasm.declared,
        expected: if (isExpect) entries else wasm.expected,
        result: if (isValidate) (if (ok) "loaded" else "rejected") else wasm.result,
        evaluated: if (isValidate) nextWasmEvaluated(ok, wasm.collected) else wasm.evaluated,
      },
      keepReg,
      startup' = startup,
    }
  }

  action resolveOrExpire = {
    val isResolve = queued == "notified"
    all {
      isResolve or (queued == "waiting" and joiner != "typed"),
      entry' = entry,
      factories' = if (isResolve) resolveFactories(factories) else factories,
      owner' = owner,
      reentry' = reentry,
      joiner' = joiner,
      queued' = "none",
      contender' = if (isResolve) reply(entry, resolveRequest(joiner)) else TimedOut,
      observed' = observed,
      classicDeadline' = classicDeadline,
      keepModeWasmStartup,
    }
  }

  action readStep = {
    nondet request = Set("register", "lookup", "has").oneOf()
    val isLive = mode == "live"
    val isCoord = mode == "localCoordinator" or mode == "foreignCoordinator"
    all {
      (isLive and (request == "register" implies not(creating(entry) or entry == Empty)))
        or (isCoord and request == "register"),
      entry' = entry,
      factories' = if (isLive) callFactories(entry, request, factories) else factories,
      owner' = owner,
      reentry' = reentry,
      joiner' = joiner,
      queued' = queued,
      contender' = contender,
      observed' = if (isLive) callObserved(entry, request, factories) else reply(entry, "register"),
      classicDeadline' = classicDeadline,
      keepModeWasmStartup,
    }
  }

  action step = any {
    startWasm,
    wasmStep,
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
    unwind,
    resolveOrExpire,
    tickClassicDeadline,
    readStep,
    {
      nondet plan = startupPlans.oneOf()
      boot(plan._1, plan._2)
    },
    observeStartup,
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
  }

  val singleFactory = factories == (if (entry == Empty) 0 else 1)
  val unpublishedWhileCreating = creating(entry) implies all {
    owner == NoReply,
    contender == NoReply or contender == InProgress or contender == TimedOut,
  }
  val distinctCallersWait = match entry {
    | Creating(creator) =>
        ((joiner == "classic" or joiner == "other"
          or joiner == "anonymous" or joiner == "lookup"
          or joiner == "has")
          or ((creator == "classic" or creator == "classicWithReentry" or creator == "named"
              or creator == "namedWithReentry" or creator == "typed" or creator == "typedWithReentry")
              and joiner == "typed"))
          implies contender != InProgress
    | _ => true
  }
  val completionNotifiesWaiter =
    queued == "waiting" implies creating(entry)
  val reentryFailureIsRetained = reentry == InitError(reentryError)
    implies entry == Failed(reentryError)
  val callersAgree = match entry {
    | Empty => owner == NoReply
    | Creating(_) => owner == NoReply
    | Ready(instance) => all {
      owner == Instance(instance),
      contender == NoReply or contender == InProgress
        or contender == TimedOut or contender == Instance(instance)
        or contender == Present,
    }
    | Failed(error) => all {
      if (error == reentryError)
        owner == NoReply or owner == InitError(error) or owner == Unwound
      else owner == (if (error == 0) Unwound else InitError(error)),
      contender == NoReply or contender == InProgress
        or contender == TimedOut or contender == InitError(error),
    }
  }
  val readsAgree =
    observed == NoReply or match entry {
      | Empty => observed == Unregistered or observed == Absent
      | Creating(_) => observed == InProgress or observed == Absent
      | Ready(instance) => observed == Instance(instance) or observed == Present
      | Failed(error) => observed == InitError(error)
    }
  val coordinatorOwnership = all {
    mode == "localCoordinator" implies entry == Ready(1),
    mode == "foreignCoordinator" implies entry == Failed(coordinatorSystemMismatch),
  }
  val startupCreatesEachIdOnce = all {
    countId(startup.attempted, 1) <= 1,
    countId(startup.attempted, 2) <= 1,
    countId(startup.attempted, 3) <= 1,
    countId(startup.attempted, 4) <= 1,
  }
  val startupStopsAtFailure = if (mode == "startup" and startup.failure)
    startup.attempted.nth(startup.attempted.length() - 1) == 2
    else true
  val startupResultMatchesFactory = mode == "startup" implies
    startup.failure == (countId(startup.attempted, 2) > 0)
  val startupFailureTerminates = startup.failure == startup.terminated
  val typedDoesNotExpire = joiner == "typed" implies contender != TimedOut
  val preparationPrecedesUserActors = mode == "preparedStartup" implies
    startup.attempted == (if (startup.failure) [2, 6, 1] else [2, 6, 1, 5, 3, 4])
  val preparationPanicStaysPanic = mode == "preparedStartup" implies
    startup.reported == startup.outcome
  // The first preparation of each selected extension, in selection order.
  pure def firstPreparations(selected: List[int]): List[int] =
    selected.foldl([], (firsts, event) =>
      if (prepares(firsts, extensionOf(event))) firsts else firsts.append(event))
  pure def throughFailure(events: List[int]): List[int] =
    events.foldl([], (ran, event) => if (countId(ran, 9) > 0) ran else ran.append(event))
  val joinedRunsFirstPreparations = mode == "joinedStartup" implies all {
    startup.attempted.select(event => event >= 6) == throughFailure(firstPreparations(startup.selected)),
    startup.failure == (countId(startup.attempted, 9) > 0),
    startup.attempted.nth(0) == 2,
    countId(startup.attempted, 1) == (if (prepares(startup.attempted, 1)) 1 else 0),
  }
  val classicDoesNotPrepare = mode == "classicStartup" implies startup.attempted == [2, 5, 3]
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
