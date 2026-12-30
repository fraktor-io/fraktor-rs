// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// How a system ends, as its users see it: which actors stop and in which order, when
// the termination hooks are told, when the callbacks of `registerOnTermination` run,
// and when `whenTerminated` completes.
//
// The specs of Pekko v2.0.0 that say so:
// - actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala: the
//   callbacks run in the reverse of the order in which they were registered
//   (:215-235). `whenTerminated` completes after them (:237-250), and not before the
//   system has ended (:252-264). A callback is refused after that (:266-273). One that
//   comes while the system ends is refused or runs, and never both (:275-290). A
//   system ends when its `/user` fails (:331-337).
// - testkit/src/test/scala/org/apache/pekko/testkit/PekkoSpecSpec.scala:64-74: a
//   `PoisonPill` for `/` ends the system too, and the callbacks run.
//
// Those specs leave the rest to the code, which is below
// actor/src/main/scala/org/apache/pekko/actor:
// - An actor that stops asks its children to stop, waits for them, and then runs its
//   `postStop` (`dungeon/FaultHandling.scala:180-212`, `:247-276`). One that handles a
//   message returns from it first (`dispatch/Mailbox.scala:287-290` in `pekko`).
// - `/system` watches `/user`. When `/user` has stopped, it tells the hooks that have
//   registered, and it stops when each of them has answered or stopped. While it waits
//   for them it handles no `StopChild` and no registration
//   (`ActorRefProvider.scala:338-381`).
// - A `/user` or a `/system` that fails is stopped, and that is no failure of the
//   system (`ActorRefProvider.scala:525-529`). `/` watches `/system` and stops after it
//   (`:322-333`, `:620-627`), which stops `/user` if it still runs.
// - A `/` that stops or fails asks `/system` and `/user` to stop at the same time. So
//   nobody tells the hooks.
// - The parent of `/` completes `whenTerminated` when it hears that `/` has stopped. If
//   `/` has failed, it does not listen any more (`ActorRefProvider.scala:455-494`). So
//   `whenTerminated` never completes then, and no callback runs. As the callbacks have
//   not run, further ones are still accepted (`ActorSystem.scala:1335-1364`).
//
// Left open, as in Pekko:
// - Which branch stops first when `/` stops or fails. `log` leaves `daemon` out then.
// - In which order the hooks are told. They share the entry "hooks" in `log`.
//
// Rust adds one thing that a user can see. A callback that is refused is dropped with
// everything that it holds, and that may call the system back. `dropped` counts it
// when such a call has returned. In Pekko the garbage collector takes it.
//
// Not modelled: the coordinated shutdown, which `terminate` runs first, the events of
// a failure, a callback that fails, and a system that is dropped.
//
// `system_termination_rules` says what a user sees and what holds for it in itself.
// `system_termination` is the model. It also knows what has been asked of the system,
// and its invariant says how the end answers that.
module system_termination_rules {
  // What a user sees of the system after a step.
  type Observation = {
    log: List[str],
    stopped: Set[str],
    told: str -> int,
    unhandled: int,
    refused: int,
    dropped: int,
    outcome: str,
  }

  pure val HOOKS = Set("hookA", "hookB")

  pure def logged(log: List[str], entry: str): bool = log.indices().exists(i => log[i] == entry)

  // Both guardians stop before `/`, and everybody below a guardian before it.
  pure def stopsFromBelow(seen: Observation): bool = and {
    seen.stopped.contains("root") implies Set("user", "system").subseteq(seen.stopped),
    seen.stopped.contains("system") implies HOOKS.union(Set("daemon")).subseteq(seen.stopped),
    seen.stopped.contains("user") implies seen.stopped.contains("parent"),
    seen.stopped.contains("parent") implies seen.stopped.contains("leaf"),
  }

  // No callback is refused before the end.
  pure def refusesOnlyAfterTheEnd(seen: Observation): bool = seen.refused > 0 implies seen.outcome == "ok"

  pure def dropsWhatItRefuses(seen: Observation): bool = seen.dropped == seen.refused

  pure def contractHolds(seen: Observation): bool = and {
    stopsFromBelow(seen),
    // `whenTerminated` is seen to complete exactly when the end has completed.
    logged(seen.log, "whenTerminated") == (seen.outcome == "ok"),
    refusesOnlyAfterTheEnd(seen),
    dropsWhatItRefuses(seen),
  }
}

module system_termination {
  import system_termination_rules.*

  // What happens at a step, for the replay (`mbt::actionTaken` as a sum type).
  type Input =
    // The system runs. It has the top-level actor `parent` with its child `leaf`, and
    // `/system` has the actors `daemon`, `hookA` and `hookB`.
    | Start
    // Somebody registers a callback. It may register another one when it runs.
    | RegisterCallback({ registers: bool })
    // A hook registers with `/system`, answers it, or stops itself.
    | RegisterHook({ hook: str })
    | AnswerHook({ hook: str })
    | StopHook({ hook: str })
    // Somebody asks the system to stop an actor.
    | StopActor({ actor: str })
    // The leaf takes a message. While it handles it, it may register a callback, and
    // it may ask the system to terminate.
    | TellLeaf({ registers: bool, terminates: bool })
    // Somebody ends the system in this way.
    | End({ way: str })
    | Idle

  type State = {
    // What happens, in this order. The leaf takes its message ("receive") and returns
    // from it ("returned"). An actor runs its `postStop` (its name). The hooks are told
    // ("hooks"). A callback runs (its name). `whenTerminated` completes.
    log: List[str],
    // Who has stopped, as it is told to somebody outside who watches them all.
    stopped: Set[str],
    // How often each hook has been told.
    told: str -> int,
    // The messages that `/system` left unhandled.
    unhandled: int,
    // The callbacks that were refused, and those of them that have been dropped.
    refused: int,
    dropped: int,
    // How `whenTerminated` has completed: "" while it has not, and "ok".
    outcome: str,

    // The rest is known to the model alone.
    // How many callbacks have been accepted (0..3), and how many of them register
    // another callback when they run.
    callbackCount: int,
    registeringCallbacks: int,
    // The hooks that have registered and have neither answered nor stopped.
    hooks: Set[str],
    // The hooks that `/system` had to tell.
    toTell: Set[str],
    // Which guardian went first: "", "/user", "/system" or "/".
    first: str,
    // How long `log` was then.
    begun: int,
    // Whether `/system` was stopped, so that it waited for nobody.
    forced: bool,
    rootFailed: bool,
  }

  var now: State
  var input: Input

  pure val ACTORS = Set("leaf", "parent", "daemon")

  // Somebody calls `terminate`, or tells a guardian a `Kill` or a `PoisonPill`.
  pure val USER_WAYS = Set("terminate", "killUser")
  pure val ROOT_WAYS = Set("poisonRoot", "killRoot")
  pure val ALL_WAYS = USER_WAYS.union(Set("killSystem")).union(ROOT_WAYS)

  pure def accept(s: State, registers: bool): State = {
    ...s,
    callbackCount: s.callbackCount + 1,
    registeringCallbacks: if (registers) s.registeringCallbacks + 1 else s.registeringCallbacks,
  }

  pure def stop(s: State, actor: str): State =
    if (s.stopped.contains(actor)) s
    else { ...s, log: s.log.append(actor), stopped: s.stopped.union(Set(actor)) }

  pure def begin(s: State, guardian: str): State =
    if (s.first != "") s else { ...s, first: guardian, begun: s.log.length() }

  pure def userTail(s: State): List[str] =
    if (s.stopped.contains("parent")) []
    else if (s.stopped.contains("leaf")) ["parent"]
    else ["leaf", "parent"]

  pure def stopUser(s: State): State = {
    ...s,
    log: s.log.concat(userTail(s)),
    stopped: s.stopped.union(Set("leaf", "parent", "user")),
  }

  pure def stopSystem(s: State): State = {
    val below = stop(s, "daemon")
    { ...below, stopped: below.stopped.union(HOOKS).union(Set("system")), hooks: Set() }
  }

  pure def callbackTail(n: int): List[str] =
    if (n == 0) ["whenTerminated"]
    else if (n == 1) ["first", "whenTerminated"]
    else if (n == 2) ["second", "first", "whenTerminated"]
    else ["third", "second", "first", "whenTerminated"]

  // `/` has stopped. Its parent runs the callbacks, which are refused if they register
  // another one, and completes the end, unless `/` has failed.
  pure def stopRoot(s: State): State = {
    val ended = { ...s, stopped: s.stopped.union(Set("root")) }
    if (s.rootFailed) ended
    else {
      ...ended,
      log: s.log.concat(callbackTail(s.callbackCount)),
      refused: s.registeringCallbacks,
      dropped: s.registeringCallbacks,
      outcome: "ok",
    }
  }

  // `/system` waits for its hooks.
  pure def waits(s: State): bool =
    s.stopped.contains("user") and not(s.stopped.contains("system"))

  // `/system` hears that `/user` has stopped.
  pure def tellHooks(s: State): State =
    if (s.hooks == Set()) stopRoot(stopSystem(s))
    else {
      ...s,
      log: s.log.append("hooks"),
      told: HOOKS.mapBy(hook => if (s.hooks.contains(hook)) 1 else 0),
      toTell: s.hooks,
    }

  // A hook has answered or stopped.
  pure def forget(s: State, hook: str): State = {
    val left = { ...s, hooks: s.hooks.exclude(Set(hook)) }
    if (waits(s) and left.hooks == Set()) stopRoot(stopSystem(left)) else left
  }

  // `/` asks both branches at once. So the place of `daemon` is open, unless `/user`
  // has stopped before.
  pure def endRoot(s: State): State =
    if (s.stopped.contains("user")) stopRoot(stopSystem(s))
    else {
      val userStopped = stopUser(s)
      stopRoot({
        ...userStopped,
        stopped: userStopped.stopped.union(HOOKS).union(Set("daemon", "system")),
        hooks: Set(),
      })
    }

  // A guardian that has stopped takes nothing any more.
  pure def endBy(s: State, way: str): State =
    if (USER_WAYS.contains(way)) {
      if (s.stopped.contains("user")) s else tellHooks(stopUser(begin(s, "/user")))
    } else if (s.stopped.contains("root")) s
    else if (way == "killSystem") stopRoot(stopUser(stopSystem({ ...begin(s, "/system"), forced: true })))
    else endRoot({ ...begin(s, "/"), forced: true, rootFailed: way == "killRoot" })

  pure def receive(s: State, registers: bool): State = {
    val returned = { ...s, log: s.log.concat(["receive", "returned"]) }
    if (registers) accept(returned, false) else returned
  }

  action take(taken: Input, state: State): bool = all { input' = taken, now' = state }

  action init = take(Start, {
    log: [],
    stopped: Set(),
    told: HOOKS.mapBy(hook => 0),
    unhandled: 0,
    refused: 0,
    dropped: 0,
    outcome: "",
    callbackCount: 0,
    registeringCallbacks: 0,
    hooks: Set(),
    toTell: Set(),
    first: "",
    begun: 0,
    forced: false,
    rootFailed: false,
  })

  val canRegister = now.callbackCount < 3

  action registerCallback(registers: bool): bool =
    if (now.outcome == "ok") all {
      now.refused < 4,
      take(
        RegisterCallback({ registers: registers }),
        { ...now, refused: now.refused + 1, dropped: now.dropped + 1 }
      ),
    } else all {
      canRegister,
      take(RegisterCallback({ registers: registers }), accept(now, registers)),
    }

  // What `/system` gets while it does not handle it.
  action leaveUnhandled(taken: Input): bool = all {
    now.unhandled < 3,
    take(taken, { ...now, unhandled: now.unhandled + 1 }),
  }

  action registerHook(hook: str): bool = all {
    not(now.stopped.contains(hook)),
    if (waits(now)) leaveUnhandled(RegisterHook({ hook: hook }))
    else take(RegisterHook({ hook: hook }), { ...now, hooks: now.hooks.union(Set(hook)) }),
  }

  // An answer means nothing to `/system` before it has asked.
  action answerHook(hook: str): bool = all {
    not(now.stopped.contains(hook)),
    if (waits(now)) take(AnswerHook({ hook: hook }), forget(now, hook))
    else leaveUnhandled(AnswerHook({ hook: hook })),
  }

  action stopHook(hook: str): bool = all {
    not(now.stopped.contains(hook)),
    take(StopHook({ hook: hook }), forget({ ...now, stopped: now.stopped.union(Set(hook)) }, hook)),
  }

  // The system asks the guardian of a top-level actor and of an actor of `/system`, and
  // every other actor by itself (`ActorSystem.scala:970-979`).
  action stopActor(actor: str): bool = all {
    not(now.stopped.contains(actor)),
    if (actor == "daemon" and waits(now)) leaveUnhandled(StopActor({ actor: actor }))
    else take(
      StopActor({ actor: actor }),
      if (actor == "parent") stop(stop(now, "leaf"), "parent") else stop(now, actor)
    ),
  }

  action tellLeaf(registers: bool, terminates: bool): bool = all {
    not(now.stopped.contains("leaf")),
    now.log.length() < 3,
    canRegister,
    val returned = receive(now, registers)
    take(
      TellLeaf({ registers: registers, terminates: terminates }),
      if (terminates) endBy(returned, "terminate") else returned
    ),
  }

  action end(way: str): bool = all {
    now.outcome == "",
    take(End({ way: way }), endBy(now, way)),
  }

  // A system that has ended stays as it is.
  action idle = all { now.outcome == "ok", take(Idle, now) }

  action step = any {
    { nondet registers = Bool.oneOf() registerCallback(registers) },
    { nondet hook = HOOKS.oneOf() registerHook(hook) },
    { nondet hook = HOOKS.oneOf() answerHook(hook) },
    { nondet hook = HOOKS.oneOf() stopHook(hook) },
    { nondet actor = ACTORS.oneOf() stopActor(actor) },
    {
      nondet registers = Bool.oneOf()
      nondet terminates = Bool.oneOf()
      tellLeaf(registers, terminates)
    },
    { nondet way = ALL_WAYS.oneOf() end(way) },
    idle,
  }

  // What a user sees of `now`.
  val seen: Observation = {
    log: now.log,
    stopped: now.stopped,
    told: now.told,
    unhandled: now.unhandled,
    refused: now.refused,
    dropped: now.dropped,
    outcome: now.outcome,
  }

  val entries: Set[int] = now.log.indices()

  // The place of an entry among those of the end. The branch of the guardian that went
  // first stops first. Then the callbacks run, the last one first.
  pure def place(first: str, entry: str): int =
    if (entry == "daemon") { if (first == "/system") 0 else 4 }
    else if (entry == "leaf") 1
    else if (entry == "parent") 2
    else if (entry == "hooks") 3
    else if (entry == "third") 5
    else if (entry == "second") 6
    else if (entry == "first") 7
    else if (entry == "whenTerminated") 8
    // The leaf has returned from its message before it stops.
    else -1

  // The places grow, so nothing happens twice either.
  val endsInOrder = now.first != "" implies entries.forall(i =>
    i > now.begun implies
      place(now.first, now.log[i - 1]) < place(now.first, now.log[i]))
  val runsEveryPostStop = and {
    now.stopped.contains("leaf") implies logged(now.log, "leaf"),
    now.stopped.contains("parent") implies logged(now.log, "parent"),
    now.stopped.contains("daemon") implies (logged(now.log, "daemon") or now.first == "/"),
  }
  val tellsEachHookOnce =
    HOOKS.forall(hook => now.told.get(hook) == (if (now.toTell.contains(hook)) 1 else 0))
  // `/system` waits for hooks that can still answer, and for nobody else.
  val waitsOnlyForLivingHooks = and {
    now.hooks.intersect(now.stopped) == Set(),
    waits(now) implies now.hooks != Set(),
  }
  val waitsForEveryHook =
    (now.stopped.contains("system") and not(now.forced)) implies and {
      now.hooks == Set(),
      now.toTell != Set() implies logged(now.log, "hooks"),
    }
  // While it waits, `/system` keeps its actors.
  val keepsItsActorsWhileItWaits =
    waits(now) implies entries.forall(i => i >= now.begun implies now.log[i] != "daemon")
  // Unless `/` has failed, its end completes the end of the system.
  val completesUnlessTheRootHasFailed =
    (now.outcome == "ok") == (now.stopped.contains("root") and not(now.rootFailed))
  // Every callback runs then, and none runs otherwise.
  val runsTheCallbacksAtTheEnd = and {
    now.callbackCount >= 1 implies (logged(now.log, "first") == (now.outcome == "ok")),
    now.callbackCount >= 2 implies (logged(now.log, "second") == (now.outcome == "ok")),
    now.callbackCount >= 3 implies (logged(now.log, "third") == (now.outcome == "ok")),
  }
  val refusesCallbacksOfCallbacks =
    now.outcome == "ok" implies now.refused >= now.registeringCallbacks
  val contractKept = contractHolds(seen)
  val invariant = and {
    contractKept,
    endsInOrder,
    runsEveryPostStop,
    tellsEachHookOnce,
    waitsOnlyForLivingHooks,
    waitsForEveryHook,
    keepsItsActorsWhileItWaits,
    completesUnlessTheRootHasFailed,
    runsTheCallbacksAtTheEnd,
    refusesCallbacksOfCallbacks,
  }

  run callbacksRunInReverseTest =
    init
      .then(registerCallback(false))
      .then(registerCallback(false))
      .then(registerCallback(false))
      .then(end("terminate"))
      .expect(now.log == ["leaf", "parent", "daemon", "third", "second", "first", "whenTerminated"])
      .expect(now.outcome == "ok" and now.refused == 0)

  run aCallbackIsRefusedAfterTheEndTest =
    init
      .then(end("terminate"))
      .then(registerCallback(false))
      .expect(now.refused == 1 and now.dropped == 1 and not(logged(now.log, "first")))
      .then(idle)

  run aCallbackThatRegistersAnotherIsRefusedTest =
    init
      .then(registerCallback(true))
      .then(registerCallback(false))
      .then(end("killUser"))
      .expect(now.refused == 1 and now.dropped == 1)
      .expect(now.log == ["leaf", "parent", "daemon", "second", "first", "whenTerminated"])

  // The leaf ends the system out of its message, and it returns from the message first.
  run aMessageEndsTheSystemTest =
    init
      .then(registerCallback(false))
      .then(tellLeaf(true, true))
      .expect(now.log ==
        ["receive", "returned", "leaf", "parent", "daemon", "second", "first", "whenTerminated"])

  run actorsThatHaveStoppedStopNoMoreTest =
    init
      .then(stopActor("daemon"))
      .then(stopActor("leaf"))
      .then(end("terminate"))
      .expect(now.log == ["daemon", "leaf", "parent", "whenTerminated"])

  run systemWaitsForItsHooksTest =
    init
      .then(registerHook("hookA"))
      .then(registerHook("hookB"))
      .then(registerHook("hookA"))
      .then(registerCallback(false))
      .then(end("terminate"))
      .expect(waits(now) and now.log == ["leaf", "parent", "hooks"] and now.outcome == "")
      .expect(now.told == Map("hookA" -> 1, "hookB" -> 1))
      .then(answerHook("hookB"))
      .expect(waits(now))
      .then(registerCallback(false))
      .then(answerHook("hookA"))
      .expect(now.log == ["leaf", "parent", "hooks", "daemon", "second", "first", "whenTerminated"])

  // A hook that has not registered is not told, and its answer changes nothing.
  run systemWaitsForNobodyElseTest =
    init
      .then(answerHook("hookA"))
      .expect(now.unhandled == 1)
      .then(registerHook("hookB"))
      .then(end("killUser"))
      .expect(now.told == Map("hookA" -> 0, "hookB" -> 1))
      .then(answerHook("hookA"))
      .expect(waits(now) and now.unhandled == 1)
      .then(answerHook("hookB"))
      .expect(now.outcome == "ok")

  run aHookStopsBeforeTheEndTest =
    init
      .then(registerHook("hookA"))
      .then(registerHook("hookB"))
      .then(stopHook("hookA"))
      .then(end("terminate"))
      .expect(waits(now) and now.told == Map("hookA" -> 0, "hookB" -> 1))
      .then(answerHook("hookB"))
      .expect(now.outcome == "ok")

  run aHookStopsInsteadOfAnAnswerTest =
    init
      .then(registerHook("hookA"))
      .then(registerHook("hookB"))
      .then(end("terminate"))
      .then(answerHook("hookA"))
      .then(stopHook("hookB"))
      .expect(now.outcome == "ok" and now.told == Map("hookA" -> 1, "hookB" -> 1))

  run systemHandlesNothingElseWhileItWaitsTest =
    init
      .then(registerHook("hookA"))
      .then(end("terminate"))
      .then(stopActor("daemon"))
      .then(registerHook("hookB"))
      .expect(now.unhandled == 2 and not(now.stopped.contains("daemon")))
      .then(answerHook("hookA"))
      .expect(now.outcome == "ok" and now.log == ["leaf", "parent", "hooks", "daemon", "whenTerminated"])

  // Nobody tells the hooks when `/system` or `/` goes first.
  run failureOfSystemEndsTheSystemTest =
    init
      .then(registerHook("hookA"))
      .then(registerCallback(false))
      .then(end("killSystem"))
      .expect(now.outcome == "ok" and now.told == Map("hookA" -> 0, "hookB" -> 0))
      .expect(now.log == ["daemon", "leaf", "parent", "first", "whenTerminated"])

  run aPoisonPillForTheRootEndsTheSystemTest =
    init
      .then(registerHook("hookA"))
      .then(registerCallback(false))
      .then(end("poisonRoot"))
      .expect(now.outcome == "ok" and now.told == Map("hookA" -> 0, "hookB" -> 0))
      .expect(now.log == ["leaf", "parent", "first", "whenTerminated"])

  // A guardian that waits can still be stopped.
  run aFailureOfSystemEndsItsWaitTest =
    init
      .then(registerHook("hookA"))
      .then(end("terminate"))
      .then({ nondet way = Set("killSystem", "poisonRoot").oneOf() end(way) })
      .expect(now.outcome == "ok" and now.log == ["leaf", "parent", "hooks", "daemon", "whenTerminated"])

  // Everybody stops, but nothing completes. A callback is accepted and never runs.
  run nothingCompletesAfterAFailureOfTheRootTest =
    init
      .then(registerHook("hookA"))
      .then(registerCallback(false))
      .then(end("killRoot"))
      .expect(now.stopped.contains("root") and now.outcome == "" and now.log == ["leaf", "parent"])
      .then(registerCallback(true))
      .then(end("terminate"))
      .expect(now.refused == 0 and now.outcome == "" and now.log == ["leaf", "parent"])

  run aFailureOfTheRootEndsTheWaitOfSystemTest =
    init
      .then(registerHook("hookA"))
      .then(end("killUser"))
      .then(end("killRoot"))
      .expect(now.stopped.contains("root") and now.outcome == "")
      .expect(now.log == ["leaf", "parent", "hooks", "daemon"])

  // --- Broken steps, for the negative controls. `step` takes none of them. ---

  action endWrongly(way: str, wrong: State): bool = take(End({ way: way }), wrong)

  // Both hooks and two callbacks, of which the first registers another one.
  action initComplete =
    init
      .then(registerHook("hookA"))
      .then(registerHook("hookB"))
      .then(registerCallback(true))
      .then(registerCallback(false))

  // The end of a system without hooks, with another log of it.
  action logsWrongly(way: str, log: List[str]): bool = endWrongly(way, { ...endBy(now, way), log: log })

  // The actors go without their `postStop`
  // (`docs/design/issue-271-terminate-hooks.md`).
  run bugNobodyRunsItsPostStopTest =
    init
      .then(logsWrongly("terminate", ["whenTerminated"]))
      .expect(not(runsEveryPostStop) and not(invariant))

  // `/system` stops without a word to its hooks.
  run bugSystemWaitsForNobodyTest =
    initComplete
      .then(endWrongly("terminate", {
        ...endBy({ ...now, hooks: Set() }, "terminate"),
        toTell: Set("hookA", "hookB"),
      }))
      .expect(not(tellsEachHookOnce) and not(waitsForEveryHook) and not(invariant))

  // A hook that registers twice is told twice.
  run bugAHookIsToldTwiceTest =
    init
      .then(registerHook("hookA"))
      .then(registerHook("hookA"))
      .then(endWrongly("terminate", { ...endBy(now, "terminate"), told: Map("hookA" -> 2, "hookB" -> 0) }))
      .expect(not(tellsEachHookOnce) and not(invariant))

  // `/system` keeps a hook that has stopped, and waits for it.
  run bugSystemWaitsForAStoppedHookTest =
    init
      .then(registerHook("hookA"))
      .then(stopHook("hookA"))
      .then(endWrongly("terminate", tellHooks(stopUser(begin({ ...now, hooks: Set("hookA") }, "/user")))))
      .expect(not(waitsOnlyForLivingHooks) and not(invariant))

  // `/system` takes no notice of a hook that stops while it waits.
  run bugSystemIgnoresTheStopOfAHookTest =
    init
      .then(registerHook("hookA"))
      .then(end("terminate"))
      .then(take(StopHook({ hook: "hookA" }), { ...now, stopped: now.stopped.union(Set("hookA")) }))
      .expect(not(waitsOnlyForLivingHooks) and not(invariant))

  // `/system` stops an actor although it waits for a hook
  // (`ledger/mbt-targets/bug-634.json`).
  run bugSystemStopsAnActorWhileItWaitsTest =
    init
      .then(registerHook("hookA"))
      .then(end("terminate"))
      .then(take(StopActor({ actor: "daemon" }), stop(now, "daemon")))
      .expect(not(keepsItsActorsWhileItWaits) and not(invariant))

  // `/user` stops before `/system` although `/system` has failed.
  run bugUserStopsBeforeAFailedSystemTest =
    init
      .then(logsWrongly("killSystem", ["leaf", "parent", "daemon", "whenTerminated"]))
      .expect(not(endsInOrder) and not(invariant))

  // The callbacks run as they were registered.
  run bugCallbacksRunInTheirOrderTest =
    init
      .then(registerCallback(false))
      .then(registerCallback(false))
      .then(logsWrongly("terminate", ["leaf", "parent", "daemon", "first", "second", "whenTerminated"]))
      .expect(not(endsInOrder) and not(invariant))

  // Each callback runs twice.
  run bugCallbacksRunTwiceTest =
    init
      .then(registerCallback(false))
      .then(logsWrongly("killUser", ["leaf", "parent", "daemon", "first", "first", "whenTerminated"]))
      .expect(not(endsInOrder) and not(invariant))

  // `whenTerminated` completes before the callbacks run.
  run bugTheEndCompletesBeforeTheCallbacksTest =
    init
      .then(registerCallback(false))
      .then(logsWrongly("terminate", ["leaf", "parent", "daemon", "whenTerminated", "first"]))
      .expect(not(endsInOrder) and not(invariant))

  // `terminate` ends the system while the leaf still handles its message
  // (`docs/design/issue-708-terminate-from-receive.md`).
  run bugTheEndDoesNotWaitForTheMessageTest =
    init
      .then(take(TellLeaf({ registers: false, terminates: true }), {
        ...endBy(begin({ ...now, log: ["receive"] }, "/user"), "terminate"),
        log: ["receive", "leaf", "parent", "daemon", "whenTerminated", "returned"],
      }))
      .expect(not(endsInOrder) and not(invariant))

  // A callback can register another one, which never runs.
  run bugACallbackIsAcceptedFromACallbackTest =
    init
      .then(registerCallback(true))
      .then(endWrongly("terminate", { ...endBy(now, "terminate"), refused: 0, dropped: 0 }))
      .expect(not(refusesCallbacksOfCallbacks) and not(invariant))

  // The refused callback calls the system back when it is dropped, and hangs
  // (`ledger/mbt-targets/bug-1414.json`).
  run bugARefusedCallbackIsNotDroppedTest =
    init
      .then(end("terminate"))
      .then(take(RegisterCallback({ registers: false }), { ...now, refused: 1 }))
      .expect(not(dropsWhatItRefuses(seen)) and not(invariant))

  // The end completes although `/` has failed (#2688).
  run bugTheEndCompletesAfterAFailureOfTheRootTest =
    init
      .then(registerCallback(false))
      .then(endWrongly("killRoot", { ...endBy(now, "poisonRoot"), rootFailed: true }))
      .expect(not(completesUnlessTheRootHasFailed) and not(invariant))

  // A callback is refused although none has run (#2688).
  run bugACallbackIsRefusedAfterAFailureOfTheRootTest =
    init
      .then(end("killRoot"))
      .then(take(RegisterCallback({ registers: false }), { ...now, refused: 1, dropped: 1 }))
      .expect(not(refusesOnlyAfterTheEnd(seen)) and not(invariant))

  // A `PoisonPill` for `/` counts as its failure.
  run bugAStoppedRootNeverCompletesTheEndTest =
    init
      .then(endWrongly("poisonRoot", { ...endBy(now, "killRoot"), rootFailed: false }))
      .expect(not(completesUnlessTheRootHasFailed) and not(invariant))

  // The hooks are told although `/system` has failed.
  run bugAFailedSystemTellsItsHooksTest =
    initComplete
      .then(endWrongly("killSystem", { ...endBy(now, "killSystem"), told: Map("hookA" -> 1, "hookB" -> 1) }))
      .expect(not(tellsEachHookOnce) and not(invariant))
}

// The proof by induction that `quint verify` checks. `hasTheShape` holds at first, and a
// step from any state in which it holds keeps it. Each state in which it holds keeps
// `invariant`. So `invariant` holds after any number of steps.
//
// The places of Pekko v2.0.0 for the parts of the shape are those at the head of this file.
module system_termination_induction {
  import system_termination_rules.*
  import system_termination as termination

  // Whether the state is still the freely chosen one.
  var isAnywhere: bool

  // What `log` can be before a guardian goes: the leaf has handled up to two messages,
  // and then the leaf, and after it its parent, may have stopped. `daemon` may have
  // stopped at any time. `tellLeaf` takes no message once `log` has three entries.
  pure val BEFORE_THE_END: Set[List[str]] = Set(
    [], ["daemon"],
    ["leaf"], ["daemon", "leaf"], ["leaf", "daemon"],
    ["leaf", "parent"], ["daemon", "leaf", "parent"], ["leaf", "daemon", "parent"], ["leaf", "parent", "daemon"],
    ["receive", "returned"], ["daemon", "receive", "returned"], ["receive", "returned", "daemon"],
    ["receive", "returned", "leaf"],
    ["daemon", "receive", "returned", "leaf"],
    ["receive", "returned", "daemon", "leaf"],
    ["receive", "returned", "leaf", "daemon"],
    ["receive", "returned", "leaf", "parent"],
    ["daemon", "receive", "returned", "leaf", "parent"],
    ["receive", "returned", "daemon", "leaf", "parent"],
    ["receive", "returned", "leaf", "daemon", "parent"],
    ["receive", "returned", "leaf", "parent", "daemon"],
    ["receive", "returned", "receive", "returned"],
    ["receive", "returned", "receive", "returned", "daemon"],
    ["receive", "returned", "receive", "returned", "leaf"],
    ["receive", "returned", "receive", "returned", "daemon", "leaf"],
    ["receive", "returned", "receive", "returned", "leaf", "daemon"],
    ["receive", "returned", "receive", "returned", "leaf", "parent"],
    ["receive", "returned", "receive", "returned", "daemon", "leaf", "parent"],
    ["receive", "returned", "receive", "returned", "leaf", "daemon", "parent"],
    ["receive", "returned", "receive", "returned", "leaf", "parent", "daemon"],
  )

  pure def hasEnded(s: termination::State): bool = s.stopped.contains("system")

  // The entries of `log` after `before`, up to the callbacks.
  pure def stopsAfter(s: termination::State, before: List[str]): List[str] = {
    val users =
      if (logged(before, "parent")) []
      else if (logged(before, "leaf")) ["parent"]
      else ["leaf", "parent"]
    val daemon = if (logged(before, "daemon")) [] else ["daemon"]
    if (s.first == "") []
    else if (s.first == "/") users
    else if (s.first == "/system") daemon.concat(users)
    else {
      val told = if (s.toTell == Set()) users else users.append("hooks")
      if (hasEnded(s)) told.concat(daemon) else told
    }
  }

  // The state that `before` and the free fields of `s` leave: `first`, `toTell`, `hooks`,
  // `forced`, `rootFailed`, the counts, and which hooks and whether `/system` have stopped.
  pure def completed(s: termination::State, before: List[str]): termination::State = {
    val isComplete = hasEnded(s) and not(s.rootFailed)
    val stops = before.concat(stopsAfter(s, before))
    {
      ...s,
      log: if (isComplete) stops.concat(termination::callbackTail(s.callbackCount)) else stops,
      stopped:
        if (hasEnded(s)) Set("leaf", "parent", "user", "daemon", "hookA", "hookB", "system", "root")
        else s.stopped.intersect(HOOKS)
          .union(termination::ACTORS.filter(actor => logged(before, actor)))
          .union(if (s.first == "") Set() else Set("leaf", "parent", "user")),
      told: HOOKS.mapBy(hook => if (s.toTell.contains(hook)) 1 else 0),
      dropped: s.refused,
      outcome: if (isComplete) "ok" else "",
      begun: if (s.first == "") 0 else before.length(),
    }
  }

  // Which free fields go together. `anywhere` gives each state with these values.
  pure def fieldsAgree(s: termination::State): bool = and {
    Set("", "/user", "/system", "/").contains(s.first),
    s.hooks.subseteq(HOOKS),
    s.toTell.subseteq(HOOKS),
    s.unhandled >= 0 and s.unhandled <= 3,
    s.callbackCount <= 3,
    s.registeringCallbacks >= 0 and s.registeringCallbacks <= s.callbackCount,
    // The callbacks that register another one are refused at the end, and others later.
    if (hasEnded(s) and not(s.rootFailed)) s.registeringCallbacks <= s.refused and s.refused <= 4
    else s.refused == 0,
    s.hooks.intersect(s.stopped) == Set(),
    // Only the end of `/user` tells the hooks, and only `/system` waits for them.
    s.toTell != Set() implies s.first == "/user",
    s.first == "" implies not(hasEnded(s)),
    (s.first != "" and not(hasEnded(s))) implies (s.first == "/user" and s.hooks != Set()),
    s.first != "" implies s.hooks.subseteq(s.toTell),
    hasEnded(s) implies s.hooks == Set(),
    // `/system` is stopped from outside if it or `/` went first, or while it waits.
    s.forced implies (hasEnded(s) and (s.first != "/user" or s.toTell != Set())),
    Set("/system", "/").contains(s.first) implies s.forced,
    s.rootFailed implies (s.forced and s.first != "/system"),
  }

  pure def hasTheShape(s: termination::State): bool = {
    val before = if (s.first == "") s.log else s.log.slice(0, s.begun)
    val whole = completed(s, before)
    and {
      BEFORE_THE_END.contains(before),
      fieldsAgree(s),
      s.log == whole.log,
      s.stopped == whole.stopped,
      s.told == whole.told,
      s.dropped == whole.dropped,
      s.outcome == whole.outcome,
      s.begun == whole.begun,
    }
  }

  // Each state with the shape: `completed` changes none of them.
  action anywhere = {
    nondet before = BEFORE_THE_END.oneOf()
    nondet first = Set("", "/user", "/system", "/").oneOf()
    nondet ended = Bool.oneOf()
    nondet stoppedHooks = HOOKS.powerset().oneOf()
    nondet hooks = HOOKS.powerset().oneOf()
    nondet toTell = HOOKS.powerset().oneOf()
    nondet unhandled = 0.to(3).oneOf()
    nondet callbackCount = 0.to(3).oneOf()
    nondet registeringCallbacks = 0.to(3).oneOf()
    nondet refused = 0.to(4).oneOf()
    nondet forced = Bool.oneOf()
    nondet rootFailed = Bool.oneOf()
    val free = {
      // `completed` sets these five and the rest of `stopped`.
      log: [], told: HOOKS.mapBy(hook => 0), dropped: 0, outcome: "", begun: 0,
      stopped: if (ended) Set("system") else stoppedHooks,
      first: first, hooks: hooks, toTell: toTell, unhandled: unhandled, callbackCount: callbackCount,
      registeringCallbacks: registeringCallbacks, refused: refused, forced: forced, rootFailed: rootFailed,
    }
    all {
      fieldsAgree(free),
      termination::take(termination::Idle, completed(free, before)),
    }
  }

  action init = any {
    all { isAnywhere' = false, termination::init },
    all { isAnywhere' = true, anywhere },
  }

  action step = all { isAnywhere, isAnywhere' = false, termination::step }

  // Any state with the shape keeps the contract, and the first state and the state after
  // a step have the shape. So those two keep the contract as well, and it is not checked
  // there again. The form with `forall` lets Apalache split the parts.
  val inductive = and {
    (if (isAnywhere) Set(true) else Set()).forall(_ => termination::invariant),
    (if (isAnywhere) Set() else Set(true)).forall(_ => hasTheShape(termination::now)),
  }
}

// Contract rules for `bubble_walker_impl.qnt` (#2688): a failure of `/` never completes
// termination, callbacks run only when termination completes without a forced close,
// and a closed system never completes after a root failure.
module bubble_walker_rules {
  type Contract = {
    rootFailed: bool,
    rootEnded: bool,
    isClosed: bool,
    isComplete: bool,
    isForced: bool,
    // The default dispatcher has refused the task that runs the callbacks.
    isRefused: bool,
    callbackRan: bool,
    callbackDropped: bool,
  }

  pure val fresh: Contract = {
    rootFailed: false,
    rootEnded: false,
    isClosed: false,
    isComplete: false,
    isForced: false,
    isRefused: false,
    callbackRan: false,
    callbackDropped: false,
  }

  pure def observe(
    c: Contract,
    rootFailed: bool,
    rootEnded: bool,
    isClosed: bool,
    isComplete: bool,
    isForced: bool,
    isRefused: bool,
    callbackRan: bool,
    callbackDropped: bool,
  ): Contract = {
    rootFailed: c.rootFailed or rootFailed,
    rootEnded: c.rootEnded or rootEnded,
    isClosed: isClosed,
    isComplete: isComplete,
    isForced: isForced,
    isRefused: c.isRefused or isRefused,
    callbackRan: callbackRan,
    callbackDropped: callbackDropped,
  }

  pure def contractHolds(c: Contract): bool = and {
    c.isComplete == (c.isClosed and c.rootEnded and not(c.rootFailed) and not(c.isRefused)),
    // `whenTerminated` completes only from the task that runs the callbacks
    // (`ActorSystem.scala:1335-1342`). A dispatcher that refuses it twice throws
    // (`Dispatcher.scala:103-118`), and nothing submits it again.
    c.isRefused implies not(c.isComplete or c.callbackRan),
    c.rootFailed implies not(c.isComplete),
    c.callbackRan implies (c.isComplete and not(c.isForced)),
    not(c.callbackRan and c.callbackDropped),
    c.isClosed implies (c.rootEnded or c.rootFailed),
  }
}

// Contract rules for `system_guardian_impl.qnt` (#2446, #2543, #2656): `/system`
// notifies every live registered hook when `/user` stops, stops itself only once
// every hook and child has finished, and refuses new function references once
// stopping.
module system_guardian_rules {
  type Contract = {
    systemStopping: bool,
    systemStopped: bool,
    down: bool,
    pendingHooks: int,
    childRunning: bool,
    functionRefLive: bool,
    lateFunctionRefAccepted: bool,
  }

  pure val fresh: Contract = {
    systemStopping: false,
    systemStopped: false,
    down: false,
    pendingHooks: 0,
    childRunning: false,
    functionRefLive: false,
    lateFunctionRefAccepted: false,
  }

  pure def observe(
    c: Contract,
    systemStopping: bool,
    systemStopped: bool,
    down: bool,
    pendingHooks: int,
    childRunning: bool,
    functionRefLive: bool,
    lateFunctionRefAccepted: bool,
  ): Contract = {
    systemStopping: c.systemStopping or systemStopping,
    systemStopped: c.systemStopped or systemStopped,
    down: c.down or down,
    pendingHooks: pendingHooks,
    childRunning: childRunning,
    functionRefLive: functionRefLive,
    lateFunctionRefAccepted: c.lateFunctionRefAccepted or lateFunctionRefAccepted,
  }

  pure def contractHolds(c: Contract): bool = and {
    c.systemStopped implies (c.systemStopping and not(c.childRunning) and not(c.functionRefLive)),
    c.down implies c.systemStopped,
    not(c.lateFunctionRefAccepted),
  }
}

// Contract rules for `dispatcher_direct_run_impl.qnt` (#105, #1564, #2446):
// each open mailbox has at most one active or waiting run, closed mailboxes
// keep no waiting run, reservations balance live runs, and double rejection
// claims only its own numbered run.
module direct_run_rules {
  type Contract = {
    oneRunOk: bool,
    sharesOk: bool,
    closedCleanOk: bool,
    ownRefusalOk: bool,
  }

  pure val fresh: Contract = {
    oneRunOk: true,
    sharesOk: true,
    closedCleanOk: true,
    ownRefusalOk: true,
  }

  pure def observe(
    c: Contract,
    oneRunOk: bool,
    sharesOk: bool,
    closedCleanOk: bool,
    ownRefusalOk: bool,
  ): Contract = {
    oneRunOk: c.oneRunOk and oneRunOk,
    sharesOk: c.sharesOk and sharesOk,
    closedCleanOk: c.closedCleanOk and closedCleanOk,
    ownRefusalOk: c.ownRefusalOk and ownRefusalOk,
  }

  pure def contractHolds(c: Contract): bool = and {
    c.oneRunOk,
    c.sharesOk,
    c.closedCleanOk,
    c.ownRefusalOk,
  }
}

// Contract rules for `system_end_waits_impl.qnt` (#2480, #2446): a caller
// waiting in `terminate_and_run` never leaves early while live work or
// termination callbacks remain, and `when_terminated` never completes before
// registered callbacks have run.
module system_end_waits_rules {
  type Contract = {
    leftEarly: bool,
    completedBeforeCallback: bool,
    missedWake: bool,
  }

  pure val fresh: Contract = {
    leftEarly: false,
    completedBeforeCallback: false,
    missedWake: false,
  }

  pure def observe(
    c: Contract,
    leftEarly: bool,
    completedBeforeCallback: bool,
    missedWake: bool,
  ): Contract = {
    leftEarly: c.leftEarly or leftEarly,
    completedBeforeCallback: c.completedBeforeCallback or completedBeforeCallback,
    missedWake: c.missedWake or missedWake,
  }

  pure def contractHolds(c: Contract): bool = and {
    not(c.leftEarly),
    not(c.completedBeforeCallback),
    not(c.missedWake),
  }
}
