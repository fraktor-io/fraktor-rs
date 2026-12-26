// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Copyright (c) 2026 fraktor-rs contributors
//
// How `ActorSystem::terminate_and_run` (`EndWait`) waits for pooled actors,
// termination hooks, and termination callbacks once all three guardians are
// real actors (#2480, #2446).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko:
//   actor/ActorSystem.scala:1118-1141 : `terminate` begins termination and
//       `close` waits for `whenTerminated`.
//   actor/ActorSystem.scala:1335-1364 : `TerminationCallbacks` run before
//       `whenTerminated` completes.
//   actor/ActorRefProvider.scala:338-381 : `/system` waits for registered
//       termination hooks to answer before stopping.
//
// Stage 2 (#2446) simplification:
//   - Guardians run in their own mailboxes; no `EndStage`, no `gather`, no
//     separate `SettleAttention::end` flag.
//   - `EndWait` observes `reservations.live()`, `driving_termination_callbacks`,
//     and `manual.has_any_runnable()` through `PoolDrainDecision::decide`,
//     registering its `WakeSignal` before checking so no wake is lost.
module system_end_waits_impl {
  import system_end_waits_rules as contract from "../interface/system_termination_contract"

  pure val CALLER = 0
  pure val POOL = Set(1, 2)
  pure val CTX = Set(0, 1, 2)

  type State = {
    mode: str,
    withHook: bool,
    // Pool queue: "msg" (user actor run), "stop" (user actor Terminate), "cb" (termination callback task).
    tickets: List[str],
    // Reservations currently held (`reservations.live()`).
    live: int,
    // Whether a guardian run is queued on ManualExecutor (holding a reservation).
    manualQueued: bool,
    // Whether the user actor received `Terminate` and has finished `post_stop`.
    actorStopping: bool,
    actorStopped: bool,
    // Whether `/system` is waiting on the registered termination hook.
    hookWaiting: bool,
    hookAnswered: bool,
    // Whether a callback task is running (`driving_termination_callbacks` / deferred completion).
    inCallback: bool,
    callbackDone: bool,
    // Whether `when_terminated` has completed.
    complete: bool,
    // Caller wait signal state.
    madeSignal: bool,
    registered: bool,
    raised: bool,
    // Per-context place: "idle", "actor", "callback", "makesSignal", "asleep", "left".
    pc: int -> str,
    // Track what a pool worker is running ("msg", "stop", "cb", "").
    work: int -> str,
  }

  var s: State
  var seen: contract::Contract

  pure def start(mode: str, withHook: bool): State = {
    mode: mode,
    withHook: withHook,
    tickets: List("msg"),
    live: 1,
    manualQueued: false,
    actorStopping: false,
    actorStopped: false,
    hookWaiting: false,
    hookAnswered: false,
    inCallback: false,
    callbackDone: false,
    complete: false,
    madeSignal: false,
    registered: false,
    raised: false,
    pc: CTX.mapBy(_ => "idle"),
    work: CTX.mapBy(_ => ""),
  }

  pure def wake(t: State): State =
    if (t.registered) { ...t, registered: false, raised: true } else t

  // Advance caller `EndWait::look` after driving manual tasks (guardians).
  pure def callerLook(t: State): State = {
    val wait = t.live > 0 or (t.inCallback and t.mode != "looksAtTheCount")
    if (not(wait)) {
      { ...t, pc: t.pc.set(CALLER, "left"), registered: false, raised: false }
    } else if (not(t.madeSignal)) {
      { ...t, pc: t.pc.set(CALLER, "makesSignal") }
    } else {
      { ...t, pc: t.pc.set(CALLER, "asleep"), registered: true }
    }
  }

  // Drive guardians on the manual executor once `terminate_and_run` has been asked.
  pure def driveGuardians(t: State): State = {
    val base = if (t.manualQueued) { ...t, manualQueued: false, live: t.live - 1 } else t
    if (not(base.actorStopping)) {
      // `/user` receives Terminate and sends Terminate to `actor`.
      val actorActive = POOL.exists(w => base.pc.get(w) == "actor")
      if (actorActive or base.tickets.select(x => x == "msg") != List()) {
        // Actor is already scheduled or running; its mailbox will handle Terminate on the same run.
        { ...base, actorStopping: true }
      } else if (not(base.actorStopped)) {
        // Actor is idle: Terminate schedules a stop run in the pool.
        { ...base, actorStopping: true, tickets: base.tickets.append("stop"), live: base.live + 1 }
      } else {
        { ...base, actorStopping: true }
      }
    } else if (base.actorStopped and not(base.complete) and not(base.callbackDone) and not(base.inCallback) and base.tickets.select(x => x == "cb") == List()) {
      if (base.withHook and not(base.hookAnswered)) {
        // `/system` waits for the hook to send `TerminationHookDone`.
        { ...base, hookWaiting: true }
      } else {
        // `/system` and `/` finish -> `root_guardian_ended` submits termination callbacks to the default pool.
        val doneNow = base.mode == "armsAtTheClose"
        { ...base, hookWaiting: false, tickets: base.tickets.append("cb"), live: base.live + 1, complete: doneNow }
      }
    } else {
      base
    }
  }

  pure def asks(t: State): State = {
    val u = driveGuardians(t)
    callerLook(u)
  }

  pure def callerSignalReady(t: State): State = {
    val u = { ...t, madeSignal: true }
    if (u.mode == "looksThenRegisters") {
      // Bug: checks live work BEFORE registering signal, then sleeps unconditionally even if work ended!
      { ...u, pc: u.pc.set(CALLER, "asleep"), registered: true }
    } else if (u.manualQueued or u.live == 0) {
      // `look()` registers the signal, finds queued guardian work (`DrainQueued`) or
      // `Idle`, drives guardians (notifying the registered signal as guardian runs
      // release their reservations), then re-checks.
      callerLook(driveGuardians({ ...u, raised: u.raised or u.manualQueued }))
    } else {
      callerLook(u)
    }
  }

  pure def callerWakes(t: State): State = {
    val u = driveGuardians({ ...t, raised: false })
    callerLook(u)
  }

  pure def workerTakes(t: State, w: int, idx: int): State = {
    val ticket = t.tickets[idx]
    val rest = t.tickets.slice(0, idx).concat(t.tickets.slice(idx + 1, length(t.tickets)))
    val place = if (ticket == "cb") "callback" else "actor"
    // If `Terminate` already arrived before the actor starts its run, system
    // messages overtake the queued ordinary message (`Mailbox.scala:262-295`),
    // so the run enters `post_stop` directly without invoking `receive`.
    val effectiveWork = if (ticket == "msg" and t.actorStopping) "stop" else ticket
    {
      ...t,
      tickets: rest,
      inCallback: t.inCallback or ticket == "cb",
      pc: t.pc.set(w, place),
      work: t.work.set(w, effectiveWork),
    }
  }

  pure def workerGoesOn(t: State, w: int): State = {
    val kind = t.work.get(w)
    if (kind == "msg" and t.actorStopping and not(t.actorStopped)) {
      // `receive` returned and `Mailbox::run` now handles queued `Terminate` -> stops in `post_stop`.
      { ...t, work: t.work.set(w, "stop") }
    } else if (kind == "msg") {
      // `receive` returned, no Terminate queued yet; run ends and releases reservation.
      val u = { ...t, live: t.live - 1, pc: t.pc.set(w, "idle"), work: t.work.set(w, "") }
      if (u.live == 0 and u.mode != "lastIsSilent") wake(u) else u
    } else if (kind == "stop") {
      // `post_stop` returned -> actor stopped -> DWN queues `/user` on ManualExecutor (net live unchanged: -1 actor, +1 `/user`) and wakes caller!
      val u = { ...t, actorStopped: true, manualQueued: true, pc: t.pc.set(w, "idle"), work: t.work.set(w, "") }
      if (u.mode != "lastIsSilent") wake(u) else u
    } else {
      // `callback` returned -> `finish_after_termination_callbacks` completes `when_terminated` and releases reservation!
      val u = {
        ...t,
        inCallback: false,
        callbackDone: true,
        complete: true,
        live: t.live - 1,
        pc: t.pc.set(w, "idle"),
        work: t.work.set(w, ""),
      }
      if (u.mode != "lastIsSilent") wake(u) else u
    }
  }

  pure def hookPosts(t: State): State = {
    // Hook sends `TerminationHookDone` to `/system` (on ManualExecutor), reserving its run and waking a sleeping caller.
    val u = { ...t, hookAnswered: true, hookWaiting: false, manualQueued: true, live: t.live + 1 }
    wake(u)
  }

  pure def leftEarly(t: State): bool =
    t.pc.get(CALLER) == "left" and not(t.hookAnswered) and (t.live > 0 or t.inCallback)

  pure def completedBeforeCallback(t: State): bool =
    t.complete and not(t.callbackDone)

  pure def missedWake(t: State): bool =
    t.pc.get(CALLER) == "asleep" and not(t.raised)
      and (t.manualQueued or (t.live == 0 and not(t.inCallback) and not(t.hookWaiting)))

  pure def observeContract(c: contract::Contract, t: State): contract::Contract =
    contract::observe(c, leftEarly(t), completedBeforeCallback(t), missedWake(t))

  action startWith(mode: str, withHook: bool): bool = {
    val t = start(mode, withHook)
    all { s' = t, seen' = observeContract(contract::fresh, t) }
  }

  action init = {
    nondet withHook = oneOf(Set(false, true))
    startWith("none", withHook)
  }

  action applyState(t: State): bool = all {
    s' = t,
    seen' = observeContract(seen, t),
  }

  def freeWorker(w: int): bool =
    POOL.contains(w) and s.pc.get(w) == "idle" and POOL.forall(d => s.pc.get(d) == "idle" implies w <= d)

  action step = any {
    all { s.pc.get(CALLER) == "idle", applyState(asks(s)) },
    all { s.pc.get(CALLER) == "makesSignal", applyState(callerSignalReady(s)) },
    all { s.pc.get(CALLER) == "asleep", s.raised, applyState(callerWakes(s)) },
    all {
      s.tickets != List(),
      nondet w = oneOf(POOL)
      nondet idx = oneOf(s.tickets.indices())
      all { freeWorker(w), applyState(workerTakes(s, w, idx)) },
    },
    nondet w = oneOf(POOL)
    all { Set("actor", "callback").contains(s.pc.get(w)), applyState(workerGoesOn(s, w)) },
    all { s.hookWaiting, not(s.hookAnswered), applyState(hookPosts(s)) },
  }

  invariant contractKept = contract::contractHolds(seen)

  val invariant = and {
    contractKept,
    s.live >= 0,
    not(leftEarly(s)),
    not(completedBeforeCallback(s)),
    not(missedWake(s)),
  }

  // The caller sleeps while the actor and the callbacks run, and leaves after both.
  run callerLeavesAfterTheCallbacksTest =
    startWith("none", false)
      .then(applyState(workerTakes(s, 1, 0)))
      .then(applyState(asks(s)))
      .then(applyState(callerSignalReady(s)))
      .expect(s.pc.get(CALLER) == "asleep" and invariant)
      .then(applyState(workerGoesOn(s, 1)))
      .then(applyState(workerGoesOn(s, 1)))
      .then(applyState(callerWakes(s)))
      .expect(s.actorStopped and not(s.complete) and s.pc.get(CALLER) == "asleep" and invariant)
      .then(applyState(workerTakes(s, 1, 0)))
      .then(applyState(workerGoesOn(s, 1)))
      .then(applyState(callerWakes(s)))
      .expect(s.complete and s.pc.get(CALLER) == "left" and invariant)

  // Negative control: the last worker wakes nobody, and the caller sleeps on.
  run silentLastWorkerBreaksTheContractTest =
    startWith("lastIsSilent", false)
      .then(applyState(workerTakes(s, 1, 0)))
      .then(applyState(asks(s)))
      .then(applyState(callerSignalReady(s)))
      .then(applyState(workerGoesOn(s, 1)))
      .then(applyState(workerGoesOn(s, 1)))
      .expect(missedWake(s) and not(contractKept) and not(invariant))
}

module system_end_waits_replay {
  import system_end_waits_impl.*

  type Step =
    | Init({ hook: bool })
    | Asks
    | Takes({ c: int, n: int })
    | GoesOn({ c: int })
    | Posts
    | Wakes
    | Rest

  var lastStep: Step

  action begin(mode: str, withHook: bool): bool = all {
    startWith(mode, withHook),
    lastStep' = Init({ hook: withHook }),
  }

  action replayInit = {
    nondet withHook = oneOf(Set(false, true))
    begin("none", withHook)
  }

  action takeStep(t: State, step: Step): bool = all {
    applyState(t),
    lastStep' = step,
  }

  action rAsks: bool = all {
    s.pc.get(CALLER) == "idle",
    takeStep(asks(s), Asks),
  }

  action rTakes(w: int, n: int): bool = all {
    freeWorker(w),
    n >= 0,
    n < length(s.tickets),
    takeStep(workerTakes(s, w, n), Takes({ c: w, n: n })),
  }

  action rGoesOn(c: int): bool = all {
    Set("makesSignal", "actor", "callback").contains(s.pc.get(c)),
    val u = if (c == CALLER) callerSignalReady(s) else workerGoesOn(s, c)
    takeStep(u, GoesOn({ c: c })),
  }

  action rPosts: bool = all {
    s.hookWaiting,
    not(s.hookAnswered),
    takeStep(hookPosts(s), Posts),
  }

  action rWakes: bool = all {
    s.pc.get(CALLER) == "asleep",
    s.raised,
    takeStep(callerWakes(s), Wakes),
  }

  action rRest: bool = all {
    s' = s,
    seen' = seen,
    lastStep' = Rest,
  }

  val busy = CTX.filter(c => Set("makesSignal", "actor", "callback").contains(s.pc.get(c)))
  val idle = POOL.filter(w => freeWorker(w))

  action replayStep = any {
    rAsks,
    rPosts,
    rWakes,
    all {
      busy != Set(),
      nondet c = oneOf(busy)
      rGoesOn(c),
    },
    all {
      idle != Set(),
      s.tickets != List(),
      nondet w = oneOf(idle)
      nondet n = oneOf(s.tickets.indices())
      rTakes(w, n),
    },
    all {
      busy == Set(),
      not(s.pc.get(CALLER) == "asleep" and s.raised),
      not(s.hookWaiting and not(s.hookAnswered)),
      idle == Set() or s.tickets == List(),
      rRest,
    },
  }

  // Positive scenarios:
  run normalEndWhileActorRunsTest =
    begin("none", false)
      .then(rTakes(1, 0))
      .then(rAsks)
      .then(rGoesOn(CALLER))
      .then(rGoesOn(1))
      .then(rGoesOn(1))
      .then(rWakes)
      .then(rTakes(1, 0))
      .then(rGoesOn(1))
      .then(rWakes)
      .expect(invariant and s.complete and s.pc.get(CALLER) == "left")

  run normalEndAfterMessageFinishesTest =
    begin("none", false)
      .then(rTakes(1, 0))
      .then(rGoesOn(1))
      .then(rAsks)
      .then(rGoesOn(CALLER))
      .then(rTakes(1, 0))
      .then(rGoesOn(1))
      .then(rWakes)
      .then(rTakes(1, 0))
      .then(rGoesOn(1))
      .then(rWakes)
      .expect(invariant and s.complete and s.pc.get(CALLER) == "left")

  run hookWaitsAndReturnsTest =
    begin("none", true)
      .then(rTakes(1, 0))
      .then(rAsks)
      .then(rGoesOn(CALLER))
      .then(rGoesOn(1))
      .then(rGoesOn(1))
      .then(rWakes)
      .expect(invariant and s.hookWaiting and not(s.complete) and s.pc.get(CALLER) == "left")

  run endsBeforeSignalReadyTest =
    begin("none", true)
      .then(rTakes(1, 0))
      .then(rAsks)
      .then(rGoesOn(1))
      .then(rGoesOn(1))
      .then(rGoesOn(CALLER))
      .expect(invariant and s.hookWaiting and s.pc.get(CALLER) == "left")

  // Negative controls (broken protocols):
  run lastIsSilentTest =
    begin("lastIsSilent", false)
      .then(rTakes(1, 0))
      .then(rAsks)
      .then(rGoesOn(CALLER))
      .then(rGoesOn(1))
      .then(rGoesOn(1))
      .expect(not(s.raised) and not(contractKept))

  run looksThenRegistersTest =
    begin("looksThenRegisters", true)
      .then(rTakes(1, 0))
      .then(rAsks)
      .then(rGoesOn(1))
      .then(rGoesOn(1))
      .then(rGoesOn(CALLER))
      .expect(s.pc.get(CALLER) == "asleep" and not(contractKept))

  run armsAtTheCloseTest =
    begin("armsAtTheClose", false)
      .then(rTakes(1, 0))
      .then(rAsks)
      .then(rGoesOn(CALLER))
      .then(rGoesOn(1))
      .then(rGoesOn(1))
      .then(rWakes)
      .expect(s.complete and not(s.callbackDone) and not(contractKept))
}

// The proof by induction that `quint verify` checks: `inductive` holds at the
// start, and a step from any state in which it holds keeps it. So `invariant`
// holds after any number of steps of the model as it is (mode "none").
//
// The places of Pekko v2.0.0 for the parts of `hasTheShape` are those at the
// head of this file. `Mailbox.scala` is in actor/src/main/scala/org/apache/pekko/dispatch.
module system_end_waits_induction {
  import system_end_waits_impl as waits

  pure val KINDS = Set("", "msg", "stop", "cb")
  pure val QUEUES = Set(List(), List("msg"), List("stop"), List("cb"))
  pure val CALLER_PLACES = Set("idle", "makesSignal", "asleep", "left")

  pure def placeOf(kind: str): str =
    if (kind == "") "idle" else if (kind == "cb") "callback" else "actor"

  pure def runs(t: waits::State, kind: str): bool =
    waits::POOL.exists(w => t.work.get(w) == kind)

  pure def queuedOrRuns(t: waits::State, kind: str): bool =
    t.tickets.indices().exists(i => t.tickets[i] == kind) or runs(t, kind)

  pure def one(holds: bool): int = if (holds) 1 else 0

  // `anywhere` gives each state with these values, so a step must not leave them.
  pure def isInRange(t: waits::State): bool = and {
    t.mode == "none",
    QUEUES.contains(t.tickets),
    CALLER_PLACES.contains(t.pc.get(waits::CALLER)),
    t.work.get(waits::CALLER) == "",
    waits::POOL.forall(w => KINDS.contains(t.work.get(w)) and t.pc.get(w) == placeOf(t.work.get(w))),
  }

  pure def hasTheShape(t: waits::State): bool = and {
    isInRange(t),
    // Each reservation is a queued ticket, a running worker, or a queued guardian
    // run, and the end of the system goes on in one of them at a time.
    t.live == length(t.tickets) + one(t.work.get(1) != "") + one(t.work.get(2) != "") + one(t.manualQueued),
    t.live <= 1,
    // The caller has asked for the end once it is not idle (`ActorSystem.scala:1118-1141`).
    (t.pc.get(waits::CALLER) == "idle") iff not(t.actorStopping),
    t.madeSignal iff Set("asleep", "left").contains(t.pc.get(waits::CALLER)),
    (t.pc.get(waits::CALLER) == "asleep") iff (t.registered or t.raised),
    // An actor runs until it has stopped, and it stops only when told to (`Mailbox.scala:262-295`).
    queuedOrRuns(t, "msg") implies not(t.actorStopped),
    queuedOrRuns(t, "stop") implies (t.actorStopping and not(t.actorStopped)),
    t.actorStopped implies t.actorStopping,
    // The guardians, the hook and the callbacks come after the actor.
    (t.manualQueued or t.hookWaiting or t.hookAnswered or t.callbackDone or queuedOrRuns(t, "cb"))
      implies t.actorStopped,
    // `/system` waits for the hook, and no reservation is held while it does (`ActorRefProvider.scala:338-381`).
    t.hookWaiting implies and {
      t.withHook, not(t.hookAnswered), t.live == 0, t.pc.get(waits::CALLER) == "left",
    },
    // The callbacks run once, after the hook (`ActorSystem.scala:1335-1364`).
    queuedOrRuns(t, "cb") implies and {
      not(t.callbackDone), not(t.hookWaiting), t.withHook implies t.hookAnswered,
    },
    t.inCallback iff runs(t, "cb"),
  }

  // `waits::invariant` for a state that is not yet the state of the model.
  pure def keepsTheRules(t: waits::State): bool = and {
    t.live >= 0,
    not(waits::leftEarly(t)),
    not(waits::completedBeforeCallback(t)),
    not(waits::missedWake(t)),
  }

  action anywhere = {
    nondet withHook = Bool.oneOf()
    nondet tickets = QUEUES.oneOf()
    nondet work1 = KINDS.oneOf()
    nondet work2 = KINDS.oneOf()
    nondet callerPlace = CALLER_PLACES.oneOf()
    nondet manualQueued = Bool.oneOf()
    nondet actorStopping = Bool.oneOf()
    nondet actorStopped = Bool.oneOf()
    nondet hookWaiting = Bool.oneOf()
    nondet hookAnswered = Bool.oneOf()
    nondet callbackDone = Bool.oneOf()
    nondet complete = Bool.oneOf()
    nondet registered = Bool.oneOf()
    nondet raised = Bool.oneOf()
    val t = {
      mode: "none", withHook: withHook, tickets: tickets,
      manualQueued: manualQueued, actorStopping: actorStopping, actorStopped: actorStopped,
      hookWaiting: hookWaiting, hookAnswered: hookAnswered, callbackDone: callbackDone, complete: complete,
      registered: registered, raised: raised,
      // `hasTheShape` leaves no other value for these five.
      live: length(tickets) + one(work1 != "") + one(work2 != "") + one(manualQueued),
      inCallback: work1 == "cb" or work2 == "cb",
      madeSignal: Set("asleep", "left").contains(callerPlace),
      pc: waits::CTX.mapBy(c =>
        if (c == waits::CALLER) callerPlace else if (c == 1) placeOf(work1) else placeOf(work2)),
      work: waits::CTX.mapBy(c => if (c == waits::CALLER) "" else if (c == 1) work1 else work2),
    }
    all {
      hasTheShape(t),
      keepsTheRules(t),
      waits::s' = t,
      // The one value that keeps the contract.
      waits::seen' = { leftEarly: false, completedBeforeCallback: false, missedWake: false },
    }
  }

  action init = any { waits::init, anywhere }

  action step = waits::step

  val inductive = and {
    waits::contractKept,
    waits::invariant,
    hasTheShape(waits::s),
  }
}
