// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// State timeout selection, named/state timer separation, and restart
// `instance_id` isolation for a production `Fsm`
// (`crates/actor/kernel/src/kernel/actor/fsm/fsm_value.rs`).
//
// Model of issue #198 (design `docs/design/issue-198-fsm-timing-actor-ref.md`,
// sections 3, 4, and 6). It follows Pekko v2.0.0 `FSM.scala` (`receive`,
// `makeTransition`, `terminate`) except where listed under "Differences"
// below:
// - Ordinary events and accepted named-timer marks cancel the armed state
//   timer, raise `stateGen`, run the state function (or `whenUnhandled` /
//   default warning + `stay()`), and re-arm the state timeout according to
//   `FSM.scala:906-912`:
//     1. `forMax(Infinite)` (`SomeMaxFiniteDuration`) disables the timeout.
//     2. `forMax(After(_))` arms a state timeout for the new `stateGen`.
//     3. Otherwise (`NoOverride`, including `stay()` and unhandled default)
//        arms the state's default `stateTimeout` if one is registered.
// - A `TimeoutMarker` (`StateMark`) is accepted when its generation is the
//   current `stateGen` (`FSM.scala:818-819`). Accepting it neither raises
//   `stateGen` nor clears `stActive` (`isStateTimerActive`); if the
//   transition's target has a timeout (via `forMax(After)` or default
//   `stateTimeout`), a fresh deadline is armed under the current `stateGen`.
// - Named timers use a separate generation counter (`namedGen`) so starting or
//   cancelling a named timer (from a state function or `onTransition`) never
//   invalidates an armed state timer.
// - Restart creates a fresh `Fsm` instance with `stateGen = 0`,
//   `namedGen = 0`, and an empty state timer slot, distinguished from prior
//   instances by a globally unique `instance_id` (`owner eq this` in
//   `FSM.scala:823`).
// - A `goto` into a state without a state function calls `terminate` with
//   a failure and leaves the actor running (`FSM.scala:886-888`).
//   `terminate` cancels the timers and records the reason the first time.
//   A successful transition clears the reason (`FSM.scala:902, 933-942`).
// - `stop()` answers with a Normal reason (`FSM.scala:518-528`), so
//   `applyState` calls `terminate` and stops the actor (`FSM.scala:874-883`).
//   External stop asks `terminate` to record Shutdown (`FSM.scala:924-929`).
//   Both paths skip timer cleanup while the earlier reason is still recorded.
//   `terminate` cancels the state timer's future without resetting its slot
//   (`FSM.scala:939`, #361).
//
// - `startWith(initialState, ov)` followed by `initialize()` runs
//   `makeTransition(currentState)` at `stateGen = 0` (`FSM.scala:487-488,
//   700-702, 886-914`), arming the initial state's timeout per I1 or
//   recording `MissingState` when the initial state has no state function.
// - `.replying(...)` prepends replies onto the state and delivers them in
//   registration order (`replies.reverse`) to `sender()` on valid transitions
//   and `stop()`, and drops them on `goto` into a missing state
//   (`FSM.scala:308-309, 874-892`).
// - `whenUnhandled(f)` overwrites the previous custom handler with
//   `f.orElse(handleEventDefault)` rather than stacking; unhandled events
//   not matched by the current handler fall back to `handleEventDefault`
//   (`stay()`, `FSM.scala:688-689, 768-773, 863-872`).
//
// Differences from Pekko (design section 6 has the table):
// - Named timer marks keep `instance_id` (`owner eq this`, `FSM.scala:822-823`).
//   State timeout marks are matched by `stateGen` alone (`FSM.scala:818-821`,
//   #424), so a queued state timeout mark from an earlier instance is accepted
//   after restart when its generation equals the new instance's `stateGen` and
//   dropped otherwise.
// - Restart resets the current instance's timers and reason. The model
//   represents old-instance deliveries with marks already in its mailbox.
//   Pekko can also enqueue them from rows that survive a guarded `terminate`.
//   Unwrapped deliveries such as `PoisonPill` and dead letters are outside
//   the model.
// - The production machine (`fsm.rs:965` before #356) also dropped a state
//   timeout mark unless `state_timer_armed == Some(generation)`. Pekko has no
//   such guard and this model does not either: across a restart a prior
//   instance's queued state mark can arrive with `m.gen == stateGen` while
//   `stActive` is false, so adding `stActive` (`G1`) violates `FSM.scala:818-821`
//   (in addition to hiding a missing generation bump on Pekko's case 8). #356
//   removes the guard from the production machine. The script
//   `scripts/quint_fsm_timing_mutants.py` keeps the guarded form as mutant G1
//   (with `stActive` standing for `state_timer_armed`), killed by
//   `restartDropsOldNamedMarkAndAcceptsMatchingStateMarkTest`.
// - A `Single` may fire more than once while it is in the table
//   (`namedTimerDue` only needs the row). Pekko's scheduler fires it once.
//   This is wider than Pekko; the extra marks are dropped after the first
//   acceptance.
// - One reservation of the state timer stands at a time (`liveSid`). In Pekko a
//   state timeout that arms again leaves a reservation that has not fired
//   standing beside the new one (`FSM.scala:818-821, 901-911`). That takes a
//   mark an earlier instance left in the mailbox. `fsm_state_timer.qnt` has it.
// - Fixed traces also model named reservations across a failed handler,
//   zero-period rejections, and the tick-based delay limit
//   (`LightArrayRevolverScheduler.scala:243-253`). Elapsed time is explicit
//   in those traces. Random steps abstract away elapsed time and the choice
//   between fixed delay and fixed rate. Other omissions are transition
//   notifications and subscriptions. The deadline model for short-period
//   FixedRate is in executor_timer_deadline.qnt. See design section 6 for tests.
//
// Single-file spec checked by `scripts/quint-check-specs.sh`.

// What the FSM timer specs share. `fsm_timing`, `fsm_timing_replay` and `fsm_timer_cadence` import it.
module fsm_timer_types {
  // `FSM.TimerMode` (FSM.scala:106-128): `SingleMode` does not repeat,
  // `FixedDelayMode` and `FixedRateMode` do.
  type TimerMode = Single | FixedDelay | FixedRate
}

module fsm_timing {
  import fsm_timer_types.*

  type TimeoutOverride = NoOverride | OverrideAfter | OverrideInfinite
  type TransitionKind = Goto | Stay | Unhandled
  type StopReason = NoStopReason | MissingState | Normal | Shutdown
  type TimerRow = { gen: int, repeat: bool, eid: int }
  type Endpoint = Machine | DeadLetters | Starter
  type NamedMark = { inst: int, name: str, gen: int, eid: int, sender: Endpoint }
  type StateMark = { inst: int, gen: int, sid: int }
  type CancelSite = ReceiveHandler | TestTransition
  type UnhandledHandler = DefaultUnhandled | CustomUnhandledA | CustomUnhandledB
  type UnhandledEvent = NoUnhandledEvent | UnhandledEventA | UnhandledEventB
  type Timing = {
    tickMs: int,
    nowMs: int,
    resA: int,
    resB: int,
    name: str,
    delayMs: int,
    failure: str,
  }

  // States: 0 has no default stateTimeout; 1 and 2 have a default stateTimeout;
  // 9 has no registered state function.
  pure val SNoTimeout = 0
  pure val SWithTimeoutA = 1
  pure val SWithTimeoutB = 2
  pure val SNonExistent = 9
  pure val ValidStates = Set(SNoTimeout, SWithTimeoutA, SWithTimeoutB)
  pure val Targets = Set(SNoTimeout, SWithTimeoutA, SWithTimeoutB, SNonExistent)
  pure val Names = Set("a", "b")
  pure val NoName = "-"
  pure val DefaultTickMs = 10
  pure val CustomTickMs = 20

  pure def isValidState(s: int): bool =
    s == SNoTimeout or s == SWithTimeoutA or s == SWithTimeoutB

  pure def defaultHasTimeout(s: int): bool =
    s == SWithTimeoutA or s == SWithTimeoutB

  // Selection rule I1 (Pekko FSM.scala:906-912).
  pure def selectionShouldArm(targetState: int, ov: TimeoutOverride): bool =
    match ov {
      | OverrideInfinite => false
      | OverrideAfter => true
      | NoOverride => defaultHasTimeout(targetState)
    }

  pure def clearRes(resA: int, resB: int, name: str): { resA: int, resB: int } =
    { resA: if (name == "a") -1 else resA, resB: if (name == "b") -1 else resB }

  pure def setRes(resA: int, resB: int, name: str, deadline: int): { resA: int, resB: int } =
    { resA: if (name == "a") deadline else resA, resB: if (name == "b") deadline else resB }

  pure def eidsOfSlots(aOn: bool, aEid: int, bOn: bool, bEid: int): Set[int] =
    if (aOn and bOn) Set(aEid, bEid)
    else if (aOn) Set(aEid)
    else if (bOn) Set(bEid)
    else Set()

  // Drops the first occurrence of `x` from `xs`, keeping the rest in order.
  // The mailbox is a list because one deadline can put the same mark in it
  // twice, and a set would merge the two deliveries.
  pure def dropFirst(xs: List[a], x: a): List[a] =
    xs.foldl(
      { out: [], done: false },
      (acc, y) =>
        if (not(acc.done) and y == x) { out: acc.out, done: true }
        else { out: acc.out.append(y), done: acc.done }
    ).out

  pure def reverseList(xs: List[a]): List[a] =
    xs.foldl([], (acc, x) => List(x).concat(acc))

  pure def transitionArms(curState: int, kind: TransitionKind, target: int, ov: TimeoutOverride): bool = {
    val effTarget = if (kind == Goto) target else curState
    val effOv = if (kind == Unhandled) NoOverride else ov
    isValidState(effTarget) and selectionShouldArm(effTarget, effOv)
  }

  // Actor lifecycle and instance identity.
  var alive: bool
  var curInst: int
  var nextInst: int

  // Machine state and separated generation counters.
  var state: int
  var stopReason: StopReason
  var stateGen: int
  var namedGen: int

  val canTerminate = stopReason == NoStopReason

  def clearsOnMissingState(kind: TransitionKind, target: int): bool =
    kind == Goto and not(isValidState(target)) and canTerminate

  // The machine's state timer slot. `stActive` is Pekko's
  // `timeoutFuture.isDefined` (`isStateTimerActive`, `FSM.scala:636`). Every
  // received ordinary message and accepted named mark sets it to `None`
  // before the state function runs (`FSM.scala:822-827, 849-853`), so after
  // such a message it is true only if the transition arms a new deadline. A
  // state timeout mark leaves it as it was unless the transition arms (it
  // stays true, also into a nonexistent state, `FSM.scala:939`). Restart
  // starts a new instance with an empty slot (`restartWith`), as in Pekko.
  // Stop leaves it as it was (`stopActor`): `postStop` runs `terminate`,
  // which cancels the future without resetting it (`FSM.scala:929, 939`), so
  // the future can stay defined after a stop (#361). This is the machine's
  // own field: `TestFSMRef` cannot read it once the actor has stopped, as
  // `underlyingActor` throws `IllegalActorStateException` for a terminated
  // actor (`TestActorRef.scala:126`); only code inside `postStop` (its
  // `onTermination`) sees it.
  // `stGen` and `stSid` are the generation and the deadline of the last
  // arming.
  var stActive: bool
  var stGen: int
  var stSid: int

  // The reservation of this machine's state timer on the scheduler
  // (`state_timer.rs` `StateTimer`). `liveSid` is the deadline of the arming
  // that has not been cancelled, -1 if there is none; `stIssued` says the
  // scheduler already fired it. This is not a ghost: `stateTimerDue` is
  // enabled by it.
  var liveSid: int
  var stIssued: bool

  // Named timer table stored as flat scalar slots for Names = {"a", "b"}
  // to avoid dynamic `str -> TimerRow` map encoding in Apalache.
  var tAOn: bool
  var tAGen: int
  var tARepeat: bool
  var tAEid: int
  var tBOn: bool
  var tBGen: int
  var tBRepeat: bool
  var tBEid: int

  // Derived map view for `run` tests and witnesses; `step` and invariants read slots directly.
  val timers: str -> TimerRow = {
    val mA = if (tAOn) Map("a" -> { gen: tAGen, repeat: tARepeat, eid: tAEid }) else Map()
    if (tBOn) mA.put("b", { gen: tBGen, repeat: tBRepeat, eid: tBEid }) else mA
  }

  def hasTimer(name: str): bool = (name == "a" and tAOn) or (name == "b" and tBOn)
  def timerGenOf(name: str): int = if (name == "a") tAGen else tBGen
  def timerRepeatOf(name: str): bool = if (name == "a") tARepeat else tBRepeat
  def timerEidOf(name: str): int = if (name == "a") tAEid else tBEid

  // Marks already enqueued in the mailbox and not yet processed. Lists, not
  // sets: the same mark can be delivered twice (a fixed-rate timer that
  // catches up, or a deadline that fires twice), and the mailbox must keep
  // both deliveries so that what happens to the second one is observable
  // (review: a `Set` merged them; #342 for the state marks).
  var namedMarks: List[NamedMark]
  var stateMarks: List[StateMark]

  // Model-only ghost state for invariants.
  var nextEid: int
  var nextSid: int
  // Unconsumed state timer deadlines armed by `curInst` at the current
  // `stateGen`. Separate from `liveSid` because accepting a prior instance's
  // `StateTimeout` (#424) does not advance `stateGen` (`FSM.scala:818-821`)
  // and does not consume an already-queued mark of `(curInst, stateGen)`.
  var liveSids: Set[int]
  var deadEids: Set[int]
  var lastOverride: TimeoutOverride
  var lastTarget: int
  var keptAfterMark: bool
  var staleStateAccepted: bool
  var staleNamedAccepted: bool
  // #356, #424: whether a state mark carrying the current generation was
  // ever dropped (Pekko accepts it whatever instance or slot it meets).
  var matchingStateMarkDropped: bool
  var acceptedSingle: str
  // Tracks which `Single` registrations (`eid`) have had a mark accepted and
  // whether any `eid` was accepted more than once (avoiding an `int -> int` map).
  var acceptedSingleEids: Set[int]
  var singleFiredTwice: bool
  // The repeating timer whose mark was accepted last, kept until the next
  // ordinary message, start, cancel, restart, stop, or table-clearing
  // transition (#343).
  var acceptedRepeat: str
  // Tracks which state timer deadlines (`sid`) have fired, whether any fired
  // more than once, and whether any deadline fired after the actor stopped (I4).
  var firedSids: Set[int]
  var stateFiredTwice: bool
  var firedAfterStop: bool
  // Which action (and branch) took the last step. Read by namedDispatchMatches, witnesses, and
  // runs (`scripts/quint_fsm_timing_mutants.py`, check (b)).
  var lastAction: str
  // Recipients and senders of the payload dispatched by the FSM core this step.
  var namedDispatch: List[(Endpoint, Endpoint)]
  // Instance id of the state timeout mark accepted on the last step (-1 otherwise, #424).
  var lastAcceptedStateInst: int
  // Fixed runs distinguish the named timer table from the executor's deadlines.
  // A failed replacement can leave a table entry whose reservation was cancelled.
  var timing: Timing
  // Replies requested by the transition on the last step (registration order)
  // and replies actually delivered to `sender()` (`FSM.scala:308-309, 878-892`).
  var lastReplies: List[int]
  var deliveredReplies: List[int]
  // Installed `whenUnhandled` handler (`FSM.scala:688-689, 773`) and the
  // unhandled event / handler dispatch observed on the last step.
  var unhandledHandler: UnhandledHandler
  var lastUnhandledEvent: UnhandledEvent
  var unhandledDispatch: str

  action initWithTick(tickMs: int): bool = all {
    alive' = true,
    curInst' = 0,
    nextInst' = 1,
    state' = SNoTimeout,
    stopReason' = NoStopReason,
    stateGen' = 0,
    namedGen' = 0,
    stActive' = false,
    stGen' = 0,
    stSid' = -1,
    stIssued' = false,
    tAOn' = false,
    tAGen' = 0,
    tARepeat' = false,
    tAEid' = 0,
    tBOn' = false,
    tBGen' = 0,
    tBRepeat' = false,
    tBEid' = 0,
    namedMarks' = List(),
    stateMarks' = List(),
    nextEid' = 0,
    nextSid' = 0,
    liveSids' = Set(),
    deadEids' = Set(),
    liveSid' = -1,
    lastOverride' = NoOverride,
    lastTarget' = 0,
    keptAfterMark' = false,
    staleStateAccepted' = false,
    staleNamedAccepted' = false,
    matchingStateMarkDropped' = false,
    acceptedSingle' = NoName,
    acceptedSingleEids' = Set(),
    singleFiredTwice' = false,
    acceptedRepeat' = NoName,
    firedSids' = Set(),
    stateFiredTwice' = false,
    firedAfterStop' = false,
    namedDispatch' = [],
    lastAcceptedStateInst' = -1,
    lastAction' = "init",
    timing' = { tickMs: tickMs, nowMs: 0, resA: -1, resB: -1, name: NoName, delayMs: 0, failure: "" },
    lastReplies' = [],
    deliveredReplies' = [],
    unhandledHandler' = DefaultUnhandled,
    lastUnhandledEvent' = NoUnhandledEvent,
    unhandledDispatch' = "none",
  }

  // Models `startWith(initialState, ov)` followed by `initialize()`
  // (`FSM.scala:487-488, 700-702, 886-914`). `initialize()` runs
  // `makeTransition(currentState)` at `stateGen = 0`.
  action initWithStateWith(initialState: int, ov: TimeoutOverride, actualArm: bool): bool = {
    val valid = isValidState(initialState)
    val arms = valid and actualArm
    all {
      alive' = true,
      curInst' = 0,
      nextInst' = 1,
      state' = initialState,
      stopReason' = if (valid) NoStopReason else MissingState,
      stateGen' = 0,
      namedGen' = 0,
      stActive' = arms,
      stGen' = 0,
      stSid' = if (arms) 0 else -1,
      stIssued' = false,
      tAOn' = false,
    tAGen' = 0,
    tARepeat' = false,
    tAEid' = 0,
    tBOn' = false,
    tBGen' = 0,
    tBRepeat' = false,
    tBEid' = 0,
      namedMarks' = List(),
      stateMarks' = List(),
      nextEid' = 0,
      nextSid' = if (arms) 1 else 0,
      liveSids' = if (arms) Set(0) else Set(),
      deadEids' = Set(),
      liveSid' = if (arms) 0 else -1,
      lastOverride' = ov,
      lastTarget' = initialState,
      keptAfterMark' = false,
      staleStateAccepted' = false,
      staleNamedAccepted' = false,
      matchingStateMarkDropped' = false,
      acceptedSingle' = NoName,
      acceptedSingleEids' = Set(),
      singleFiredTwice' = false,
      acceptedRepeat' = NoName,
      firedSids' = Set(),
      stateFiredTwice' = false,
      firedAfterStop' = false,
      namedDispatch' = [],
      lastAcceptedStateInst' = -1,
      lastAction' = "initialize",
      timing' = { tickMs: DefaultTickMs, nowMs: 0, resA: -1, resB: -1, name: NoName, delayMs: 0, failure: "" },
      lastReplies' = [],
      deliveredReplies' = [],
      unhandledHandler' = DefaultUnhandled,
      lastUnhandledEvent' = NoUnhandledEvent,
      unhandledDispatch' = "none",
    }
  }

  action initWithState(initialState: int, ov: TimeoutOverride): bool =
    initWithStateWith(initialState, ov, selectionShouldArm(initialState, ov))

  action init = initWithTick(DefaultTickMs)

  action keepLifecycle = all {
    alive' = alive,
    curInst' = curInst,
    nextInst' = nextInst,
  }

  action keepTimerSlots = all {
    tAOn' = tAOn,
    tAGen' = tAGen,
    tARepeat' = tARepeat,
    tAEid' = tAEid,
    tBOn' = tBOn,
    tBGen' = tBGen,
    tBRepeat' = tBRepeat,
    tBEid' = tBEid,
  }

  action clearTimerSlotsIf(cond: bool): bool = all {
    tAOn' = if (cond) false else tAOn,
    tAGen' = tAGen,
    tARepeat' = tARepeat,
    tAEid' = tAEid,
    tBOn' = if (cond) false else tBOn,
    tBGen' = tBGen,
    tBRepeat' = tBRepeat,
    tBEid' = tBEid,
  }

  pure def cancelSlotActive(on: bool, matches: bool): bool =
    if (matches) false else on

  pure def startTimerGen(present: bool, oldGen: int, curNamedGen: int): int =
    curNamedGen + 1

  pure def stopClearsTimers(canTerm: bool): bool = canTerm

  pure def stopClearsLiveSid(fromOrdinary: bool, canTerm: bool): bool =
    fromOrdinary or canTerm

  pure def ordinaryClearsTimers(clears: bool): bool = clears

  pure def restartInst(cur: int, nxt: int): { cur: int, nxt: int } =
    { cur: nxt, nxt: nxt + 1 }

  pure def restartClearsTimers: bool = true

  pure def deliveredRepliesFor(effTarget: int, reqReplies: List[int]): List[int] =
    if (isValidState(effTarget)) reqReplies else []

  pure def resolveUnhandled(
    ev: UnhandledEvent, handler: UnhandledHandler, curState: int
  ): { dispatch: str, kind: TransitionKind, target: int } = {
    val isA = ev == UnhandledEventA and handler == CustomUnhandledA
    val isB = ev == UnhandledEventB and handler == CustomUnhandledB
    {
      dispatch: if (isA) "customA" else if (isB) "customB" else "default",
      kind: if (isA or isB) Goto else Unhandled,
      target: if (isA) SWithTimeoutA else if (isB) SWithTimeoutB else curState,
    }
  }

  action dropTimerSlot(name: str): bool = all {
    tAOn' = cancelSlotActive(tAOn, name == "a"),
    tAGen' = tAGen,
    tARepeat' = tARepeat,
    tAEid' = tAEid,
    tBOn' = cancelSlotActive(tBOn, name == "b"),
    tBGen' = tBGen,
    tBRepeat' = tBRepeat,
    tBEid' = tBEid,
  }

  action keepTimers = all {
    keepTimerSlots,
    namedGen' = namedGen,
    nextEid' = nextEid,
    deadEids' = deadEids,
  }

  action keepMarks = all {
    namedMarks' = namedMarks,
    stateMarks' = stateMarks,
  }

  action keepStateMachine = all {
    state' = state,
    stopReason' = stopReason,
    stateGen' = stateGen,
    stActive' = stActive,
    stGen' = stGen,
    stSid' = stSid,
    stIssued' = stIssued,
    nextSid' = nextSid,
    liveSid' = liveSid,
    liveSids' = liveSids,
    lastOverride' = lastOverride,
    lastTarget' = lastTarget,
    keptAfterMark' = keptAfterMark,
  }

  action keepStaleFlags = all {
    staleStateAccepted' = staleStateAccepted,
    staleNamedAccepted' = staleNamedAccepted,
    matchingStateMarkDropped' = matchingStateMarkDropped,
  }

  action keepFireLog = all {
    firedSids' = firedSids,
    stateFiredTwice' = stateFiredTwice,
    firedAfterStop' = firedAfterStop,
  }

  action clearStepExtras = all {
    lastReplies' = [],
    deliveredReplies' = [],
    unhandledHandler' = unhandledHandler,
    lastUnhandledEvent' = NoUnhandledEvent,
    unhandledDispatch' = "none",
  }

  // Applies `makeTransition` for a state function result (or default unhandled
  // `stay()`). `actualArm` is whether the transition arms: `applyTransition`
  // passes what I1 selects, and a negative control passes something else,
  // which is where its defect comes from. Nothing here checks the choice:
  // `armedMatchesSelection` works the selection out again from the model's
  // own state (review low 1).
  action applyTransitionWith(
    nextStateGen: int,
    kind: TransitionKind,
    target: int,
    ov: TimeoutOverride,
    fromStateTimeout: bool,
    actualArm: bool
  ): bool = {
    val effTarget = if (kind == Goto) target else state
    val effOv = if (kind == Unhandled) NoOverride else ov
    val valid = isValidState(effTarget)
    val arms = valid and actualArm
    // Read the pre-state before any assignment: inside `all { }` a later
    // assignment would otherwise be visible to `stActive` below.
    val keptActive = stActive
    val keptSid = stSid
    val keptGen = stGen
    val keptIssued = stIssued
    val keptLiveSid = liveSid
    val keptNextSid = nextSid
    // Whether the transition needs a fresh deadline, worked out from the
    // target and the override alone, independently of `actualArm` (review:
    // `keptAfterMark` must not excuse a needed re-arm that a mutation drops).
    val needsDeadline = selectionShouldArm(effTarget, effOv)
    // A state timeout mark leaves `timeoutFuture` as it was unless the
    // transition arms a new deadline (`FSM.scala:818-821`). A `goto` into a
    // state without a state function arms nothing, and `terminate` cancels the
    // future without resetting it (`FSM.scala:886-888, 939`), so the slot is
    // kept on that path as well (#344: the earlier model cleared it).
    val keepsSlot = fromStateTimeout and not(valid and needsDeadline)
    // A valid non-arming transition from a state timeout mark does not cancel
    // a reservation that has not fired (`FSM.scala:818-821, 905-911`,
    // `fsm.rs:1002-1011, 457-467`), which can exist after #424 when a prior
    // instance's mark is accepted while `curInst` has its own armed deadline.
    // A failed move cancels it only if `terminate` runs its cleanup.
    val keepsLiveDeadline = keepsSlot and (valid or not(canTerminate)) and not(keptIssued)
    all {
      state' = if (valid) effTarget else state,
      stopReason' = if (valid) NoStopReason else if (canTerminate) MissingState else stopReason,
      stateGen' = nextStateGen,
      stActive' = if (arms) true else (if (keepsSlot) keptActive else false),
      stGen' = if (arms) nextStateGen else keptGen,
      stSid' = if (arms) keptNextSid else keptSid,
      stIssued' = if (arms) false else keptIssued,
      liveSid' = if (arms) keptNextSid else (if (keepsLiveDeadline) keptLiveSid else -1),
      nextSid' = if (arms) keptNextSid + 1 else keptNextSid,
      lastOverride' = effOv,
      lastTarget' = effTarget,
      keptAfterMark' = (keepsSlot and keptActive),
    }
  }

  action applyTransition(
    nextStateGen: int,
    kind: TransitionKind,
    target: int,
    ov: TimeoutOverride,
    fromStateTimeout: bool
  ): bool = {
    val effTarget = if (kind == Goto) target else state
    val effOv = if (kind == Unhandled) NoOverride else ov
    val shouldArm = selectionShouldArm(effTarget, effOv)
    applyTransitionWith(nextStateGen, kind, target, ov, fromStateTimeout, shouldArm)
  }

  // Ordinary message: cancels armed state timer, raises `stateGen`, runs
  // state function / unhandled default (`stay()`), and re-arms per I1.
  // `nextStateGen` is `stateGen + 1`; only a negative control passes another.
  action receiveOrdinaryWith(
    nextStateGen: int, kind: TransitionKind, target: int, ov: TimeoutOverride, label: str
  ): bool = {
    val clears = clearsOnMissingState(kind, target)
    all {
      alive,
      applyTransition(nextStateGen, kind, target, ov, false),
      liveSids' = if (transitionArms(state, kind, target, ov)) Set(nextSid) else Set(),
      keepLifecycle,
      clearTimerSlotsIf(ordinaryClearsTimers(clears)),
      deadEids' = if (clears) deadEids.union(eidsOfSlots(tAOn, tAEid, tBOn, tBEid)) else deadEids,
      namedGen' = namedGen,
      nextEid' = nextEid,
      keepMarks,
      keepStaleFlags,
      keepFireLog,
      acceptedSingle' = NoName,
      acceptedSingleEids' = acceptedSingleEids,
      singleFiredTwice' = singleFiredTwice,
      acceptedRepeat' = NoName,
      namedDispatch' = [],
      lastAcceptedStateInst' = -1,
      lastAction' = label,
      timing' = timing,
      clearStepExtras,
    }
  }

  action receiveOrdinary(kind: TransitionKind, target: int, ov: TimeoutOverride): bool =
    receiveOrdinaryWith(nextOrdinaryStateGen(stateGen), kind, target, ov, "ordinary")

  action receiveOrdinaryReplyingWith(
    kind: TransitionKind,
    target: int,
    ov: TimeoutOverride,
    replies: List[int],
    delivered: List[int],
    label: str
  ): bool = all {
    alive,
    applyTransition(stateGen + 1, kind, target, ov, false),
    liveSids' = if (transitionArms(state, kind, target, ov)) Set(nextSid) else Set(),
    keepLifecycle,
    clearTimerSlotsIf(clearsOnMissingState(kind, target)),
    deadEids' = if (clearsOnMissingState(kind, target)) deadEids.union(eidsOfSlots(tAOn, tAEid, tBOn, tBEid)) else deadEids,
    namedGen' = namedGen,
    nextEid' = nextEid,
    keepMarks,
    keepStaleFlags,
    keepFireLog,
    acceptedSingle' = NoName,
    acceptedSingleEids' = acceptedSingleEids,
    singleFiredTwice' = singleFiredTwice,
    acceptedRepeat' = NoName,
    namedDispatch' = [],
    lastAcceptedStateInst' = -1,
    lastAction' = label,
    timing' = timing,
    lastReplies' = replies,
    deliveredReplies' = delivered,
    unhandledHandler' = unhandledHandler,
    lastUnhandledEvent' = NoUnhandledEvent,
    unhandledDispatch' = "none",
  }

  // Ordinary message whose state function attaches `.replying(...)`
  // (`FSM.scala:308-309, 886-892`). Replies are delivered in registration
  // order on valid transitions and dropped on `goto` into a nonexistent state.
  action receiveOrdinaryReplying(
    kind: TransitionKind, target: int, ov: TimeoutOverride, replies: List[int]
  ): bool = {
    val effTarget = if (kind == Goto) target else state
    val reqReplies = if (kind == Unhandled) [] else replies
    val delivered = deliveredRepliesFor(effTarget, reqReplies)
    receiveOrdinaryReplyingWith(kind, target, ov, reqReplies, delivered, "ordinaryReplying")
  }

  // Replaces `whenUnhandled` from a state function returning `stay()`
  // (`FSM.scala:688-689`: `handleEvent = stateFunction.orElse(handleEventDefault)`).
  // Overwrites any previous custom handler instead of stacking.
  action replaceWhenUnhandled(handler: UnhandledHandler): bool = all {
    alive,
    applyTransition(stateGen + 1, Stay, state, NoOverride, false),
    liveSids' = if (transitionArms(state, Stay, state, NoOverride)) Set(nextSid) else Set(),
    keepLifecycle,
    keepTimers,
    keepMarks,
    keepStaleFlags,
    keepFireLog,
    acceptedSingle' = NoName,
    acceptedSingleEids' = acceptedSingleEids,
    singleFiredTwice' = singleFiredTwice,
    acceptedRepeat' = NoName,
    namedDispatch' = [],
    lastAcceptedStateInst' = -1,
    lastAction' = "replaceWhenUnhandled",
    timing' = timing,
    lastReplies' = [],
    deliveredReplies' = [],
    unhandledHandler' = handler,
    lastUnhandledEvent' = NoUnhandledEvent,
    unhandledDispatch' = "none",
  }

  // Dispatches an unhandled event through the installed `whenUnhandled`
  // handler (`FSM.scala:865-872`).
  action receiveUnhandledWith(
    ev: UnhandledEvent,
    dispatch: str,
    kind: TransitionKind,
    target: int
  ): bool = all {
    alive,
    ev != NoUnhandledEvent,
    applyTransition(stateGen + 1, kind, target, NoOverride, false),
    liveSids' = if (transitionArms(state, kind, target, NoOverride)) Set(nextSid) else Set(),
    keepLifecycle,
    clearTimerSlotsIf(clearsOnMissingState(kind, target)),
    deadEids' = if (clearsOnMissingState(kind, target)) deadEids.union(eidsOfSlots(tAOn, tAEid, tBOn, tBEid)) else deadEids,
    namedGen' = namedGen,
    nextEid' = nextEid,
    keepMarks,
    keepStaleFlags,
    keepFireLog,
    acceptedSingle' = NoName,
    acceptedSingleEids' = acceptedSingleEids,
    singleFiredTwice' = singleFiredTwice,
    acceptedRepeat' = NoName,
    namedDispatch' = [],
    lastAcceptedStateInst' = -1,
    lastAction' = "receiveUnhandled",
    timing' = timing,
    lastReplies' = [],
    deliveredReplies' = [],
    unhandledHandler' = unhandledHandler,
    lastUnhandledEvent' = ev,
    unhandledDispatch' = dispatch,
  }

  action receiveUnhandled(ev: UnhandledEvent): bool = {
    val resolved = resolveUnhandled(ev, unhandledHandler, state)
    receiveUnhandledWith(ev, resolved.dispatch, resolved.kind, resolved.target)
  }

  // Starts or replaces a named timer (from a state function or `onTransition`).
  // Uses `namedGen` independently of `stateGen`, leaving any armed state timer
  // intact (I2, I3).
  action startNamedTimerWith(name: str, repeat: bool, label: str, nextTiming: Timing): bool = {
    val isA = name == "a"
    val nextGen = startTimerGen(hasTimer(name), timerGenOf(name), namedGen)
    all {
      alive,
      tAOn' = if (isA) true else tAOn,
      tAGen' = if (isA) nextGen else tAGen,
      tARepeat' = if (isA) repeat else tARepeat,
      tAEid' = if (isA) nextEid else tAEid,
      tBOn' = if (isA) tBOn else true,
      tBGen' = if (isA) tBGen else nextGen,
      tBRepeat' = if (isA) tBRepeat else repeat,
      tBEid' = if (isA) tBEid else nextEid,
      namedGen' = namedGen + 1,
      nextEid' = nextEid + 1,
      deadEids' = if (hasTimer(name)) deadEids.union(Set(timerEidOf(name))) else deadEids,
      keepLifecycle,
      keepStateMachine,
      keepMarks,
      keepStaleFlags,
      keepFireLog,
      acceptedSingle' = NoName,
      acceptedSingleEids' = acceptedSingleEids,
      singleFiredTwice' = singleFiredTwice,
      acceptedRepeat' = NoName,
      namedDispatch' = [],
      lastAcceptedStateInst' = -1,
      lastAction' = label,
      timing' = nextTiming,
      clearStepExtras,
    }
  }

  action startNamedTimer(name: str, repeat: bool): bool =
    startNamedTimerWith(name, repeat, if (hasTimer(name)) "start:replace" else "start:new", timing)

  // Cancels a named timer without touching the state timer (I2, I3).
  action cancelNamedTimerWith(name: str, label: str, nextTiming: Timing): bool = all {
    alive,
    dropTimerSlot(name),
    deadEids' = if (hasTimer(name)) deadEids.union(Set(timerEidOf(name))) else deadEids,
    namedGen' = namedGen,
    nextEid' = nextEid,
    keepLifecycle,
    keepStateMachine,
    keepMarks,
    keepStaleFlags,
    keepFireLog,
    acceptedSingle' = NoName,
    acceptedSingleEids' = acceptedSingleEids,
    singleFiredTwice' = singleFiredTwice,
    acceptedRepeat' = NoName,
    namedDispatch' = [],
    lastAcceptedStateInst' = -1,
    lastAction' = label,
    timing' = nextTiming,
    clearStepExtras,
  }

  action cancelNamedTimer(name: str): bool =
    cancelNamedTimerWith(name, if (hasTimer(name)) "cancel:present" else "cancel:absent", timing)

  // A registered named timer can become due after the actor stops. The
  // executor consumes its row; the stopped actor cannot receive the mark.
  action namedTimerDue(name: str): bool = all {
    hasTimer(name),
    namedMarks' = namedMarks.append({
      inst: curInst,
      name: name,
      gen: timerGenOf(name),
      eid: timerEidOf(name),
      sender: DeadLetters,
    }),
    stateMarks' = stateMarks,
    keepLifecycle,
    keepStateMachine,
    tAOn' = if (not(alive) and name == "a") false else tAOn,
    tAGen' = tAGen,
    tARepeat' = tARepeat,
    tAEid' = tAEid,
    tBOn' = if (not(alive) and name == "b") false else tBOn,
    tBGen' = tBGen,
    tBRepeat' = tBRepeat,
    tBEid' = tBEid,
    namedGen' = namedGen,
    nextEid' = nextEid,
    deadEids' = deadEids,
    keepStaleFlags,
    firedSids' = firedSids,
    stateFiredTwice' = stateFiredTwice,
    firedAfterStop' = (firedAfterStop or not(alive)),
    acceptedSingle' = NoName,
    acceptedSingleEids' = acceptedSingleEids,
    singleFiredTwice' = singleFiredTwice,
    acceptedRepeat' = acceptedRepeat,
    namedDispatch' = [],
    lastAcceptedStateInst' = -1,
    lastAction' = "namedDue",
    timing' = timing,
    clearStepExtras,
  }

  // The scheduler fires the reservation of the currently armed state timer,
  // which enqueues its mark. `once` is true: a reservation fires once
  // (`stIssued`). Only a negative control passes false. As in `namedTimerDue`,
  // the reservation is the only guard.
  action stateTimerDueWith(once: bool): bool = all {
    liveSid != -1,
    not(once) or not(stIssued),
    stateMarks' = stateMarks.append({ inst: curInst, gen: stGen, sid: stSid }),
    namedMarks' = namedMarks,
    stIssued' = true,
    state' = state,
    stopReason' = stopReason,
    stateGen' = stateGen,
    stActive' = stActive,
    stGen' = stGen,
    stSid' = stSid,
    nextSid' = nextSid,
    liveSid' = liveSid,
    liveSids' = liveSids,
    lastOverride' = lastOverride,
    lastTarget' = lastTarget,
    keptAfterMark' = keptAfterMark,
    keepLifecycle,
    keepTimers,
    keepStaleFlags,
    firedSids' = firedSids.union(Set(stSid)),
    stateFiredTwice' = (stateFiredTwice or firedSids.contains(stSid)),
    firedAfterStop' = (firedAfterStop or not(alive)),
    acceptedSingle' = acceptedSingle,
    acceptedSingleEids' = acceptedSingleEids,
    singleFiredTwice' = singleFiredTwice,
    acceptedRepeat' = acceptedRepeat,
    namedDispatch' = [],
    lastAcceptedStateInst' = -1,
    lastAction' = "stateDue",
    timing' = timing,
    clearStepExtras,
  }

  action stateTimerDue = stateTimerDueWith(true)

  // Accepts a named timer mark (`FSM.scala:822-833`). `nextStateGen` is
  // `stateGen + 1` (`:828`); only a negative control passes another.
  action acceptNamedWith(
    nextStateGen: int,
    m: NamedMark,
    kind: TransitionKind,
    target: int,
    ov: TimeoutOverride
  ): bool = {
    val single = hasTimer(m.name) and not(timerRepeatOf(m.name))
    val clears = clearsOnMissingState(kind, target)
    val dropThis = single
    all {
      applyTransition(nextStateGen, kind, target, ov, false),
      liveSids' = if (transitionArms(state, kind, target, ov)) Set(nextSid) else Set(),
      tAOn' = if (clears or (dropThis and m.name == "a")) false else tAOn,
      tAGen' = tAGen,
      tARepeat' = tARepeat,
      tAEid' = tAEid,
      tBOn' = if (clears or (dropThis and m.name == "b")) false else tBOn,
      tBGen' = tBGen,
      tBRepeat' = tBRepeat,
      tBEid' = tBEid,
      namedGen' = namedGen,
      nextEid' = nextEid,
      deadEids' = if (clears) deadEids.union(eidsOfSlots(tAOn, tAEid, tBOn, tBEid)).union(Set(m.eid))
        else if (single) deadEids.union(Set(m.eid))
        else deadEids,
      namedMarks' = dropFirst(namedMarks, m),
      stateMarks' = stateMarks,
      keepLifecycle,
      keepFireLog,
      staleStateAccepted' = staleStateAccepted,
      matchingStateMarkDropped' = matchingStateMarkDropped,
      staleNamedAccepted' = (
        staleNamedAccepted
          or deadEids.contains(m.eid)
          or not(hasTimer(m.name) and timerEidOf(m.name) == m.eid)
      ),
      acceptedSingle' = if (single) m.name else acceptedSingle,
      acceptedSingleEids' =
        if (single) acceptedSingleEids.union(Set(m.eid))
        else acceptedSingleEids,
      singleFiredTwice' = (singleFiredTwice or (single and acceptedSingleEids.contains(m.eid))),
      acceptedRepeat' = if (single or clears) NoName else m.name,
      namedDispatch' = [(Machine, m.sender)],
      lastAcceptedStateInst' = -1,
      lastAction' = "acceptNamed",
      timing' = timing,
      clearStepExtras,
    }
  }

  action dropNamed(m: NamedMark): bool = all {
    namedMarks' = dropFirst(namedMarks, m),
    stateMarks' = stateMarks,
    keepLifecycle,
    keepStateMachine,
    keepTimers,
    keepStaleFlags,
    keepFireLog,
    acceptedSingle' = acceptedSingle,
    acceptedSingleEids' = acceptedSingleEids,
    singleFiredTwice' = singleFiredTwice,
    acceptedRepeat' = acceptedRepeat,
    namedDispatch' = [],
    lastAcceptedStateInst' = -1,
    lastAction' =
      if (m.inst != curInst) "dropNamed:inst"
      else if (not(hasTimer(m.name))) "dropNamed:absent"
      else "dropNamed:gen",
    timing' = timing,
    clearStepExtras,
  }

  def namedMarkMatches(m: NamedMark, inst: int): bool =
    m.inst == inst and hasTimer(m.name) and timerGenOf(m.name) == m.gen

  // Named timer mark reception (Pekko FSM.scala:822-833).
  action receiveNamedMark(m: NamedMark, kind: TransitionKind, target: int, ov: TimeoutOverride): bool = all {
    alive,
    if (namedMarkMatches(m, curInst))
      acceptNamedWith(stateGen + 1, m, kind, target, ov)
    else
      dropNamed(m),
  }

  action acceptState(m: StateMark, kind: TransitionKind, target: int, ov: TimeoutOverride): bool = all {
    applyTransition(stateGen, kind, target, ov, true),
    liveSids' =
      if (transitionArms(state, kind, target, ov)) liveSids.exclude(Set(m.sid)).union(Set(nextSid))
      else liveSids.exclude(Set(m.sid)),
    stateMarks' = dropFirst(stateMarks, m),
    namedMarks' = namedMarks,
    keepLifecycle,
    clearTimerSlotsIf(clearsOnMissingState(kind, target)),
    deadEids' = if (clearsOnMissingState(kind, target)) deadEids.union(eidsOfSlots(tAOn, tAEid, tBOn, tBEid)) else deadEids,
    namedGen' = namedGen,
    nextEid' = nextEid,
    keepFireLog,
    staleNamedAccepted' = staleNamedAccepted,
    staleStateAccepted' = (staleStateAccepted or (m.inst == curInst and not(liveSids.contains(m.sid)))),
    matchingStateMarkDropped' = matchingStateMarkDropped,
    acceptedSingle' = acceptedSingle,
    acceptedSingleEids' = acceptedSingleEids,
    singleFiredTwice' = singleFiredTwice,
    acceptedRepeat' = if (clearsOnMissingState(kind, target)) NoName else acceptedRepeat,
    namedDispatch' = [],
    lastAcceptedStateInst' = m.inst,
    lastAction' = "acceptState",
    timing' = timing,
    clearStepExtras,
  }

  action dropState(m: StateMark): bool = all {
    stateMarks' = dropFirst(stateMarks, m),
    namedMarks' = namedMarks,
    keepLifecycle,
    keepStateMachine,
    keepTimers,
    staleStateAccepted' = staleStateAccepted,
    staleNamedAccepted' = staleNamedAccepted,
    matchingStateMarkDropped' = (matchingStateMarkDropped or m.gen == stateGen),
    keepFireLog,
    acceptedSingle' = acceptedSingle,
    acceptedSingleEids' = acceptedSingleEids,
    singleFiredTwice' = singleFiredTwice,
    acceptedRepeat' = acceptedRepeat,
    namedDispatch' = [],
    lastAcceptedStateInst' = -1,
    lastAction' = "dropState:gen",
    timing' = timing,
    clearStepExtras,
  }

  // State timeout mark reception (Pekko FSM.scala:818-821, #424): generation
  // is the only check. The production machine checked `state_timer_armed`
  // until #356 and `instance_id` until #424; see the header.
  action receiveStateMark(m: StateMark, kind: TransitionKind, target: int, ov: TimeoutOverride): bool = all {
    alive,
    if (m.gen == stateGen)
      acceptState(m, kind, target, ov)
    else
      dropState(m),
  }

  // Restart builds a fresh `Fsm` instance: local counters restart at 0, while
  // `curInst` advances to a globally unique `instance_id` (`owner eq this` for
  // named timers, `FSM.scala:822-823`). Old marks remain in the mailbox: named
  // marks from earlier instances are dropped by `instance_id`, while state
  // timeout marks are matched by `stateGen` alone (`FSM.scala:818-821`, #424).
  action restartWith(newInst: int, newNextInst: int): bool = all {
    alive,
    alive' = true,
    curInst' = newInst,
    nextInst' = newNextInst,
    state' = SNoTimeout,
    stopReason' = NoStopReason,
    stateGen' = 0,
    namedGen' = 0,
    stActive' = false,
    stGen' = 0,
    stSid' = -1,
    stIssued' = false,
    clearTimerSlotsIf(restartClearsTimers),
    nextEid' = nextEid,
    deadEids' = deadEids.union(eidsOfSlots(tAOn, tAEid, tBOn, tBEid)),
    nextSid' = nextSid,
    liveSid' = -1,
    liveSids' = Set(),
    lastOverride' = NoOverride,
    lastTarget' = 0,
    keptAfterMark' = false,
    keepMarks,
    keepStaleFlags,
    keepFireLog,
    acceptedSingle' = acceptedSingle,
    acceptedSingleEids' = acceptedSingleEids,
    singleFiredTwice' = singleFiredTwice,
    acceptedRepeat' = NoName,
    namedDispatch' = [],
    lastAcceptedStateInst' = -1,
    lastAction' = "restart",
    timing' = timing,
    lastReplies' = [],
    deliveredReplies' = [],
    unhandledHandler' = DefaultUnhandled,
    lastUnhandledEvent' = NoUnhandledEvent,
    unhandledDispatch' = "none",
  }

  action restartActor = {
    val ids = restartInst(curInst, nextInst)
    restartWith(ids.cur, ids.nxt)
  }

  // An ordinary receipt clears the state timer slot before applying its
  // answer. External stop leaves the slot as it is (FSM.scala:849-853, 939).
  action stopWithTiming(reason: StopReason, fromOrdinary: bool, label: str, nextTiming: Timing): bool = all {
    alive,
    alive' = false,
    curInst' = curInst,
    nextInst' = nextInst,
    state' = state,
    stopReason' = if (canTerminate) reason else stopReason,
    stateGen' = if (fromOrdinary) stateGen + 1 else stateGen,
    namedGen' = namedGen,
    stActive' = if (fromOrdinary) false else stActive,
    stGen' = stGen,
    stSid' = stSid,
    stIssued' = stIssued,
    clearTimerSlotsIf(stopClearsTimers(canTerminate)),
    nextEid' = nextEid,
    deadEids' = if (canTerminate) deadEids.union(eidsOfSlots(tAOn, tAEid, tBOn, tBEid)) else deadEids,
    nextSid' = nextSid,
    liveSid' = if (stopClearsLiveSid(fromOrdinary, canTerminate)) -1 else liveSid,
    liveSids' = Set(),
    lastOverride' = NoOverride,
    lastTarget' = 0,
    keptAfterMark' = false,
    keepMarks,
    keepStaleFlags,
    keepFireLog,
    acceptedSingle' = acceptedSingle,
    acceptedSingleEids' = acceptedSingleEids,
    singleFiredTwice' = singleFiredTwice,
    acceptedRepeat' = NoName,
    namedDispatch' = [],
    lastAcceptedStateInst' = -1,
    lastAction' = label,
    timing' = nextTiming,
    clearStepExtras,
  }

  action stopWith(reason: StopReason, fromOrdinary: bool): bool =
    stopWithTiming(reason, fromOrdinary, if (fromOrdinary) "stopFromState" else "stop", timing)

  action stopActor = stopWith(Shutdown, false)

  // A state answer carrying no reason goes through makeTransition, as stay().
  action receiveStopWith(reason: StopReason): bool =
    if (reason == NoStopReason)
      receiveOrdinaryWith(stateGen + 1, Stay, state, NoOverride, "stopFromState")
    else
      stopWith(reason, true)

  action receiveStop = receiveStopWith(Normal)

  // `stop().replying(...)` (`FSM.scala:874-883`): delivers replies in
  // registration order before `terminate` and `context.stop(self)`.
  action receiveStopReplyingWith(
    reason: StopReason, replies: List[int], delivered: List[int]
  ): bool = all {
    alive,
    reason != NoStopReason,
    alive' = false,
    curInst' = curInst,
    nextInst' = nextInst,
    state' = state,
    stopReason' = if (canTerminate) reason else stopReason,
    stateGen' = stateGen + 1,
    namedGen' = namedGen,
    stActive' = false,
    stGen' = stGen,
    stSid' = stSid,
    stIssued' = stIssued,
    clearTimerSlotsIf(canTerminate),
    nextEid' = nextEid,
    deadEids' = if (canTerminate) deadEids.union(eidsOfSlots(tAOn, tAEid, tBOn, tBEid)) else deadEids,
    nextSid' = nextSid,
    liveSid' = -1,
    liveSids' = Set(),
    lastOverride' = NoOverride,
    lastTarget' = 0,
    keptAfterMark' = false,
    keepMarks,
    keepStaleFlags,
    keepFireLog,
    acceptedSingle' = acceptedSingle,
    acceptedSingleEids' = acceptedSingleEids,
    singleFiredTwice' = singleFiredTwice,
    acceptedRepeat' = NoName,
    namedDispatch' = [],
    lastAcceptedStateInst' = -1,
    lastAction' = "stopFromStateReplying",
    timing' = timing,
    lastReplies' = replies,
    deliveredReplies' = delivered,
    unhandledHandler' = unhandledHandler,
    lastUnhandledEvent' = NoUnhandledEvent,
    unhandledDispatch' = "none",
  }

  action receiveStopReplying(reason: StopReason, replies: List[int]): bool =
    receiveStopReplyingWith(reason, replies, replies)

  // ---- Timed operations for fixed runs ----

  // The boundary inputs are whole ticks, so no fractional tick needs rounding.
  pure def delayLimitMs(tickMs: int): int =
    if (tickMs == DefaultTickMs) 21474836470
    else if (tickMs == CustomTickMs) 42949672940
    else 2147483647 * tickMs

  pure def timerDelayAccepted(tickMs: int, delayMs: int): bool =
    delayMs <= delayLimitMs(tickMs)

  action keepTimersDuringTimedStep(nextTiming: Timing, nextNamedGen: int, label: str): bool = all {
    alive,
    keepLifecycle,
    keepStateMachine,
    keepMarks,
    keepStaleFlags,
    keepFireLog,
    keepTimerSlots,
    deadEids' = deadEids,
    nextEid' = nextEid,
    namedGen' = nextNamedGen,
    acceptedSingle' = NoName,
    acceptedSingleEids' = acceptedSingleEids,
    singleFiredTwice' = singleFiredTwice,
    acceptedRepeat' = NoName,
    namedDispatch' = [],
    lastAcceptedStateInst' = -1,
    lastAction' = label,
    timing' = nextTiming,
    clearStepExtras,
  }

  // PoisonPill is sent directly, without a generation mark (FSM.scala:142-145).
  // A late cancellation can therefore stop the actor even after its timer
  // table entry has been removed.
  action startTimedPoisonPill(name: str, delayMs: int): bool = {
    val request = { ...timing, name: name, delayMs: delayMs, failure: "" }
    if (timerDelayAccepted(timing.tickMs, delayMs)) {
      // Before the check was added, an out-of-range request appeared to
      // succeed but had no usable deadline.
      val armed = delayMs <= delayLimitMs(timing.tickMs)
      val nextRes = if (armed) setRes(timing.resA, timing.resB, name, timing.nowMs + delayMs)
        else clearRes(timing.resA, timing.resB, name)
      startNamedTimerWith(name, false, "startTimedPoisonPill", { ...request, resA: nextRes.resA, resB: nextRes.resB })
    } else {
      val cleared = clearRes(timing.resA, timing.resB, name)
      val rejected = { ...request, resA: cleared.resA, resB: cleared.resB, failure: "tooFar" }
      keepTimersDuringTimedStep(rejected, namedGen + 1, "startTimedPoisonPill")
    }
  }

  // Both repeating modes cancel the old reservation before checkPeriod
  // throws. The timer table still contains the old entry (FSM.scala:596-605).
  action startZeroRepeat(name: str, mode: TimerMode): bool = {
    val cancelled = clearRes(timing.resA, timing.resB, name)
    val rejected = { ...timing, resA: cancelled.resA, resB: cancelled.resB, name: name, delayMs: 0, failure: "zeroPeriod" }
    val label = match mode {
      | FixedDelay => "startZeroFixedDelay"
      | FixedRate => "startZeroFixedRate"
      // A single timer has no period, so the scheduler does not refuse it (FSM.scala:147).
      | Single => ""
    }
    all {
      mode != Single,
      keepTimersDuringTimedStep(rejected, namedGen + 1, label),
    }
  }

  // The two handler entry points share the cancellation rule. The broken
  // variants only delay the executor cancellation, leaving the old deadline
  // eligible to fire before the queued operation could flush.
  action cancelInFailingHandler(name: str, site: CancelSite): bool = {
    val label = if (site == ReceiveHandler) "cancelFromReceive" else "cancelFromTestTransition"
    val deadlines = clearRes(timing.resA, timing.resB, name)
    all {
      not(stActive) and liveSid == -1,
      cancelNamedTimerWith(name, label, { ...timing, resA: deadlines.resA, resB: deadlines.resB, name: name, failure: "handler" }),
    }
  }

  action advanceTimedClock(nowMs: int): bool = {
    val due = (timing.resA != -1 and timing.resA <= nowMs) or (timing.resB != -1 and timing.resB <= nowMs)
    val nextTiming = { ...timing, nowMs: nowMs, name: NoName, delayMs: 0, failure: "" }
    all {
      nowMs >= timing.nowMs,
      if (due)
        stopWithTiming(Shutdown, false, "advanceTimedClock", { ...nextTiming, resA: -1, resB: -1 })
      else
        keepTimersDuringTimedStep(nextTiming, namedGen, "advanceTimedClock"),
    }
  }

  // A synchronous TestFSMRef move commits before attempting to arm the
  // selected deadline (FSM.scala:886-912; TestFSMRef.scala:50-58).
  // These runs start the move without a standing state timer.
  action setStateTimed(target: int, ov: TimeoutOverride, delayMs: int): bool = {
    val valid = isValidState(target)
    val clears = clearsOnMissingState(Goto, target)
    val finite = ov == OverrideAfter
    val failed = valid and finite and not(timerDelayAccepted(timing.tickMs, delayMs))
    val armed = valid and finite and not(failed)
    val nextTiming = {
      ...timing,
      resA: if (clears) -1 else timing.resA,
      resB: if (clears) -1 else timing.resB,
      delayMs: delayMs,
      failure: if (failed) "tooFar" else "",
    }
    all {
      alive and not(stActive) and liveSid == -1 and ov != NoOverride,
      applyTransitionWith(stateGen, Goto, target, ov, false, armed),
      liveSids' = if (armed) Set(nextSid) else Set(),
      keepLifecycle,
      keepMarks,
      keepStaleFlags,
      keepFireLog,
      clearTimerSlotsIf(clears),
      deadEids' = if (clears) deadEids.union(eidsOfSlots(tAOn, tAEid, tBOn, tBEid)) else deadEids,
      namedGen' = namedGen,
      nextEid' = nextEid,
      acceptedSingle' = NoName,
      acceptedSingleEids' = acceptedSingleEids,
      singleFiredTwice' = singleFiredTwice,
      acceptedRepeat' = NoName,
      namedDispatch' = [],
      lastAcceptedStateInst' = -1,
      lastAction' = "setStateTimed",
      timing' = nextTiming,
      clearStepExtras,
    }
  }

  // ---- Negative-control defective actions ----
  // Each one is a real action called with other arguments (one argument, or
  // two for the restart); none sets a ghost variable by hand (#344). The
  // numbers follow design section 6.3. Defects 2, 3, 4, 7 and 8 are separate
  // review findings but make the same step: a `NoOverride` transition back
  // into the current state that arms nothing (`kind` only decides the
  // effective target and override, which are the same for the three kinds
  // here). The ten controls tell six kinds of defect apart.

  action keepNegativeControlGhosts = all {
    keepLifecycle,
    keepTimers,
    keepMarks,
    keepStaleFlags,
    keepFireLog,
    liveSids' = Set(),
    acceptedSingle' = acceptedSingle,
    acceptedSingleEids' = acceptedSingleEids,
    singleFiredTwice' = singleFiredTwice,
    acceptedRepeat' = acceptedRepeat,
    namedDispatch' = [],
    lastAcceptedStateInst' = -1,
    lastAction' = "bug",
    timing' = timing,
    clearStepExtras,
  }

  // Defect 1: ignores `forMax(Infinite)` and arms the target state's default.
  action bugForMaxIgnored(target: int): bool = all {
    alive,
    applyTransitionWith(stateGen + 1, Goto, target, OverrideInfinite, false, defaultHasTimeout(target)),
    keepNegativeControlGhosts,
  }

  // Defect 2: `stay()` cancels the old timer and forgets to re-arm the state's
  // default `stateTimeout` (review H1).
  action bugStayDropsDefaultTimeout = all {
    alive,
    applyTransitionWith(stateGen + 1, Stay, state, NoOverride, false, false),
    keepNegativeControlGhosts,
  }

  // Defect 3: unhandled event skips `makeTransition(stay())` and leaves the
  // default `stateTimeout` unarmed (review H1, the `fsm.rs:587-590` of the
  // time). The step is the one of defect 2.
  action bugUnhandledDoesNotRearm = all {
    alive,
    applyTransitionWith(stateGen + 1, Unhandled, state, NoOverride, false, false),
    keepNegativeControlGhosts,
  }

  // Defect 4: `goto(currentState)` skips re-arming the state timeout. The
  // step is the one of defect 2.
  action bugSameStateGotoDoesNotRearm = all {
    alive,
    applyTransitionWith(stateGen + 1, Goto, state, NoOverride, false, false),
    keepNegativeControlGhosts,
  }

  // Defect 7 (review low 1, first mutation): `NoOverride` never arms, so
  // neither `stay()` nor the unhandled default re-arms the state's default
  // timeout. The step is the one of defect 2.
  action bugNoOverrideNeverArms = all {
    alive,
    applyTransitionWith(stateGen + 1, Stay, state, NoOverride, false, false),
    keepNegativeControlGhosts,
  }

  // Defect 8 (review low 1, second mutation): only the unhandled event skips
  // the re-arm, while every other `NoOverride` transition arms the default as
  // it should. The step is the one of defect 3.
  action bugUnhandledOnlyNeverArms = all {
    alive,
    applyTransitionWith(stateGen + 1, Unhandled, state, NoOverride, false, false),
    keepNegativeControlGhosts,
  }

  // Defect 5: `stay()` does not advance `stateGen` (the ordinary message with
  // `nextStateGen = stateGen`), so a mark issued before `stay()` still carries
  // the current generation and is accepted (#344: the earlier control set the
  // ghost `liveSid` by hand instead).
  action bugStayKeepsOldTimer = receiveOrdinaryWith(stateGen, Stay, state, NoOverride, "ordinary")

  // Defect 6: restart resets local counters to 0 without changing `instance_id`
  // (`owner eq this`, `FSM.scala:822-823`), allowing an old instance's queued
  // named timer mark to collide with the new instance's same-name generation 1.
  action bugRestartReusesInstanceId = restartWith(curInst, nextInst)

  // Defect 9 (#341, the M05 mutation): an accepted named mark does not advance
  // `stateGen`, so the state timeout mark that was already queued keeps the
  // current generation (Pekko's case 8, `FSMTimingSpec.scala:115-129`).
  action bugNamedMarkKeepsGeneration(m: NamedMark, kind: TransitionKind, target: int, ov: TimeoutOverride): bool = all {
    alive,
    namedMarks.indices().exists(i => namedMarks[i] == m),
    namedMarkMatches(m, curInst),
    acceptNamedWith(stateGen, m, kind, target, ov),
  }

  // Defect 10 (#342, the M21 mutation): the scheduler fires one arming twice.
  action bugStateTimerFiresTwice = stateTimerDueWith(false)

  // Defect 11 (#1890): `initialize()` drops the initial state's default timeout.
  action bugInitDropsDefaultTimeout(initialState: int): bool =
    initWithStateWith(initialState, NoOverride, false)

  // Defect 12 (#1890): `initialize()` ignores `forMax(Infinite)` and arms the default.
  action bugInitInfiniteArms(initialState: int): bool =
    initWithStateWith(initialState, OverrideInfinite, true)

  // Defect 13 (#1890): `replying` delivers replies in prepended (reversed) order
  // instead of registration order (`FSM.scala:308-309, 890`).
  action bugRepliesNotReversed(
    kind: TransitionKind, target: int, ov: TimeoutOverride, replies: List[int]
  ): bool =
    receiveOrdinaryReplyingWith(kind, target, ov, replies, reverseList(replies), "ordinaryReplying")

  // Defect 14 (#1890): `goto(SNonExistent).replying(...)` sends replies even
  // though `makeTransition` terminates before the replies loop (`FSM.scala:887-892`).
  action bugMissingStateSendsReplies(replies: List[int]): bool =
    receiveOrdinaryReplyingWith(Goto, SNonExistent, NoOverride, replies, replies, "ordinaryReplying")

  // Defect 15 (#1890): `stop().replying(...)` drops replies before terminating
  // (`FSM.scala:878-881`).
  action bugStopDropsReplies(reason: StopReason, replies: List[int]): bool =
    receiveStopReplyingWith(reason, replies, [])

  // Defect 16 (#1890): `whenUnhandled` stacks the old handler behind the new
  // one instead of overwriting with `stateFunction.orElse(handleEventDefault)`
  // (`FSM.scala:688-689`).
  action bugWhenUnhandledStacksOldHandler =
    receiveUnhandledWith(UnhandledEventA, "customA", Goto, SWithTimeoutA)

  // Defect 17 (#1890): installed `whenUnhandled` handler is ignored and falls
  // straight through to `handleEventDefault`.
  action bugWhenUnhandledIgnored =
    receiveUnhandledWith(UnhandledEventA, "default", Unhandled, state)

  pure def nextOrdinaryStateGen(gen: int): int = gen + 1

  action step = any {
    {
      nondet target = Targets.oneOf()
      nondet kind = Set(Goto, Stay, Unhandled).oneOf()
      nondet ov = Set(NoOverride, OverrideAfter, OverrideInfinite).oneOf()
      nondet replying = Set(false, true).oneOf()
      if (replying) receiveOrdinaryReplying(kind, target, ov, [1, 2])
      else receiveOrdinary(kind, target, ov)
    },
    {
      nondet isReplace = Set(true, false).oneOf()
      nondet handler = Set(DefaultUnhandled, CustomUnhandledA, CustomUnhandledB).oneOf()
      nondet unhandledEv = Set(UnhandledEventA, UnhandledEventB).oneOf()
      if (isReplace) replaceWhenUnhandled(handler)
      else receiveUnhandled(unhandledEv)
    },
    {
      nondet isStart = Set(true, false).oneOf()
      nondet name = Names.oneOf()
      nondet repeat = Set(true, false).oneOf()
      if (isStart) startNamedTimer(name, repeat)
      else cancelNamedTimer(name)
    },
    {
      nondet name = Names.oneOf()
      namedTimerDue(name)
    },
    stateTimerDue,
    {
      // Draw lifecycle actions less often so the trace can exercise more timer steps.
      nondet lifecycleDraw = 0.to(9).oneOf()
      nondet isStop = Set(false, true).oneOf()
      all {
        lifecycleDraw == 0,
        if (isStop) stopActor else restartActor,
      }
    },
    all {
      namedMarks != List(),
      nondet i = namedMarks.indices().oneOf()
      nondet target = Targets.oneOf()
      nondet kind = Set(Goto, Stay, Unhandled).oneOf()
      nondet ov = Set(NoOverride, OverrideAfter, OverrideInfinite).oneOf()
      receiveNamedMark(namedMarks[i], kind, target, ov),
    },
    all {
      stateMarks != List(),
      nondet i = stateMarks.indices().oneOf()
      nondet target = Targets.oneOf()
      nondet kind = Set(Goto, Stay, Unhandled).oneOf()
      nondet ov = Set(NoOverride, OverrideAfter, OverrideInfinite).oneOf()
      receiveStateMark(stateMarks[i], kind, target, ov),
    },
  }

  // ---- Invariants ----

  // I1: the armed state timer slot matches what I1 selects, including a
  // `goto` into a nonexistent state. The selection is written out here again
  // from the model's own variables (`stActive`, `lastTarget`, `lastOverride`)
  // instead of being read from a ghost that the actions fill from the same
  // call as the arming itself (an earlier version's `expectedArmed`):
  // comparing the ghost with itself let two broken selections pass the
  // simulation (review low 1). It is also not written with
  // `selectionShouldArm`: a broken `selectionShouldArm` would then move both
  // sides.
  val armedMatchesSelection =
    alive
    implies
      (if (not(isValidState(lastTarget)))
         // A `goto` into a state without a state function arms nothing under
         // any override (`FSM.scala:886-888` calls `terminate` before the
         // timeout is read). The slot is what the receipt left: kept after a
         // state timeout mark (`FSM.scala:939`), cleared otherwise. Which of
         // the two it is moves with `keptAfterMark`, so the run
         // `stateTimeoutToNonExistentKeepsSlotTest` checks that (M25).
         (stActive == keptAfterMark and
           (liveSid == -1 or (stopReason == MissingState and keptAfterMark and liveSid == stSid)))
       else if (keptAfterMark)
            // A state timeout mark kept the standing slot, which is legal
            // only when the transition needs no fresh deadline: no new
            // deadline is armed (`FSM.scala:818-821`), and `liveSid` is either
            // `-1` (already consumed) or `curInst`'s own kept deadline (`stSid`,
            // preserved when accepting a prior instance's mark under #424).
            (stActive and (liveSid == -1 or liveSid == stSid)
              and not(lastOverride == OverrideAfter or (lastOverride == NoOverride and defaultHasTimeout(lastTarget))))
          else if (lastAction == "setStateTimed")
            (stActive == (lastOverride == OverrideAfter and timing.delayMs <= delayLimitMs(timing.tickMs)))
          else (stActive == (lastOverride == OverrideAfter or (lastOverride == NoOverride and defaultHasTimeout(lastTarget)))))

  // I1: `forMax(Infinite)` never arms a fresh state timer deadline; a
  // `StateTimeout` receipt that keeps a standing unfired deadline of `curInst`
  // (`keptAfterMark`) does not cancel it (`FSM.scala:818-821, 905-906`).
  val infiniteNeverArms = (lastOverride == OverrideInfinite and not(keptAfterMark)) implies (liveSid == -1)
  // I1, I2 (#424): no stale state timeout mark of the current instance is ever accepted.
  val staleStateNeverFires = not(staleStateAccepted)
  // #356, #424: a state mark is judged by its generation alone
  // (`FSM.scala:818-821`), so one that carries the current generation is
  // never dropped, whatever instance armed it and whether a timer is armed.
  val matchingStateMarkIsAccepted = not(matchingStateMarkDropped)
  // I1, I2 (#341): a queued state timeout mark of the running instance that
  // carries the current generation comes from the deadline that is armed now.
  // This is what makes Pekko's generation-only check (`FSM.scala:818-819`)
  // enough, and it is checked on what is queued, not at acceptance: a
  // transition that forgets to advance `stateGen` breaks it in that step,
  // whatever the target arms and whether or not the mark is received later.
  val currentGenStateMarkIsLive =
    alive implies stateMarks.indices().forall(i =>
      (stateMarks[i].inst == curInst and stateMarks[i].gen == stateGen) implies liveSids.contains(stateMarks[i].sid))
  // I2, I3, M1: no stale named timer mark is ever accepted.
  val staleNamedNeverFires = not(staleNamedAccepted)
  // I4: a stop that ran cleanup leaves no deadline behind. If a failed
  // transition already recorded a reason, its guarded cleanup leaves
  // reservations made after that failure in place.
  val stoppedNeverArms = (not(alive) and stopReason != MissingState) implies (liveSid == -1 and not(tAOn) and not(tBOn))
  val stoppedNeverFires = stopReason != MissingState implies not(firedAfterStop)
  // I4 (#342): the scheduler fires each state timer deadline at most once.
  val stateTimerFiresOnce = not(stateFiredTwice)
  // I3: a single-shot named timer leaves the table once its mark is accepted.
  // The marker persists until the next ordinary message, start, cancel or
  // transition, so this is a real check and not a tautology (review low 1).
  val singleLeavesTable = acceptedSingle != NoName implies not(hasTimer(acceptedSingle))
  // I3: a `Single` fires at most once. Every registration (`eid`) whose mark
  // was accepted is tracked in `acceptedSingleEids`, so a second acceptance of
  // the same `eid` sets `singleFiredTwice` while a re-started timer gets a new `eid`.
  val singleFiresOnce = not(singleFiredTwice)
  // I3 (#343): a repeating timer stays in the table, still repeating, after
  // its mark is accepted, until it is cancelled or replaced.
  val repeatStaysInTable =
    acceptedRepeat != NoName
      implies (hasTimer(acceptedRepeat) and timerRepeatOf(acceptedRepeat))

  val namedDispatchMatches =
    namedDispatch == (if (lastAction == "acceptNamed") [(Machine, DeadLetters)] else [])

  // #1890 (`FSM.scala:308-309, 878-880, 887-892`): replies are delivered in
  // registration order on valid transitions and `stop()`, and dropped when
  // `goto` targets a state without a state function.
  val repliesMatchTransition =
    if (lastAction == "stopFromState" or lastAction == "stopFromStateReplying")
      deliveredReplies == lastReplies
    else if (isValidState(lastTarget))
      deliveredReplies == lastReplies
    else
      deliveredReplies == []

  // #1890 (`FSM.scala:688-689, 768-773, 865-872`): `whenUnhandled` overwrites
  // any previous handler and falls back to `handleEventDefault` (`stay()`).
  val unhandledMatchesInstalledHandler =
    if (lastUnhandledEvent == NoUnhandledEvent)
      unhandledDispatch == "none"
    else if (lastUnhandledEvent == UnhandledEventA)
      unhandledDispatch == (if (unhandledHandler == CustomUnhandledA) "customA" else "default")
    else
      unhandledDispatch == (if (unhandledHandler == CustomUnhandledB) "customB" else "default")

  val invariant = namedDispatchMatches and armedMatchesSelection
    and infiniteNeverArms
    and staleStateNeverFires
    and matchingStateMarkIsAccepted
    and currentGenStateMarkIsLive
    and staleNamedNeverFires
    and stoppedNeverArms
    and stoppedNeverFires
    and stateTimerFiresOnce
    and singleLeavesTable
    and singleFiresOnce
    and repeatStaysInTable
    and repliesMatchTransition
    and unhandledMatchesInstalledHandler

  // ---- Positive tests ----

  run cancelBeforePanicDoesNotDeliverTest =
    init
      .then(startTimedPoisonPill("a", 50))
      .then(cancelInFailingHandler("a", ReceiveHandler))
      .expect(not(timers.keys().contains("a")))
      .then(advanceTimedClock(60))
      .expect(alive)

  run cancelFromFailingTestTransitionDoesNotDeliverTest =
    init
      .then(startTimedPoisonPill("a", 50))
      .then(cancelInFailingHandler("a", TestTransition))
      .expect(not(timers.keys().contains("a")))
      .then(advanceTimedClock(60))
      .expect(alive and state == SNoTimeout)

  run zeroFixedDelayCancelsOldReservationTest =
    init
      .then(startTimedPoisonPill("a", 50))
      .then(startZeroRepeat("a", FixedDelay))
      .expect(timing.failure == "zeroPeriod" and timers.keys().contains("a"))
      .then(advanceTimedClock(60))
      .expect(alive)

  run zeroFixedRateCancelsOldReservationTest =
    init
      .then(startTimedPoisonPill("a", 50))
      .then(startZeroRepeat("a", FixedRate))
      .expect(timing.failure == "zeroPeriod" and timers.keys().contains("a"))
      .then(advanceTimedClock(60))
      .expect(alive)

  run defaultTickNamedDelayLimitTest =
    init
      .then(startTimedPoisonPill("b", delayLimitMs(DefaultTickMs) + DefaultTickMs))
      .expect(timing.failure == "tooFar" and timers == Map() and timing.resA == -1 and timing.resB == -1)
      .then(startTimedPoisonPill("a", delayLimitMs(DefaultTickMs)))
      .expect(timing.failure == "" and timers.keys().contains("a"))
      .then(advanceTimedClock(delayLimitMs(DefaultTickMs) - DefaultTickMs))
      .expect(alive)
      .then(advanceTimedClock(delayLimitMs(DefaultTickMs)))
      .expect(not(alive))

  run configuredTickNamedDelayLimitTest =
    initWithTick(CustomTickMs)
      .then(startTimedPoisonPill("b", delayLimitMs(CustomTickMs) + CustomTickMs))
      .expect(timing.failure == "tooFar" and timers == Map() and timing.resA == -1 and timing.resB == -1)
      .then(startTimedPoisonPill("a", delayLimitMs(CustomTickMs)))
      .expect(timing.failure == "" and timers.keys().contains("a"))
      .then(advanceTimedClock(delayLimitMs(CustomTickMs) - CustomTickMs))
      .expect(alive)
      .then(advanceTimedClock(delayLimitMs(CustomTickMs)))
      .expect(not(alive))

  run stateDeadlineCheckedAfterTransitionTest =
    initWithTick(CustomTickMs)
      .then(setStateTimed(SNonExistent, OverrideAfter, delayLimitMs(CustomTickMs) + CustomTickMs))
      .expect(timing.failure == "" and state == SNoTimeout and not(stActive))
      .then(setStateTimed(SWithTimeoutA, OverrideAfter, delayLimitMs(CustomTickMs) + CustomTickMs))
      .expect(timing.failure == "tooFar" and state == SWithTimeoutA and not(stActive) and liveSid == -1)
      .then(setStateTimed(SWithTimeoutB, OverrideAfter, delayLimitMs(CustomTickMs)))
      .expect(timing.failure == "" and state == SWithTimeoutB and stActive and liveSid != -1)

  run infiniteTimeoutSkipsDelayCheckTest =
    initWithTick(CustomTickMs)
      .then(setStateTimed(SWithTimeoutA, OverrideInfinite, 0))
      .expect(timing.failure == "" and state == SWithTimeoutA and infiniteNeverArms)
      .then(receiveOrdinary(Goto, SWithTimeoutB, OverrideInfinite))
      .expect(state == SWithTimeoutB and infiniteNeverArms)

  run namedPayloadOnlyAtMachineTest =
    init
      .then(startNamedTimer("a", false))
      .then(namedTimerDue("a"))
      .then(receiveNamedMark(namedMarks.head(), Stay, SNoTimeout, NoOverride))
      .expect(lastAction == "acceptNamed" and namedDispatchMatches)


  run defaultTimeoutOnEnterAndStayTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .expect(state == SWithTimeoutA and liveSid == 0 and stActive and invariant)
      .then(receiveOrdinary(Stay, SWithTimeoutA, NoOverride))
      .expect(state == SWithTimeoutA and liveSid == 1 and stateGen == 2 and invariant)

  run unhandledRearmsDefaultTimeoutTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(stateTimerDue)
      .then(receiveOrdinary(Unhandled, SNoTimeout, OverrideInfinite))
      .expect(state == SWithTimeoutA and liveSid == 1 and stateGen == 2 and invariant)
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SNoTimeout, NoOverride))
      .expect(state == SWithTimeoutA and invariant)

  run forMaxInfiniteDisablesDefaultTimeoutTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, OverrideInfinite))
      .expect(state == SWithTimeoutA and liveSid == -1 and not(stActive) and invariant)

  run forMaxAfterOverridesNoDefaultTest =
    init
      .then(receiveOrdinary(Goto, SNoTimeout, OverrideAfter))
      .expect(state == SNoTimeout and liveSid == 0 and stActive and invariant)
      .then(stateTimerDue)
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SNoTimeout, NoOverride))
      .expect(state == SNoTimeout and liveSid == -1 and stActive and invariant)

  run sameStateGotoRearmsTimeoutTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(stateTimerDue)
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .expect(state == SWithTimeoutA and liveSid == 1 and stateGen == 2 and invariant)
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SNoTimeout, NoOverride))
      .expect(state == SWithTimeoutA and invariant)

  run stateTimeoutRearmsWhenTargetHasDefaultTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(stateTimerDue)
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Stay, SWithTimeoutA, NoOverride))
      .expect(state == SWithTimeoutA and stateGen == 1 and liveSid == 1 and not(stIssued) and invariant)
      .then(stateTimerDue)
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 1 }, Goto, SNoTimeout, NoOverride))
      .expect(state == SNoTimeout and liveSid == -1 and invariant)

  run namedTimerDoesNotInvalidateStateTimerTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(startNamedTimer("a", false))
      .then(stateTimerDue)
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SNoTimeout, NoOverride))
      .expect(state == SNoTimeout and timers.keys().contains("a") and invariant)

  // Pekko's case 8 (`FSMTimingSpec.scala:115-129`, states `:262-277`): the
  // named mark is processed first and moves to a state that arms no state
  // timer (B under `forMax(Infinite)`; Pekko's target registers no timeout),
  // and the queued state timeout mark is dropped because the generation moved
  // on.
  run namedTimerMarkCancelsStateTimerTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(startNamedTimer("a", false))
      .then(namedTimerDue("a"))
      .then(stateTimerDue)
      .then(receiveNamedMark({ inst: 0, name: "a", gen: 1, eid: 0, sender: DeadLetters }, Goto, SWithTimeoutB, OverrideInfinite))
      .expect(state == SWithTimeoutB and not(timers.keys().contains("a")) and liveSid == -1 and invariant)
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SNoTimeout, NoOverride))
      .expect(state == SWithTimeoutB and lastAction == "dropState:gen" and invariant)

  // #341: the case 8 path where the target arms a new state timer. Only on
  // this path does a missing `stateGen` bump show through a guard on the slot
  // (`fsm.rs:965`): the new arming makes the slot active again, so only the
  // generation tells the queued mark from the new deadline.
  run namedMarkRearmDropsOldStateMarkTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(startNamedTimer("a", false))
      .then(namedTimerDue("a"))
      .then(stateTimerDue)
      .then(receiveNamedMark({ inst: 0, name: "a", gen: 1, eid: 0, sender: DeadLetters }, Goto, SWithTimeoutB, NoOverride))
      .expect(state == SWithTimeoutB and stateGen == 2 and stActive and liveSid == 1 and invariant)
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SNoTimeout, NoOverride))
      .expect(state == SWithTimeoutB and liveSid == 1 and stateMarks == List() and lastAction == "dropState:gen" and invariant)

  // #342: one arming fires once; its reservation is gone after it fires.
  run stateTimerFiresOnceTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(stateTimerDue)
      .expect(stateMarks.length() == 1 and firedSids.contains(0) and not(stateFiredTwice) and invariant)
      .then(stateTimerDue.fail())

  // Pekko's case 7 shape (`FSMTimingSpec.scala:102-113`, `:237-251`): a mark
  // already queued when the timer is cancelled and started again under the
  // same name is dropped (`FSM.scala:823`).
  run cancelledTimerQueuedMarkDroppedTest =
    init
      .then(startNamedTimer("a", false))
      .then(namedTimerDue("a"))
      .then(cancelNamedTimer("a"))
      .then(startNamedTimer("a", false))
      .then(receiveNamedMark({ inst: 0, name: "a", gen: 1, eid: 0, sender: DeadLetters }, Goto, SWithTimeoutA, NoOverride))
      .expect(state == SNoTimeout and stateGen == 0 and timers.get("a").eid == 1 and namedMarks == List()
        and lastAction == "dropNamed:gen" and invariant)

  // #343, Pekko's case 9 shape (`FSMTimingSpec.scala:131-140`): a repeating
  // timer keeps its row after each accepted mark and stops only when it is
  // cancelled.
  run repeatedTimerKeepsFiringUntilCancelledTest =
    init
      .then(startNamedTimer("a", true))
      .then(namedTimerDue("a"))
      .then(receiveNamedMark({ inst: 0, name: "a", gen: 1, eid: 0, sender: DeadLetters }, Stay, SNoTimeout, NoOverride))
      .expect(timers.keys().contains("a") and acceptedRepeat == "a" and invariant)
      .then(namedTimerDue("a"))
      .then(receiveNamedMark({ inst: 0, name: "a", gen: 1, eid: 0, sender: DeadLetters }, Stay, SNoTimeout, NoOverride))
      .expect(timers.keys().contains("a") and lastAction == "acceptNamed" and invariant)
      .then(cancelNamedTimer("a"))
      .expect(timers == Map() and invariant)
      .then(namedTimerDue("a").fail())

  // #424: across a restart, a prior instance's named mark is dropped by
  // `instance_id` (`owner eq this`, `FSM.scala:822-823`), while a prior
  // instance's queued state timeout mark is accepted when `m.gen == stateGen`
  // (`FSM.scala:818-821`), even when the restarted instance has `stActive == false`
  // (which also kills mutant G1).
  run restartDropsOldNamedMarkAndAcceptsMatchingStateMarkTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(startNamedTimer("a", false))
      .then(stateTimerDue)
      .then(namedTimerDue("a"))
      .then(restartActor)
      .expect(curInst == 1 and stateGen == 0 and namedGen == 0 and not(stActive) and invariant)
      .then(receiveOrdinary(Goto, SNoTimeout, NoOverride))
      .then(startNamedTimer("a", false))
      .expect(state == SNoTimeout and stateGen == 1 and namedGen == 1 and not(stActive) and invariant)
      .then(receiveNamedMark({ inst: 0, name: "a", gen: 1, eid: 0, sender: DeadLetters }, Goto, SWithTimeoutA, NoOverride))
      .expect(
        lastAction == "dropNamed:inst"
          and state == SNoTimeout
          and timers.keys().contains("a")
          and stateGen == 1
          and not(stActive)
          and namedMarks == []
          and invariant
      )
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SWithTimeoutB, OverrideInfinite))
      .expect(
        lastAction == "acceptState"
          and lastAcceptedStateInst == 0
          and state == SWithTimeoutB
          and stateGen == 1
          and not(stActive)
          and liveSid == -1
          and namedMarks == []
          and stateMarks == []
          and timers.keys().contains("a")
          and not(staleStateAccepted)
          and invariant
      )

  // #356, #424: a prior instance's state mark whose generation matches is
  // accepted although the new instance has no state timer armed
  // (`FSM.scala:818-821` checks the generation only). The replay queues the
  // ordinary message behind the failure and the mark behind both.
  run restartAcceptsPriorStateMarkInUnarmedStateTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(stateTimerDue)
      .then(restartActor)
      .then(receiveOrdinary(Goto, SNoTimeout, NoOverride))
      .expect(stateGen == 1 and not(stActive) and invariant)
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SWithTimeoutB, OverrideInfinite))
      .expect(lastAction == "acceptState" and lastAcceptedStateInst == 0 and state == SWithTimeoutB and invariant)

  // #424 control: a prior instance's queued state timeout mark with a
  // different generation (`1 != 0`) is dropped after restart.
  run restartDropsOldStateMarkWhenGenDiffersTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(stateTimerDue)
      .then(restartActor)
      .expect(curInst == 1 and stateGen == 0 and not(stActive) and invariant)
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SWithTimeoutA, NoOverride))
      .expect(
        lastAction == "dropState:gen"
          and state == SNoTimeout
          and stateMarks == []
          and not(staleStateAccepted)
          and invariant
      )

  // #424: accepting a prior instance's matching-generation state timeout mark
  // on a non-arming transition leaves the current instance's standing unfired
  // state timer alive so `stateTimerDue` can still fire it (`FSM.scala:818-821,
  // 905-911`, `fsm.rs:1002-1011, 457-467`).
  run restartAcceptingOldStateMarkKeepsStandingStateDeadlineTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(stateTimerDue)
      .then(restartActor)
      .expect(curInst == 1 and stateGen == 0 and not(stActive) and invariant)
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .expect(state == SWithTimeoutA and stateGen == 1 and stActive and liveSid == 1 and not(stIssued) and invariant)
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SNoTimeout, NoOverride))
      .expect(
        lastAction == "acceptState"
          and lastAcceptedStateInst == 0
          and state == SNoTimeout
          and stateGen == 1
          and stActive
          and liveSid == 1
          and not(stIssued)
          and liveSids == Set(1)
          and keptAfterMark
          and stateMarks == []
          and not(staleStateAccepted)
          and invariant
      )
      .then(stateTimerDue)
      .expect(
        lastAction == "stateDue"
          and stateMarks == List({ inst: 1, gen: 1, sid: 1 })
          and stIssued
          and invariant
      )
      .then(receiveStateMark({ inst: 1, gen: 1, sid: 1 }, Goto, SNoTimeout, NoOverride))
      .expect(
        lastAction == "acceptState"
          and lastAcceptedStateInst == 1
          and stateMarks == []
          and liveSid == -1
          and liveSids == Set()
          and not(staleStateAccepted)
          and invariant
      )

  run stopClearsAllTimersTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutB, NoOverride))
      .then(startNamedTimer("a", true))
      .then(stopActor)
      .expect(not(alive) and liveSid == -1 and timers == Map() and invariant)
      .then(namedTimerDue("a").fail())

  // #361: a stop while the state timer is armed cancels the deadline but
  // keeps the slot, as Pekko's `terminate` cancels `timeoutFuture` without
  // resetting it (`FSM.scala:929, 939`), so the machine's
  // `timeoutFuture` stays defined after the stop. `TestFSMRef` does not read
  // it then: it throws for a terminated actor (`TestActorRef.scala:126`).
  // After an ordinary message that arms nothing, the slot was already empty
  // and a stop keeps it empty.
  run stopKeepsStateTimerSlotTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .expect(stActive and liveSid == 0)
      .then(stopActor)
      .expect(not(alive) and stActive and liveSid == -1 and timers == Map() and invariant)
      .then(stateTimerDue.fail())

  run stopAfterUnarmedMessageKeepsEmptySlotTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(receiveOrdinary(Goto, SNoTimeout, NoOverride))
      .expect(not(stActive) and liveSid == -1)
      .then(stopActor)
      .expect(not(alive) and not(stActive) and invariant)

  run fsmStateStopRecordsNormalTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(startNamedTimer("a", true))
      .then(receiveStop)
      .expect(not(alive) and stopReason == Normal and not(stActive) and liveSid == -1 and timers == Map() and invariant)

  run recordedReasonKeepsTimerUntilItFiresTest =
    init
      .then(receiveOrdinary(Goto, SNonExistent, NoOverride))
      .expect(alive and stopReason == MissingState)
      .then(startNamedTimer("a", true))
      .then(receiveOrdinary(Goto, SNonExistent, NoOverride))
      .expect(alive and stopReason == MissingState and timers.keys() == Set("a"))
      .then(namedTimerDue("a"))
      .then(receiveNamedMark({ inst: 0, name: "a", gen: 1, eid: 0, sender: DeadLetters }, Goto, SWithTimeoutA, NoOverride))
      .expect(alive and state == SWithTimeoutA and stopReason == NoStopReason and invariant)

  run stopWithRecordedReasonLeavesDeadlineTest =
    init
      .then(receiveOrdinary(Goto, SNonExistent, NoOverride))
      .then(startNamedTimer("a", true))
      .then(stopActor)
      .expect(not(alive) and stopReason == MissingState and timers.keys() == Set("a") and invariant)
      .then(namedTimerDue("a"))
      .expect(firedAfterStop and timers == Map() and invariant)

  run gotoNonExistentClearsTimersTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(startNamedTimer("a", false))
      .then(startNamedTimer("b", true))
      .then(namedTimerDue("a"))
      .then(receiveOrdinary(Goto, SNonExistent, NoOverride))
      .expect(alive and state == SWithTimeoutA and timers == Map() and liveSid == -1 and invariant)
      .then(receiveNamedMark({ inst: 0, name: "a", gen: 1, eid: 0, sender: DeadLetters }, Goto, SNoTimeout, NoOverride))
      .expect(state == SWithTimeoutA and namedMarks == List() and invariant)

  // A timer that catches up arms two deadlines, and both marks reach the
  // mailbox with the same name and generation. The first acceptance leaves the
  // second queued, so cancelling between them cannot hide it (review: a `Set`
  // merged the two deliveries into one).
  run duplicateDeliveryStaysQueuedTest =
    init
      .then(startNamedTimer("a", true))
      .then(namedTimerDue("a"))
      .then(namedTimerDue("a"))
      .expect(namedMarks.length() == 2)
      .then(receiveNamedMark({ inst: 0, name: "a", gen: 1, eid: 0, sender: DeadLetters }, Stay, SNoTimeout, NoOverride))
      .expect(namedMarks.length() == 1 and invariant)
      .then(cancelNamedTimer("a"))
      .expect(namedMarks.length() == 1 and invariant)

  // A state timeout mark into a state without a state function does not
  // transition, arms nothing, and clears the named timers; `terminate`
  // cancels the state timer's future but leaves it defined
  // (`FSM.scala:886-888, 939`), so `isStateTimerActive` stays true (#344:
  // the earlier model and its review cleared it, against Pekko).
  run stateTimeoutToNonExistentKeepsSlotTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(startNamedTimer("a", true))
      .then(stateTimerDue)
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SNonExistent, NoOverride))
      .expect(state == SWithTimeoutA and stActive and liveSid == -1 and timers == Map() and stateGen == 1 and invariant)
      .then(stateTimerDue.fail())

  // A `goto` into a state without a state function arms nothing under
  // `forMax(After)` either (`FSM.scala:886-888`), on the state timeout path,
  // where the slot stays, and on the ordinary path, where it is cleared. No
  // deadline is left to fire (`liveSid == -1` is what enables `stateTimerDue`).
  run gotoNonExistentUnderForMaxAfterArmsNothingTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(stateTimerDue)
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SNonExistent, OverrideAfter))
      .expect(state == SWithTimeoutA and stActive and liveSid == -1 and invariant)
      .then(receiveOrdinary(Goto, SNonExistent, OverrideAfter))
      .expect(state == SWithTimeoutA and not(stActive) and liveSid == -1 and invariant)
      .then(stateTimerDue.fail())

  // A `Single` started again under the same name is a new registration
  // (`eid`), and each registration is accepted once. The counts are keyed by
  // `eid`, so a second acceptance of one registration would show (review).
  run singleRestartedUnderSameNameFiresOnceTest =
    init
      .then(startNamedTimer("a", false))
      .then(namedTimerDue("a"))
      .then(receiveNamedMark({ inst: 0, name: "a", gen: 1, eid: 0, sender: DeadLetters }, Stay, SNoTimeout, NoOverride))
      .expect(acceptedSingleEids.contains(0) and not(singleFiredTwice) and not(timers.keys().contains("a")) and invariant)
      .then(startNamedTimer("a", false))
      .expect(timers.get("a").eid == 1 and invariant)
      .then(namedTimerDue("a"))
      .then(receiveNamedMark({ inst: 0, name: "a", gen: 2, eid: 1, sender: DeadLetters }, Stay, SNoTimeout, NoOverride))
      .expect(acceptedSingleEids.contains(0) and acceptedSingleEids.contains(1) and not(singleFiredTwice) and invariant)

  // #1890: `initialize()` arms the initial state's default timeout at `stateGen = 0`.
  run initializeArmsDefaultTimeoutTest =
    initWithState(SWithTimeoutA, NoOverride)
      .expect(state == SWithTimeoutA and stateGen == 0 and stActive and liveSid == 0 and invariant)
      .then(stateTimerDue)
      .then(receiveStateMark({ inst: 0, gen: 0, sid: 0 }, Goto, SNoTimeout, NoOverride))
      .expect(state == SNoTimeout and liveSid == -1 and invariant)

  run initializeOverrideInfiniteDisablesDefaultTest =
    initWithState(SWithTimeoutA, OverrideInfinite)
      .expect(state == SWithTimeoutA and stateGen == 0 and not(stActive) and liveSid == -1 and invariant)

  run initializeOverrideAfterArmsOnNoDefaultTest =
    initWithState(SNoTimeout, OverrideAfter)
      .expect(state == SNoTimeout and stateGen == 0 and stActive and liveSid == 0 and invariant)

  run initializeNonExistentRecordsMissingStateTest =
    initWithState(SNonExistent, NoOverride)
      .expect(alive and stopReason == MissingState and not(stActive) and liveSid == -1 and invariant)

  // #1890: `replying` delivers replies in registration order on valid transitions
  // and `stop()`, and drops them on `goto` into a nonexistent state.
  run replyingDeliversInRegistrationOrderTest =
    init
      .then(receiveOrdinaryReplying(Goto, SWithTimeoutA, NoOverride, [1, 2]))
      .expect(state == SWithTimeoutA and deliveredReplies == [1, 2] and invariant)

  run replyingOnStopDeliversBeforeTerminateTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(receiveStopReplying(Normal, [1, 2]))
      .expect(not(alive) and stopReason == Normal and deliveredReplies == [1, 2] and invariant)

  run replyingOnMissingStateDeliversNothingTest =
    init
      .then(receiveOrdinaryReplying(Goto, SNonExistent, NoOverride, [1, 2]))
      .expect(alive and stopReason == MissingState and deliveredReplies == [] and invariant)

  // #1890: `whenUnhandled` overwrites any previous custom handler instead of
  // stacking, falls back to `handleEventDefault`, and resets on restart.
  run whenUnhandledReplacementOverwritesPreviousTest =
    init
      .then(replaceWhenUnhandled(CustomUnhandledA))
      .expect(unhandledHandler == CustomUnhandledA and invariant)
      .then(receiveUnhandled(UnhandledEventA))
      .expect(state == SWithTimeoutA and unhandledDispatch == "customA" and stActive and invariant)
      .then(replaceWhenUnhandled(CustomUnhandledB))
      .expect(unhandledHandler == CustomUnhandledB and invariant)
      .then(receiveUnhandled(UnhandledEventA))
      .expect(state == SWithTimeoutA and unhandledDispatch == "default" and stActive and invariant)
      .then(receiveUnhandled(UnhandledEventB))
      .expect(state == SWithTimeoutB and unhandledDispatch == "customB" and stActive and invariant)
      .then(restartActor)
      .expect(unhandledHandler == DefaultUnhandled and invariant)
      .then(receiveUnhandled(UnhandledEventB))
      .expect(state == SNoTimeout and unhandledDispatch == "default" and invariant)

  // ---- Negative controls (each must violate its targeted invariant) ----

  run bugForMaxIgnoredTest =
    init
      .then(bugForMaxIgnored(SWithTimeoutA))
      .expect(not(infiniteNeverArms) and not(armedMatchesSelection))

  run bugStayDropsDefaultTimeoutTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(bugStayDropsDefaultTimeout)
      .expect(not(armedMatchesSelection))

  run bugUnhandledDoesNotRearmTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(bugUnhandledDoesNotRearm)
      .expect(not(armedMatchesSelection))

  run bugSameStateGotoDoesNotRearmTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(bugSameStateGotoDoesNotRearm)
      .expect(not(armedMatchesSelection))

  run bugNoOverrideNeverArmsTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutB, NoOverride))
      .then(bugNoOverrideNeverArms)
      .expect(not(armedMatchesSelection))

  run bugUnhandledOnlyNeverArmsTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutB, NoOverride))
      .then(bugUnhandledOnlyNeverArms)
      .expect(not(armedMatchesSelection))

  // The queued mark keeps the current generation the moment `stay()` forgets
  // to advance it, and receiving it accepts a mark of a cancelled deadline.
  run bugStayKeepsOldTimerTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(stateTimerDue)
      .then(bugStayKeepsOldTimer)
      .expect(stateGen == 1 and liveSid == 1 and not(currentGenStateMarkIsLive))
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SNoTimeout, NoOverride))
      .expect(state == SNoTimeout and not(staleStateNeverFires))

  run bugRestartReusesInstanceIdTest =
    init
      .then(startNamedTimer("a", false))
      .then(namedTimerDue("a"))
      .then(bugRestartReusesInstanceId)
      .then(startNamedTimer("a", false))
      .then(receiveNamedMark({ inst: 0, name: "a", gen: 1, eid: 0, sender: DeadLetters }, Goto, SWithTimeoutA, NoOverride))
      .expect(not(staleNamedNeverFires))

  // #341 on the path of Pekko's case 8 itself (the target arms nothing): the
  // queued-mark invariant breaks in the step that forgets the bump, and the
  // mark is then accepted.
  run bugNamedMarkKeepsGenerationTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(startNamedTimer("a", false))
      .then(namedTimerDue("a"))
      .then(stateTimerDue)
      .then(bugNamedMarkKeepsGeneration({ inst: 0, name: "a", gen: 1, eid: 0, sender: DeadLetters }, Goto, SWithTimeoutB, OverrideInfinite))
      .expect(state == SWithTimeoutB and not(stActive) and not(currentGenStateMarkIsLive))
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SNoTimeout, NoOverride))
      .expect(state == SNoTimeout and not(staleStateNeverFires))

  // #342: a second firing of one arming is counted, stays in the mailbox as a
  // second delivery, and is accepted after the first one kept the slot.
  run bugStateTimerFiresTwiceTest =
    init
      .then(receiveOrdinary(Goto, SWithTimeoutA, NoOverride))
      .then(stateTimerDue)
      .then(bugStateTimerFiresTwice)
      .expect(stateMarks.length() == 2 and not(stateTimerFiresOnce))
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SNoTimeout, NoOverride))
      .expect(stateMarks.length() == 1 and not(currentGenStateMarkIsLive))
      .then(receiveStateMark({ inst: 0, gen: 1, sid: 0 }, Goto, SNoTimeout, NoOverride))
      .expect(stateMarks == List() and not(staleStateNeverFires))

  // #1890 negative controls: each must violate `invariant`.
  run bugInitDropsDefaultTimeoutTest =
    bugInitDropsDefaultTimeout(SWithTimeoutA)
      .expect(not(armedMatchesSelection) and not(invariant))

  run bugInitInfiniteArmsTest =
    bugInitInfiniteArms(SWithTimeoutA)
      .expect(not(infiniteNeverArms) and not(armedMatchesSelection) and not(invariant))

  run bugRepliesNotReversedTest =
    init
      .then(bugRepliesNotReversed(Goto, SWithTimeoutA, NoOverride, [1, 2]))
      .expect(deliveredReplies == [2, 1] and not(repliesMatchTransition) and not(invariant))

  run bugMissingStateSendsRepliesTest =
    init
      .then(bugMissingStateSendsReplies([1, 2]))
      .expect(stopReason == MissingState and deliveredReplies == [1, 2] and not(repliesMatchTransition) and not(invariant))

  run bugStopDropsRepliesTest =
    init
      .then(bugStopDropsReplies(Normal, [1, 2]))
      .expect(not(alive) and deliveredReplies == [] and not(repliesMatchTransition) and not(invariant))

  run bugWhenUnhandledStacksOldHandlerTest =
    init
      .then(replaceWhenUnhandled(CustomUnhandledA))
      .then(replaceWhenUnhandled(CustomUnhandledB))
      .then(bugWhenUnhandledStacksOldHandler)
      .expect(unhandledDispatch == "customA" and not(unhandledMatchesInstalledHandler) and not(invariant))

  run bugWhenUnhandledIgnoredTest =
    init
      .then(replaceWhenUnhandled(CustomUnhandledA))
      .then(bugWhenUnhandledIgnored)
      .expect(unhandledDispatch == "default" and not(unhandledMatchesInstalledHandler) and not(invariant))
}

// The runs that the replays on a real machine play
// (`crates/actor/testkit/src/test_fsm_ref/fsm_timing_mbt_test.rs` and
// `fsm_timing_clock_mbt_test.rs`). `quint test` does not record which action a
// step takes, so `act` leaves it in `command` with its arguments, under the
// names that `quint run --mbt` gives them in a walk of `fsm_timing::step`. The
// run of the same name with `Test` in `fsm_timing` says what each one shows.
module fsm_timing_replay {
  import fsm_timer_types.*
  import fsm_timing.*

  type Move = { kind: TransitionKind, target: int, ov: TimeoutOverride }
  type Received = { i: int, kind: TransitionKind, target: int, ov: TimeoutOverride }
  type Command =
    | Init
    | InitWithTick({ tickMs: int })
    | InitWithState({ initialState: int, ov: TimeoutOverride })
    | ReceiveOrdinary(Move)
    | ReceiveOrdinaryReplying(Move)
    | ReceiveStop
    | ReceiveStopReplying
    | ReplaceWhenUnhandled({ handler: UnhandledHandler })
    | ReceiveUnhandled({ unhandledEv: UnhandledEvent })
    | StartNamedTimer({ name: str, repeat: bool })
    | NamedTimerDue({ name: str })
    | StateTimerDue
    | ReceiveNamedMark(Received)
    | ReceiveStateMark(Received)
    | StopActor
    | RestartActor
    | StartTimedPoisonPill({ name: str, delayMs: int })
    | StartZeroRepeat({ name: str, mode: TimerMode })
    | CancelInFailingHandler({ name: str, site: CancelSite })
    | AdvanceTimedClock({ nowMs: int })
    | SetStateTimed({ target: int, ov: TimeoutOverride, delayMs: int })

  var command: Command

  action act(does: Command): bool = all {
    command' = does,
    match does {
      | Init => init
      | InitWithTick(c) => initWithTick(c.tickMs)
      | InitWithState(c) => initWithState(c.initialState, c.ov)
      | ReceiveOrdinary(c) => receiveOrdinary(c.kind, c.target, c.ov)
      | ReceiveOrdinaryReplying(c) => receiveOrdinaryReplying(c.kind, c.target, c.ov, [1, 2])
      | ReceiveStop => receiveStop
      | ReceiveStopReplying => receiveStopReplying(Normal, [1, 2])
      | ReplaceWhenUnhandled(c) => replaceWhenUnhandled(c.handler)
      | ReceiveUnhandled(c) => receiveUnhandled(c.unhandledEv)
      | StartNamedTimer(c) => startNamedTimer(c.name, c.repeat)
      | NamedTimerDue(c) => namedTimerDue(c.name)
      | StateTimerDue => stateTimerDue
      | ReceiveNamedMark(c) => receiveNamedMark(namedMarks[c.i], c.kind, c.target, c.ov)
      | ReceiveStateMark(c) => receiveStateMark(stateMarks[c.i], c.kind, c.target, c.ov)
      | StopActor => stopActor
      | RestartActor => restartActor
      | StartTimedPoisonPill(c) => startTimedPoisonPill(c.name, c.delayMs)
      | StartZeroRepeat(c) => startZeroRepeat(c.name, c.mode)
      | CancelInFailingHandler(c) => cancelInFailingHandler(c.name, c.site)
      | AdvanceTimedClock(c) => advanceTimedClock(c.nowMs)
      | SetStateTimed(c) => setStateTimed(c.target, c.ov, c.delayMs)
    },
  }

  action goes(target: int, ov: TimeoutOverride): bool = act(ReceiveOrdinary({ kind: Goto, target: target, ov: ov }))
  action arms(target: int, delayMs: int): bool =
    act(SetStateTimed({ target: target, ov: OverrideAfter, delayMs: delayMs }))
  action pill(name: str, delayMs: int): bool = act(StartTimedPoisonPill({ name: name, delayMs: delayMs }))
  action clockTo(nowMs: int): bool = act(AdvanceTimedClock({ nowMs: nowMs }))

  run recordedReasonKeepsTimer =
    act(Init)
      .then(goes(SNonExistent, NoOverride))
      .then(act(StartNamedTimer({ name: "a", repeat: true })))
      .then(goes(SNonExistent, NoOverride))

  run recordedReasonKeepsTimerUntilItFires =
    recordedReasonKeepsTimer
      .then(act(NamedTimerDue({ name: "a" })))
      .then(act(ReceiveNamedMark({ i: 0, kind: Goto, target: SWithTimeoutA, ov: NoOverride })))

  run fsmStateStopRecordsNormal =
    act(Init)
      .then(goes(SWithTimeoutA, NoOverride))
      .then(act(StartNamedTimer({ name: "a", repeat: true })))
      .then(act(ReceiveStop))

  run restartAcceptsPriorStateMarkInUnarmedState =
    act(Init)
      .then(goes(SWithTimeoutA, NoOverride))
      .then(act(StateTimerDue))
      .then(act(RestartActor))
      .then(goes(SNoTimeout, NoOverride))
      .then(act(ReceiveStateMark({ i: 0, kind: Goto, target: SWithTimeoutB, ov: OverrideInfinite })))

  run stopKeepsStateTimerSlot = act(Init).then(goes(SWithTimeoutA, NoOverride)).then(act(StopActor))

  run namedPayloadOnlyAtMachine =
    act(Init)
      .then(act(StartNamedTimer({ name: "a", repeat: false })))
      .then(act(NamedTimerDue({ name: "a" })))
      .then(act(ReceiveNamedMark({ i: 0, kind: Stay, target: SNoTimeout, ov: NoOverride })))

  run initializeArms = act(InitWithState({ initialState: SWithTimeoutA, ov: NoOverride }))

  run initializeArmsDefaultTimeout =
    initializeArms
      .then(act(StateTimerDue))
      .then(act(ReceiveStateMark({ i: 0, kind: Goto, target: SNoTimeout, ov: NoOverride })))

  run initializeOnMissingStateArmsNothing = act(InitWithState({ initialState: SNonExistent, ov: NoOverride }))

  run replyingOnStopDeliversBeforeTerminate =
    act(Init).then(goes(SWithTimeoutA, NoOverride)).then(act(ReceiveStopReplying))

  run replyingOnMissingStateDeliversNothing =
    act(Init).then(act(ReceiveOrdinaryReplying({ kind: Goto, target: SNonExistent, ov: NoOverride })))

  run whenUnhandledReplacementOverwritesPrevious =
    act(Init)
      .then(act(ReplaceWhenUnhandled({ handler: CustomUnhandledA })))
      .then(act(ReceiveUnhandled({ unhandledEv: UnhandledEventA })))
      .then(act(ReplaceWhenUnhandled({ handler: CustomUnhandledB })))
      .then(act(ReceiveUnhandled({ unhandledEv: UnhandledEventA })))
      .then(act(ReceiveUnhandled({ unhandledEv: UnhandledEventB })))
      .then(act(RestartActor))
      .then(act(ReceiveUnhandled({ unhandledEv: UnhandledEventB })))

  run cancelBeforePanicDoesNotDeliver =
    act(Init)
      .then(pill("a", 50))
      .then(act(CancelInFailingHandler({ name: "a", site: ReceiveHandler })))
      .then(clockTo(60))

  run cancelFromFailingTestTransitionDoesNotDeliver =
    act(Init)
      .then(pill("a", 50))
      .then(act(CancelInFailingHandler({ name: "a", site: TestTransition })))
      .then(clockTo(60))

  run zeroFixedDelayCancelsOldReservation =
    act(Init).then(pill("a", 50)).then(act(StartZeroRepeat({ name: "a", mode: FixedDelay }))).then(clockTo(60))

  run zeroFixedRateCancelsOldReservation =
    act(Init).then(pill("a", 50)).then(act(StartZeroRepeat({ name: "a", mode: FixedRate }))).then(clockTo(60))

  run namedDelayLimit(start: Command, tickMs: int): bool =
    act(start)
      .then(pill("b", delayLimitMs(tickMs) + tickMs))
      .then(pill("a", delayLimitMs(tickMs)))
      .then(clockTo(delayLimitMs(tickMs) - tickMs))
      .then(clockTo(delayLimitMs(tickMs)))

  run defaultTickNamedDelayLimit = namedDelayLimit(Init, DefaultTickMs)
  run configuredTickNamedDelayLimit = namedDelayLimit(InitWithTick({ tickMs: CustomTickMs }), CustomTickMs)

  run stateDeadlineRefusedAfterTransition =
    act(InitWithTick({ tickMs: CustomTickMs }))
      .then(arms(SNonExistent, delayLimitMs(CustomTickMs) + CustomTickMs))
      .then(arms(SWithTimeoutA, delayLimitMs(CustomTickMs) + CustomTickMs))

  run stateDeadlineCheckedAfterTransition =
    stateDeadlineRefusedAfterTransition.then(arms(SWithTimeoutB, delayLimitMs(CustomTickMs)))

  run infiniteTimeoutSkipsDelayCheck =
    act(InitWithTick({ tickMs: CustomTickMs }))
      .then(act(SetStateTimed({ target: SWithTimeoutA, ov: OverrideInfinite, delayMs: 0 })))
      .then(goes(SWithTimeoutB, OverrideInfinite))
}
