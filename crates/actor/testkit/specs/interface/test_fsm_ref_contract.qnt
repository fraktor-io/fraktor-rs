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

// The state a `TestFsmRef` reads and sets on a running `Fsm`
// (crates/actor/kernel/src/kernel/actor/fsm/fsm_value.rs): the snapshot of the
// state name and data, `set_state` from outside the machine, the table
// of named timers, and the state timer with its generation.
//
// The model of issue #181 (design docs/design/issue-181-testfsmref.md,
// sections 3 to 6). It does not repeat `fsm_transition.qnt`, which
// models the transition notices to listeners.
//
// Firing is split into two actions on purpose: `timerDue` and
// `stateTimerDue` issue a mark, and `receiveNamedMark` and
// `receiveStateMark` receive it later. Between the two, `sendEvent`,
// `setState`, `startTimer`, `cancelTimer`, and `restart` may run, so a
// mark can arrive after its timer was cancelled, replaced, or outlived
// by a received message. The receiver judges a state timeout mark by its
// generation only (`FSM.scala:818-821`, #424): after a restart the new
// instance starts at `generation = 0`, so a queued state mark from an
// earlier instance whose generation matches is accepted, while a mismatch
// is dropped. Named timer marks keep `timerGen` monotonic across restarts
// in this model (abstracting `owner eq this`; same-name/same-generation
// owner checks across restarts are modelled in `fsm_timing.qnt`). The
// entry IDs `eid` and `sid` are the model's own monotonic identifiers,
// which the invariants use to tell a stale mark from a current one.
//
// Real time is not modelled: a timer is due whenever the step says so.
// Names are elements of a set, not strings with contents.
//
// Issue #390 (design docs/design/issue-181-testfsmref.md, section 10):
// `set_state` runs the move on the caller's thread and decides there
// whether a timeout over the limit panics, so the decision and the move
// are one step. The machine may start in state 9, which has no state
// function, so a call that leaves out the name can find no move to make.
// `bugQueueSetState` and `bugProcessSetState` are the shape before the
// fix: the caller decides from the snapshot at once and the move waits in
// the mailbox.
module test_fsm_ref {
  // One row of the table of named timers, as the FSM timing contract defines it.
  import fsm_timing.TimerRow from "../../../kernel/specs/interface/fsm_timing_contract"

  type NamedMark = { name: str, gen: int, eid: int }
  type StateMark = { gen: int, sid: int }
  // A `set_state` waiting in the mailbox, with the caller's decision on
  // the panic (only the shape before #390 queues one).
  type Pending = {
    useName: bool, name: int, useData: bool, nextData: int,
    withTimeout: bool, over: bool, decided: bool,
  }

  // State 1 has no default, 2 has a finite default, 3 an over-limit default.
  // Disabled represents an explicitly supplied Long.MaxValue nanoseconds.
  type Timeout = Omitted | Disabled | Finite | OverLimit
  type Route = Sync | Queued | Direct
  pure def argument(present: bool, over: bool): Timeout =
    if (not(present)) Omitted else if (over) OverLimit else Finite

  pure def selected(route: Route, arg: Timeout, target: int): Timeout =
    if (route == Sync and arg == Omitted)
      if (target == 2) Finite else if (target == 3) OverLimit else Omitted
    else arg
  pure val States = Set(1, 2, 3)
  pure val Targets = Set(1, 2, 3, 9)
  pure val Datas = Set(0, 1)
  pure val Names = Set("a", "b")
  pure val InitState = 1
  // The states a machine may start in: one with a state function and
  // one without.
  // From 9, sendEvent / acceptNamed / acceptState are disabled because
  // state-function lookup fails before whenUnhandled (Pekko FSM.scala:864,
  // #448) and supervision handles the failure (modelled by `restart`).
  // Stale marks still run dropNamed / dropState, and setState can leave 9.
  pure val StartStates = Set(1, 9)
  pure val InitData = 0
  pure val NoName = "-"

  // The machine.
  var state: int
  var data: int
  var timers: str -> TimerRow
  var generation: int
  var stActive: bool
  // Reservations still eligible to issue a live mark, not the physical index.
  var eligible: Set[int]
  // Whether the current state carries the failure of a move into a state
  // without a state function. `terminate` acts only while no reason is
  // recorded (`FSM.scala:934`), and the next answer or move replaces it.
  var failed: bool
  // The handle, which outlives a restart.
  var snapState: int
  var snapData: int
  var timerGen: int
  // Marks issued and not yet received.
  var namedMarks: Set[NamedMark]
  var stateMarks: Set[StateMark]
  // Model-only bookkeeping.
  var nextEid: int
  var nextSid: int
  var deadEids: Set[int]
  // An issued mark older than this boundary predates an ordinary receive.
  var firstLiveSid: int
  // The `nextSid` boundary when the current actor instance started (#424).
  var instanceStartSid: int
  var staleNamedAccepted: bool
  var staleStateAccepted: bool
  var acceptedSingle: str
  // The state the machine was started in; a restart returns to it.
  var startState: int
  // #390: the `set_state` calls sent and not yet moved (only the bug
  // actions fill it), whether a caller's panic ever disagreed with the
  // move, and what the last `set_state` did ("-" after any other action).
  var pending: List[Pending]
  var panicMismatch: bool
  // #448: whether an event was ever handled in a state without a state
  // function (only the bug action sets it).
  var missingStateHandled: bool
  // #370: whether a synchronous `set_state` ever dropped a reservation it
  // found. #380: the timer the transition handler of the last step started
  // (`NoName` after any other step).
  var syncReservationLost: bool
  var lastStarted: str
  // The most recent action, observed only by coverage witnesses.
  var lastAction: str
  var lastCall: str

  // Pekko's rule: a timeout over the limit throws after a move into a
  // state with a state function (`makeTransition`, then `scheduleOnce`).
  pure def callerPanics(withTimeout: bool, over: bool, target: int): bool =
    States.contains(target) and (if (withTimeout) over else target == 3)

  pure def moveTo(curState: int, curData: int, target: int, nextData: int): (int, int) =
    if (States.contains(target)) (target, nextData) else (curState, curData)

  pure def without(table: str -> TimerRow, name: str): str -> TimerRow =
    table.keys().exclude(Set(name)).mapBy(k => table.get(k))

  action initAt(start: int): bool = all {
    state' = start,
    data' = InitData,
    timers' = Map(),
    generation' = 0,
    stActive' = false,
    eligible' = Set(),
    failed' = not(States.contains(start)),
    snapState' = start,
    snapData' = InitData,
    timerGen' = 0,
    namedMarks' = Set(),
    stateMarks' = Set(),
    nextEid' = 0,
    nextSid' = 0,
    deadEids' = Set(),
    firstLiveSid' = 0,
    instanceStartSid' = 0,
    staleNamedAccepted' = false,
    staleStateAccepted' = false,
    lastAction' = "init",
    acceptedSingle' = NoName,
    startState' = start,
    pending' = List(),
    panicMismatch' = false,
    missingStateHandled' = false,
    syncReservationLost' = false,
    lastStarted' = NoName,
    lastCall' = "-",
  }

  action init = {
    nondet start = StartStates.oneOf()
    initAt(start)
  }

  // The state function's answer to an ordinary message, after the receive
  // cancelled the state timer and raised the generation (I5). `target`
  // and `nextData` cover goto, stay, and `using`; a target with no state
  // function changes nothing. The snapshot is written whenever the
  // machine sets `current` (I1).
  action receiveOrdinary(nextGeneration: int, target: int, nextData: int): bool = {
    val moved = moveTo(state, data, target, nextData)
    all {
      state' = moved._1,
      data' = moved._2,
      snapState' = moved._1,
      snapData' = moved._2,
      generation' = nextGeneration,
      stActive' = false,
      firstLiveSid' = nextSid,
      eligible' = Set(),
      failed' = false,
    }
  }

  action keepTimers = all {
    timers' = timers,
    timerGen' = timerGen,
    nextEid' = nextEid,
    deadEids' = deadEids,
  }

  action keepMarks = all {
    namedMarks' = namedMarks,
    stateMarks' = stateMarks,
  }

  action keepCaller = all {
    startState' = startState,
    pending' = pending,
    panicMismatch' = panicMismatch,
    missingStateHandled' = missingStateHandled,
    syncReservationLost' = syncReservationLost,
    lastStarted' = NoName,
    lastCall' = "-",
  }

  action keepGhosts = all {
    nextSid' = nextSid,
    instanceStartSid' = instanceStartSid,
    staleNamedAccepted' = staleNamedAccepted,
    staleStateAccepted' = staleStateAccepted,
    keepCaller,
  }

  action sendEvent(target: int, nextData: int): bool = all {
    States.contains(state),
    receiveOrdinary(generation + 1, target, nextData),
    keepTimers,
    keepMarks,
    keepGhosts,
    lastAction' = "sendEvent",
    acceptedSingle' = NoName,
  }

  // The named timers after a `set_state`. A move runs the transition handler
  // (`on_transition_with_view`), which starts none (`NoName`) or the single
  // timer `started`. Pekko's `startTimer` reserves it at once
  // (`FSM.scala:596-605`), so it is in the table when the transition returns
  // (#380). `terminate` ends the timers (`FSM.scala:937-938`).
  action transitionTimers(ends: bool, started: str): bool = {
    val kept = if (ends) Map() else timers
    val gone = if (ends) timers.keys() else timers.keys().intersect(Set(started))
    all {
      timers' = if (started == NoName) kept
        else kept.put(started, { gen: timerGen + 1, repeat: false, eid: nextEid }),
      timerGen' = if (started == NoName) timerGen else timerGen + 1,
      nextEid' = if (started == NoName) nextEid else nextEid + 1,
      deadEids' = deadEids.union(gone.map(name => timers.get(name).eid)),
    }
  }

  // The transition and its timers are one step here. The stop and the
  // scheduler index are Rust checks. A target without a state function makes
  // no move and goes to `terminate` (`FSM.scala:887-889`), which cancels the
  // named timers and the reservation in the slot, the last one
  // (`FSM.scala:933-946`).
  // `started` names the timer the transition handler starts (`NoName` for
  // none). The handler runs for every move `set_state` makes, into the same
  // state too: Pekko's `TestFSMRef.setState` hands `applyState` a `State`
  // that notifies (`FSM.scala:893`).
  action applySetState(
    route: Route, useName: bool, name: int, useData: bool, nextData: int,
    arg: Timeout, decided: bool, started: str,
  ): bool = {
    val target = if (useName) name else state
    val registered = States.contains(target)
    val moved = moveTo(state, data, target, if (useData) nextData else data)
    val timeout = selected(route, arg, target)
    val arms = registered and timeout == Finite
    val retained = if (route == Sync) eligible else Set()
    val startedHere = if (registered) started else NoName
    val ends = not(registered) and not(failed)
    all {
      state' = moved._1,
      data' = moved._2,
      snapState' = moved._1,
      snapData' = moved._2,
      generation' = if (route == Sync) generation else generation + 1,
      stActive' = (arms or (route == Sync and stActive)),
      eligible' = if (arms) retained.union(Set(nextSid))
        else if (ends and stActive) retained.exclude(Set(nextSid - 1)) else retained,
      failed' = not(registered),
      firstLiveSid' = if (route == Sync) firstLiveSid else nextSid,
      nextSid' = if (arms) nextSid + 1 else nextSid,
      transitionTimers(ends, startedHere),
      keepMarks,
      instanceStartSid' = instanceStartSid,
      staleNamedAccepted' = staleNamedAccepted,
      staleStateAccepted' = staleStateAccepted,
      lastAction' = match route { Sync => "setState" | Queued => "publicQueue" | Direct => "publicDirect" },
      acceptedSingle' = NoName,
      startState' = startState,
      panicMismatch' = (panicMismatch or (decided != (route == Sync and registered and timeout == OverLimit))),
      missingStateHandled' = missingStateHandled,
      syncReservationLost' = (syncReservationLost or (route == Sync and not(eligible.subseteq(retained)))),
      lastStarted' = startedHere,
      lastCall' = if (not(registered)) "stayed" else if (decided) "moved-panicked" else "moved",
    }
  }

  action deliver(route: Route, useName: bool, name: int, useData: bool, nextData: int, arg: Timeout): bool = {
    val target = if (useName) name else state
    val reports = route == Sync and States.contains(target)
      and (arg == OverLimit or (arg == Omitted and target == 3))
    all {
      applySetState(route, useName, name, useData, nextData, arg, reports, NoName),
      pending' = pending,
    }
  }

  // #380: a synchronous `set_state` into `target` whose transition handler
  // starts the single timer `name`. Not in `step`: the replay's machine
  // starts that timer only for the step that asks for it.
  action setStateStartingTimer(name: str, target: int): bool = all {
    applySetState(Sync, true, target, false, 0, Omitted, target == 3, name),
    pending' = pending,
  }

  action setStateWith(
    useName: bool, name: int, useData: bool, nextData: int, withTimeout: bool, over: bool,
  ): bool = deliver(Sync, useName, name, useData, nextData, argument(withTimeout, over))

  action setState(useName: bool, name: int, useData: bool, nextData: int, withTimeout: bool): bool =
    setStateWith(useName, name, useData, nextData, withTimeout, false)

  action keepMachine = all {
    state' = state,
    data' = data,
    snapState' = snapState,
    snapData' = snapData,
    generation' = generation,
    stActive' = stActive,
    eligible' = eligible,
    firstLiveSid' = firstLiveSid,
    failed' = failed,
  }

  // Starting a timer replaces the one of the same name; its generation
  // comes from the one counter of the machine (section 3.2). It touches
  // neither the state timer nor the machine's generation.
  action startTimerWith(name: str, repeat: bool, gen: int): bool = all {
    timers' = timers.put(name, { gen: gen, repeat: repeat, eid: nextEid }),
    timerGen' = timerGen + 1,
    nextEid' = nextEid + 1,
    deadEids' = if (timers.keys().contains(name)) deadEids.union(Set(timers.get(name).eid)) else deadEids,
    keepMachine,
    keepMarks,
    keepGhosts,
    lastAction' = "startTimer",
    acceptedSingle' = NoName,
  }

  action startTimer(name: str, repeat: bool): bool = startTimerWith(name, repeat, timerGen + 1)

  action cancelTimer(name: str): bool = all {
    timers' = without(timers, name),
    deadEids' = if (timers.keys().contains(name)) deadEids.union(Set(timers.get(name).eid)) else deadEids,
    timerGen' = timerGen,
    nextEid' = nextEid,
    keepMachine,
    keepMarks,
    keepGhosts,
    lastAction' = "cancelTimer",
    acceptedSingle' = NoName,
  }

  action timerDue(name: str): bool = all {
    timers.keys().contains(name),
    namedMarks' = namedMarks.union(Set({ name: name, gen: timers.get(name).gen, eid: timers.get(name).eid })),
    stateMarks' = stateMarks,
    keepMachine,
    keepTimers,
    keepGhosts,
    lastAction' = "timerDue",
    acceptedSingle' = NoName,
  }

  action issueState(sid: int): bool = all {
    eligible.contains(sid),
    eligible' = eligible.exclude(Set(sid)),
    stateMarks' = stateMarks.union(Set({ gen: generation, sid: sid })),
    namedMarks' = namedMarks,
    state' = state,
    data' = data,
    snapState' = snapState,
    snapData' = snapData,
    generation' = generation,
    stActive' = stActive,
    firstLiveSid' = firstLiveSid,
    failed' = failed,
    keepTimers,
    keepGhosts,
    lastAction' = "stateTimerDue",
    acceptedSingle' = NoName,
  }

  action stateTimerDue = {
    nondet sid = eligible.oneOf()
    issueState(sid)
  }

  // Accepting a named mark is an ordinary receive: it cancels the state
  // timer and raises the generation (I5), removes a single timer from the
  // table (I9), and hands the timer's message to the state function.
  action acceptNamed(m: NamedMark, target: int, nextData: int): bool = {
    val single = timers.keys().contains(m.name) and not(timers.get(m.name).repeat)
    all {
      States.contains(state),
      receiveOrdinary(generation + 1, target, nextData),
      timers' = if (single) without(timers, m.name) else timers,
      timerGen' = timerGen,
      nextEid' = nextEid,
      deadEids' = if (single) deadEids.union(Set(m.eid)) else deadEids,
      namedMarks' = namedMarks.exclude(Set(m)),
      stateMarks' = stateMarks,
      nextSid' = nextSid,
      instanceStartSid' = instanceStartSid,
      staleNamedAccepted' = (
        staleNamedAccepted
          or deadEids.contains(m.eid)
          or not(timers.keys().contains(m.name) and timers.get(m.name).eid == m.eid)
      ),
      staleStateAccepted' = staleStateAccepted,
      lastAction' = "acceptNamed",
      acceptedSingle' = if (single) m.name else NoName,
      keepCaller,
    }
  }

  action dropNamed(m: NamedMark): bool = all {
    namedMarks' = namedMarks.exclude(Set(m)),
    stateMarks' = stateMarks,
    keepMachine,
    keepTimers,
    keepGhosts,
    lastAction' = "dropNamed",
    acceptedSingle' = NoName,
  }

  // The receiver judges a named mark by its generation: the table must
  // hold the name with the mark's generation (I8).
  action receiveNamedMark(m: NamedMark, target: int, nextData: int): bool = all {
    namedMarks.contains(m),
    if (timers.keys().contains(m.name) and timers.get(m.name).gen == m.gen) acceptNamed(m, target, nextData)
    else dropNamed(m),
  }

  // Accepting the state mark checks the generation only. It neither
  // raises the generation nor empties the state timer's slot, so the
  // timer still reads as active until the next ordinary message (I5).
  action acceptState(m: StateMark, target: int, nextData: int): bool = {
    val moved = moveTo(state, data, target, nextData)
    all {
      States.contains(state),
      state' = moved._1,
      data' = moved._2,
      snapState' = moved._1,
      snapData' = moved._2,
      generation' = generation,
      stActive' = stActive,
      eligible' = eligible,
      firstLiveSid' = firstLiveSid,
      failed' = false,
      keepTimers,
      namedMarks' = namedMarks,
      stateMarks' = stateMarks.exclude(Set(m)),
      nextSid' = nextSid,
      instanceStartSid' = instanceStartSid,
      staleNamedAccepted' = staleNamedAccepted,
      staleStateAccepted' = (staleStateAccepted or (m.sid >= instanceStartSid and m.sid < firstLiveSid)),
      lastAction' = "acceptState",
      acceptedSingle' = NoName,
      keepCaller,
    }
  }

  action dropState(m: StateMark): bool = all {
    stateMarks' = stateMarks.exclude(Set(m)),
    namedMarks' = namedMarks,
    keepMachine,
    keepTimers,
    keepGhosts,
    lastAction' = "dropState",
    acceptedSingle' = NoName,
  }

  action receiveStateMark(m: StateMark, target: int, nextData: int): bool = all {
    stateMarks.contains(m),
    if (m.gen == generation) acceptState(m, target, nextData) else dropState(m),
  }

  // A failure in the state function: the new instance starts with the state
  // it was started in, `generation = 0` (`FSM.scala:741`, #424), and an empty
  // timer table. A queued state timeout mark from a prior instance is
  // accepted if its generation matches `generation` (generation-only check).
  // `timerGen` stays monotonic here to abstract named timer `owner eq this`
  // (same-name/same-generation owner isolation is modelled in `fsm_timing.qnt`).
  action restart = all {
    state' = startState,
    data' = InitData,
    snapState' = startState,
    snapData' = InitData,
    generation' = 0,
    stActive' = false,
    eligible' = Set(),
    failed' = not(States.contains(startState)),
    firstLiveSid' = nextSid,
    timers' = Map(),
    timerGen' = timerGen,
    nextEid' = nextEid,
    deadEids' = deadEids.union(timers.keys().map(k => timers.get(k).eid)),
    keepMarks,
    nextSid' = nextSid,
    instanceStartSid' = nextSid,
    staleNamedAccepted' = staleNamedAccepted,
    staleStateAccepted' = staleStateAccepted,
    keepCaller,
    lastAction' = "restart",
    acceptedSingle' = NoName,
  }

  // ---- The defects the negative controls run. ----

  // Accepts a state mark without the generation check.
  action bugStaleStateTimer(m: StateMark, target: int, nextData: int): bool = all {
    stateMarks.contains(m),
    acceptState(m, target, nextData),
  }

  // Cancels a timer without removing it from the table.
  action bugCancelKeepsTimer(name: str): bool = all {
    timers' = timers,
    deadEids' = if (timers.keys().contains(name)) deadEids.union(Set(timers.get(name).eid)) else deadEids,
    timerGen' = timerGen,
    nextEid' = nextEid,
    keepMachine,
    keepMarks,
    keepGhosts,
    lastAction' = "bugCancelKeepsTimer",
    acceptedSingle' = NoName,
  }

  // Judges on the sending side only: every mark that arrives is accepted.
  action bugSenderSideCheck(m: NamedMark, target: int, nextData: int): bool = all {
    namedMarks.contains(m),
    acceptNamed(m, target, nextData),
  }

  // Raises the generation only when the state name changes.
  action bugGenerationOnTransitionOnly(target: int, nextData: int): bool = {
    val moved = moveTo(state, data, target, nextData)
    all {
      receiveOrdinary(if (moved._1 != state) generation + 1 else generation, target, nextData),
      keepTimers,
      keepMarks,
      keepGhosts,
      lastAction' = "bugGenerationOnTransitionOnly",
      acceptedSingle' = NoName,
    }
  }

  // Numbers each table row afresh, so a re-started name gets the
  // generation its cancelled predecessor had.
  action bugPerEntryGeneration(name: str, repeat: bool): bool = startTimerWith(name, repeat, 1)

  // #390 before the fix: `set_state` sends the control message and
  // decides the panic from the snapshot at once; the move waits.
  action bugQueueSetState(
    useName: bool, name: int, useData: bool, nextData: int, withTimeout: bool, over: bool,
  ): bool = all {
    pending' = pending.append({
      useName: useName, name: name, useData: useData, nextData: nextData,
      withTimeout: withTimeout, over: over,
      decided: callerPanics(withTimeout, over, if (useName) name else snapState),
    }),
    keepMachine,
    keepTimers,
    keepMarks,
    nextSid' = nextSid,
    instanceStartSid' = instanceStartSid,
    staleNamedAccepted' = staleNamedAccepted,
    staleStateAccepted' = staleStateAccepted,
    lastAction' = "bugQueueSetState",
    acceptedSingle' = NoName,
    startState' = startState,
    panicMismatch' = panicMismatch,
    missingStateHandled' = missingStateHandled,
    syncReservationLost' = syncReservationLost,
    lastStarted' = NoName,
    lastCall' = "-",
  }

  // The machine takes the oldest queued `set_state` (the settle).
  action bugProcessSetState = all {
    pending.length() > 0,
    val p = pending.head()
    all {
      applySetState(
        Sync, p.useName, p.name, p.useData, p.nextData, argument(p.withTimeout, p.over), p.decided, NoName,
      ),
      pending' = pending.tail(),
    },
  }

  // #448 before the fix: an event in a state without a state function goes
  // to `when_unhandled`, whose answer moves the machine. Pekko fails with
  // `key not found` first (`FSM.scala:864`), which `sendEvent` keeps by
  // being disabled there.
  action bugUnhandledInMissingState(target: int, nextData: int): bool = all {
    not(States.contains(state)),
    receiveOrdinary(generation + 1, target, nextData),
    keepTimers,
    keepMarks,
    nextSid' = nextSid,
    instanceStartSid' = instanceStartSid,
    staleNamedAccepted' = staleNamedAccepted,
    staleStateAccepted' = staleStateAccepted,
    startState' = startState,
    pending' = pending,
    panicMismatch' = panicMismatch,
    missingStateHandled' = true,
    syncReservationLost' = syncReservationLost,
    lastStarted' = NoName,
    lastCall' = "-",
    lastAction' = "bugUnhandledInMissingState",
    acceptedSingle' = NoName,
  }

  // The step with the shape before #390 added, for the negative control
  // in the simulator (design section 10.5).
  action bugStep = any {
    step,
    bugProcessSetState,
    nondet useName = Set(true, false).oneOf()
    nondet name = Targets.oneOf()
    nondet useData = Set(true, false).oneOf()
    nondet nextData = Datas.oneOf()
    nondet withTimeout = Set(true, false).oneOf()
    nondet over = Set(true, false).oneOf()
    bugQueueSetState(useName, name, useData, nextData, withTimeout, over),
  }

  action step = {
    nondet target = Targets.oneOf()
    nondet nextData = Datas.oneOf()
    nondet name = Names.oneOf()
    nondet repeat = Set(true, false).oneOf()
    nondet useName = Set(true, false).oneOf()
    nondet useData = Set(true, false).oneOf()
    nondet arg = Set(Omitted, Disabled, Finite, OverLimit).oneOf()
    nondet route = Set(Sync, Queued, Direct).oneOf()
    any {
      sendEvent(target, nextData),
      deliver(route, useName, target, useData, nextData, arg),
      startTimer(name, repeat),
      cancelTimer(name),
      timerDue(name),
      stateTimerDue,
      restart,
      all {
        namedMarks != Set(),
        nondet m = namedMarks.oneOf()
        receiveNamedMark(m, target, nextData),
      },
      all {
        stateMarks != Set(),
        nondet m = stateMarks.oneOf()
        receiveStateMark(m, target, nextData),
      },
    }
  }

  // I1: the handle's snapshot is the machine's current state and data.
  val snapshotMatches = snapState == state and snapData == data
  // I4: at most one timer per name, each from its own generation.
  val oneTimerPerName = timers.keys().subseteq(Names)
    and timers.keys().forall(a => timers.keys().forall(b => a != b implies timers.get(a).gen != timers.get(b).gen))
  // I5: a state timeout is handled only while no ordinary message has
  // been received since its timer was armed.
  val stateTimeoutOnlyWhileLive = not(staleStateAccepted)
  // I8: a cancelled or replaced timer's mark is never handled as an event.
  val staleMarksAreDropped = not(staleNamedAccepted)
  // I9: a single timer is out of the table once its mark is accepted.
  val singleLeavesTable = acceptedSingle != NoName implies not(timers.keys().contains(acceptedSingle))
  // I11 (#390): a caller's panic on a timeout over the limit agrees with
  // the move the call made, as Pekko's `setState` throws after its own
  // `makeTransition`.
  val callerPanicMatchesMove = not(panicMismatch)
  // I12 (#448): no event is handled in a state without a state function.
  val eventsNeedAStateFunction = not(missingStateHandled)
  // I13 (#370): a synchronous `set_state` keeps every reservation it found,
  // as Pekko's `TestFSMRef.setState` cancels no state timer.
  val syncSetStateKeepsReservations = not(syncReservationLost)
  // I14 (#380): the timer a transition handler starts is in the table when
  // the `set_state` that ran the handler returns.
  val transitionTimerIsReserved = lastStarted != NoName implies timers.keys().contains(lastStarted)

  // Witnesses for the review's (b): each #390 branch happens.
  val witStartedWithoutFunction = startState == 9
  val witMovedAndPanicked = lastCall == "moved-panicked"
  val witMovedWithoutPanic = lastCall == "moved"
  val witStayed = lastCall == "stayed"
  val witLeftStartStateNine = startState == 9 and state != 9
  // ... and the existing branches still happen with the new start state.
  val witTimerStarted = timers != Map()
  val witNamedMarkIssued = namedMarks != Set()
  val witStateTimerArmed = stActive
  val witStateMarkIssued = stateMarks != Set()
  val witSingleAccepted = acceptedSingle != NoName

  val witDidSendEvent = lastAction == "sendEvent"
  val witDidSetState = lastAction == "setState"
  val witDidStartTimer = lastAction == "startTimer"
  val witDidCancelTimer = lastAction == "cancelTimer"
  val witDidTimerDue = lastAction == "timerDue"
  val witDidStateTimerDue = lastAction == "stateTimerDue"
  val witDidAcceptNamed = lastAction == "acceptNamed"
  val witDidDropNamed = lastAction == "dropNamed"
  val witDidAcceptState = lastAction == "acceptState"
  val witDidDropState = lastAction == "dropState"
  val witDidRestart = lastAction == "restart"

  val witPublicQueue = lastAction == "publicQueue"
  val witPublicDirect = lastAction == "publicDirect"
  val eligibleAreLive = eligible.forall(sid => sid >= firstLiveSid and sid < nextSid)

  val invariant = snapshotMatches
    and eligibleAreLive
    and oneTimerPerName
    and stateTimeoutOnlyWhileLive
    and staleMarksAreDropped
    and singleLeavesTable
    and callerPanicMatchesMove
    and eventsNeedAStateFunction
    and syncSetStateKeepsReservations
    and transitionTimerIsReserved

  // ---- Runs. ----

  // #710: the caller reads both fields as soon as the synchronous write returns.
  run setStateIsVisibleBeforeCallerResumesTest =
    initAt(InitState)
      .then(setState(true, 2, true, 1, false))
      .expect(snapState == 2 and snapData == 1 and invariant)
      .then(setState(true, 1, true, 0, false))
      .expect(snapState == 1 and snapData == 0 and invariant)

  // I2: a left-out element keeps its current value, in both directions.
  run setStateKeepsLeftOutElementsTest =
    initAt(InitState)
      .then(setState(true, 2, false, 0, false))
      .expect(state == 2 and data == 0 and snapshotMatches)
      .then(setState(false, 0, true, 1, false))
      .expect(state == 2 and data == 1 and snapshotMatches)
      .then(sendEvent(2, 1))
      .then(setState(true, 9, true, 0, true))
      .expect(state == 2 and data == 1 and not(stActive))

  // I5: the state mark is accepted while live, and the slot still reads
  // as active afterwards; a stay then cancels it.
  run stateTimeoutFiresAndStaysActiveTest =
    initAt(InitState)
      .then(setState(false, 0, false, 0, true))
      .then(stateTimerDue)
      .then(receiveStateMark({ gen: 0, sid: 0 }, 2, 1))
      .expect(state == 2 and data == 1 and stActive and invariant)
      .then(sendEvent(2, 1))
      .expect(not(stActive) and invariant)

  // I5, I8: a message received after the mark was issued makes it stale.
  run staleStateMarkIsDroppedTest =
    initAt(InitState)
      .then(setState(false, 0, false, 0, true))
      .then(stateTimerDue)
      .then(sendEvent(1, 0))
      .then(receiveStateMark({ gen: 0, sid: 0 }, 2, 1))
      .expect(state == 1 and stateMarks == Set() and invariant)

  // I4, I8: the mark of a replaced timer is dropped; the new one's is not.
  run replacedTimerMarkIsDroppedTest =
    initAt(InitState)
      .then(startTimer("a", false))
      .then(timerDue("a"))
      .then(startTimer("a", false))
      .then(receiveNamedMark({ name: "a", gen: 1, eid: 0 }, 2, 1))
      .expect(state == 1 and timers.keys().contains("a") and invariant)
      .then(timerDue("a"))
      .then(receiveNamedMark({ name: "a", gen: 2, eid: 1 }, 2, 1))
      .expect(state == 2 and not(timers.keys().contains("a")) and invariant)

  // I8: the mark of a cancelled timer is dropped.
  run cancelledTimerMarkIsDroppedTest =
    initAt(InitState)
      .then(startTimer("a", true))
      .then(timerDue("a"))
      .then(cancelTimer("a"))
      .then(receiveNamedMark({ name: "a", gen: 1, eid: 0 }, 2, 1))
      .expect(state == 1 and namedMarks == Set() and timers == Map() and invariant)

  // I9: a repeating timer stays in the table after its mark is accepted.
  run repeatingTimerStaysTest =
    initAt(InitState)
      .then(startTimer("b", true))
      .then(timerDue("b"))
      .then(receiveNamedMark({ name: "b", gen: 1, eid: 0 }, 1, 0))
      .expect(timers.keys().contains("b") and invariant)

  // I10 (#424): after a restart (`generation = 0`), a prior instance's named
  // mark is dropped, a re-started name gets a fresh generation, and a prior
  // instance's queued state mark whose generation matches `generation` (0) is
  // accepted per Pekko `FSM.scala:818-821`.
  run restartDropsOldMarksTest =
    initAt(InitState)
      .then(setState(true, 2, true, 1, true))
      .then(startTimer("a", false))
      .then(stateTimerDue)
      .then(timerDue("a"))
      .then(restart)
      .expect(state == InitState and data == InitData and generation == 0 and timers == Map() and invariant)
      .then(startTimer("a", false))
      .then(receiveNamedMark({ name: "a", gen: 1, eid: 0 }, 2, 1))
      .expect(
        lastAction == "dropNamed"
          and state == InitState
          and data == InitData
          and timers.keys().contains("a")
          and namedMarks == Set()
          and invariant
      )
      .then(receiveStateMark({ gen: 0, sid: 0 }, 2, 1))
      .expect(
        lastAction == "acceptState"
          and state == 2
          and data == 1
          and timers.keys().contains("a")
          and namedMarks == Set()
          and stateMarks == Set()
          and not(staleStateAccepted)
          and invariant
      )

  run bugStaleStateTimerTest =
    initAt(InitState)
      .then(setState(false, 0, false, 0, true))
      .then(stateTimerDue)
      .then(sendEvent(1, 0))
      .then(bugStaleStateTimer({ gen: 0, sid: 0 }, 2, 1))
      .expect(not(stateTimeoutOnlyWhileLive))

  run bugCancelKeepsTimerTest =
    initAt(InitState)
      .then(startTimer("a", false))
      .then(timerDue("a"))
      .then(bugCancelKeepsTimer("a"))
      .then(receiveNamedMark({ name: "a", gen: 1, eid: 0 }, 2, 1))
      .expect(not(staleMarksAreDropped))

  run bugSenderSideCheckTest =
    initAt(InitState)
      .then(startTimer("a", true))
      .then(timerDue("a"))
      .then(cancelTimer("a"))
      .then(bugSenderSideCheck({ name: "a", gen: 1, eid: 0 }, 2, 1))
      .expect(not(staleMarksAreDropped))

  run bugGenerationOnTransitionOnlyTest =
    initAt(InitState)
      .then(setState(false, 0, false, 0, true))
      .then(stateTimerDue)
      .then(bugGenerationOnTransitionOnly(1, 0))
      .then(receiveStateMark({ gen: 0, sid: 0 }, 2, 1))
      .expect(not(stateTimeoutOnlyWhileLive))

  run bugPerEntryGenerationTest =
    initAt(InitState)
      .then(bugPerEntryGeneration("a", false))
      .then(timerDue("a"))
      .then(cancelTimer("a"))
      .then(bugPerEntryGeneration("a", false))
      .then(receiveNamedMark({ name: "a", gen: 1, eid: 0 }, 2, 1))
      .expect(not(staleMarksAreDropped))

  // I11 (#390): the issue's input. The machine starts in 9, which has no
  // state function; `set_state(1)` moves it at once, so a following call
  // that leaves out the name with a timeout over the limit moves into 1
  // and panics, and the state reads 1 with no state timer armed.
  run setStateFromAStateWithoutFunctionTest =
    initAt(9)
      .then(setState(true, 1, false, 0, false))
      .expect(state == 1 and snapState == 1 and invariant)
      .then(setStateWith(false, 0, false, 0, true, true))
      .expect(lastCall == "moved-panicked" and state == 1 and not(stActive) and invariant)

  // I11: over the limit into a state with no state function: no move,
  // no panic (Pekko's `makeTransition` goes to `terminate`).
  run overLimitIntoMissingStateDoesNotPanicTest =
    initAt(1)
      .then(setStateWith(true, 9, false, 0, true, true))
      .expect(lastCall == "stayed" and state == 1 and not(stActive) and invariant)

  // A move into a state without a state function ends the timers that stand.
  // It leaves those that start after it, because the reason of the first
  // failure is still recorded (`FSM.scala:934`), until the machine moves on.
  run missingStateEndsTheTimersOnceTest =
    initAt(1)
      .then(startTimer("a", true))
      .then(setState(false, 0, false, 0, true))
      .then(setState(false, 0, false, 0, true))
      .then(setState(true, 9, true, 1, false))
      .expect(state == 1 and data == 0 and timers == Map() and eligible == Set(0) and stActive and invariant)
      .then(startTimer("b", true))
      .then(setState(true, 9, false, 0, false))
      .expect(timers.keys() == Set("b") and eligible == Set(0) and invariant)
      .then(sendEvent(9, 0))
      .then(setState(true, 9, false, 0, false))
      .expect(timers == Map() and eligible == Set() and not(stActive) and invariant)

  // I10: a restart returns to the state the machine was started in.
  run restartReturnsToTheStartStateTest =
    initAt(9)
      .then(setState(true, 2, true, 1, false))
      .then(restart)
      .expect(state == 9 and data == InitData and invariant)

  // I11, negative control: the shape before #390 decides the second
  // call's panic from the snapshot 9 while the first move still waits,
  // so it does not panic although the move it makes is into 1.
  run bugQueuedSetStateTest =
    initAt(9)
      .then(bugQueueSetState(true, 1, false, 0, false, false))
      .then(bugQueueSetState(false, 0, false, 0, true, true))
      .then(bugProcessSetState)
      .then(bugProcessSetState)
      .expect(state == 1 and not(callerPanicMatchesMove))

  // I12, negative control: the shape before #448 moves on an event in 9.
  run bugUnhandledInMissingStateTest =
    initAt(9)
      .then(bugUnhandledInMissingState(1, 1))
      .expect(state == 1 and data == 1 and not(eventsNeedAStateFunction))

  // #380: the timer the transition handler starts is in the table when
  // `set_state` returns.
  run setStateReservesTransitionTimerTest =
    initAt(9)
      .then(setStateStartingTimer("a", 1))
      .expect(state == 1 and timers.keys().contains("a") and lastCall == "moved" and invariant)

  // #380: the same for a `set_state` into the state the machine is in.
  run setStateIntoTheSameStateReservesTransitionTimerTest =
    initAt(1)
      .then(setStateStartingTimer("a", 1))
      .expect(state == 1 and timers.keys().contains("a") and lastCall == "moved" and invariant)

  run omittedDeadlineUsesMovedStateTest =
    initAt(1)
      .then(deliver(Sync, true, 2, false, 0, Omitted))
      .expect(eligible == Set(0) and generation == 0)
      .then(deliver(Sync, false, 0, true, 1, Omitted))
      .expect(eligible == Set(0, 1) and data == 1)
      .then(issueState(0)).then(receiveStateMark({ gen: 0, sid: 0 }, 1, 1))
      .then(issueState(1)).then(receiveStateMark({ gen: 0, sid: 1 }, 1, 0))
      .expect(data == 0 and stateMarks == Set() and invariant)

  run oldExplicitAndDestinationDefaultTest =
    initAt(1)
      .then(deliver(Sync, true, 1, false, 0, Finite))
      .then(deliver(Sync, true, 2, false, 0, Omitted))
      .expect(eligible == Set(0, 1) and generation == 0)
      .then(issueState(0)).then(receiveStateMark({ gen: 0, sid: 0 }, 1, 1))
      .expect(state == 1 and data == 1 and eligible == Set(1) and invariant)
      .then(issueState(1)).then(receiveStateMark({ gen: 0, sid: 1 }, 1, 0))
      .expect(data == 0 and eligible == Set() and invariant)

  run explicitSelectionAndOldReservationTest =
    initAt(1)
      .then(deliver(Sync, true, 3, false, 0, Finite))
      .expect(eligible == Set(0) and lastCall == "moved")
      .then(deliver(Sync, true, 2, false, 0, Disabled))
      .then(deliver(Sync, true, 1, false, 0, Omitted))
      .expect(eligible == Set(0) and nextSid == 1)
      .then(deliver(Sync, true, 3, true, 1, Omitted))
      .expect(state == 3 and data == 1 and lastCall == "moved-panicked" and stActive and eligible == Set(0) and invariant)
      .then(deliver(Sync, true, 2, false, 0, OverLimit))
      .expect(lastCall == "moved-panicked" and nextSid == 1 and stActive and eligible == Set(0) and invariant)

  run queuedOmissionTest =
    initAt(1)
      .then(deliver(Sync, true, 1, false, 0, Finite))
      .then(deliver(Queued, true, 2, true, 1, Omitted))
      .expect(state == 2 and data == 1 and generation == 1 and not(stActive)
        and eligible == Set() and nextSid == 1 and lastCall == "moved" and invariant)

  run directOmissionTest =
    initAt(1)
      .then(deliver(Sync, true, 1, false, 0, Finite))
      .then(deliver(Direct, true, 2, true, 1, Omitted))
      .expect(state == 2 and data == 1 and generation == 1 and not(stActive)
        and eligible == Set() and nextSid == 1 and lastCall == "moved" and invariant)

  // #448: in state 9 (no state function), ordinary events and live named
  // timer marks cannot reach a state function, while stale marks are still
  // dropped and setState into a registered state re-enables sendEvent.
  run sendEventDisabledInUnregisteredStateTest =
    initAt(9)
      .then(sendEvent(1, 1))
      .fail()

  run acceptNamedDisabledInUnregisteredStateTest =
    initAt(9)
      .then(startTimer("a", false))
      .then(timerDue("a"))
      .then(receiveNamedMark({ name: "a", gen: 1, eid: 0 }, 1, 1))
      .fail()

  run dropNamedAndSetStateWorkInUnregisteredStateTest =
    initAt(9)
      .then(startTimer("a", false))
      .then(timerDue("a"))
      .then(cancelTimer("a"))
      .then(receiveNamedMark({ name: "a", gen: 1, eid: 0 }, 1, 1))
      .expect(state == 9 and namedMarks == Set() and lastAction == "dropNamed" and invariant)
      .then(setState(true, 1, false, 0, false))
      .expect(state == 1 and invariant)
      .then(sendEvent(2, 1))
      .expect(state == 2 and data == 1 and lastAction == "sendEvent" and invariant)

  run dropStateWorksInUnregisteredStateAfterRestartTest =
    initAt(9)
      .then(setState(true, 1, false, 0, false))
      .then(sendEvent(1, 0))
      .then(setState(false, 0, false, 0, true))
      .then(stateTimerDue)
      .then(restart)
      .expect(state == 9 and generation == 0 and invariant)
      .then(receiveStateMark({ gen: 1, sid: 0 }, 1, 1))
      .expect(state == 9 and stateMarks == Set() and lastAction == "dropState" and invariant)
}

// The steps that only the replay takes
// (crates/actor/testkit/src/test_fsm_ref/test_fsm_ref_mbt_test.rs).
module test_fsm_ref_replay {
  import test_fsm_ref.*

  // `step`, and the moves whose transition handler starts a timer (#380).
  action replayStep = any {
    step,
    nondet name = Names.oneOf()
    nondet target = Targets.oneOf()
    setStateStartingTimer(name, target),
  }

  // The shape before #390: the caller of `set_state` goes on before the
  // machine has moved.
  action queuedStep = any {
    step,
    nondet target = States.exclude(Set(state)).oneOf()
    bugQueueSetState(true, target, false, 0, false, false),
  }

  // The shape before #448: the machine moves on an event in a state without a
  // state function.
  action unhandledStep = any {
    step,
    nondet target = States.oneOf()
    nondet nextData = Datas.oneOf()
    bugUnhandledInMissingState(target, nextData),
  }
}
