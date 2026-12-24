// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// The constructor of a finite state machine (#1209, #1426, #2761).
//
// The class of a machine names the first state, the state functions and the
// handlers in its constructor. It may start timers there, and it calls
// `initialize`, there or in `preStart`. Every call acts at the call: on the
// scheduler, and on the handlers that are registered by then. What comes later in
// the constructor does not change it, and neither does an exception. The places in
// Pekko v2.0.0 are:
// - `FSM.scala:478-488`: `startWith` puts a new state in place, which carries no
//   stop reason.
// - `FSM.scala:596-618`: `startTimer` and `cancelTimer`. The scheduler takes the
//   timer inside the call. When it refuses the timer, the old one of the name is
//   cancelled already.
// - `FSM.scala:691-702`: `initialize` makes the move into the current state, and
//   throws when there is none.
// - `FSM.scala:755-763`: a state that is registered again without a timeout keeps
//   the one it had.
// - `FSM.scala:886-914`: `makeTransition`. A state without a state function ends
//   the machine. Otherwise the transition handlers hear the move, unless the state
//   came from a `stay`, and then the scheduler takes the timeout of the state.
// - `FSM.scala:924-946`: `postStop` and `terminate`, which does nothing when the
//   state carries a stop reason. It cancels every named timer and the state timeout
//   that `timeoutFuture` holds, and leaves `timeoutFuture` as it is.
// - `ActorCell.scala:641-702` and `dungeon/FaultHandling.scala:247-254`: an actor
//   whose constructor or `preStart` throws is forgotten, so its `postStop` does not
//   run.
//
// Deliberate changes:
// - Time does not pass, so no timer comes due (`fsm_named_timers.qnt`,
//   `fsm_timing.qnt`).
// - An actor starts to run only with a first state. Without one, `postStop` throws.
//
// | spec | Rust |
// |---|---|
// | `StartTimer`, `RefuseTimer`, `CancelTimer` | `Fsm::start_single_timer`, `Fsm::cancel_timer` |
// | `OnTermination`, `OnTransition`, `When`, `StartWith` | the methods of `Fsm` with these names |
// | `Initialize` | `Fsm::initialize` |
// | `Return`, `Throw` | the end of the actor's recipe, then of the `pre_start` of an actor that wraps the machine |
// | `Stop` | `ActorSystem::stop` |
// | `timers`, `timeouts` | what the machine has reserved on the `Scheduler` of the system |
// | `timeoutFuture` | `FsmHandle::is_state_timer_active` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): a recipe
// that panics drops the machine it was building. The drop cancels no timer, as
// `Throw` says. No handler can call the machine that calls it.
module fsm_construction {
  type Call =
    | Init
    | StartTimer({ name: str })
    | RefuseTimer({ name: str })
    | CancelTimer({ name: str })
    | OnTermination
    | OnTransition
    | When({ state: int, hasTimeout: bool })
    | StartWith({ state: int })
    | Initialize
    | Return
    | Throw
    | Stop

  type World = {
    // "constructor", "preStart", "running" or "stopped", and "failed" after an
    // exception in one of the first two.
    phase: str,
    // The current state, which is zero before `startWith`, and the stop reason it
    // carries: "", "failure" or "shutdown".
    state: int,
    reason: str,
    // The states with a state function, and those of them with a timeout.
    known: Set[int],
    timed: Set[int],
    // The number of the termination handler, which takes the place of the one
    // before, and how many transition handlers there are.
    termination: int,
    transitions: int,
    // What the scheduler still has to send: named timers, and state timeouts. The
    // field `timeoutFuture` of the machine is "none", or it holds the last state
    // timeout, which "stands" or is "cancelled".
    timers: Set[str],
    timeouts: int,
    timeoutFuture: str,
    // What handlers heard in the last call: the move into a state, which the first
    // `handlers` ones hear, and the end of the machine in a state.
    moves: Set[{ state: int, handlers: int }],
    ends: Set[{ state: int, handler: int, reason: str }],
  }

  pure val NAMES = Set("T", "U")
  pure val STATES = Set(1, 2)
  // Two tell a handler that was there from one that came later.
  pure val MAX_HANDLERS = 2
  pure val TIMER_CALLS: Set[Call] = NAMES.map(name => StartTimer({ name: name }))
    .union(NAMES.map(name => CancelTimer({ name: name })))
  pure val REGISTRATIONS: Set[Call] = Set(OnTermination, OnTransition)
    .union(STATES.map(state => StartWith({ state: state })))
    .union(STATES.map(state => When({ state: state, hasTimeout: false })))
    .union(STATES.map(state => When({ state: state, hasTimeout: true })))
  pure val EXCEPTIONS: Set[Call] = NAMES.map(name => RefuseTimer({ name: name })).union(Set(Throw))

  pure val NEW_MACHINE: World = {
    phase: "constructor",
    state: 0,
    reason: "",
    known: Set(),
    timed: Set(),
    termination: 0,
    transitions: 0,
    timers: Set(),
    timeouts: 0,
    timeoutFuture: "none",
    moves: Set(),
    ends: Set(),
  }

  // The last call, and the world it found.
  var last: Call
  var before: World
  var world: World
  // The calls that wait for the end of the constructor, in a broken version.
  var waits: List[Call]

  action init = all {
    last' = Init,
    before' = NEW_MACHINE,
    world' = NEW_MACHINE,
    waits' = List(),
  }

  // `defect` names the mistake of a broken version, and is empty otherwise.

  // The actor ends without its machine.
  pure def failed(w: World, defect: str): World = {
    ...w,
    phase: "failed",
    timers: if (defect == "a throw drops the timers") Set() else w.timers,
  }

  // `terminate`.
  pure def terminated(w: World, reason: str, defect: str): World = {
    val stands = w.timeoutFuture == "stands"
    val isHeard = w.termination > 0 and not(defect == "nobody hears preStart" and w.phase == "preStart")
    if (w.reason != "" and defect != "ends twice") w
    else {
      ...w,
      reason: reason,
      timers: if (defect == "an end keeps the timers") w.timers else Set(),
      timeouts: if (stands) w.timeouts - 1 else w.timeouts,
      timeoutFuture: if (stands) "cancelled" else w.timeoutFuture,
      ends: if (isHeard) Set({ state: w.state, handler: w.termination, reason: reason }) else Set(),
    }
  }

  // `makeTransition(currentState)`. A state with a stop reason came from the `stay`
  // of `terminate`.
  pure def initialized(w: World, defect: str): World = {
    val isTimed = w.timed.contains(w.state)
    val isHeard = w.reason == "" or defect == "an ended state is heard"
    if (w.state == 0) failed(w, defect)
    else if (not(w.known.contains(w.state))) terminated(w, "failure", defect)
    else {
      ...w,
      moves: if (isHeard) Set({ state: w.state, handlers: w.transitions }) else Set(),
      timeouts:
        if (not(isTimed)) w.timeouts
        else if (defect == "a timeout replaces the last" and w.timeoutFuture == "stands") w.timeouts
        else w.timeouts + 1,
      timeoutFuture: if (isTimed) "stands" else w.timeoutFuture,
    }
  }

  // What `call` makes of the world.
  pure def carriedOut(found: World, call: Call, defect: str): World = {
    val w = { ...found, moves: Set(), ends: Set() }
    match call {
      | Init => w
      | StartTimer(timer) => { ...w, timers: w.timers.union(Set(timer.name)) }
      | RefuseTimer(timer) => failed({ ...w, timers: w.timers.exclude(Set(timer.name)) }, defect)
      | CancelTimer(timer) => { ...w, timers: w.timers.exclude(Set(timer.name)) }
      | OnTermination => { ...w, termination: w.termination + 1 }
      | OnTransition => { ...w, transitions: w.transitions + 1 }
      | When(registered) => {
          ...w,
          known: w.known.union(Set(registered.state)),
          timed: if (registered.hasTimeout) w.timed.union(Set(registered.state)) else w.timed,
        }
      | StartWith(first) => {
          ...w,
          state: first.state,
          reason: if (defect == "startWith keeps the reason") w.reason else "",
        }
      | Initialize => initialized(w, defect)
      | Return => { ...w, phase: if (w.phase == "constructor") "preStart" else "running" }
      | Throw => failed(w, defect)
      | Stop => { ...terminated(w, "shutdown", defect), phase: "stopped" }
    }
  }

  // Whether `call` throws an exception.
  pure def throws(w: World, call: Call): bool = match call {
    | RefuseTimer(_) => true
    | Initialize => w.state == 0
    | Throw => true
    | _ => false
  }

  pure def mayFollow(w: World, call: Call): bool = {
    val isBuilding = w.phase == "constructor" or w.phase == "preStart"
    match call {
      | Init => false
      | Stop => w.phase == "running"
      | Return => isBuilding and (w.phase == "constructor" or w.state != 0)
      | OnTermination => isBuilding and w.termination < MAX_HANDLERS
      | OnTransition => isBuilding and w.transitions < MAX_HANDLERS
      | _ => isBuilding
    }
  }

  action take(call: Call, defect: str): bool = all {
    mayFollow(world, call),
    last' = call,
    before' = world,
    world' = carriedOut(world, call, defect),
    waits' = waits,
  }

  // An exception ends the walk, so it comes seldom.
  action step = {
    nondet timerCall = TIMER_CALLS.oneOf()
    nondet registration = REGISTRATIONS.oneOf()
    nondet exception = EXCEPTIONS.oneOf()
    nondet chance = 1.to(12).oneOf()
    any {
      take(timerCall, ""),
      take(registration, ""),
      all { world.state != 0 or chance == 1, take(Initialize, "") },
      take(Return, ""),
      take(Stop, ""),
      all { chance == 1, take(exception, "") },
    }
  }

  // What the last call had to do, by what it found.
  val entersAState = last == Initialize and before.known.contains(before.state)
  val findsNoStateFunction = last == Initialize and before.state != 0 and not(before.known.contains(before.state))
  val endsTheMachine = before.reason == "" and (findsNoStateFunction or last == Stop)
  val armsATimeout = entersAState and before.timed.contains(before.state)

  // The scheduler has a timer from its start on, until a call takes it back. An
  // exception takes nothing back, and neither does a stop after a failure.
  val timersActAtTheCall = {
    val started = match last { | StartTimer(timer) => Set(timer.name) | _ => Set() }
    val takenBack = match last {
      | RefuseTimer(timer) => Set(timer.name)
      | CancelTimer(timer) => Set(timer.name)
      | _ => if (endsTheMachine) NAMES else Set()
    }
    world.timers == before.timers.union(started).exclude(takenBack)
  }
  // `initialize` is heard by the transition handlers that were there, in the state
  // that was the first one then.
  val aMoveIsHeardAtTheCall = world.moves ==
    (if (entersAState and before.reason == "") Set({ state: before.state, handlers: before.transitions }) else Set())
  // The termination handler that was there hears why the machine ends. It hears no
  // second reason until `startWith` names a new first state.
  val anEndIsHeardOnce = {
    val reason = if (last == Stop) "shutdown" else "failure"
    world.ends == (
      if (endsTheMachine and before.termination > 0)
        Set({ state: before.state, handler: before.termination, reason: reason })
      else Set())
  }
  val aReasonStaysUntilStartWith = world.reason == (match last {
    | StartWith(_) => ""
    | Stop => if (endsTheMachine) "shutdown" else before.reason
    | _ => if (endsTheMachine) "failure" else before.reason
  })
  // `initialize` arms the timeout that the state had then, beside one that stands
  // already. The end of the machine takes back the last one.
  val timeoutsActAtTheCall = {
    val takesOneBack = endsTheMachine and before.timeoutFuture == "stands"
    and {
      world.timeouts == before.timeouts + (if (armsATimeout) 1 else 0) - (if (takesOneBack) 1 else 0),
      world.timeoutFuture ==
        (if (armsATimeout) "stands" else if (takesOneBack) "cancelled" else before.timeoutFuture),
    }
  }
  val onlyAnExceptionFails = (world.phase == "failed") == throws(before, last)

  val invariant = and {
    timersActAtTheCall,
    aMoveIsHeardAtTheCall,
    anEndIsHeardOnce,
    aReasonStaysUntilStartWith,
    timeoutsActAtTheCall,
    onlyAnExceptionFails,
  }

  // Two broken versions let calls of the constructor wait until it returns, and
  // drop them when it throws. In "initialize waits" that is `initialize`, which then
  // goes by what is registered at the end. In "calls wait", the port before #2761,
  // the calls for timers wait as well.
  action takeLate(call: Call, defect: str): bool = {
    val isBuilding = world.phase == "constructor"
    val isLate = isBuilding and match call {
      | Initialize => world.state != 0
      | StartTimer(_) => defect == "calls wait"
      | RefuseTimer(_) => defect == "calls wait"
      | CancelTimer(_) => defect == "calls wait"
      | _ => false
    }
    all {
      mayFollow(world, call),
      last' = call,
      before' = world,
      waits' = if (isLate) waits.append(call) else waits,
      world' =
        if (isLate) { ...world, moves: Set(), ends: Set() }
        else if (isBuilding and call == Return) waits.foldl(carriedOut(world, Return, ""), (w, late) => {
          val after = carriedOut(w, late, "")
          if (w.phase == "failed") w
          else { ...after, moves: w.moves.union(after.moves), ends: w.ends.union(after.ends) }
        })
        else carriedOut(world, call, ""),
    }
  }

  // The port before #2761 knew at the return who was registered when `initialize`
  // was called. So this walk calls `initialize` once, in the constructor, and
  // afterwards only starts and cancels timers and ends the constructor.
  action waitingStep = {
    val isInitialized = waits.indices().exists(i => waits[i] == Initialize)
    nondet timerCall = TIMER_CALLS.oneOf()
    nondet registration = REGISTRATIONS.oneOf()
    nondet exception = EXCEPTIONS.oneOf()
    nondet chance = 1.to(12).oneOf()
    any {
      takeLate(timerCall, "calls wait"),
      all { not(isInitialized), takeLate(registration, "calls wait") },
      all {
        not(isInitialized) and world.phase == "constructor",
        world.state != 0 or chance == 1,
        takeLate(Initialize, "calls wait"),
      },
      takeLate(Return, "calls wait"),
      takeLate(Stop, "calls wait"),
      all { chance == 1 and (not(isInitialized) or exception == Throw), takeLate(exception, "calls wait") },
    }
  }

  pure val START_T: Call = StartTimer({ name: "T" })
  pure val START_U: Call = StartTimer({ name: "U" })
  pure val REFUSE_T: Call = RefuseTimer({ name: "T" })
  pure val REFUSE_U: Call = RefuseTimer({ name: "U" })
  pure val START_WITH_1: Call = StartWith({ state: 1 })
  pure val START_WITH_2: Call = StartWith({ state: 2 })
  pure val WHEN_1: Call = When({ state: 1, hasTimeout: false })
  pure val WHEN_1_FOR_A_TIME: Call = When({ state: 1, hasTimeout: true })
  pure val WHEN_2: Call = When({ state: 2, hasTimeout: false })

  action makes(calls: List[Call], defect: str): bool = calls.length().reps(i => take(calls[i], defect))

  // The termination handler.

  run lateHandlerIsNotCalledTest =
    init
      .then(makes([START_WITH_1, Initialize], ""))
      .expect(world.reason == "failure" and world.ends == Set())
      .then(makes([OnTermination, Return, Return, Stop], ""))
      .expect(world.ends == Set() and invariant)

  run earlyHandlerHearsTheFailureTest =
    init
      .then(makes([START_WITH_1, OnTermination, Initialize], ""))
      .expect(world.ends == Set({ state: 1, handler: 1, reason: "failure" }) and invariant)
      .then(makes([OnTermination, Return, Return, Stop], ""))
      .expect(world.ends == Set() and invariant)

  run initializeInPreStartIsReportedTest =
    init
      .then(makes([START_WITH_1, OnTermination, START_T, Return, Initialize], ""))
      .expect(world.ends == Set({ state: 1, handler: 1, reason: "failure" }))
      .expect(world.timers == Set() and invariant)

  run startWithForgetsTheFailureTest =
    init
      .then(makes([START_WITH_1, OnTermination, Initialize, START_WITH_1, START_T, Return, Return, Stop], ""))
      .expect(world.ends == Set({ state: 1, handler: 1, reason: "shutdown" }))
      .expect(world.timers == Set() and invariant)

  // The named timers.

  run timersWithoutInitializeTest =
    init.then(makes([START_T], "")).expect(world.timers == Set("T") and invariant)

  run timersAfterAFailedInitializeStandTest =
    init
      .then(makes([START_WITH_1, START_T, Initialize], ""))
      .expect(world.timers == Set())
      .then(makes([START_U, Return, Return], ""))
      .expect(world.timers == Set("U") and invariant)

  run stopAfterAFailedInitializeKeepsLaterTimersTest =
    init
      .then(makes([START_WITH_1, Initialize, START_U, Return, Return, Stop], ""))
      .expect(world.phase == "stopped" and world.timers == Set("U") and invariant)

  run longStartKeepsEarlierTimersTest =
    init
      .then(makes([START_T, REFUSE_U], ""))
      .expect(world.phase == "failed" and world.timers == Set("T") and invariant)

  run refusedStartTakesTheOldTimerBackTest =
    init
      .then(makes([START_T, START_U, REFUSE_T], ""))
      .expect(world.phase == "failed" and world.timers == Set("U") and invariant)

  run failedInitializeBeforeLongStartIsHeardTest =
    init
      .then(makes([START_WITH_1, OnTermination, Initialize], ""))
      .expect(world.ends == Set({ state: 1, handler: 1, reason: "failure" }))
      .then(makes([START_U, REFUSE_T], ""))
      .expect(world.phase == "failed" and world.timers == Set("U") and invariant)

  // The move into the first state, and its timeout.

  run lateTransHandlerIsNotCalledTest =
    init
      .then(makes([START_WITH_1, WHEN_1, OnTransition, Initialize], ""))
      .expect(world.moves == Set({ state: 1, handlers: 1 }) and invariant)
      .then(makes([OnTransition, Return, Return], ""))
      .expect(world.moves == Set() and invariant)

  run lateStateTimeoutIsNotArmedTest =
    init
      .then(makes([START_WITH_1, WHEN_1, Initialize, WHEN_1_FOR_A_TIME, Return, Return], ""))
      .expect(world.timeouts == 0 and world.timeoutFuture == "none" and invariant)

  run lateStartWithKeepsInitialStateTest =
    init
      .then(makes([START_WITH_1, WHEN_1_FOR_A_TIME, OnTransition, Initialize], ""))
      .expect(world.moves == Set({ state: 1, handlers: 1 }))
      .then(makes([START_WITH_2, Return, Return], ""))
      .expect(world.state == 2 and world.timeouts == 1 and invariant)

  run throwKeepsWhatTheConstructorDidTest =
    init
      .then(makes([START_WITH_1, WHEN_1_FOR_A_TIME, OnTransition, START_T, Initialize, Throw], ""))
      .expect(world.phase == "failed" and world.timers == Set("T") and world.timeouts == 1 and invariant)

  run secondInitializeArmsAnotherTimeoutTest =
    init
      .then(makes([START_WITH_1, WHEN_1_FOR_A_TIME, Initialize, OnTransition, Initialize], ""))
      .expect(world.moves == Set({ state: 1, handlers: 1 }) and world.timeouts == 2)
      .then(makes([Return, Return, Stop], ""))
      .expect(world.timeouts == 1 and world.timeoutFuture == "cancelled" and invariant)

  run endedStateIsEnteredSilentlyTest =
    init
      .then(makes([START_WITH_1, OnTransition, Initialize, WHEN_1_FOR_A_TIME, Initialize], ""))
      .expect(world.moves == Set() and world.timeouts == 1 and invariant)

  // Negative controls.

  action makesLate(calls: List[Call], defect: str): bool = calls.length().reps(i => takeLate(calls[i], defect))

  run bugLateHandlerTest =
    init
      .then(makesLate([START_WITH_1, Initialize, OnTermination, Return], "initialize waits"))
      .expect(world.ends == Set({ state: 1, handler: 1, reason: "failure" }) and not(anEndIsHeardOnce))

  run bugLateTransHandlerTest =
    init
      .then(makesLate([START_WITH_1, WHEN_1, Initialize, OnTransition, Return], "initialize waits"))
      .expect(world.moves == Set({ state: 1, handlers: 1 }) and not(aMoveIsHeardAtTheCall))

  run bugLateStateTimeoutTest =
    init
      .then(makesLate([START_WITH_1, WHEN_1, Initialize, WHEN_1_FOR_A_TIME, Return], "initialize waits"))
      .expect(world.timeouts == 1 and not(timeoutsActAtTheCall))

  run bugLateStartWithTest =
    init
      .then(makesLate([START_WITH_1, Initialize, WHEN_2, OnTransition, START_WITH_2, Return], "initialize waits"))
      .expect(world.moves == Set({ state: 2, handlers: 1 }) and not(aMoveIsHeardAtTheCall))

  run bugInitializeWaitsTest =
    init
      .then(makesLate([START_WITH_1, WHEN_1_FOR_A_TIME, OnTransition, Initialize], "initialize waits"))
      .expect(not(aMoveIsHeardAtTheCall) and not(timeoutsActAtTheCall))
      .then(takeLate(Throw, "initialize waits"))
      .expect(world.timeouts == 0)

  run bugTimersWaitTest =
    init
      .then(takeLate(START_T, "calls wait"))
      .expect(not(timersActAtTheCall))
      .then(takeLate(Throw, "calls wait"))
      .expect(world.timers == Set())

  run bugLateInitializeUnreportedTest =
    init
      .then(makes([START_WITH_1, OnTermination, Return, Initialize], "nobody hears preStart"))
      .expect(world.ends == Set() and not(anEndIsHeardOnce))

  run bugKeepsTimersTest =
    init
      .then(makes([START_WITH_1, START_T, Initialize], "an end keeps the timers"))
      .expect(world.timers == Set("T") and not(timersActAtTheCall))

  run bugStopEndsLaterTimersTest =
    init
      .then(makes([START_WITH_1, Initialize, START_U, Return, Return, Stop], "ends twice"))
      .expect(world.timers == Set() and not(timersActAtTheCall))

  run bugLongDropsEarlierTest =
    init
      .then(makes([START_T, REFUSE_U], "a throw drops the timers"))
      .expect(world.timers == Set() and not(timersActAtTheCall))

  run bugStartWithKeepsTheReasonTest =
    init
      .then(makes([START_WITH_1, OnTermination, Initialize, START_WITH_1], "startWith keeps the reason"))
      .expect(not(aReasonStaysUntilStartWith))
      .then(makes([Return, Return, Stop], "startWith keeps the reason"))
      .expect(world.ends == Set())

  run bugEndedStateIsHeardTest =
    init
      .then(makes([START_WITH_1, OnTransition, Initialize, WHEN_1, Initialize], "an ended state is heard"))
      .expect(world.moves == Set({ state: 1, handlers: 1 }) and not(aMoveIsHeardAtTheCall))

  run bugTimeoutReplacesTheLastTest =
    init
      .then(makes([START_WITH_1, WHEN_1_FOR_A_TIME, Initialize, Initialize], "a timeout replaces the last"))
      .expect(world.timeouts == 1 and not(timeoutsActAtTheCall))
}

// The proof by induction, for walks of any length. A trace starts with a new
// machine, or in any world at all, and from there it makes one call.
module fsm_construction_induction {
  import fsm_construction as machine

  // The trace has started in any world, and has not made its call.
  var isAnywhere: bool

  action anywhere = {
    nondet phase = Set("constructor", "preStart", "running", "stopped", "failed").oneOf()
    nondet state = machine::STATES.union(Set(0)).oneOf()
    nondet reason = Set("", "failure", "shutdown").oneOf()
    nondet known = machine::STATES.powerset().oneOf()
    nondet timed = machine::STATES.powerset().oneOf()
    nondet termination = 0.to(machine::MAX_HANDLERS).oneOf()
    nondet transitions = 0.to(machine::MAX_HANDLERS).oneOf()
    nondet timers = machine::NAMES.powerset().oneOf()
    nondet timeouts = Int.oneOf()
    nondet timeoutFuture = Set("none", "stands", "cancelled").oneOf()
    all {
      machine::last' = machine::Init,
      machine::before' = machine::NEW_MACHINE,
      machine::world' = {
        phase: phase,
        state: state,
        reason: reason,
        known: known,
        timed: timed,
        termination: termination,
        transitions: transitions,
        timers: timers,
        timeouts: timeouts,
        timeoutFuture: timeoutFuture,
        moves: Set(),
        ends: Set(),
      },
      machine::waits' = List(),
    }
  }

  action init = any {
    all { isAnywhere' = false, machine::init },
    all { isAnywhere' = true, anywhere },
  }

  action step = all { isAnywhere, isAnywhere' = false, machine::step }

  // `isAnywhere or ...`. The checker takes the parts of a `forall` one by one,
  // which is quicker.
  val invariant = (if (isAnywhere) Set() else Set(true)).forall(_ => machine::invariant)
}
