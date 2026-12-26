// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint spec of the ActorGraphInterpreter runtime driver
// (Pekko v2.0.0: ActorGraphInterpreter.scala:624-868,944-1082, PhasedFusingActorMaterializer.scala:475-596,829-875).
//
// The actor takes one message per turn, and every message has the whole event limit
// (ActorGraphInterpreter.scala:1047-1050). A shell that spent it goes on in a ResumeShell of its own
// (:804-808,860). Resume drains only the events that the actor sent to itself (:1012-1025).
module actor_graph_interpreter_driver {
  pure val SYNC_LIMIT = 2

  // Cancel is the callback that carries the downstream cancellation of the replay graph. Pekko's own
  // Cancel is a SimpleBoundaryEvent (:73-78,350-355) and does not cost a callback.
  type Message = AsyncInput | Cancel | ResumeShell | TimerTick | Resume

  // The one connection between the source and the boundary stage. Ready: the source may push.
  type Port = Idle | PullQueued | Ready | PushQueued

  type Action =
    | Init | StartAfterDelay | MissingClock | OwnershipRefused | DelayElapsed | EnqueueShortCircuit
    | StartDriver | EnqueueAsyncInput | ScheduleStageTimer | ClockAdvanceDue | BoundaryRequest
    | BoundaryCancel | TakeTurn | CompleteGraph | AbortDriver | Stutter

  type State = {
    driverState: str,
    mailbox: List[Message],
    port: Port,
    asyncPending: int,
    wakeScheduled: bool,
    timerArmed: bool,
    timerDue: bool,
    boundaryDemand: int,
    boundaryCancelled: bool,
    // What the last turn left of the limit, and the callbacks, timers and events that it ran.
    currentLimit: int,
    ran: int,
    pendingEvents: int,
    deliveredCount: int,
    timerFires: int,
    aborted: bool,
    postStopCount: int,
    shortCircuit: int,
    // A Resume turn alternates between firing due timers and not, so neither starves the other (#356).
    resumeFireTimers: bool,
    // The Resume turns that passed over a due timer in a row.
    passedOver: int,
  }

  var state: State
  var lastAction: Action

  pure val created: State = {
    driverState: "Created", mailbox: [], port: Idle, asyncPending: 0, wakeScheduled: false,
    timerArmed: false, timerDue: false, boundaryDemand: 0, boundaryCancelled: false,
    currentLimit: SYNC_LIMIT, ran: 0, pendingEvents: 0, deliveredCount: 0, timerFires: 0,
    aborted: false, postStopCount: 0, shortCircuit: 0, resumeFireTimers: true, passedOver: 0,
  }

  pure def least(x: int, y: int): int = if (x < y) x else y

  pure def waits(s: State, message: Message): bool = s.mailbox.select(m => m == message) != []

  pure def eventQueued(s: State): bool = s.port == PullQueued or s.port == PushQueued

  // What an observer of the mailbox and of the connection sees.
  pure def observed(s: State): State =
    { ...s, wakeScheduled: s.mailbox != [], pendingEvents: if (eventQueued(s)) 1 else 0 }

  // Runs the queued event while the limit lasts. A push takes one of the demand, and the boundary
  // pulls again while demand is left. The cancelled subscriber rejects the element, and the boundary
  // sees the unconsumed demand and pulls again.
  pure def runEvent(s: State): State = {
    val charged = { ...s, currentLimit: s.currentLimit - 1, ran: s.ran + 1 }
    if (s.currentLimit == 0) s
    else match s.port {
      | PullQueued => { ...charged, port: Ready }
      | PushQueued =>
        if (s.boundaryCancelled) { ...charged, port: PullQueued }
        else {
          ...charged,
          port: if (s.boundaryDemand > 1) PullQueued else Idle,
          boundaryDemand: s.boundaryDemand - 1,
          deliveredCount: least(s.deliveredCount + 1, 2),
        }
      | Idle => s
      | Ready => s
    }
  }

  // Apalache copies the argument of an operator to every place that reads it, but keeps a `val` once.
  // So this and the definitions below name each state before they pass it on. With nested calls, one
  // turn grew too large for the time limit of `quint verify`.
  pure def runEvents(s: State): State = {
    val first = runEvent(s)
    runEvent(first)
  }

  // The source callback and the timer handler push one element if the source may push.
  pure def pushed(s: State): Port = if (s.port == Ready) PushQueued else s.port

  // An AsyncInput costs one of the limit, and its events the rest (ActorGraphInterpreter.scala:624-650).
  pure def runCallback(s: State): State = {
    val left = s.currentLimit - 1
    val called = { ...s, asyncPending: s.asyncPending - 1, port: pushed(s), currentLimit: left, ran: 1 }
    runEvents(called)
  }

  pure def fireDueTimer(s: State): State = {
    val leftByTimer = s.currentLimit - 1
    val fired = if (s.timerDue) {
      ...s, timerArmed: false, timerDue: false, timerFires: least(s.timerFires + 1, 2),
      port: pushed(s), currentLimit: leftByTimer, ran: 1,
    } else s
    runEvents(fired)
  }

  pure def stopped(s: State): State = {
    ...s, driverState: "Stopped", mailbox: [], port: Idle, asyncPending: 0, timerArmed: false,
    timerDue: false, postStopCount: s.postStopCount + 1, shortCircuit: 0, resumeFireTimers: true,
    passedOver: 0,
  }

  // Cancel reuses a queued pull or enqueues one event if the pull already ran
  // (GraphInterpreter.scala:920-934,651-673). Both paths cost one callback and one event. The
  // cancellation ends both stages, so the driver stops.
  pure def runCancel(s: State): State =
    { ...stopped(s), boundaryDemand: 0, currentLimit: s.currentLimit - 2, ran: 2 }

  // A timer turn fires due timers before the backlog spends the limit (#511).
  pure def runBacklog(s: State): State = {
    val timersFirst = s.resumeFireTimers and s.timerDue
    val fired = if (timersFirst) fireDueTimer(s) else s
    val drained = least(fired.currentLimit, s.shortCircuit)
    val left = s.shortCircuit - drained
    {
      ...fired,
      shortCircuit: left,
      currentLimit: fired.currentLimit - drained,
      ran: fired.ran + drained,
      resumeFireTimers: if (left > 0) not(s.resumeFireTimers) else true,
      passedOver: if (s.timerDue and not(timersFirst)) s.passedOver + 1 else 0,
    }
  }

  // What a turn that goes on sends to the actor itself: ResumeShell for a queued event
  // (ActorGraphInterpreter.scala:804-808,860), Resume for a backlog (:1012-1025), and a tick for a timer
  // that came due while other messages were first.
  pure def finishTurn(s: State): State = {
    val shells = if (eventQueued(s)) s.mailbox.append(ResumeShell) else s.mailbox
    val ticks = s.timerDue and not(waits(s, TimerTick))
    {
      ...s,
      mailbox:
        if (s.shortCircuit > 0) shells.append(Resume)
        else if (ticks) shells.append(TimerTick)
        else shells,
    }
  }

  pure def turn(s: State): State = {
    val fresh = { ...s, mailbox: s.mailbox.tail(), currentLimit: SYNC_LIMIT, ran: 0 }
    val worked = match s.mailbox.head() {
      | AsyncInput => runCallback(fresh)
      | Cancel => runCancel(fresh)
      | ResumeShell => runEvents(fresh)
      | TimerTick => fireDueTimer(fresh)
      | Resume => runBacklog(fresh)
    }
    // Cancel leaves no event, no backlog and no due timer, so a stopped driver sends nothing.
    finishTurn(worked)
  }

  action init = all { state' = created, lastAction' = Init }

  // The events queued before the start wait for a Resume.
  action startDriver = all {
    state.driverState == "Created",
    val backlog = state.shortCircuit > 0
    state' = observed({
      ...state, driverState: "Running", resumeFireTimers: not(backlog),
      mailbox: if (backlog) [Resume] else [],
    }),
    lastAction' = StartDriver,
  }

  // onAsyncInput posts the event at once (ActorGraphInterpreter.scala:695-703).
  action enqueueAsyncInput = all {
    state.driverState == "Running", state.shortCircuit == 0, state.asyncPending < 2,
    val posted = state.mailbox.append(AsyncInput)
    state' = observed({ ...state, asyncPending: state.asyncPending + 1, mailbox: posted }),
    lastAction' = EnqueueAsyncInput,
  }

  action scheduleStageTimer = all {
    state.driverState == "Created" or state.driverState == "Running", state.mailbox == [],
    not(state.timerArmed),
    state' = { ...state, timerArmed: true },
    lastAction' = ScheduleStageTimer,
  }

  // The scheduler of the host ticks an actor at rest. Otherwise the turn before it sends the tick.
  action clockAdvanceDue = all {
    state.driverState == "Running", state.timerArmed, not(state.timerDue),
    state' = observed({
      ...state, timerDue: true, mailbox: if (state.mailbox == []) [TimerTick] else state.mailbox,
    }),
    lastAction' = ClockAdvanceDue,
  }

  // The request and the pull that it causes run to the end, as no other message waits.
  action boundaryRequest = all {
    state.driverState == "Running", state.mailbox == [], not(state.boundaryCancelled),
    state.boundaryDemand < 2,
    state' = { ...state, boundaryDemand: state.boundaryDemand + 1, port: Ready },
    lastAction' = BoundaryRequest,
  }

  action boundaryCancel = all {
    state.driverState == "Running", state.shortCircuit == 0, not(state.boundaryCancelled),
    val sent = state.mailbox.append(Cancel)
    state' = observed({ ...state, boundaryDemand: 0, boundaryCancelled: true, mailbox: sent }),
    lastAction' = BoundaryCancel,
  }

  action enqueueShortCircuit = all {
    state.driverState == "Created", state.shortCircuit < 5,
    state' = { ...state, shortCircuit: state.shortCircuit + 1 },
    lastAction' = EnqueueShortCircuit,
  }

  action takeTurn = all {
    state.driverState == "Running", state.mailbox != [],
    val after = turn(state)
    state' = observed(after),
    lastAction' = TakeTurn,
  }

  action completeGraph = all {
    state.driverState == "Running", state.mailbox == [], not(state.timerArmed),
    state' = observed(stopped(state)),
    lastAction' = CompleteGraph,
  }

  action abortDriver = all {
    state.driverState == "Running",
    state' = observed({ ...stopped(state), boundaryDemand: 0, aborted: true }),
    lastAction' = AbortDriver,
  }

  // Given a fresh host, refuse an untimed delay or an island the supervisor cannot own.
  // With a clock, upstream must stay open until the delayed callback runs (GraphStage.scala:777-785).
  action hostIsland(label: Action, hasClock: bool, ownsIsland: bool): bool = all {
    lastAction == Init,
    val hosted = hasClock and ownsIsland
    state' = { ...created, driverState: if (hosted) "PendingCancel" else "Refused" },
    lastAction' = label,
  }

  action startAfterDelay = hostIsland(StartAfterDelay, true, true)
  action missingClock = hostIsland(MissingClock, false, true)
  action ownershipRefused = hostIsland(OwnershipRefused, true, false)

  action delayElapsed = all {
    state.driverState == "PendingCancel",
    state' = { ...state, driverState: "Stopped", boundaryCancelled: true, postStopCount: state.postStopCount + 1 },
    lastAction' = DelayElapsed,
  }

  action stutter = all {
    state.driverState == "Stopped" or state.driverState == "Refused",
    state' = state,
    lastAction' = Stutter,
  }

  action step = any {
    startAfterDelay, missingClock, ownershipRefused, delayElapsed,
    enqueueShortCircuit, startDriver, enqueueAsyncInput, scheduleStageTimer, clockAdvanceDue,
    boundaryRequest, boundaryCancel, takeTurn, completeGraph, abortDriver, stutter,
  }

  val running = state.driverState == "Running"
  // Every callback has a message of its own (ActorGraphInterpreter.scala:695-703).
  val noLostAsyncWake = running implies state.mailbox.select(m => m == AsyncInput).length() == state.asyncPending
  val cancelKeepsItsTurn = (running and state.boundaryCancelled) implies waits(state, Cancel)
  val suspendedRequiresResume = (running and state.pendingEvents > 0) implies waits(state, ResumeShell)
  val backlogRequiresResume = (running and state.shortCircuit > 0) implies waits(state, Resume)
  val dueTimerHasATurn = (running and state.timerDue) implies state.mailbox != []
  // A turn starts with the whole limit and charges all that it runs.
  val turnChargesAll = lastAction == TakeTurn implies state.currentLimit + state.ran == SYNC_LIMIT
  val waitingWorkSpendsTheLimit =
    (lastAction == TakeTurn and (state.pendingEvents > 0 or state.shortCircuit > 0)) implies state.currentLimit == 0
  val budgetBounded = state.currentLimit >= 0 and state.currentLimit <= SYNC_LIMIT
  val postStopAtMostOnce = state.postStopCount <= 1
  val stoppedClearsDriverState = state.driverState == "Stopped" implies
    (not(state.wakeScheduled) and not(state.timerArmed) and state.pendingEvents == 0)
  val abruptStopRunsPostStop = state.aborted implies (state.driverState == "Stopped" and state.postStopCount == 1)
  val cancelledHasZeroDemand = state.boundaryCancelled implies state.boundaryDemand == 0
  val timerDueRequiresArmed = state.timerDue implies state.timerArmed
  val noStarvedTimerOnResume = state.passedOver <= 1
  val delayPending = lastAction == StartAfterDelay implies
    (state.driverState == "PendingCancel" and not(state.boundaryCancelled) and state.postStopCount == 0)
  val delayDelivered = lastAction == DelayElapsed implies
    (state.driverState == "Stopped" and state.boundaryCancelled and state.postStopCount == 1)
  val admissionFailed = (lastAction == MissingClock or lastAction == OwnershipRefused) implies state.driverState == "Refused"
  val completionStopsActor = lastAction == CompleteGraph implies state.driverState == "Stopped"
  val invariant = all {
    delayPending, delayDelivered, admissionFailed, completionStopsActor, noLostAsyncWake, cancelKeepsItsTurn,
    suspendedRequiresResume, backlogRequiresResume, dueTimerHasATurn, turnChargesAll, waitingWorkSpendsTheLimit,
    budgetBounded, postStopAtMostOnce, stoppedClearsDriverState, abruptStopRunsPostStop, cancelledHasZeroDemand,
    timerDueRequiresArmed, noStarvedTimerOnResume,
  }

  run afterDelayTest = init.then(startAfterDelay).then(delayElapsed).expect(delayDelivered)
  run missingClockTest = init.then(missingClock).expect(admissionFailed)
  run ownershipRefusedTest = init.then(ownershipRefused).expect(admissionFailed)
  run asyncInputPostedTest = init.then(startDriver).then(enqueueAsyncInput).expect(state.wakeScheduled and invariant)
  run asyncCallbackAutoProgressTest = init.then(startDriver).then(boundaryRequest).then(enqueueAsyncInput)
    .then(takeTurn).expect(state.deliveredCount == 1 and state.currentLimit == 0 and not(state.wakeScheduled))
    .then(completeGraph).expect(state.driverState == "Stopped" and state.postStopCount == 1 and not(state.aborted))
  run stageTimerAutoFireTest = init.then(startDriver).then(scheduleStageTimer).then(clockAdvanceDue)
    .then(takeTurn).expect(state.timerFires == 1 and state.currentLimit == 1 and not(state.timerArmed))
    .then(completeGraph).expect(state.driverState == "Stopped" and state.postStopCount == 1)
  run cancelPostedTest = init.then(startDriver).then(boundaryCancel).expect(state.wakeScheduled and invariant)
  run boundaryDemandAndCancelTest = init.then(startDriver).then(boundaryRequest).then(boundaryCancel)
    .then(takeTurn).expect(state.driverState == "Stopped" and state.boundaryCancelled and state.currentLimit == 0 and state.postStopCount == 1)
  run eachInputHasTheFullLimitTest = init.then(startDriver).then(boundaryRequest)
    .then(enqueueAsyncInput).then(enqueueAsyncInput)
    .then(takeTurn).expect(state.asyncPending == 1 and state.currentLimit == 0 and state.wakeScheduled)
    .then(takeTurn).expect(state.asyncPending == 0 and state.currentLimit == 1 and not(state.wakeScheduled))
    .then(completeGraph).expect(state.driverState == "Stopped" and state.deliveredCount == 1)
  run timerSyncLimitResumeTest = init.then(startDriver).then(boundaryRequest).then(boundaryRequest)
    .then(scheduleStageTimer).then(clockAdvanceDue)
    .then(takeTurn).expect(state.timerFires == 1 and state.pendingEvents == 1 and state.currentLimit == 0)
    .then(takeTurn).expect(state.pendingEvents == 0 and state.currentLimit == 1 and not(state.wakeScheduled))
    .then(completeGraph).expect(state.driverState == "Stopped" and state.deliveredCount == 1)
  run cancelQueuedPullTest = init.then(startDriver).then(boundaryRequest).then(boundaryRequest)
    .then(scheduleStageTimer).then(clockAdvanceDue).then(boundaryCancel)
    .then(takeTurn).expect(state.timerFires == 1 and state.deliveredCount == 0 and state.pendingEvents == 1)
    .then(takeTurn).expect(state.driverState == "Stopped" and state.pendingEvents == 0 and state.currentLimit == 0)
  run cancelAsyncPullTest = init.then(startDriver).then(boundaryRequest).then(boundaryRequest)
    .then(enqueueAsyncInput).then(takeTurn)
    .then(boundaryCancel).expect(state.pendingEvents == 1)
    .then(takeTurn).expect(state.driverState == "Running" and state.pendingEvents == 0 and state.currentLimit == 1)
    .then(takeTurn).expect(state.driverState == "Stopped" and state.currentLimit == 0)
  run cancelBehindSourceTest = init.then(startDriver).then(boundaryRequest).then(boundaryRequest)
    .then(enqueueAsyncInput).then(enqueueAsyncInput).then(takeTurn).then(boundaryCancel)
    .then(takeTurn).expect(state.asyncPending == 0 and state.pendingEvents == 0 and state.currentLimit == 0)
    .then(takeTurn).expect(state.driverState == "Running" and state.currentLimit == 2)
    .then(takeTurn).expect(state.driverState == "Stopped" and state.currentLimit == 0 and state.postStopCount == 1)
  run cancelBehindSourceWithTimerTest = init.then(startDriver).then(scheduleStageTimer)
    .then(boundaryRequest).then(boundaryRequest).then(enqueueAsyncInput).then(enqueueAsyncInput)
    .then(takeTurn).then(boundaryCancel).then(clockAdvanceDue)
    .then(takeTurn).expect(state.asyncPending == 0 and state.timerDue)
    .then(takeTurn).expect(state.driverState == "Running" and state.timerDue)
    .then(takeTurn).expect(state.driverState == "Stopped" and state.timerFires == 0 and state.deliveredCount == 1)
  run dueTimerTicksTest = init.then(startDriver).then(scheduleStageTimer).then(enqueueAsyncInput).then(clockAdvanceDue)
    .then(takeTurn).expect(state.asyncPending == 0 and state.timerDue and state.wakeScheduled)
  run timerDueBehindInputsTest = init.then(startDriver).then(scheduleStageTimer).then(boundaryRequest)
    .then(enqueueAsyncInput).then(enqueueAsyncInput).then(clockAdvanceDue)
    .then(takeTurn).expect(state.deliveredCount == 1 and state.timerFires == 0)
    .then(takeTurn).expect(state.asyncPending == 0 and state.timerFires == 0)
    .then(takeTurn).expect(state.timerFires == 1 and state.currentLimit == 1 and not(state.wakeScheduled))
    .then(completeGraph).expect(state.driverState == "Stopped" and state.postStopCount == 1)
  run dueTimerBeforeBacklogTest = init.then(scheduleStageTimer).then(5.reps(_ => enqueueShortCircuit)).then(startDriver)
    .then(clockAdvanceDue)
    .then(takeTurn).expect(state.shortCircuit == 3 and state.timerFires == 0)
    .then(takeTurn).expect(state.shortCircuit == 2 and state.timerFires == 1)
  run shortCircuitTimerOnResumeTest = init.then(scheduleStageTimer).then(5.reps(_ => enqueueShortCircuit)).then(startDriver)
    .then(clockAdvanceDue).then(takeTurn).then(takeTurn)
    .then(takeTurn).expect(state.shortCircuit == 0 and state.timerFires == 1 and not(state.wakeScheduled))
    .then(completeGraph).expect(state.driverState == "Stopped" and state.postStopCount == 1)
  run abruptShutdownAbortsLiveGraphTest = init.then(startDriver).then(scheduleStageTimer)
    .then(abortDriver).expect(state.driverState == "Stopped" and state.aborted and state.postStopCount == 1 and not(state.timerArmed))
}

// The start states of `quint verify`: one step of every kind from eight states deep in a run.
//
// This is a bounded check and no proof by induction: it covers these states and what one step makes
// of them, not every reachable state. Longer runs are covered by the simulation of `invariant` alone.
// The start from every state that an inductive invariant allows, with a free mailbox of seven
// messages, did not fit the time limit of CI.
//
// Every state is written out, and the run of the same name shows that it is reachable. `quint test`
// needs `--main=actor_graph_interpreter_driver_induction` for these runs.
module actor_graph_interpreter_driver_induction {
  import actor_graph_interpreter_driver as driver

  type Checkpoint = { state: driver::State, lastAction: driver::Action }

  pure val started: driver::State = { ...driver::created, driverState: "Running" }

  // Every host action, and the backlog before the start.
  pure val fresh: Checkpoint = { state: driver::created, lastAction: driver::Init }

  // An actor at rest whose source may push.
  pure val active: Checkpoint = {
    state: { ...started, port: driver::Ready, boundaryDemand: 1 }, lastAction: driver::BoundaryRequest,
  }

  // Two callbacks, each with a message of its own (ActorGraphInterpreter.scala:695-703).
  pure val boundaryEvents: Checkpoint = {
    state: {
      ...started, mailbox: [driver::AsyncInput, driver::AsyncInput], wakeScheduled: true,
      port: driver::Ready, asyncPending: 2, boundaryDemand: 2,
    },
    lastAction: driver::EnqueueAsyncInput,
  }

  // The callback spent the limit and left a pull behind its push (ActorGraphInterpreter.scala:804-808,860).
  pure val suspended: Checkpoint = {
    state: {
      ...started, mailbox: [driver::ResumeShell], wakeScheduled: true, port: driver::PullQueued,
      timerArmed: true, boundaryDemand: 1, currentLimit: 0, ran: 2, pendingEvents: 1, deliveredCount: 1,
    },
    lastAction: driver::TakeTurn,
  }

  pure val timerTick: Checkpoint = {
    state: {
      ...started, mailbox: [driver::TimerTick], wakeScheduled: true, port: driver::Ready,
      timerArmed: true, timerDue: true, boundaryDemand: 2,
    },
    lastAction: driver::ClockAdvanceDue,
  }

  // The ResumeShells of two turns, with Cancel between them.
  pure val twoShells: Checkpoint = {
    state: {
      ...started, mailbox: [driver::ResumeShell, driver::Cancel, driver::ResumeShell], wakeScheduled: true,
      port: driver::PullQueued, boundaryCancelled: true, currentLimit: 0, ran: 2, pendingEvents: 1,
      deliveredCount: 1, timerFires: 1,
    },
    lastAction: driver::TakeTurn,
  }

  // The first Resume passed over the due timer (ActorGraphInterpreter.scala:1012-1025).
  pure val backlog: Checkpoint = {
    state: {
      ...started, mailbox: [driver::Resume], wakeScheduled: true, timerArmed: true, timerDue: true,
      currentLimit: 0, ran: 2, shortCircuit: 3, passedOver: 1,
    },
    lastAction: driver::TakeTurn,
  }

  pure val cancelling: Checkpoint = {
    state: {
      ...started, mailbox: [driver::Cancel], wakeScheduled: true, port: driver::Ready, boundaryCancelled: true,
    },
    lastAction: driver::BoundaryCancel,
  }

  action startAt(c: Checkpoint): bool = all {
    driver::state' = c.state,
    driver::lastAction' = c.lastAction,
  }

  action init = any {
    startAt(fresh), startAt(active), startAt(boundaryEvents), startAt(suspended),
    startAt(timerTick), startAt(twoShells), startAt(backlog), startAt(cancelling),
  }

  action step = driver::step

  val inductive = driver::invariant

  def isAt(c: Checkpoint): bool = driver::state == c.state and driver::lastAction == c.lastAction

  run freshTest = driver::init.expect(isAt(fresh))
  run activeTest = driver::init.then(driver::startDriver).then(driver::boundaryRequest).expect(isAt(active))
  run boundaryEventsTest = driver::init.then(driver::startDriver)
    .then(driver::boundaryRequest).then(driver::boundaryRequest)
    .then(driver::enqueueAsyncInput).then(driver::enqueueAsyncInput).expect(isAt(boundaryEvents))
  run suspendedTest = driver::init.then(driver::startDriver).then(driver::scheduleStageTimer)
    .then(driver::boundaryRequest).then(driver::boundaryRequest)
    .then(driver::enqueueAsyncInput).then(driver::takeTurn).expect(isAt(suspended))
  run timerTickTest = driver::init.then(driver::startDriver).then(driver::scheduleStageTimer)
    .then(driver::boundaryRequest).then(driver::boundaryRequest)
    .then(driver::clockAdvanceDue).expect(isAt(timerTick))
  run twoShellsTest = driver::init.then(driver::startDriver).then(driver::scheduleStageTimer)
    .then(driver::boundaryRequest).then(driver::boundaryRequest).then(driver::clockAdvanceDue)
    .then(driver::enqueueAsyncInput).then(driver::enqueueAsyncInput).then(driver::takeTurn)
    .then(driver::boundaryCancel).then(driver::takeTurn).then(driver::takeTurn).expect(isAt(twoShells))
  run backlogTest = driver::init.then(driver::scheduleStageTimer).then(5.reps(_ => driver::enqueueShortCircuit))
    .then(driver::startDriver).then(driver::clockAdvanceDue).then(driver::takeTurn).expect(isAt(backlog))
  run cancellingTest = driver::init.then(driver::startDriver).then(driver::boundaryRequest)
    .then(driver::boundaryCancel).expect(isAt(cancelling))
}

// Refine the synchronous boundary and shell callbacks hidden by the hosted driver turns.
// The subscriber can reenter request before the materializer installs either hook.
// post_stop schedules a timer before the shell returns, without waiting for Drop.
module driver_lifecycle_replay {
  var cancelled: bool
  var errors: int
  var hooksInstalled: bool
  var notifications: int
  var stopping: bool
  var aborted: bool
  var queued: int
  var stopped: bool

  action init = all {
    cancelled' = false, errors' = 0, hooksInstalled' = false, notifications' = 0,
    stopping' = false, aborted' = false, queued' = 0, stopped' = false,
  }

  action keepShell = all {
    stopping' = stopping, aborted' = aborted, queued' = queued, stopped' = stopped,
  }
  action keepBoundary = all {
    cancelled' = cancelled, errors' = errors, hooksInstalled' = hooksInstalled, notifications' = notifications,
  }

  action requestZeroOnSubscribe = all {
    not(hooksInstalled), not(cancelled), not(stopping), not(stopped),
    cancelled' = true, errors' = errors + 1, hooksInstalled' = false, notifications' = notifications, keepShell,
  }
  action installHooks = all {
    cancelled, not(hooksInstalled), hooksInstalled' = true, cancelled' = cancelled, errors' = errors,
    notifications' = if (cancelled) notifications + 1 else notifications, keepShell,
  }

  action postStop(abort: bool): bool = all {
    not(cancelled), not(stopping), not(stopped), keepBoundary,
    stopping' = true, aborted' = abort, queued' = queued + 1, stopped' = false,
  }
  action shutdown = all {
    stopping, keepBoundary, stopping' = false, aborted' = aborted, stopped' = true,
    queued' = 0,
  }

  action step = any {
    requestZeroOnSubscribe, installHooks, postStop(false), postStop(true), shutdown,
    all { hooksInstalled or stopped, keepBoundary, keepShell },
  }
  val lateCancelDelivered = (hooksInstalled and cancelled) implies notifications == 1
  val noTimerAfterShutdown = stopped implies queued == 0
  val invariant = lateCancelDelivered and noTimerAfterShutdown

  run lateCancelTest = init.then(requestZeroOnSubscribe).then(installHooks)
    .expect(errors == 1 and cancelled and hooksInstalled and lateCancelDelivered)
  run completeTimerTest = init.then(postStop(false)).then(shutdown)
    .expect(stopped and not(aborted) and noTimerAfterShutdown)
  run abortTimerTest = init.then(postStop(true)).then(shutdown)
    .expect(stopped and aborted and noTimerAfterShutdown)
}
