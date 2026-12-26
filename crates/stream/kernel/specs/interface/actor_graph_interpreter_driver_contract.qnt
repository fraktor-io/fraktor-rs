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

  pure def runEvents(s: State): State = runEvent(runEvent(s))

  // The source callback and the timer handler push one element if the source may push.
  pure def pushed(s: State): Port = if (s.port == Ready) PushQueued else s.port

  // An AsyncInput costs one of the limit, and its events the rest (ActorGraphInterpreter.scala:624-650).
  pure def runCallback(s: State): State = {
    val left = s.currentLimit - 1
    runEvents({ ...s, asyncPending: s.asyncPending - 1, port: pushed(s), currentLimit: left, ran: 1 })
  }

  pure def fireDueTimer(s: State): State = {
    val leftByTimer = s.currentLimit - 1
    if (s.timerDue) runEvents({
      ...s, timerArmed: false, timerDue: false, timerFires: least(s.timerFires + 1, 2),
      port: pushed(s), currentLimit: leftByTimer, ran: 1,
    }) else runEvents(s)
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
    match s.mailbox.head() {
      | AsyncInput => finishTurn(runCallback(fresh))
      | Cancel => runCancel(fresh)
      | ResumeShell => finishTurn(runEvents(fresh))
      | TimerTick => finishTurn(fireDueTimer(fresh))
      | Resume => finishTurn(runBacklog(fresh))
    }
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
    state' = observed(turn(state)),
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

// The proof by induction that `quint verify` checks: `isGood` holds at first, and a step from any
// state in which it holds keeps it and the contract. So the contract holds after any number of steps.
//
// The parts that the contract does not name follow from Pekko's places (ActorGraphInterpreter.scala):
// - :695-703: every callback posts one message, and the one cancellation posts the one Cancel.
// - :804-808,860: a shell mails its ResumeShell only in a turn that leaves an event queued. The limit
//   of a turn lets a push run and leaves the pull behind it, so of two callbacks or timers in a row
//   only one mails, unless a ResumeShell between them runs that pull. Cancel ends the turns, so what
//   lies behind it mails nothing.
module actor_graph_interpreter_driver_induction {
  import actor_graph_interpreter_driver as driver

  // Whether the state is still the freely chosen one.
  var isAnywhere: bool

  // The longest mailbox that `isGood` allows: two callbacks, Cancel, TimerTick and three ResumeShell.
  pure val LONGEST = 7

  // How often each message waits. `turnsAhead` are the callbacks and timers in front of Cancel, and
  // the ResumeShells are counted in front of it and behind it.
  type Tally = {
    callbacks: int, cancels: int, ticks: int, resumes: int, turnsAhead: int, shellsAhead: int, shellsBehind: int,
  }

  pure def counted(t: Tally, m: driver::Message): Tally = {
    val ahead = if (t.cancels == 0) 1 else 0
    if (m == driver::AsyncInput) { ...t, callbacks: t.callbacks + 1, turnsAhead: t.turnsAhead + ahead }
    else if (m == driver::TimerTick) { ...t, ticks: t.ticks + 1, turnsAhead: t.turnsAhead + ahead }
    else if (m == driver::Cancel) { ...t, cancels: t.cancels + 1 }
    else if (m == driver::Resume) { ...t, resumes: t.resumes + 1 }
    else { ...t, shellsAhead: t.shellsAhead + ahead, shellsBehind: t.shellsBehind + 1 - ahead }
  }

  pure def tally(mailbox: List[driver::Message]): Tally = mailbox.foldl(
    {
      callbacks: 0, cancels: 0, ticks: 0, resumes: 0, turnsAhead: 0, shellsAhead: 0, shellsBehind: 0,
    },
    (t, m) => counted(t, m)
  )

  pure def inRange(s: driver::State): bool = and {
    Set("Created", "Running", "Stopped", "Refused", "PendingCancel").contains(s.driverState),
    s.port != driver::PushQueued,
    s.boundaryDemand >= 0, s.boundaryDemand <= 2,
    s.currentLimit >= 0, s.currentLimit <= driver::SYNC_LIMIT,
    s.ran >= 0, s.ran <= driver::SYNC_LIMIT,
    s.deliveredCount >= 0, s.deliveredCount <= 2,
    s.timerFires >= 0, s.timerFires <= 2,
    s.shortCircuit >= 0, s.shortCircuit <= 5,
    s.passedOver >= 0, s.passedOver <= 1,
  }

  pure def flagsAgree(s: driver::State): bool = and {
    s == driver::observed(s),
    s.postStopCount == (if (s.driverState == "Stopped") 1 else 0),
    s.aborted implies s.driverState == "Stopped",
    s.boundaryCancelled implies s.boundaryDemand == 0,
    s.timerDue implies s.timerArmed,
    s.resumeFireTimers or (s.passedOver == 0 and s.shortCircuit > 0),
  }

  // No message, event or timer turn is left where no turn runs.
  pure def restsUnlessRunning(s: driver::State): bool = s.driverState != "Running" implies and {
    s.mailbox == [], s.port == driver::Idle, s.asyncPending == 0, not(s.timerDue),
    s.resumeFireTimers, s.passedOver == 0,
    s.driverState == "Created" or (s.shortCircuit == 0 and not(s.timerArmed)),
    s.driverState == "Stopped" or (s.boundaryDemand == 0 and not(s.boundaryCancelled)),
  }

  pure def messagesWaitOnce(s: driver::State, t: Tally): bool = and {
    t.callbacks == s.asyncPending, t.callbacks <= 2,
    t.cancels == (if (s.boundaryCancelled) 1 else 0),
    t.resumes == (if (s.shortCircuit > 0) 1 else 0),
    t.ticks <= 1,
    s.timerDue implies s.mailbox != [],
    t.shellsAhead <= 1, t.shellsBehind <= 2,
    s.port == driver::PullQueued implies t.shellsAhead + t.shellsBehind > 0,
  }

  // The backlog of the start is drained before anything else is posted.
  pure def backlogIsAlone(s: driver::State): bool = s.shortCircuit > 0 implies and {
    s.mailbox == [driver::Resume], s.port == driver::Idle, s.boundaryDemand == 0,
  }

  pure def demandHoldsThePort(s: driver::State, t: Tally): bool = not(s.boundaryCancelled) implies and {
    (s.boundaryDemand == 0) == (s.port == driver::Idle),
    s.port == driver::PullQueued implies s.boundaryDemand == 1,
    t.shellsAhead > 0 implies s.boundaryDemand <= 1,
  }

  // The turns in front of Cancel cannot mail a third ResumeShell behind it.
  pure def shellsStayFew(s: driver::State, t: Tally): bool = {
    val mailsNow = s.port == driver::Ready
    s.boundaryCancelled implies and {
      t.shellsBehind == 1 implies (t.turnsAhead <= 1 or (t.turnsAhead == 2 and (not(mailsNow) or t.shellsAhead == 0))),
      t.shellsBehind == 2 implies (t.turnsAhead == 0 or (t.turnsAhead == 1 and not(mailsNow) and t.shellsAhead == 0)),
    }
  }

  pure def isGood(s: driver::State): bool = and {
    inRange(s), flagsAgree(s), restsUnlessRunning(s),
    s.driverState == "Running" implies {
      val t = tally(s.mailbox)
      and { messagesWaitOnce(s, t), backlogIsAlone(s), demandHoldsThePort(s, t), shellsStayFew(s, t) }
    },
  }

  // Every state that `isGood` allows. No action but the choice of a host reads `lastAction`, and
  // that one starts from `created`.
  action anywhere = {
    val messages = Set(driver::AsyncInput, driver::Cancel, driver::ResumeShell, driver::TimerTick, driver::Resume)
    nondet m1 = messages.oneOf()
    nondet m2 = messages.oneOf()
    nondet m3 = messages.oneOf()
    nondet m4 = messages.oneOf()
    nondet m5 = messages.oneOf()
    nondet m6 = messages.oneOf()
    nondet m7 = messages.oneOf()
    nondet waiting = 0.to(LONGEST).oneOf()
    nondet driverState = Set("Created", "Running", "Stopped", "Refused", "PendingCancel").oneOf()
    nondet port = Set(driver::Idle, driver::PullQueued, driver::Ready).oneOf()
    nondet asyncPending = 0.to(2).oneOf()
    nondet timerArmed = Bool.oneOf()
    nondet timerDue = Bool.oneOf()
    nondet boundaryDemand = 0.to(2).oneOf()
    nondet boundaryCancelled = Bool.oneOf()
    nondet currentLimit = 0.to(driver::SYNC_LIMIT).oneOf()
    nondet ran = 0.to(driver::SYNC_LIMIT).oneOf()
    nondet deliveredCount = 0.to(2).oneOf()
    nondet timerFires = 0.to(2).oneOf()
    nondet aborted = Bool.oneOf()
    nondet postStopCount = 0.to(1).oneOf()
    nondet shortCircuit = 0.to(5).oneOf()
    nondet resumeFireTimers = Bool.oneOf()
    nondet passedOver = 0.to(1).oneOf()
    all {
      driver::state' = driver::observed({
        driverState: driverState, mailbox: [m1, m2, m3, m4, m5, m6, m7].slice(0, waiting), port: port,
        asyncPending: asyncPending, wakeScheduled: false, timerArmed: timerArmed, timerDue: timerDue,
        boundaryDemand: boundaryDemand, boundaryCancelled: boundaryCancelled, currentLimit: currentLimit,
        ran: ran, pendingEvents: 0, deliveredCount: deliveredCount, timerFires: timerFires, aborted: aborted,
        postStopCount: postStopCount, shortCircuit: shortCircuit, resumeFireTimers: resumeFireTimers,
        passedOver: passedOver,
      }),
      driver::lastAction' = driver::Init,
    }
  }

  action init = any {
    all { isAnywhere' = false, driver::init },
    all { isAnywhere' = true, anywhere },
  }

  action step = all { isAnywhere, isGood(driver::state), isAnywhere' = false, driver::step }

  // `isAnywhere or ..`, in the form that Apalache splits into the parts of the invariant.
  val inductive = (if (isAnywhere) Set() else Set(true)).forall(_ => isGood(driver::state) and driver::invariant)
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
