// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint spec of the ActorGraphInterpreter runtime driver
// (Pekko v2.0.0: ActorGraphInterpreter.scala:624-868,944-1082, PhasedFusingActorMaterializer.scala:460-473,475-596,829-875,
// GraphStage.scala:775-789,1955-2102, and the cases of GraphStageTimersSpec.scala:109-172).
//
// The actor takes one message per turn, and every message has the whole event limit
// (ActorGraphInterpreter.scala:1047-1050). A shell that spent it goes on in a ResumeShell of its own
// (:804-808,860). Resume drains only the events that the actor sent to itself (:1012-1025).
//
// Every timer is a task of its own on the scheduler of the system (GraphStage.scala:1999-2006,
// PhasedFusingActorMaterializer.scala:460-473). Only the run of its task sends the message that fires it.
module actor_graph_interpreter_driver {
  pure val SYNC_LIMIT = 2

  // The two timers of the source stage (keyToTimers, GraphStage.scala:1955).
  type Key = First | Second

  // Cancel is the callback that carries the downstream cancellation of the replay graph. Pekko's own
  // Cancel is a SimpleBoundaryEvent (:73-78,350-355) and does not cost a callback.
  // Scheduled is the async callback that one run of a timer task invokes (GraphStage.scala:1966-1975,2002-2005).
  type Message = AsyncInput | Cancel | ResumeShell | Scheduled({ key: Key, id: int }) | Resume

  // The one connection between the source and the boundary stage. Ready: the source may push.
  type Port = Idle | PullQueued | Ready | PushQueued

  type Action =
    | Init | StartAfterDelay | OwnershipRefused | DelayElapsed | EnqueueShortCircuit
    | StartDriver | EnqueueAsyncInput | ScheduleFirst | ScheduleSecond | CancelFirst | CancelSecond
    | DeadlinesPass | FirstTaskRuns | SecondTaskRuns | BoundaryRequest
    | BoundaryCancel | TakeTurn | CompleteGraph | AbortDriver | Stutter

  // One key of the stage: the last id that it got (timerIdGen), whether that id is still in keyToTimers,
  // whether its task still waits at the scheduler, and how often a task ran, onTimer ran, and an id was
  // cancelled or replaced before it fired.
  type Timer = { id: int, active: bool, task: bool, runs: int, fires: int, revoked: int }

  type State = {
    driverState: str,
    mailbox: List[Message],
    port: Port,
    asyncPending: int,
    wakeScheduled: bool,
    first: Timer,
    second: Timer,
    boundaryDemand: int,
    boundaryCancelled: bool,
    // What the last turn left of the limit, the callbacks, timers and events that it ran, and the
    // deliveries of a timer that was no longer active.
    currentLimit: int,
    ran: int,
    dropped: int,
    pendingEvents: int,
    deliveredCount: int,
    aborted: bool,
    postStopCount: int,
    shortCircuit: int,
  }

  var state: State
  var lastAction: Action

  pure val idle: Timer = { id: 0, active: false, task: false, runs: 0, fires: 0, revoked: 0 }

  pure val created: State = {
    driverState: "Created", mailbox: [], port: Idle, asyncPending: 0, wakeScheduled: false,
    first: idle, second: idle, boundaryDemand: 0, boundaryCancelled: false,
    currentLimit: SYNC_LIMIT, ran: 0, dropped: 0, pendingEvents: 0, deliveredCount: 0,
    aborted: false, postStopCount: 0, shortCircuit: 0,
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

  pure def timerOf(s: State, key: Key): Timer = match key {
    | First => s.first
    | Second => s.second
  }

  pure def withTimer(s: State, key: Key, timer: Timer): State = match key {
    | First => { ...s, first: timer }
    | Second => { ...s, second: timer }
  }

  // The key leaves keyToTimers and its task is cancelled (cancelTimer, GraphStage.scala:2091-2095).
  pure def revoke(timer: Timer): Timer = {
    val lost = if (timer.active) 1 else 0
    { ...timer, active: false, task: false, revoked: timer.revoked + lost }
  }

  // Cancels the old timer and registers a task for a new id (scheduleOnce, GraphStage.scala:1999-2006).
  pure def scheduled(timer: Timer): Timer = {
    val before = revoke(timer)
    { ...before, id: timer.id + 1, active: true, task: true }
  }

  // onInternalTimer runs onTimer only for the id that the key still has (GraphStage.scala:1966-1975). The
  // message is an AsyncInput either way, and costs one of the limit (ActorGraphInterpreter.scala:624-650).
  pure def runTimer(s: State, key: Key, id: int): State = {
    val timer = timerOf(s, key)
    val fires = timer.active and timer.id == id
    val leftByTimer = s.currentLimit - 1
    val spent = { ...timer, active: false, fires: timer.fires + 1 }
    val fired = withTimer({ ...s, port: pushed(s), currentLimit: leftByTimer, ran: 1 }, key, spent)
    val stale = { ...s, currentLimit: leftByTimer, dropped: 1 }
    val called = if (fires) fired else stale
    runEvents(called)
  }

  // afterPostStop cancels the task of every timer (GraphStage.scala:1986-1992).
  pure def stopped(s: State): State = {
    ...s, driverState: "Stopped", mailbox: [], port: Idle, asyncPending: 0, first: revoke(s.first),
    second: revoke(s.second), postStopCount: s.postStopCount + 1, shortCircuit: 0,
  }

  // Cancel reuses a queued pull or enqueues one event if the pull already ran
  // (GraphInterpreter.scala:920-934,651-673). Both paths cost one callback and one event. The
  // cancellation ends both stages, so the driver stops.
  pure def runCancel(s: State): State =
    { ...stopped(s), boundaryDemand: 0, currentLimit: s.currentLimit - 2, ran: 2 }

  // Every message goes on with the backlog while its limit lasts (ActorGraphInterpreter.scala:1047-1054).
  pure def runBacklog(s: State): State = {
    val drained = least(s.currentLimit, s.shortCircuit)
    { ...s, shortCircuit: s.shortCircuit - drained, currentLimit: s.currentLimit - drained, ran: s.ran + drained }
  }

  // What a turn that goes on sends to the actor itself: ResumeShell for a queued event
  // (ActorGraphInterpreter.scala:804-808,860), and Resume for a backlog (:1012-1025).
  pure def finishTurn(s: State): State = {
    val shells = if (eventQueued(s)) s.mailbox.append(ResumeShell) else s.mailbox
    { ...s, mailbox: if (s.shortCircuit > 0) shells.append(Resume) else shells }
  }

  pure def turn(s: State): State = {
    val fresh = { ...s, mailbox: s.mailbox.tail(), currentLimit: SYNC_LIMIT, ran: 0, dropped: 0 }
    val worked = match s.mailbox.head() {
      | AsyncInput => runCallback(fresh)
      | Cancel => runCancel(fresh)
      | ResumeShell => runEvents(fresh)
      | Scheduled(timer) => runTimer(fresh, timer.key, timer.id)
      | Resume => fresh
    }
    // Cancel leaves no event and no backlog, so a stopped driver sends nothing.
    val drained = runBacklog(worked)
    finishTurn(drained)
  }

  action init = all { state' = created, lastAction' = Init }

  // The events queued before the start wait for a Resume.
  action startDriver = all {
    state.driverState == "Created",
    state' = observed({ ...state, driverState: "Running", mailbox: if (state.shortCircuit > 0) [Resume] else [] }),
    lastAction' = StartDriver,
  }

  // onAsyncInput posts the event at once (ActorGraphInterpreter.scala:695-703).
  action enqueueAsyncInput = all {
    state.driverState == "Running", state.shortCircuit == 0, state.asyncPending < 2,
    val posted = state.mailbox.append(AsyncInput)
    state' = observed({ ...state, asyncPending: state.asyncPending + 1, mailbox: posted }),
    lastAction' = EnqueueAsyncInput,
  }

  // A handler of the stage schedules or cancels a timer. The turn of that handler is not counted here.
  action scheduleTimer(key: Key, label: Action): bool = all {
    state.driverState == "Running", timerOf(state, key).id < 2,
    state' = withTimer(state, key, scheduled(timerOf(state, key))),
    lastAction' = label,
  }

  action cancelTimer(key: Key, label: Action): bool = all {
    state.driverState == "Running", timerOf(state, key).active,
    state' = withTimer(state, key, revoke(timerOf(state, key))),
    lastAction' = label,
  }

  // The scheduler runs the task of one timer, whose callback posts a message of its own.
  action taskRuns(key: Key, label: Action): bool = all {
    state.driverState == "Running", timerOf(state, key).task,
    val timer = timerOf(state, key)
    val sent = state.mailbox.append(Scheduled({ key: key, id: timer.id }))
    state' = observed(withTimer({ ...state, mailbox: sent }, key, { ...timer, task: false, runs: timer.runs + 1 })),
    lastAction' = label,
  }

  action scheduleFirst = scheduleTimer(First, ScheduleFirst)
  action scheduleSecond = scheduleTimer(Second, ScheduleSecond)
  action cancelFirst = cancelTimer(First, CancelFirst)
  action cancelSecond = cancelTimer(Second, CancelSecond)
  action firstTaskRuns = taskRuns(First, FirstTaskRuns)
  action secondTaskRuns = taskRuns(Second, SecondTaskRuns)

  // The clock passes every deadline. That alone changes nothing: the actor holds no deadline, and hears
  // of a timer only when its task has run.
  action deadlinesPass = all {
    (state.driverState == "Running" and (state.first.task or state.second.task)) or state.driverState == "PendingCancel",
    state' = state,
    lastAction' = DeadlinesPass,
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
    state.driverState == "Running", state.mailbox == [],
    state' = observed(stopped(state)),
    lastAction' = CompleteGraph,
  }

  action abortDriver = all {
    state.driverState == "Running",
    state' = observed({ ...stopped(state), boundaryDemand: 0, aborted: true }),
    lastAction' = AbortDriver,
  }

  // Given a fresh host, refuse an island the supervisor cannot own. AfterDelay is a task of the scheduler
  // too, and upstream must stay open until it runs (GraphStage.scala:775-789).
  action hostIsland(label: Action, ownsIsland: bool): bool = all {
    lastAction == Init,
    state' = { ...created, driverState: if (ownsIsland) "PendingCancel" else "Refused" },
    lastAction' = label,
  }

  action startAfterDelay = hostIsland(StartAfterDelay, true)
  action ownershipRefused = hostIsland(OwnershipRefused, false)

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
    startAfterDelay, ownershipRefused, delayElapsed,
    enqueueShortCircuit, startDriver, enqueueAsyncInput, scheduleFirst, scheduleSecond, cancelFirst, cancelSecond,
    deadlinesPass, firstTaskRuns, secondTaskRuns,
    boundaryRequest, boundaryCancel, takeTurn, completeGraph, abortDriver, stutter,
  }

  val running = state.driverState == "Running"
  // Every callback has a message of its own (ActorGraphInterpreter.scala:695-703).
  val noLostAsyncWake = running implies state.mailbox.select(m => m == AsyncInput).length() == state.asyncPending
  val cancelKeepsItsTurn = (running and state.boundaryCancelled) implies waits(state, Cancel)
  val suspendedRequiresResume = (running and state.pendingEvents > 0) implies waits(state, ResumeShell)
  val backlogRequiresResume = (running and state.shortCircuit > 0) implies waits(state, Resume)

  // Only the run of its own task fires a timer, so no key fires more often than its tasks ran.
  pure def firesOnlyItsRuns(timer: Timer): bool = timer.fires <= timer.runs
  val timersFireAlone = firesOnlyItsRuns(state.first) and firesOnlyItsRuns(state.second)
  // Every id fires, is cancelled or replaced, or is still active. So an id that was cancelled never fires.
  pure def endsOnce(timer: Timer): bool =
    timer.id == timer.fires + timer.revoked + (if (timer.active) 1 else 0)
  val everyIdEndsOnce = endsOnce(state.first) and endsOnce(state.second)
  // An active timer waits at the scheduler or in the mailbox, and no other timer has a task.
  pure def isOnItsWay(s: State, key: Key): bool = {
    val timer = timerOf(s, key)
    val sent = waits(s, Scheduled({ key: key, id: timer.id }))
    timer.active == (timer.task or (timer.active and sent))
  }
  val activeTimersAreOnTheirWay = running implies (isOnItsWay(state, First) and isOnItsWay(state, Second))

  // A turn starts with the whole limit and charges all that it takes.
  val turnChargesAll = lastAction == TakeTurn implies state.currentLimit + state.ran + state.dropped == SYNC_LIMIT
  val waitingWorkSpendsTheLimit =
    (lastAction == TakeTurn and (state.pendingEvents > 0 or state.shortCircuit > 0)) implies state.currentLimit == 0
  val budgetBounded = state.currentLimit >= 0 and state.currentLimit <= SYNC_LIMIT
  val postStopAtMostOnce = state.postStopCount <= 1
  val stoppedClearsDriverState = state.driverState == "Stopped" implies
    (not(state.wakeScheduled) and state.pendingEvents == 0)
  val stoppedLeavesNoTimer = not(running) implies
    not(state.first.active or state.first.task or state.second.active or state.second.task)
  val abruptStopRunsPostStop = state.aborted implies (state.driverState == "Stopped" and state.postStopCount == 1)
  val cancelledHasZeroDemand = state.boundaryCancelled implies state.boundaryDemand == 0
  val delayPending = lastAction == StartAfterDelay implies
    (state.driverState == "PendingCancel" and not(state.boundaryCancelled) and state.postStopCount == 0)
  val delayDelivered = lastAction == DelayElapsed implies
    (state.driverState == "Stopped" and state.boundaryCancelled and state.postStopCount == 1)
  val admissionFailed = lastAction == OwnershipRefused implies state.driverState == "Refused"
  val completionStopsActor = lastAction == CompleteGraph implies state.driverState == "Stopped"
  val invariant = all {
    delayPending, delayDelivered, admissionFailed, completionStopsActor, noLostAsyncWake, cancelKeepsItsTurn,
    suspendedRequiresResume, backlogRequiresResume, timersFireAlone, everyIdEndsOnce, activeTimersAreOnTheirWay,
    turnChargesAll, waitingWorkSpendsTheLimit, budgetBounded, postStopAtMostOnce, stoppedClearsDriverState,
    stoppedLeavesNoTimer, abruptStopRunsPostStop, cancelledHasZeroDemand,
  }

  run afterDelayTest = init.then(startAfterDelay).then(deadlinesPass)
    .expect(state.driverState == "PendingCancel" and not(state.boundaryCancelled))
    .then(delayElapsed).expect(delayDelivered)
  run ownershipRefusedTest = init.then(ownershipRefused).expect(admissionFailed)
  run asyncInputPostedTest = init.then(startDriver).then(enqueueAsyncInput).expect(state.wakeScheduled and invariant)
  run asyncCallbackAutoProgressTest = init.then(startDriver).then(boundaryRequest).then(enqueueAsyncInput)
    .then(takeTurn).expect(state.deliveredCount == 1 and state.currentLimit == 0 and not(state.wakeScheduled))
    .then(completeGraph).expect(state.driverState == "Stopped" and state.postStopCount == 1 and not(state.aborted))
  // "receive single-shot timer" (GraphStageTimersSpec.scala:109-120).
  run stageTimerAutoFireTest = init.then(startDriver).then(scheduleFirst).then(firstTaskRuns)
    .then(takeTurn).expect(state.first.fires == 1 and state.currentLimit == 1 and not(state.first.active))
    .then(completeGraph).expect(state.driverState == "Stopped" and state.postStopCount == 1)
  run timerPostedTest = init.then(startDriver).then(scheduleFirst).then(firstTaskRuns)
    .expect(state.first.active and not(state.first.task) and state.wakeScheduled and invariant)
  run cancelPostedTest = init.then(startDriver).then(boundaryCancel).expect(state.wakeScheduled and invariant)
  run boundaryDemandAndCancelTest = init.then(startDriver).then(boundaryRequest).then(boundaryCancel)
    .then(takeTurn).expect(state.driverState == "Stopped" and state.boundaryCancelled and state.currentLimit == 0 and state.postStopCount == 1)
  run eachInputHasTheFullLimitTest = init.then(startDriver).then(boundaryRequest)
    .then(enqueueAsyncInput).then(enqueueAsyncInput)
    .then(takeTurn).expect(state.asyncPending == 1 and state.currentLimit == 0 and state.wakeScheduled)
    .then(takeTurn).expect(state.asyncPending == 0 and state.currentLimit == 1 and not(state.wakeScheduled))
    .then(completeGraph).expect(state.driverState == "Stopped" and state.deliveredCount == 1)
  run timerSyncLimitResumeTest = init.then(startDriver).then(boundaryRequest).then(boundaryRequest)
    .then(scheduleFirst).then(firstTaskRuns)
    .then(takeTurn).expect(state.first.fires == 1 and state.pendingEvents == 1 and state.currentLimit == 0)
    .then(takeTurn).expect(state.pendingEvents == 0 and state.currentLimit == 1 and not(state.wakeScheduled))
    .then(completeGraph).expect(state.driverState == "Stopped" and state.deliveredCount == 1)
  run cancelQueuedPullTest = init.then(startDriver).then(boundaryRequest).then(boundaryRequest)
    .then(scheduleFirst).then(firstTaskRuns).then(boundaryCancel)
    .then(takeTurn).expect(state.first.fires == 1 and state.deliveredCount == 0 and state.pendingEvents == 1)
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

  // The turns of another callback and of the other timer leave a timer alone, however late it is.
  run twoTimersFireAloneTest = init.then(startDriver).then(scheduleFirst).then(scheduleSecond).then(deadlinesPass)
    .then(enqueueAsyncInput).then(takeTurn).expect(state.first.fires == 0 and state.second.fires == 0)
    .then(firstTaskRuns).then(takeTurn).expect(state.first.fires == 1 and state.second.fires == 0 and state.second.task)
    .then(secondTaskRuns).then(takeTurn).expect(state.first.fires == 1 and state.second.fires == 1)
    .then(completeGraph).expect(state.driverState == "Stopped" and state.postStopCount == 1)
  // Two messages, one turn each, in the order in which the tasks ran.
  run timersKeepTheirOrderTest = init.then(startDriver).then(scheduleFirst).then(scheduleSecond)
    .then(secondTaskRuns).then(firstTaskRuns)
    .then(takeTurn).expect(state.second.fires == 1 and state.first.fires == 0 and state.wakeScheduled)
    .then(takeTurn).expect(state.first.fires == 1 and not(state.wakeScheduled))
  // "correctly cancel a named timer" (GraphStageTimersSpec.scala:139-152): the message may be on its way.
  run cancelledDeliveryTest = init.then(startDriver).then(scheduleFirst).then(scheduleSecond).then(firstTaskRuns)
    .then(cancelFirst).expect(not(state.first.active) and state.second.task)
    .then(takeTurn).expect(state.first.fires == 0 and state.dropped == 1 and state.currentLimit == 1)
    .then(secondTaskRuns).then(takeTurn).expect(state.second.fires == 1)
  run replacedDeliveryTest = init.then(startDriver).then(scheduleFirst).then(firstTaskRuns)
    .then(scheduleFirst).expect(state.first.id == 2 and state.first.task)
    .then(takeTurn).expect(state.first.fires == 0 and state.first.active and state.dropped == 1)
    .then(firstTaskRuns).then(takeTurn).expect(state.first.fires == 1 and state.first.revoked == 1)
  run cancelledTaskNeverRunsTest = init.then(startDriver).then(scheduleFirst).then(scheduleSecond).then(cancelSecond)
    .expect(state.first.task and not(state.second.task))
    .then(completeGraph).expect(state.driverState == "Stopped" and not(state.first.task))
  run timerBehindInputsTest = init.then(startDriver).then(scheduleFirst).then(boundaryRequest)
    .then(enqueueAsyncInput).then(enqueueAsyncInput).then(firstTaskRuns)
    .then(takeTurn).expect(state.deliveredCount == 1 and state.first.fires == 0)
    .then(takeTurn).expect(state.asyncPending == 0 and state.first.fires == 0)
    .then(takeTurn).expect(state.first.fires == 1 and state.currentLimit == 1 and not(state.wakeScheduled))
    .then(completeGraph).expect(state.driverState == "Stopped" and state.postStopCount == 1)
  run cancelBehindSourceWithTimerTest = init.then(startDriver).then(scheduleFirst)
    .then(boundaryRequest).then(boundaryRequest).then(enqueueAsyncInput).then(enqueueAsyncInput)
    .then(takeTurn).then(boundaryCancel).then(firstTaskRuns)
    .then(takeTurn).expect(state.asyncPending == 0 and state.first.active)
    .then(takeTurn).expect(state.driverState == "Running" and state.first.active)
    .then(takeTurn).expect(state.driverState == "Stopped" and state.first.fires == 0 and state.deliveredCount == 1)
  // The message of a timer has the whole limit, and what it leaves goes to the backlog.
  run timerSharesItsTurnTest = init.then(5.reps(_ => enqueueShortCircuit)).then(startDriver)
    .then(scheduleFirst).then(firstTaskRuns).then(takeTurn)
    .then(takeTurn).expect(state.shortCircuit == 2 and state.first.fires == 1 and state.currentLimit == 0)
  run timerWithBacklogTest = init.then(5.reps(_ => enqueueShortCircuit)).then(startDriver)
    .then(scheduleFirst).then(firstTaskRuns)
    .then(takeTurn).expect(state.shortCircuit == 3 and state.first.fires == 0)
    .then(takeTurn).expect(state.shortCircuit == 2 and state.first.fires == 1)
    .then(takeTurn).expect(state.shortCircuit == 0 and state.wakeScheduled)
    .then(takeTurn).expect(state.currentLimit == 2 and not(state.wakeScheduled))
    .then(completeGraph).expect(state.driverState == "Stopped" and state.postStopCount == 1)
  run abruptShutdownAbortsLiveGraphTest = init.then(startDriver).then(scheduleFirst).then(scheduleSecond)
    .then(abortDriver).expect(state.driverState == "Stopped" and state.aborted and state.postStopCount == 1)
}

// The start states of `quint verify`: one step of every kind from nine states deep in a run.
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

  // A timer whose task waits at the scheduler, and one whose message waits in the mailbox.
  pure val armed: driver::Timer = { ...driver::idle, id: 1, active: true, task: true }
  pure val sent: driver::Timer = { ...armed, task: false, runs: 1 }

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
      first: armed, boundaryDemand: 1, currentLimit: 0, ran: 2, pendingEvents: 1, deliveredCount: 1,
    },
    lastAction: driver::TakeTurn,
  }

  // The message of one timer waits, and the task of the other one (GraphStage.scala:1999-2006).
  pure val twoTimers: Checkpoint = {
    state: {
      ...started, mailbox: [driver::Scheduled({ key: driver::First, id: 1 })], wakeScheduled: true,
      port: driver::Ready, first: sent, second: armed, boundaryDemand: 2,
    },
    lastAction: driver::FirstTaskRuns,
  }

  // The message of a timer that its stage replaced in the meantime (GraphStage.scala:1966-1975).
  pure val replaced: Checkpoint = {
    state: {
      ...started, mailbox: [driver::Scheduled({ key: driver::First, id: 1 })], wakeScheduled: true,
      first: { ...armed, id: 2, runs: 1, revoked: 1 },
    },
    lastAction: driver::ScheduleFirst,
  }

  // The ResumeShells of two turns, with Cancel between them.
  pure val twoShells: Checkpoint = {
    state: {
      ...started, mailbox: [driver::ResumeShell, driver::Cancel, driver::ResumeShell], wakeScheduled: true,
      port: driver::PullQueued, boundaryCancelled: true, currentLimit: 0, ran: 2, pendingEvents: 1,
      deliveredCount: 1, first: { ...driver::idle, id: 1, runs: 1, fires: 1 },
    },
    lastAction: driver::TakeTurn,
  }

  // A timer behind the Resume of a backlog, and the Resume of the turn before it
  // (ActorGraphInterpreter.scala:1012-1025).
  pure val backlog: Checkpoint = {
    state: {
      ...started, mailbox: [driver::Scheduled({ key: driver::First, id: 1 }), driver::Resume], wakeScheduled: true,
      first: sent, currentLimit: 0, ran: 2, shortCircuit: 3,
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
    startAt(fresh), startAt(active), startAt(boundaryEvents), startAt(suspended), startAt(twoTimers),
    startAt(replaced), startAt(twoShells), startAt(backlog), startAt(cancelling),
  }

  action step = driver::step

  val inductive = driver::invariant

  def isAt(c: Checkpoint): bool = driver::state == c.state and driver::lastAction == c.lastAction

  run freshTest = driver::init.expect(isAt(fresh))
  run activeTest = driver::init.then(driver::startDriver).then(driver::boundaryRequest).expect(isAt(active))
  run boundaryEventsTest = driver::init.then(driver::startDriver)
    .then(driver::boundaryRequest).then(driver::boundaryRequest)
    .then(driver::enqueueAsyncInput).then(driver::enqueueAsyncInput).expect(isAt(boundaryEvents))
  run suspendedTest = driver::init.then(driver::startDriver).then(driver::scheduleFirst)
    .then(driver::boundaryRequest).then(driver::boundaryRequest)
    .then(driver::enqueueAsyncInput).then(driver::takeTurn).expect(isAt(suspended))
  run twoTimersTest = driver::init.then(driver::startDriver).then(driver::scheduleFirst).then(driver::scheduleSecond)
    .then(driver::boundaryRequest).then(driver::boundaryRequest)
    .then(driver::firstTaskRuns).expect(isAt(twoTimers))
  run replacedTest = driver::init.then(driver::startDriver).then(driver::scheduleFirst).then(driver::firstTaskRuns)
    .then(driver::scheduleFirst).expect(isAt(replaced))
  run twoShellsTest = driver::init.then(driver::startDriver).then(driver::scheduleFirst)
    .then(driver::boundaryRequest).then(driver::boundaryRequest).then(driver::firstTaskRuns)
    .then(driver::enqueueAsyncInput).then(driver::enqueueAsyncInput).then(driver::takeTurn)
    .then(driver::boundaryCancel).then(driver::takeTurn).then(driver::takeTurn).expect(isAt(twoShells))
  run backlogTest = driver::init.then(5.reps(_ => driver::enqueueShortCircuit))
    .then(driver::startDriver).then(driver::scheduleFirst).then(driver::firstTaskRuns).then(driver::takeTurn)
    .expect(isAt(backlog))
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
