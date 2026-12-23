// spec-kind: interface
// #2554: the scheduler of a system closes after the last termination callback
// has returned and before `whenTerminated` completes.
//
// The matching code of Pekko v2.0.0, under
// actor/src/main/scala/org/apache/pekko:
//
// - actor/ActorSystem.scala:1093: `registerOnTermination(stopScheduler())` is
//   the first callback registered, and :1193-1196 closes the scheduler.
// - actor/ActorSystem.scala:1335-1363: `TerminationCallbacks` runs the
//   callbacks one after the other, the last registered first, so
//   `stopScheduler()` runs last. Each runs in an `andThen` of its own (:1354),
//   so one that throws keeps no other from running. `whenTerminated` (:1033)
//   completes after all of them.
// - actor/LightArrayRevolverScheduler.scala:188-210: `close` runs the waiting
//   tasks that are `TaskRunOnClose`, and never runs the others. :223-240: only
//   a closed scheduler refuses a task ("cannot enqueue after timer shutdown").
//
// Deliberate changes to Pekko's behavior: none. Two things are only drawn
// differently. Pekko registers `stopScheduler()` as an ordinary callback; the
// port, and `goOn` here, close the scheduler as a step of their own after the
// last callback, because a fatal end drops the callbacks and still has to
// close it. And a system whose `threads` is false has no counterpart in Pekko,
// whose dispatchers always have threads: the caller of `run_until_idle` runs
// the callbacks there, in the same order.
//
// Left out: how the actors end before the callbacks start
// (system_termination.qnt), a tick in progress while the scheduler closes
// (scheduler_worker.qnt), and a system without a failure catcher, where the
// panic of a callback reaches the caller and drops the callbacks after it
// (docs/pekko-differences/480-fatal-unwind-callback.yaml).
//
// Left out as well, and still different from Pekko: an `ask` with a timeout
// while the callbacks run. Pekko books its deadline on the scheduler
// (pattern/AskSupport.scala:725-728), which is open until the last callback has
// returned. The port ends the waiting deadlines
// (`end_reply_deadlines_at_termination`) and refuses new ones (`routes_closed`)
// before the first callback starts. #2475 moves the deadline onto the
// scheduler.
module scheduler_close_order {
  type Waiting = { plain: int, onClose: int }
  type State = {
    // The threads of the default dispatcher end the system, or its caller.
    threads: bool,
    registered: int,
    // How many callbacks have started, and which registration the latest was.
    // A count and a number, since a list of them makes `quint verify` slow.
    started: int,
    latest: int,
    running: bool,
    open: bool,
    accepted: int,
    refused: int,
    // The tasks that ran because their time had come.
    fired: int,
    // The tasks that ran because the scheduler closed.
    ranOnClose: int,
    // The tasks that were refused or thrown away, and never run.
    dropped: int,
    completed: bool,
    // Whether a task that the close ran found the end completed.
    completedAtClose: bool,
    lastAction: str,
  }

  var s: State
  // The tasks that wait for their time.
  var waiting: Waiting

  pure val NONE: Waiting = { plain: 0, onClose: 0 }
  pure val CALLBACKS = 3
  pure val TASKS = 4
  pure val ACTIONS =
    Set("init", "register", "book", "elapse", "terminate", "callbackReturns", "callbackPanics", "stutter")

  pure def closeScheduler(st: State, w: Waiting): State = {
    ...st, open: false,
    ranOnClose: st.ranOnClose + w.onClose,
    dropped: st.dropped + w.plain,
    completedAtClose: st.completedAtClose or (w.onClose > 0 and st.completed),
  }
  pure def complete(st: State): State = { ...st, completed: true }

  // What the end does while no callback runs: it runs the next one, or closes
  // the scheduler and completes.
  pure def hasNext(st: State): bool = st.started < st.registered
  pure def startNext(st: State): State =
    { ...st, running: true, open: st.open, started: st.started + 1, latest: st.registered - st.started }
  pure def goOn(st: State, w: Waiting): State =
    if (hasNext(st)) startNext(st) else complete(closeScheduler(st, w))

  val ended = s.running or s.completed

  action initWith(threads: bool): bool = all {
    s' = {
      threads: threads, registered: 0, started: 0, latest: 0, running: false, open: true, accepted: 0, refused: 0,
      fired: 0, ranOnClose: 0, dropped: 0, completed: false, completedAtClose: false, lastAction: "init",
    },
    waiting' = NONE,
  }
  action init: bool = {
    nondet threads = Set(true, false).oneOf()
    initWith(threads)
  }

  action register: bool = all {
    not(ended), s.registered < CALLBACKS,
    s' = { ...s, registered: s.registered + 1, lastAction: "register" },
    waiting' = waiting,
  }

  // `scheduleOnce`, before the end, inside a callback, or after the end. The
  // task runs on close, or does not.
  action book(onClose: bool): bool = all {
    s.accepted + s.refused < TASKS,
    if (s.open) all {
      s' = { ...s, accepted: s.accepted + 1, lastAction: "book" },
      waiting' = if (onClose) { ...waiting, onClose: waiting.onClose + 1 }
        else { ...waiting, plain: waiting.plain + 1 },
    } else all {
      s' = { ...s, refused: s.refused + 1, dropped: s.dropped + 1, lastAction: "book" },
      waiting' = waiting,
    },
  }

  // The time of every waiting task comes. No step follows the completion.
  action elapse: bool = all {
    not(s.completed), waiting != NONE,
    s' = { ...s, fired: s.fired + waiting.plain + waiting.onClose, lastAction: "elapse" },
    waiting' = NONE,
  }

  action goOnFrom(st: State): bool = all {
    s' = goOn(st, waiting),
    waiting' = if (hasNext(st)) waiting else NONE,
  }
  action terminate: bool = all {
    not(ended),
    goOnFrom({ ...s, lastAction: "terminate" }),
  }
  // The running callback returns, or panics.
  action callbackReturns: bool = all {
    s.running,
    goOnFrom({ ...s, running: false, lastAction: "callbackReturns" }),
  }
  action callbackPanics: bool = all {
    s.running,
    goOnFrom({ ...s, running: false, lastAction: "callbackPanics" }),
  }

  action stutter: bool = all { s' = { ...s, lastAction: "stutter" }, waiting' = waiting }

  action step: bool = any {
    register,
    nondet onClose = Set(true, false).oneOf()
    book(onClose),
    elapse,
    terminate,
    callbackReturns,
    callbackPanics,
    stutter,
  }

  // A callback always finds the scheduler open.
  val openInCallbacks = s.running implies s.open
  // The scheduler is closed exactly when the end has completed, also after a
  // callback that panicked, and closed before it completed.
  val closedWithTheEnd = s.open != s.completed and not(s.completedAtClose)
  // Only a closed scheduler refuses.
  val refusedOnlyAfterTheEnd = s.refused > 0 implies s.completed
  // Every callback starts once, the last registered first.
  val callbacksInReverse = s.latest == (if (s.started == 0) 0 else s.registered - s.started + 1)
  val allCallbacksRan = s.completed implies s.started == s.registered
  // No task is lost: it waits, has run once, or will never run.
  val tasksAccounted = and {
    s.accepted + s.refused == waiting.plain + waiting.onClose + s.fired + s.ranOnClose + s.dropped,
    s.completed implies waiting == NONE,
    not(s.completed) implies (s.ranOnClose == 0 and s.dropped == 0),
  }
  // The ranges of the fields, and that no callback starts before the end does.
  val inRange = and {
    s.registered >= 0, s.registered <= CALLBACKS, s.started >= 0, s.started <= s.registered,
    s.accepted >= 0, s.refused >= 0, s.accepted + s.refused <= TASKS,
    waiting.plain >= 0, waiting.onClose >= 0, s.fired >= 0, s.ranOnClose >= 0, s.dropped >= 0,
    not(s.running and s.completed), s.running implies s.started > 0,
    not(ended) implies s.started == 0,
    s.lastAction.in(ACTIONS),
  }
  val invariant = and {
    inRange, openInCallbacks, closedWithTheEnd, refusedOnlyAfterTheEnd, callbacksInReverse, allCallbacksRan,
    tasksAccounted,
  }

  // The time of the first task that a callback books comes while the callback
  // runs, and closing runs one of the next two.
  run callbackBooksTest = initWith(true)
    .then(register).then(terminate).expect(s.running and s.open)
    .then(book(false)).then(elapse).expect(s.fired == 1)
    .then(book(false)).then(book(true)).then(callbackReturns)
    .expect(invariant and s.completed and s.ranOnClose == 1 and s.dropped == 1)
    .then(book(false)).expect(s.refused == 1 and invariant)
  // The last callback panics, and the scheduler still closes.
  run lastCallbackPanicsTest = initWith(false)
    .then(book(true)).then(register).then(register).then(terminate).then(callbackReturns)
    .expect(s.running and s.open and s.started == 2 and s.latest == 1)
    .then(callbackPanics).expect(invariant and s.completed and s.ranOnClose == 1)
  run noCallbackTest = initWith(true)
    .then(book(true)).then(book(false)).then(terminate)
    .expect(invariant and s.completed and s.ranOnClose == 1 and s.dropped == 1)
  run firstStateTest = initWith(true).expect(invariant).then(initWith(false)).expect(invariant)
}

// The proof by induction that `quint verify` checks: a step from any state that
// keeps the invariant leads to a state that keeps it. So the invariant holds
// after any number of steps, and `firstStateTest` shows that it holds at first.
module scheduler_close_order_induction {
  import scheduler_close_order as order

  // Whether the state is still the freely chosen one.
  var isAnywhere: bool

  action init = {
    nondet threads = Bool.oneOf()
    nondet registered = 0.to(order::CALLBACKS).oneOf()
    nondet started = 0.to(order::CALLBACKS).oneOf()
    nondet latest = 0.to(order::CALLBACKS).oneOf()
    nondet running = Bool.oneOf()
    nondet open = Bool.oneOf()
    nondet accepted = 0.to(order::TASKS).oneOf()
    nondet refused = 0.to(order::TASKS).oneOf()
    nondet fired = 0.to(order::TASKS).oneOf()
    nondet ranOnClose = 0.to(order::TASKS).oneOf()
    nondet dropped = 0.to(order::TASKS).oneOf()
    nondet completed = Bool.oneOf()
    nondet completedAtClose = Bool.oneOf()
    nondet lastAction = order::ACTIONS.oneOf()
    nondet plain = 0.to(order::TASKS).oneOf()
    nondet onClose = 0.to(order::TASKS).oneOf()
    all {
      order::s' = {
        threads: threads, registered: registered, started: started, latest: latest, running: running, open: open,
        accepted: accepted, refused: refused, fired: fired, ranOnClose: ranOnClose, dropped: dropped,
        completed: completed, completedAtClose: completedAtClose, lastAction: lastAction,
      },
      order::waiting' = { plain: plain, onClose: onClose },
      isAnywhere' = true,
    }
  }
  action step = all { isAnywhere, order::invariant, isAnywhere' = false, order::step }

  // `isAnywhere or order::invariant`, in the form that Apalache splits into the
  // parts of the invariant.
  val inductive = (if (isAnywhere) Set() else Set(true)).forall(_ => order::invariant)
}
