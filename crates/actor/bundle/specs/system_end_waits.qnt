// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Copyright (c) 2026 fraktor-rs contributors
//
// Who still has work when a system ends, and how a caller waits for it (#2480).
//
// Every piece of work holds a place in one count from the moment it exists
// until it is done: a run of a mailbox, and a task for a guardian. The threads
// of the pool do the work and move the end of the system on where their work
// returns. A caller that waits for the end sleeps on a signal. It looks at the
// count, at what the tables say, and sleeps when somebody else still has work or
// holds the end. Whoever does the last of it wakes the caller.
//
// A message for a guardian goes to the list of the pool at once (#2395). Only an
// envelope that a transport of the caller posts by itself lies at the boundary of
// the system, until somebody polls it.
//
// The code of Pekko v2.0.0 that this follows is below
// `pekko/actor/src/main/scala/org/apache/pekko`:
//   actor/ActorSystem.scala:1118-1135 : `terminate` starts the end and returns.
//   actor/ActorSystem.scala:1127-1148, actor/CoordinatedShutdown.scala:238-276 :
//       by default it starts the coordinated shutdown, whose last phase asks for
//       the end (`finalTerminate`).
//   actor/ActorSystem.scala:1137-1141 : `close` starts the end and blocks the
//       caller until `whenTerminated` completes.
//   actor/ActorSystem.scala:1335-1364 : `TerminationCallbacks`. The callbacks run
//       first, and `whenTerminated` completes after them.
//   actor/ActorRefProvider.scala:338-381 : the system guardian stops once every
//       termination hook has answered.
//   dispatch/Dispatcher.scala:146-171, dispatch/Mailbox.scala:216-238, 262-272 :
//       a mailbox that has won its bit goes to the executor and runs there.
//   dispatch/AbstractDispatcher.scala:196-218, 226-260, 279-305 : a dispatcher
//       counts its actors, and shuts its threads down some time after the last.
//
// Deliberate changes, and why.
//   the count (`live`) : Pekko has none. `whenTerminated` completes when the root
//       guardian has stopped, and a run that is still going then finds its
//       mailbox closed. Here the end of a system also releases what the system
//       holds, and a run that is still going uses it. So the end completes after
//       the last run (`complete`).
//   the caller moves the end on itself (`moves` of `W`) : a no_std host has no
//       thread that could. Pekko's guardians are actors on a dispatcher.
//   the caller stays until nothing is left (`staysToTheEnd`) : that is
//       `terminate_and_run`, which Pekko does not have. The drop of a system
//       sleeps no more once the end is complete, as `close` does, so it goes at
//       the same moment or earlier.
//
// What the steps stand for (`crates/actor/kernel/src/kernel`):
//   asks                 : `ActorSystem::terminate_and_run`, `ActorSystem::drop`
//   asksForIt            : `ActorSystem::final_terminate`, from the coordinated shutdown
//   sends, tries, hands  : `Mailbox::try_schedule`, `ManualExecutor::dispatch`
//   tells                : `ManualExecutor::wake_sleepers`
//   handsOn              : `ManualExecutor::hand_end_on`
//   takes, enters        : `Executor::run_ticket`, `Executor::run_task`
//   returns              : `Executor::run_ticket_task`, `RunGuard`
//   gives back           : `ReservationTracker::release`
//   settles, moves, letsGo : `Executor::advance_end_once`
//   gathers              : `SharedTables::gather_runs`, `SharedTables::leave_gathered`
//   reads1 to reads3     : `Executor::end_has_no_work`
//   polls, reaches, lists, findsNothing : `Executor::hand_boundary_to_pool`,
//       `Executor::take_one_from_boundary`
//   closes, ends, calls  : `finish_if_ready`, `take_deferred_end`, `arm_completion`
//   tail                 : `WakeWaiters`
//   look1 to look4       : `Executor::pool_drain_decision`
//   registers, asleep    : `EndWait::look`, `EndWait::run`
//   posts                : `BoundaryGate::post`, or `ShardBoundary::post` of a transport
//
// Rust-specific transitions:
//   (1) in flight : work that is taken out of the list and not in a frame yet, a
//       run whose sender has its bit and has not handed it over, an envelope in
//       the hands of whoever polls, a wake between the look and the sleep of the
//       caller.
//   (2) a drop that runs late : a reservation given back after the system has
//       closed completes the end (`armed`).
//   (3) a call from inside : a caller inside the system's own work must not wait
//       for itself. No caller here is, and Lean proves that the decision never
//       lets one wait (`never_waits_inside_own_work`).
//
// Not here, because other models hold it: which ticket belongs to which run and
// what a refusal does (`dispatcher_direct_run.qnt`; a sender whose run no executor
// takes hands the end on as one that loses the bit does), the guardians' turns
// (`dispatcher_tickets.qnt`), the debt of a settle that is turned away while
// termination callbacks run (`termination_drive_handoff.qnt`), and the internal
// tasks (`pool_drain_idle.qnt`). Timers are left out: a caller that sleeps wakes
// for the next one by itself. A run whose code unwinds is left out too, and so is a
// system whose default dispatcher has no executor, where only the caller delivers to
// the guardians, and each message for one wakes it. Every step is one step for all
// contexts. The memory order that this needs is checked by loom
// (`tools/kernel-loom-tests`).
//
// Broken modes (negative controls):
//   taskUncounted      : a task for a guardian has no place in the count
//   keptUncounted      : a run that the scheduler keeps has no place in it
//   countsAfterTheBit  : a sender takes the bit first, and then a place in the count
//   losesInSilence     : a sender that loses the bit gives its place back and says nothing
//   lastIsSilent       : who does the last work does not wake the caller
//   tailIsSilent       : it wakes the caller only where the count reaches zero
//   listIsSilent       : what enters the list of the pool does not wake the caller
//   gatherIsSilent     : nor does a run that the end takes out of its mailbox
//   passesAPoll        : a drive of the end looks while others may poll the boundary
//   boundaryFirst      : it looks at the boundary before the count
//   looksThenRegisters : the caller registers after its look and looks no more
//   looksAtTheCount    : the caller looks at the count and at nothing else
//   tablesFirst        : it reads the tables before the count
//   countFirst         : it reads the count before the boundary
//   leavesNoMark       : a context that leaves its frame does not tell that the end may go on
//   forgetsTheDebt     : a settle that is turned away leaves no trace
//   armsAtTheClose     : the end completes where the system closes, and does not wait for its callbacks
module system_end_waits {
  // `W` has the handle of the system and ends it. The pool has two threads, and `X` is a thread outside the system that
  // answers the termination hook or sends to the actor. Threads of the pool are alike, so only the lowest idle one starts
  // something.
  pure val W = 0
  pure val POOL = Set(1, 2)
  pure val X = 3
  pure val CTX = POOL.union(Set(W, X))
  pure val NOBODY = -1

  // How `W` ends the system, and which parts a search has. `waits`: it waits for the end and also does the work of the
  // pool, else it calls `terminate` and goes. `hook`: the end needs an answer from outside. `transport`: that answer comes
  // to the boundary, else it goes to the list of the pool. `keeps`: the scheduler may keep a run for a while. `stuck`: a
  // notice waits in the mailbox of a suspended actor. So the stage of the actors is over only when no work is left, and a
  // run of another actor leaves an envelope at the boundary meanwhile. `sends`: `X` sends to the actor whenever it finds
  // the bit of its mailbox free. `later`: `W` waits before the end is asked for, as it does while the coordinated shutdown
  // runs its phases.
  type Scope = { waits: bool, hook: bool, transport: bool, keeps: bool, stuck: bool, sends: bool, later: bool }
  // What `W` has read in the look it is at. `placed`: its signal was registered before the look.
  type Look = { waits: bool, poller: bool, live: int, complete: bool, left: bool, held: bool, due: bool, placed: bool }
  type State = {
    mode: str, scope: Scope,
    // The work that waits for the pool, first in, first out, the run the scheduler keeps, and the count of all live work. A
    // run waits in its mailbox (`boxed`) until the end is asked for, and the first settle after that moves it into the list.
    list: List[str], boxed: List[str], kept: bool, live: int,
    // The tickets in the executor. Those of a request only move the end on.
    tickets: int, nudges: int,
    // The actor was told to stop, and it has stopped.
    told: bool, stopped: bool,
    // The envelope for a guardian: "none", "posted" at the boundary, "polled", "given" to the list, "heard". It is the
    // answer of the hook, or what the other actor posts.
    answer: str,
    // The end: 0 not begun, 1 the actors stop, 2 the hook, 3 ready to close, 4 closed. `left` is a close whose callbacks
    // nobody has taken yet, `armed` one that waits for the last work.
    asked: bool, stage: int, driver: int, owed: bool, due: bool, left: bool, armed: bool, complete: bool,
    // The threads in a run frame.
    frame: Set[int],
    // The signal of `W`: registered with the count, and raised.
    registered: bool, raised: bool,
    // What each context is doing, with which piece of work, and whether its drive leaves the end unsettled. `fresh`: its
    // call is that of a ticket whose work it has not taken yet.
    pc: int -> str, has: int -> str, unsettled: int -> bool, fresh: Set[int],
    look: Look,
    // Ghosts: the answer came while `W` looked, `W` has gone too early, the callbacks have run, a piece of work was left
    // when a driver looked at the count, and a stage has passed one.
    late: bool, tooEarly: bool, called: bool, overlooks: bool, passed: bool,
  }

  pure val DRIVE = { waits: true, hook: true, transport: false, keeps: false, stuck: false, sends: false, later: false }
  pure val POST = { ...DRIVE, transport: true }
  pure val KEEP = { ...DRIVE, hook: false, keeps: true }
  pure val STUCK = { ...DRIVE, hook: false, stuck: true }
  pure val SENDS = { ...DRIVE, hook: false, sends: true }
  pure val GOES = { ...STUCK, waits: false, sends: true }
  pure val LATER = { ...DRIVE, hook: false, later: true }
  pure val SCOPES = Set(DRIVE, POST, KEEP, STUCK, SENDS, GOES, LATER)

  var s: State

  pure val BLANK = {
    waits: false, poller: false, live: 0, complete: false, left: false, held: false, due: false, placed: false,
  }
  // The actor has a message, and its run waits for the pool. Where `W` asks for the end, the run is in the list from the
  // start, because `W` moves it there before its first look.
  pure def start(mode: str, scope: Scope): State = {
    val runs = if (scope.stuck) List("run", "other") else List("run")
    {
      mode: mode, scope: scope,
      list: if (scope.later) List() else runs, boxed: if (scope.later) runs else List(), kept: false, live: length(runs), tickets: length(runs), nudges: 0,
      told: false, stopped: false, answer: "none",
      asked: false, stage: 0, driver: NOBODY, owed: false, due: false, left: false, armed: false, complete: false,
      frame: Set(), registered: false, raised: false,
      pc: CTX.mapBy(_ => "idle"), has: CTX.mapBy(_ => "none"), unsettled: CTX.mapBy(_ => false), fresh: Set(),
      look: BLANK, late: false, tooEarly: false, called: false, overlooks: false, passed: false,
    }
  }
  action startWith(mode: str, scope: Scope): bool = s' = start(mode, scope)
  action initDrive = s' = start("none", DRIVE)
  action initPost = s' = start("none", POST)
  action initKeep = s' = start("none", KEEP)
  action initStuck = s' = start("none", STUCK)
  action initSends = s' = start("none", SENDS)
  action initGoes = s' = start("none", GOES)
  action initLater = s' = start("none", LATER)
  action init = {
    nondet scope = oneOf(SCOPES)
    s' = start("none", scope)
  }

  // --- what must hold ---
  pure def at(t: State, pcs: Set[str]): Set[int] = CTX.filter(c => pcs.contains(t.pc.get(c)))
  // Nobody does anything any more, unless `W` does.
  pure def quiet(t: State): bool = POOL.union(Set(X)).forall(c => t.pc.get(c) == "idle") and not(t.kept)
    and t.tickets + t.nudges == 0
  pure def works(t: State): int =
    length(t.list) + length(t.boxed) + size(CTX.filter(c => t.has.get(c) != "none")) + (if (t.kept) 1 else 0)
  pure def countsEveryPiece(t: State): bool = t.live == works(t)
  // The end waits for the work that is live.
  pure def endWaitsForWork(t: State): bool = t.complete implies (works(t) == 0 and at(t, Set("callback")) == Set())
  // No stage passes a piece of work that was left when the driver looked, wherever that was.
  pure def stageWaitsForWork(t: State): bool = not(t.passed)
  // It completes after the termination callbacks.
  pure def endCallsBack(t: State): bool = t.complete implies t.called
  // `W` returns by itself only when the end is complete, or waits for an answer that was not there when `W` looked. While
  // nobody has asked for the end, that is an answer to the coordinated shutdown.
  pure def staysToTheEnd(t: State): bool = not(t.tooEarly)
  pure def sleeperIsWoken(t: State): bool = (quiet(t) and at(t, Set("asleep")) != Set()) implies t.raised
  // Nor does work wait in the list behind a caller that sleeps, as an executor may leave it to the thread of that caller.
  // A transport raises no signal, and `W` finds its envelope at the next look.
  pure def sleeperSeesTheList(t: State): bool =
    (t.list != List() and at(t, Set("tells", "gathers")) == Set() and t.pc.get(W) == "asleep") implies t.raised
  // Without `W` the pool takes the end as far as it goes: it is complete, or an answer is missing.
  pure def endGoesOn(t: State): bool = (quiet(t) and t.pc.get(W) == "left" and t.asked) implies
    (t.complete or (t.stage == 2 and t.answer != "heard"))

  val invariant = and {
    countsEveryPiece(s), endWaitsForWork(s), stageWaitsForWork(s), endCallsBack(s), staysToTheEnd(s),
    sleeperIsWoken(s), sleeperSeesTheList(s), endGoesOn(s),
  }

  // --- the count and the signal ---
  pure def goto(t: State, c: int, p: str): State = { ...t, pc: t.pc.set(c, p) }
  // A new piece of work gets its place in the count, its place in the list, and a ticket.
  pure def listed(t: State, piece: str): State = {
    ...t, list: t.list.append(piece), tickets: t.tickets + 1,
    live: if (piece == "answer" and t.mode == "taskUncounted") t.live else t.live + 1,
  }
  // `c` gives a place in the count back. The last one completes a closed system, and wakes `W` in the next step.
  pure def givenBack(t: State, c: int, whenLast: str, otherwise: str): State = {
    val uncounted = t.has.get(c) == "answer" and t.mode == "taskUncounted"
    val live = if (uncounted) t.live else t.live - 1
    val u = { ...t, live: live, has: t.has.set(c, "none"), complete: t.complete or (t.armed and live == 0) }
    goto(u, c, if (live == 0 and not(uncounted)) whenLast else otherwise)
  }
  pure def woken(t: State): State = if (t.registered) { ...t, registered: false, raised: true } else t
  // Who does the last work wakes `W`, and so does whoever puts work into the list.
  pure def lastWakes(t: State): State = if (t.mode == "lastIsSilent") t else woken(t)
  pure def listWakes(t: State): State = if (t.mode == "listIsSilent") t else woken(t)
  // What is left to do for the system, also what lies at the boundary or is in the hands of whoever polls.
  pure def isLeft(t: State): bool = works(t) > 0 or Set("posted", "polled").contains(t.answer)

  // --- the end, as whoever returns from work moves it on ---
  // Who has the boundary to itself: a context that polls it, or the driver that looks there.
  pure def pollers(t: State): Set[int] =
    at(t, Set("lists", "findsNothing").union(if (t.mode == "passesAPoll") Set() else Set("reads3")))
  // Where a context takes the boundary for itself, and goes on only when nobody else has it.
  pure def takesTheBoundary(t: State, c: int): bool =
    t.pc.get(c) == "reaches" or (t.pc.get(c) == "reads2" and t.mode != "passesAPoll")
  pure def closed(t: State): State = {
    val live = t.live - length(t.list) - (if (t.kept) 1 else 0)
    val early = t.mode == "armsAtTheClose"
    { ...t, stage: 4, list: List(), live: live, kept: false, left: true, armed: early, complete: early and live == 0 }
  }
  // Where a call has settled, a ticket goes on with its work, and every other call with the boundary.
  pure def settled(t: State, c: int): State =
    if (t.fresh.contains(c)) goto({ ...t, fresh: t.fresh.exclude(Set(c)) }, c, "takes") else goto(t, c, "polls")
  pure def settles(t: State, c: int): State = {
    val u = { ...t, list: t.list.concat(t.boxed), boxed: List() }
    val turnedAway = if (t.mode == "forgetsTheDebt") u else { ...u, owed: t.driver != NOBODY or t.owed }
    val drives = t.frame == Set() and t.driver == NOBODY
    val v = if (drives) { ...u, driver: c, owed: false, due: false } else turnedAway
    if (t.stage == 4 or not(t.asked)) settled(t, c)
    else if (t.boxed != List()) goto(v, c, "gathers")
    else if (drives) goto(v, c, "moves")
    else settled(v, c)
  }
  // `W` looks for work in the list only, so whoever has put a run there wakes it.
  pure def gathers(t: State, c: int): State = {
    val u = if (t.mode == "gatherIsSilent") t else listWakes(t)
    if (t.driver == c) goto(u, c, "moves") else settled(u, c)
  }
  // The bit of the actor's mailbox is up as long as a run of it waits or is going, wherever that run is.
  pure def bitIsUp(t: State): bool =
    t.kept or t.list.concat(t.boxed).select(x => x == "run") != List() or CTX.exists(c => Set("run", "stop").contains(t.has.get(c)))
  // One stage. An actor that is told to stop has a run for it, unless its bit is up: then that run stops it.
  pure def moves(t: State, c: int): State = {
    if (t.stage == 0 and (bitIsUp(t) or t.stopped)) { ...t, stage: 1, told: true }
    else if (t.stage == 0) goto({ ...listed(t, "run"), stage: 1, told: true }, c, "tells")
    else if (t.stage == 1 and t.stopped and not(t.scope.stuck)) { ...t, stage: 2 }
    else if (t.stage == 2 and (not(t.scope.hook) or t.answer == "heard")) { ...t, stage: 3 }
    else goto(t, c, if (t.stage == 3) "letsGo" else "reads1")
  }
  // The stage is not over, and the driver looks whether work is left. While something runs, it leaves the end to that. Else
  // it takes the boundary for itself and reads the count once more, and the boundary last: a run may have left an envelope
  // there, and nobody takes it away meanwhile.
  pure def nothingRuns(t: State): bool = t.live == 0 and t.frame == Set()
  pure def leavesTheEnd(t: State, c: int): State = goto({ ...t, unsettled: t.unsettled.set(c, true) }, c, "letsGo")
  // Nothing is left. Then only a notice that nobody can deliver holds the stage of a stopped actor back.
  pure def findsNoWork(t: State, c: int): State =
    if (t.stage == 1 and t.stopped) goto({ ...t, stage: 2, passed: t.overlooks }, c, "moves") else goto(t, c, "letsGo")
  pure def reads1(t: State, c: int): State = {
    val nothing = if (t.mode == "boundaryFirst") t.answer != "posted" else nothingRuns(t)
    if (nothing) goto(t, c, "reads2") else leavesTheEnd(t, c)
  }
  pure def reads2(t: State, c: int): State = {
    val u = { ...t, overlooks: isLeft(t) }
    if (not(nothingRuns(t))) leavesTheEnd(t, c)
    else if (t.mode == "boundaryFirst") findsNoWork(u, c)
    else goto(u, c, "reads3")
  }
  pure def reads3(t: State, c: int): State = {
    val u = { ...t, overlooks: false }
    if (t.answer == "posted") leavesTheEnd(u, c) else { ...findsNoWork(t, c), overlooks: false }
  }
  pure def letsGo(t: State, c: int): State = {
    val u = { ...t, driver: NOBODY, due: t.due or t.unsettled.get(c), unsettled: t.unsettled.set(c, false) }
    if (t.owed) goto(u, c, "settles") else settled(u, c)
  }
  // Whoever settles also takes what waits at the boundary, and lists it for the pool. One context at a time polls, and it
  // finds nothing when another one has been faster.
  pure def polls(t: State, c: int): State =
    goto(t, c, if (t.answer == "posted" and t.stage != 4 and t.asked) "reaches" else "works")
  pure def reaches(t: State, c: int): State =
    if (t.answer == "posted") goto({ ...t, answer: "polled" }, c, "lists") else goto(t, c, "findsNothing")
  pure def lists(t: State, c: int): State =
    if (t.stage == 4) goto({ ...t, answer: "given" }, c, "works")
    else goto({ ...listed(t, "answer"), answer: "given" }, c, "tells")
  // Who does the work of the pool does one piece after the other.
  pure def worksOn(t: State, c: int): State =
    if (c != W or not(t.scope.waits) or t.list == List()) goto(t, c, "closes")
    else goto({ ...t, list: t.list.tail(), has: t.has.set(c, t.list.head()) }, c, "popped")
  // The call ends. It closes a system that is ready.
  pure def closes(t: State, c: int): State =
    goto(if (t.stage == 3 and t.frame == Set() and t.driver == NOBODY) closed(t) else t, c, "ends")
  pure def ends(t: State, c: int): State =
    if (t.left) goto({ ...t, left: false }, c, "callback") else goto(t, c, "tail")
  pure def hasCalled(t: State, c: int): State =
    goto({ ...t, armed: true, called: true, complete: t.live == 0 }, c, if (t.live == 0) "wakesLast" else "tail")
  pure def rests(t: State, c: int): State =
    goto(t, c, if (c != W) "idle" else if (t.scope.waits) "look1" else "left")
  // A call into the system ends. While other work is live, `W` only waits on, so nobody wakes it.
  pure def leavesCall(t: State, c: int): State =
    rests(if (t.live == 0 and t.mode != "tailIsSilent") lastWakes(t) else t, c)

  // --- the work ---
  // A run that finds its actor told to stop only stops it.
  pure def begun(t: State, c: int): State = goto({
    ...t, frame: t.frame.union(Set(c)), has: if (t.has.get(c) == "run" and t.told) t.has.set(c, "stop") else t.has,
  }, c, "code")
  pure def enters(t: State, c: int): State = if (t.stage == 4) givenBack(t, c, "wakes", "settles") else begun(t, c)
  // The ticket enters its frame and takes the first piece of work, if there is one.
  pure def takes(t: State, c: int): State =
    if (t.stage == 4) goto(t, c, "closes")
    else if (t.boxed != List()) begun({ ...t, boxed: t.boxed.tail(), has: t.has.set(c, t.boxed.head()) }, c)
    else if (t.list == List()) goto({ ...t, frame: t.frame.union(Set(c)) }, c, "leavesFrame")
    else begun({ ...t, list: t.list.tail(), has: t.has.set(c, t.list.head()) }, c)
  // The code returns. A run gives its place back inside the frame, a task gives it back after the frame.
  pure def returned(t: State, c: int): State =
    if (t.has.get(c) == "answer") goto({ ...t, answer: "heard" }, c, "leavesFrame")
    else givenBack(if (t.has.get(c) == "other") { ...t, answer: "posted" } else { ...t, stopped: t.stopped or t.told },
      c, "wakes", "leavesFrame")
  pure def leavesFrame(t: State, c: int): State = {
    val u = { ...t, frame: t.frame.exclude(Set(c)), due: t.due or (t.driver != c and t.mode != "leavesNoMark") }
    goto(u, c, if (t.has.get(c) != "none") "frees" else "settles")
  }
  // A sender that has found the bit free takes a place in the count, then the bit, and hands the run over.
  pure def triesFirst(t: State): State =
    if (t.mode == "countsAfterTheBit") goto({ ...t, has: t.has.set(X, "run") }, X, "counts")
    else goto({ ...t, live: t.live + 1, has: t.has.set(X, "place") }, X, "tries")
  pure def tries(t: State): State =
    if (bitIsUp(t) or t.stopped) givenBack(t, X, "wakes", "idle") else goto({ ...t, has: t.has.set(X, "run") }, X, "hands")
  pure def hands(t: State): State =
    goto({ ...t, list: t.list.append("run"), tickets: t.tickets + 1, has: t.has.set(X, "none") }, X, "tells")
  // One that has lost the bit had a place in the count for a moment. A drive of the end may have found it and left the end
  // to whoever does the last work. When nothing is left, that is this sender, which hands the pool a task.
  pure def handsOn(t: State): State =
    goto(if (t.mode != "losesInSilence" and t.asked and t.stage != 4 and t.live == 0) { ...t, nudges: t.nudges + 1 }
      else t, X, "idle")

  // --- the caller that waits ---
  // `PoolDrainDecision::decide` of the domain crate, for the parts of its input that this model has.
  pure def decide(workWaits: bool, endLeft: bool, liveWork: int, endHeld: bool, endDue: bool): str =
    if (workWaits) "DrainQueued"
    else if (endLeft) "Redrive"
    else if (liveWork > 0 or endHeld) "WaitForWorkers"
    else if (endDue) "Redrive"
    else "Idle"
  pure def readsBoundary(t: State): Look =
    { ...t.look, waits: t.answer == "posted" or t.list != List() }
  pure def readsCount(t: State): Look = { ...t.look, live: t.live, complete: t.complete }
  // The tables say who holds the end, and whether the caller can move it on.
  pure def readsTables(t: State): Look = {
    ...t.look, left: t.left, due: t.asked and t.stage != 4 and (t.stage == 3 or t.due),
    held: t.frame != Set() or t.driver != NOBODY
      or (not(t.look.complete) and (t.stage == 4 or at(t, Set("callback")) != Set())),
  }
  pure def decided(s1: State): State = {
    val l = s1.look
    val t = { ...s1, look: BLANK, late: false }
    val decision =
      if (t.mode == "looksAtTheCount") (if (l.waits) "DrainQueued" else if (l.live > 0) "WaitForWorkers" else "Idle")
      else decide(l.waits, l.left, l.live, l.poller or l.held, l.due)
    val answerIsMissing = not(t.asked) or (t.stage == 2 and t.answer != "heard" and (t.answer == "none" or s1.late))
    if (decision == "Idle")
      goto({ ...t, registered: false, raised: false, tooEarly: t.tooEarly or not(t.complete or answerIsMissing) },
        W, "left")
    else if (decision != "WaitForWorkers") goto(t, W, "settles")
    else if (l.placed) goto(t, W, "asleep")
    else goto(t, W, "registers")
  }
  // It reads in the order in which work moves: the boundary, whoever polls it, the count, the tables.
  pure def looks(t: State): State = {
    val p = t.pc.get(W)
    val look =
      if (p == "look1") (if (t.mode == "countFirst") readsCount(t) else readsBoundary(t))
      else if (p == "look2") { ...t.look, poller: pollers(t) != Set() }
      else if (p == "look3")
        (if (t.mode == "countFirst") readsBoundary(t) else if (t.mode == "tablesFirst") readsTables(t) else readsCount(t))
      else (if (t.mode == "tablesFirst") readsCount(t) else readsTables(t))
    val u = { ...t, look: look }
    if (p == "look1") goto(u, W, "look2")
    else if (p == "look2") goto(u, W, "look3")
    else if (p == "look3") goto(u, W, "look4")
    else decided(u)
  }
  // It registers before each sleep and looks once more. In `looksThenRegisters` it goes to sleep on the look it had.
  pure def registers(t: State): State = goto({ ...t, registered: true, look: { ...BLANK, placed: true } }, W,
    if (t.mode == "looksThenRegisters") "asleep" else "look1")
  pure def wakesUp(t: State): State = goto({ ...t, raised: false, look: BLANK }, W, "look1")

  // --- the steps ---
  pure def onward(t: State, c: int): State = {
    val p = t.pc.get(c)
    if (p == "settles") settles(t, c)
    else if (p == "gathers") gathers(t, c)
    else if (p == "moves") moves(t, c)
    else if (p == "reads1") reads1(t, c)
    else if (p == "reads2") reads2(t, c)
    else if (p == "reads3") reads3(t, c)
    else if (p == "letsGo") letsGo(t, c)
    else if (p == "polls") polls(t, c)
    else if (p == "reaches") reaches(t, c)
    else if (p == "lists") lists(t, c)
    else if (p == "findsNothing") goto(t, c, "works")
    else if (p == "works") worksOn(t, c)
    else if (p == "closes") closes(t, c)
    else if (p == "ends") ends(t, c)
    else if (p == "tail") leavesCall(t, c)
    else if (p == "popped") enters(t, c)
    else if (p == "takes") takes(t, c)
    else if (p == "leavesFrame") leavesFrame(t, c)
    else if (p == "frees") givenBack(t, c, "wakes", "settles")
    else if (p == "wakes")
      goto(lastWakes(t), c, if (t.frame.contains(c)) "leavesFrame" else if (c == X) "handsOn" else "settles")
    else if (p == "tries") tries(t)
    else if (p == "counts") goto({ ...t, live: t.live + 1 }, c, "hands")
    else if (p == "hands") hands(t)
    else if (p == "tells") goto(listWakes(t), c, if (c == X) "idle" else if (t.driver == c) "moves" else "works")
    else if (p == "handsOn") handsOn(t)
    else if (p == "wakesLast") goto(lastWakes(t), c, "tail")
    else if (p == "registers") registers(t)
    else looks(t)
  }
  // Where a context goes on only when something else happens.
  pure val STOPS = Set("idle", "code", "callback", "asleep", "left")
  action goes(c: int): bool = all {
    not(STOPS.contains(s.pc.get(c))), not(takesTheBoundary(s, c)) or pollers(s) == Set(), s' = onward(s, c),
  }

  // Whoever asks for the end hands the pool a ticket. `W` goes on as any call into the system does.
  pure def requested(t: State): State = { ...t, asked: true, due: true, nudges: t.nudges + 1 }
  pure def begins(t: State): State = goto(if (t.scope.later) t else requested(t), W, "settles")
  action asks = all { s.pc.get(W) == "idle", s' = begins(s) }
  // The last phase of the coordinated shutdown asks for the end, on another thread than `W`. That wakes `W` as well, which
  // is left out here: a look that comes before the run is in the list finds nothing new, and `W` sleeps on.
  action asksForIt = all { s.scope.later, s.pc.get(W) != "idle", not(s.asked), s' = requested(s) }
  def free(p: int): bool = s.pc.get(p) == "idle" and POOL.forall(q => q >= p or s.pc.get(q) != "idle")
  // A thread of the pool takes a ticket. As every call into the system does, it settles first.
  pure def called(t: State, p: int): State =
    goto({ ...t, tickets: t.tickets - 1, fresh: t.fresh.union(Set(p)) }, p, "settles")
  pure def nudged(t: State, p: int): State = goto({ ...t, nudges: t.nudges - 1 }, p, "settles")
  action takesTicket(p: int): bool = all { free(p), s.tickets > 0, s' = called(s, p) }
  action takesNudge(p: int): bool = all { free(p), s.nudges > 0, s' = nudged(s, p) }
  action returns(c: int): bool = all { s.pc.get(c) == "code", s' = returned(s, c) }
  action callbackReturns(c: int): bool = all { s.pc.get(c) == "callback", s' = hasCalled(s, c) }
  // The answer of the hook comes from outside.
  pure def answered(t: State): State =
    { ...(if (t.scope.transport) { ...t, answer: "posted" } else { ...listed(t, "answer"), answer: "given" }), late: true }
  action posts = all {
    s.stage == 2, s.scope.hook, s.answer == "none",
    s' = goto(answered(s), X, if (s.scope.transport) "idle" else "tells"),
  }
  // The bound on the tickets ends the search: while `W` does the work of the pool, their tickets stay behind.
  action sends = all {
    s.scope.sends, s.pc.get(X) == "idle", s.tickets < 2, not(bitIsUp(s)), not(s.stopped), s' = triesFirst(s),
  }
  action wakes = all { s.pc.get(W) == "asleep", s.raised, s' = wakesUp(s) }
  // The same bound: the ticket of a run that is kept stays behind, and the run comes back with a new one.
  action keeps = all {
    s.scope.keeps, not(s.kept), s.tickets < 2, s.list != List(), s.list.head() == "run", s.stage != 4,
    s' = { ...s, list: s.list.tail(), kept: true, live: if (s.mode == "keptUncounted") s.live - 1 else s.live },
  }
  action handsBack = all {
    s.kept,
    s' = {
      val u = { ...s, kept: false, live: if (s.mode == "keptUncounted") s.live else s.live - 1 }
      listWakes(listed(u, "run"))
    },
  }

  action step = any {
    nondet c = oneOf(CTX)
    any { goes(c), returns(c), callbackReturns(c) },
    nondet p = oneOf(POOL)
    any { takesTicket(p), takesNudge(p) },
    asks, asksForIt, posts, sends, wakes, keeps, handsBack,
  }

  // --- the schedules on which the stage of the actors meets the work that is left, on the fixed protocol first ---
  // `c` goes on until it stands at `place`.
  action goesTo(c: int, place: str): bool =
    s' = range(0, 60).foldl(s, (t, _) => if (t.pc.get(c) == place) t else onward(t, c))
  // `W` has asked for the end and gone, and the ticket of its request is used up. Thread 1 has stopped the actor and drives
  // the end, and thread 2 is about to run the other one.
  action besideTheOther(mode: str): bool = startWith(mode, GOES).then(asks).then(goesTo(W, "left"))
    .then(takesNudge(1)).then(goesTo(1, "idle")).then(takesTicket(1)).then(goesTo(1, "code")).then(returns(1))
    .then(takesTicket(2)).then(goesTo(2, "takes")).then(goesTo(1, "reads1"))

  // The run posts and ends between two reads of the driver.
  action besideARun(mode: str): bool = besideTheOther(mode).then(goesTo(2, "code")).then(goes(1)).then(returns(2))
    .then(goesTo(2, "settles")).then(goes(1))
  run runIsSeenTest = besideARun("none").expect(invariant and s.stage == 1)
  run boundaryFirstTest = besideARun("boundaryFirst").expect(not(stageWaitsForWork(s)))

  // The run is over, and thread 2 takes its envelope from the boundary when the driver has read the count.
  action besideAPoll(mode: str): bool = besideTheOther(mode).then(goesTo(2, "code")).then(returns(2)).then(goesTo(2, "settles"))
    .then(goesTo(2, "reaches")).then(goes(1)).then(goes(2))
  run pollIsWaitedForTest = besideAPoll("none").then(goes(1).fail())
  run pollIsSeenTest = besideAPoll("none").then(goes(2)).then(goes(1))
    .expect(invariant and s.stage == 1 and s.pc.get(1) == "letsGo")
  run passesAPollTest = besideAPoll("passesAPoll").then(goes(1)).then(goes(1)).expect(not(stageWaitsForWork(s)))

  // --- the end is asked for while `W` waits, and the run of the actor waits in its mailbox ---
  // Thread 1 moves the run into the list and finds that the stop of the actor waits for it.
  action besideAGather(mode: str): bool = startWith(mode, LATER).then(asks).then(goesTo(W, "asleep")).then(asksForIt)
    .then(takesNudge(1)).then(goesTo(1, "idle"))
  run gatheredRunWakesTest = besideAGather("none").expect(invariant and s.list == List("run") and s.raised)
  run gatherIsSilentTest = besideAGather("gatherIsSilent").expect(not(sleeperSeesTheList(s)))

  // --- the answer comes while `W` looks ---
  // `W` has read the count, and nothing was live. Then thread 1 takes the answer with a ticket it had before. It has done
  // all of that work, and has not settled yet, when `W` reads the tables.
  action besideTheAnswer(mode: str): bool = startWith(mode, DRIVE).then(asks).then(goesTo(W, "code")).then(takesTicket(1))
    .then(goesTo(1, "takes")).then(returns(W)).then(goesTo(W, "look4")).then(posts).then(goesTo(1, "code")).then(returns(1))
    .then(goesTo(1, "frees")).then(goes(W))
  run answerMakesTheEndDueTest = besideTheAnswer("none").expect(invariant and s.pc.get(W) == "settles")
  run leavesNoMarkTest = besideTheAnswer("leavesNoMark").expect(not(staysToTheEnd(s)))

  // --- a sender meets the end at the bit of the actor, whose first run is over ---
  action sendsAfterARun(mode: str, scope: Scope): bool = startWith(mode, scope).then(takesTicket(1)).then(goesTo(1, "code"))
    .then(returns(1)).then(goesTo(1, "idle")).then(sends)
  // The sender wins the bit, so the end leaves the stop of the actor to its run.
  action besideAWinner(mode: str): bool = sendsAfterARun(mode, SENDS).then(goes(X)).then(asks).then(goesTo(W, "look1"))
    .then(goes(W)).then(goes(W)).then(goes(W)).then(goes(W))
  run winnerIsCountedTest = besideAWinner("none").expect(invariant and s.pc.get(W) == "registers")
  run countsAfterTheBitTest = sendsAfterARun("countsAfterTheBit", SENDS).then(asks).then(goesTo(W, "look1"))
    .then(4.reps(_ => goes(W))).expect(not(staysToTheEnd(s)))
  // The sender loses the bit. All other work is over by then, and the last drive has found the place of the sender.
  action runsATicket: bool = takesTicket(1).then(goesTo(1, "code")).then(returns(1)).then(goesTo(1, "idle"))
  action besideALoser(mode: str): bool = sendsAfterARun(mode, GOES).then(asks).then(goesTo(W, "left"))
    .then(runsATicket).then(runsATicket).then(runsATicket).then(takesNudge(1)).then(goesTo(1, "idle"))
  run loserHandsTheEndOnTest = besideALoser("none").then(goesTo(X, "idle")).then(takesNudge(1)).then(goesTo(1, "callback"))
    .then(callbackReturns(1)).then(goesTo(1, "idle")).expect(invariant and s.complete)
  run losesInSilenceTest = besideALoser("losesInSilence").then(goesTo(X, "idle")).expect(not(endGoesOn(s)))
}

// Drives the real system for the replay. A step lets one context run from one place where the system calls out to the
// next: into the actor (`code`), the termination callback, the boundary (`lists`, `reads3`), the factory of the signal
// (`registers`), and the signal (`asleep`).
module system_end_waits_replay {
  import system_end_waits.*

  type Step =
    | Init({ hook: bool, transport: bool })
    | Asks
    | Takes({ c: int, n: int })
    | GoesOn({ c: int })
    | Posts
    | Wakes
    | Rest

  var lastStep: Step
  // The tickets that the pool holds, in the order in which it got them.
  var queue: List[str]
  // `W` has made its signal. A call that has stopped at the hook once does not stop there again.
  var made: bool
  var held: Set[int]

  // The scheduler keeps no run in the real system yet. A stage that waits for work needs a thread that goes on between
  // two reads of another one (`end_stage_work_test.rs`).
  pure val PLAIN = { ...DRIVE, hook: false }
  action begin(mode: str, scope: Scope): bool = all {
    startWith(mode, scope), queue' = List("ticket"), made' = false, held' = Set(),
    lastStep' = Init({ hook: scope.hook, transport: scope.transport }),
  }
  action replayInit = {
    nondet scope = oneOf(Set(DRIVE, POST, PLAIN))
    begin("none", scope)
  }

  pure def stopsHere(t: State, c: int, signal: bool, once: Set[int]): bool = {
    val p = t.pc.get(c)
    Set("idle", "left", "asleep", "callback", "lists").contains(p)
      or (p == "code" and t.has.get(c) != "answer")
      or (p == "registers" and not(signal))
      or (p == "reads3" and t.stage == 2 and c != W and not(once.contains(c)))
  }
  // A context that needs the boundary goes round while another one stands there, and makes no stop. So the replay lets no
  // context come to that. `W` asks for the boundary in every drive, also when nothing is there.
  pure def isHeldUp(t: State, c: int): bool = pollers(t).exclude(Set(c)) != Set()
    and (takesTheBoundary(t, c) or (c == W and t.pc.get(c) == "polls"))
  pure def passes(t: State, c: int): State = if (t.pc.get(c) == "code") returned(t, c) else onward(t, c)
  pure def through(t: State, c: int, signal: bool, once: Set[int]): State =
    range(0, 100).foldl(t, (u, _) => if (stopsHere(u, c, signal, once) or isHeldUp(u, c)) u else passes(u, c))

  pure def times(piece: str, n: int): List[str] = range(0, n).foldl(List(), (l, _) => l.append(piece))
  // The pool gets the tickets that `u` has and `t` has not.
  pure def grown(q: List[str], t: State, u: State): List[str] =
    q.concat(times("nudge", u.nudges - t.nudges)).concat(times("ticket", u.tickets - t.tickets))

  // `c` goes from `t` to its next stop. `q` are the tickets that the pool holds in `t`.
  action goesFrom(c: int, t: State, q: List[str], signal: bool, once: Set[int], step: Step): bool = {
    val u = through(t, c, signal, once)
    all {
      not(isHeldUp(u, c)),
      s' = u, queue' = grown(q, t, u), made' = signal, lastStep' = step,
      held' = if (Set("idle", "left").contains(u.pc.get(c))) once.exclude(Set(c)) else once,
    }
  }
  action changes(t: State, step: Step): bool = all {
    s' = t, queue' = grown(queue, s, t), made' = made, held' = held, lastStep' = step,
  }

  action rAsks = all {
    s.pc.get(W) == "idle", val t = begins(s) goesFrom(W, t, grown(queue, s, t), made, held, Asks),
  }
  action rTakes(c: int, n: int): bool = all {
    free(c), n >= 0, n < length(queue),
    val t = if (queue[n] == "nudge") nudged(s, c) else called(s, c)
    goesFrom(c, t, queue.slice(0, n).concat(queue.slice(n + 1, length(queue))), made, held, Takes({ c: c, n: n })),
  }
  action rGoesOn(c: int): bool = {
    val p = s.pc.get(c)
    val t = if (p == "callback") hasCalled(s, c) else passes(s, c)
    all {
      not(Set("idle", "left", "asleep").contains(p)),
      goesFrom(c, t, grown(queue, s, t), made or p == "registers", if (p == "reads3") held.union(Set(c)) else held,
        GoesOn({ c: c })),
    }
  }
  action rPosts = all {
    s.stage == 2, s.scope.hook, s.answer == "none",
    val t = answered(s) changes(if (s.scope.transport) t else listWakes(t), Posts),
  }
  action rWakes = all { s.pc.get(W) == "asleep", s.raised, goesFrom(W, wakesUp(s), queue, made, held, Wakes) }
  action rest = all { s' = s, queue' = queue, made' = made, held' = held, lastStep' = Rest }

  val busy = CTX.filter(c => not(Set("idle", "left", "asleep").contains(s.pc.get(c))))
  val idle = POOL.filter(c => free(c))
  action replayStep = any {
    rAsks, rPosts, rWakes,
    nondet c = oneOf(busy)
    rGoesOn(c),
    all { idle != Set(), queue != List(), nondet c = oneOf(idle) nondet n = oneOf(queue.indices()) rTakes(c, n) },
    all { busy == Set(), idle == Set() or queue == List(), rest },
  }

  // --- the schedules on which the broken protocols and the real system part, each on the fixed one first ---
  // `W` sleeps while thread 1 has the run of the actor. After that run the end lists the one that stops the actor, and `W`
  // wakes for it.
  action asleepBesideARun(mode: str, scope: Scope): bool = begin(mode, scope).then(rTakes(1, 0)).then(rAsks).then(rGoesOn(W))
  run nextRunWakesTest = asleepBesideARun("none", DRIVE).then(rGoesOn(1)).then(rWakes).then(rGoesOn(W))
    .expect(invariant and s.stopped and s.stage == 2 and s.pc.get(W) == "left")

  // Thread 1 has been faster and stops the actor. That is the last run.
  action asleepBesideTheStop(mode: str, scope: Scope): bool =
    asleepBesideARun(mode, scope).then(rGoesOn(1)).then(rTakes(1, 1)).then(rWakes)
  run lastRunWakesTest = asleepBesideTheStop("none", PLAIN).then(rGoesOn(1)).then(rWakes).then(rGoesOn(1)).then(rWakes)
    .expect(invariant and s.complete and s.pc.get(W) == "left")
  run lastIsSilentTest = asleepBesideTheStop("lastIsSilent", PLAIN).then(rGoesOn(1)).expect(not(s.raised))

  // Thread 1 has stopped the actor and stands at the hook, and nothing is live any more.
  action asleepBesideTheHook(mode: str, scope: Scope): bool = asleepBesideTheStop(mode, scope).then(rGoesOn(1)).then(rWakes)
  run hookIsWaitedForTest = asleepBesideTheHook("none", DRIVE).then(rGoesOn(1)).then(rWakes)
    .expect(invariant and s.pc.get(W) == "left")
  run tailIsSilentTest = asleepBesideTheHook("tailIsSilent", DRIVE).then(rGoesOn(1)).expect(not(s.raised))
  run looksAtTheCountTest = asleepBesideTheHook("looksAtTheCount", DRIVE).expect(s.pc.get(W) == "left")
  run listIsSilentTest = asleepBesideTheHook("listIsSilent", DRIVE).then(rPosts).expect(not(sleeperSeesTheList(s)))
  run taskUncountedTest = asleepBesideTheHook("taskUncounted", DRIVE).then(rPosts).expect(not(countsEveryPiece(s)))
  // `W` wakes for the answer and does the rest of the end.
  run answerWakesTest = asleepBesideTheHook("none", DRIVE).then(rPosts).then(rGoesOn(1)).then(rWakes).then(rGoesOn(W))
    .expect(invariant and s.complete and s.pc.get(W) == "left")
  // A transport has left the answer at the boundary. Thread 1 finds it there, and `W` wakes when it is in the list.
  run answerIsFoundTest = asleepBesideTheHook("none", POST).then(rPosts).then(rGoesOn(1))
    .expect(s.pc.get(1) == "lists" and not(s.raised)).then(rGoesOn(1)).then(rWakes).then(rGoesOn(W))
    .expect(invariant and s.complete and s.pc.get(W) == "left")

  // The pool ends the system while `W` makes its signal. Thread 1 has closed it and stands in the callback.
  action closesBeforeTheSignal(mode: str): bool =
    begin(mode, PLAIN).then(rTakes(1, 0)).then(rAsks).then(rGoesOn(1)).then(rTakes(1, 1)).then(rGoesOn(1))
  run armsAtTheCloseTest = closesBeforeTheSignal("armsAtTheClose").expect(not(endCallsBack(s)))
  action endsBeforeTheSignal(mode: str): bool = closesBeforeTheSignal(mode).then(rGoesOn(1)).then(rGoesOn(W))
  run endsBeforeTheSignalTest = endsBeforeTheSignal("none").expect(invariant and s.complete and s.pc.get(W) == "left")
  run looksThenRegistersTest = endsBeforeTheSignal("looksThenRegisters").expect(s.pc.get(W) == "asleep")
}
