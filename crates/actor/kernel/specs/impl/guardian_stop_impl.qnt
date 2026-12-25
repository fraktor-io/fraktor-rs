// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// How the stop of a guardian ends the system (#2543, #2656). A thread that runs no
// actor stops `/user` or `/system`, or asks for the end of the system. Nobody calls
// into the system after that, except that somebody registers a function below
// `/system` at any time.
//
// Pekko v2.0.0:
//
// - `finalTerminate` is the stop of `/user` (`ActorSystem.scala:1143-1148`). `/system`
//   hears of its end, asks its hooks and stops itself (`ActorRefProvider.scala:345-377`).
// - A guardian that stops asks every child to stop (`dungeon/FaultHandling.scala:180-212`).
//   From then on `systemActorOf` throws (`ActorSystem.scala:941-942`,
//   `dungeon/Children.scala:313-314`).
// - It tells its end when it has no child left (`dungeon/FaultHandling.scala:247-276`).
//   The end of `/` completes `whenTerminated` (`ActorRefProvider.scala:455-492`).
// - Dispatcher threads do all this, whoever has stopped the guardian.
// - A guardian that stops is suspended (`dungeon/FaultHandling.scala:200-203`), and keeps
//   the `Failed` of a child aside from then on (`ActorCell.scala:501-519`). Its end
//   discards it (`dungeon/FaultHandling.scala:274`, `ActorCell.scala:741-742`).
//
// Deliberate differences:
//
// - Here a guardian has no mailbox (#2446). The thread that stops `/system` marks it,
//   stops its children one by one, and then looks whether one is left. The run that
//   ends the last actor below it looks too.
// - The thread that has stopped the last guardian hands the rest of the end to the pool.
// - A function that stands for a system actor has no mailbox either, and ends as soon
//   as it is stopped (`function_ref_end.qnt`).
//
// The model has one function and at most one actor below `/system`, and nothing below
// `/user`. The run that ends the actor is one step. Who drives the end when two threads
// come to it is in `termination_drive_handoff.qnt`.
module guardian_stop {
  type Begin = Terminate | StopUser | StopSystem
  // The steps of `stop_guardian` for `/system`: the mark, the two parts of
  // `stop_branch`, and `branch_complete` with what follows it. `HandOn` is
  // `reserve_termination`, or `begin_termination`. `Finish` is what the pool still does
  // when `/system` has ended.
  type Section = Mark | StopActor | StopFunction | Look | HandOn | Finish | Over
  type Function = Absent | Listed | Ended | Refused
  type Child = Running | Asked | Gone
  // What `/system` has done about the failure of the actor.
  type Failure = NotYet | Decided | KeptAside

  // `/system` takes children.
  var takes: bool
  var function: Function
  var actor: Child
  var failure: Failure
  // `/system` has told its end.
  var told: bool
  // The system has terminated.
  var down: bool
  // The pool has a task that goes on with the end.
  var task: bool
  // The next section of the thread that begins the end, and of the pool.
  var places: str -> Section

  action initWith(begin: Begin, hasActor: bool): bool = all {
    takes' = true,
    function' = Absent,
    actor' = if (hasActor) Running else Gone,
    failure' = NotYet,
    told' = false,
    down' = false,
    task' = false,
    places' = Map("caller" -> if (begin == StopSystem) Mark else HandOn, "pool" -> Over),
  }

  action init = {
    nondet begin = Set(Terminate, StopUser, StopSystem).oneOf()
    nondet hasActor = Set(true, false).oneOf()
    initWith(begin, hasActor)
  }

  // What the thread does next. It passes a section in which it has nothing to do.
  def upNext(thread: str): Section = match places.get(thread) {
    | StopActor => if (actor == Running) StopActor else if (function == Listed) StopFunction else Look
    | StopFunction => if (function == Listed) StopFunction else Look
    | Over => if (thread == "pool" and task) (if (told) Finish else Mark) else Over
    | _ => places.get(thread)
  }

  // Nothing is left below `/system`.
  val isEmpty = actor == Gone and function != Listed

  action goOnWith(thread: str): bool = {
    val now = upNext(thread)
    val tells = now == Look and isEmpty and not(told)
    val after = match now {
      | Mark => StopActor
      | StopActor => StopFunction
      | StopFunction => Look
      | Look => if (not(tells)) Over else if (thread == "pool") Finish else HandOn
      | _ => Over
    }
    // Tells the replay whether the thread comes to its end here.
    nondet isLast = Set(after == Over).oneOf()
    all {
      now != Over,
      takes' = (takes and now != Mark),
      function' = if (now == StopFunction) Ended else function,
      actor' = if (now == StopActor) Asked else actor,
      failure' = failure,
      told' = (told or tells),
      down' = (down or now == Finish),
      task' = if (now == HandOn) true else (task and thread != "pool"),
      places' = places.set(thread, after),
    }
  }

  action goOn = {
    nondet thread = places.keys().filter(name => upNext(name) != Over).oneOf()
    goOnWith(thread)
  }

  // Somebody registers the function.
  action register = all {
    function == Absent,
    function' = if (takes) Listed else Refused,
    takes' = takes,
    actor' = actor,
    failure' = failure,
    told' = told,
    down' = down,
    task' = task,
    places' = places,
  }

  // The actor fails in its run, before it has been asked to stop. The run of an actor
  // also goes on with an end that waits for the pool, which the model leaves out.
  action failActor = all {
    actor == Running,
    failure == NotYet,
    places.keys().exists(thread => places.get(thread) != Over),
    failure' = if (takes) Decided else KeptAside,
    takes' = takes,
    function' = function,
    actor' = actor,
    told' = told,
    down' = down,
    task' = task,
    places' = places,
  }

  // The dispatcher runs the actor, which ends. When nothing else is left, the run goes
  // on with the end, unless the pool is at it.
  action endActor = {
    val goesOn = function != Listed and places.get("pool") == Over
    all {
      actor == Asked,
      actor' = Gone,
      told' = (told or goesOn),
      down' = (down or goesOn),
      takes' = takes,
      function' = function,
      failure' = failure,
      task' = task,
      places' = places,
    }
  }

  // No thread has anything left to do.
  val isQuiet = places.keys().forall(thread => upNext(thread) == Over) and actor != Asked

  // Time passes, and nobody calls into the system.
  action wait = all {
    isQuiet,
    takes' = takes,
    function' = function,
    actor' = actor,
    failure' = failure,
    told' = told,
    down' = down,
    task' = task,
    places' = places,
  }

  action step = any { goOn, register, failActor, endActor, wait }

  // A guardian ends after everything that it has taken.
  val endsLast = told implies isEmpty

  val toldBeforeDown = down implies told

  // The system does not wait for another call.
  val endsAtLast = isQuiet implies down

  val invariant = and { endsLast, toldBeforeDown, endsAtLast }

  // #2543: nothing is below `/user`, so nothing that ends goes on with the end.
  run stopOfAnEmptyUserGuardianEndsTheSystemTest = initWith(StopUser, false)
    .then(goOnWith("caller"))
    .expect(task and not(down) and not(isQuiet))
    .then(3.reps(_ => goOnWith("pool")))
    .expect(down and isQuiet and invariant)

  // #2543, for `/system`.
  run stopOfAnEmptySystemGuardianEndsTheSystemTest = initWith(StopSystem, false)
    .then(3.reps(_ => goOnWith("caller")))
    .expect(told and task and not(down))
    .then(goOnWith("pool"))
    .expect(down and isQuiet and invariant)

  // #2656: nobody would stop this function.
  run functionThatComesAfterTheStopIsRefusedTest = initWith(StopSystem, true)
    .then(3.reps(_ => goOnWith("caller")))
    .expect(places.get("caller") == Over and actor == Asked)
    .then(register)
    .expect(function == Refused)
    .then(endActor)
    .expect(down and isQuiet and invariant)

  // The mark refuses it, before anything has been stopped.
  run functionThatComesInsideTheStopIsRefusedTest = initWith(Terminate, true)
    .then(goOnWith("caller"))
    .then(goOnWith("pool"))
    .then(register)
    .expect(function == Refused and actor == Running)
    .then(2.reps(_ => goOnWith("pool")))
    .then(endActor)
    .expect(down and isQuiet and invariant)

  // The last actor ends while the function still has to be stopped.
  run actorEndsInsideTheStopTest = initWith(StopSystem, true)
    .then(register)
    .then(2.reps(_ => goOnWith("caller")))
    .then(endActor)
    .expect(function == Listed and not(told))
    .then(2.reps(_ => goOnWith("caller")))
    .expect(function == Ended and told)
    .then(goOnWith("caller"))
    .then(goOnWith("pool"))
    .expect(down and isQuiet and invariant)

  // The mark comes before the actor is asked to stop.
  run failureInsideTheStopIsKeptAsideTest = initWith(StopSystem, true)
    .then(goOnWith("caller"))
    .then(failActor)
    .expect(failure == KeptAside and actor == Running)
    .then(2.reps(_ => goOnWith("caller")))
    .then(endActor)
    .expect(down and isQuiet and invariant)

  // The pool finds out itself that nothing is left.
  run actorEndsWhileThePoolStopsTheBranchTest = initWith(Terminate, true)
    .then(register)
    .then(goOnWith("caller"))
    .then(2.reps(_ => goOnWith("pool")))
    .then(endActor)
    .expect(not(told))
    .then(3.reps(_ => goOnWith("pool")))
    .expect(function == Ended and down and isQuiet and invariant)
}
