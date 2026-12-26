// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Which strategy decides when an actor below a guardian fails (#2606).
//
// Pekko v2.0.0:
//
// - `/user` gets the strategy that `pekko.actor.guardian-supervisor-strategy` names, and
//   `/system` gets the default strategy (`ActorRefProvider.scala:534`, `:539`). Both get
//   it when they are created, before any child (`:580`, `:598`).
// - The default strategy restarts an actor whose `receive` throws, and stops one that is
//   killed (`FaultHandling.scala:218-232`).
// - A guardian whose strategy escalates fails itself (`dungeon/FaultHandling.scala:314`).
//   The strategy of `/` stops it, and the system ends (`ActorRefProvider.scala:525-529`).
// - The dead letter listener is a system actor like any other (`ActorSystem.scala:1100`).
//   The loggers start before it (`ActorRefProvider.scala:626`), if any is an actor.
//
// Deliberate differences: none.

// What the supervision specs of the actor kernel share. `guardian_strategy`,
// `supervisor_strategy`, `supervisor_hierarchy_stress` and `actor_termination_core` import it.
module supervision_types {
  // The answer of a strategy to a failure (Pekko v2.0.0 `actor/FaultHandling.scala:118`,
  // `:128`, `:140`, `:151`, `:161`). The `D` keeps it apart from system messages such as the
  // `Resume` of `actor_termination_core`.
  type Directive = DResume | DRestart | DStop | DEscalate
}

// The model has one worker below each guardian. A step is a failure together with all that
// follows from it. When `/user` decides is in `user_guardian_supervision.qnt`.
module guardian_strategy {
  import supervision_types.*

  type Guardian = User | System
  type Failure = Throws | Killed
  // A worker that runs has the number of its instance.
  type Worker = Absent | Runs(int) | Ended

  // What the strategy that the setup names answers to every failure.
  var configured: Directive
  // One of the loggers is an actor. It is the first child of `/system` then. Otherwise
  // that is the dead letter listener.
  var hasLogger: bool
  var belowUser: Worker
  var belowSystem: Worker
  // The dead letter listener runs.
  var listens: bool
  // The system has terminated.
  var down: bool
  // How often the worker below `/system` has thrown.
  var thrown: int

  action initWith(answer: Directive, logger: bool): bool = all {
    configured' = answer,
    hasLogger' = logger,
    belowUser' = Absent,
    belowSystem' = Absent,
    listens' = true,
    down' = false,
    thrown' = 0,
  }

  action init = {
    nondet answer = Set(DResume, DRestart, DStop, DEscalate).oneOf()
    nondet logger = Set(true, false).oneOf()
    initWith(answer, logger)
  }

  pure def defaultAnswer(failure: Failure): Directive = if (failure == Killed) DStop else DRestart

  def answerOf(guardian: Guardian, failure: Failure): Directive =
    if (guardian == User) configured else defaultAnswer(failure)

  def workerBelow(guardian: Guardian): Worker = if (guardian == User) belowUser else belowSystem

  pure def isRunning(worker: Worker): bool = match worker {
    | Runs(_) => true
    | _ => false
  }

  // What becomes of a worker that has failed.
  pure def after(worker: Worker, answer: Directive): Worker = match worker {
    | Runs(instance) => match answer {
      | DResume => worker
      | DRestart => Runs(instance + 1)
      | DStop => Ended
      | DEscalate => Ended
    }
    | _ => worker
  }

  // `worker` is now the one below `guardian`. The end of the system ends all that is left.
  action goOn(guardian: Guardian, worker: Worker, listening: bool, ends: bool): bool = {
    def workerAfter(other: Guardian): Worker = {
      val now = if (other == guardian) worker else workerBelow(other)
      if (ends) now.after(DStop) else now
    }
    all {
      configured' = configured,
      hasLogger' = hasLogger,
      belowUser' = workerAfter(User),
      belowSystem' = workerAfter(System),
      listens' = (listening and not(ends)),
      down' = (down or ends),
    }
  }

  action startBelow(guardian: Guardian): bool = all {
    not(down),
    workerBelow(guardian) == Absent,
    goOn(guardian, Runs(1), listens, false),
    thrown' = thrown,
  }

  action failBelow(guardian: Guardian, failure: Failure): bool = {
    val answer = answerOf(guardian, failure)
    all {
      isRunning(workerBelow(guardian)),
      goOn(guardian, workerBelow(guardian).after(answer), listens, answer == DEscalate),
      thrown' = if (guardian == System and failure == Throws) thrown + 1 else thrown,
    }
  }

  action start = {
    nondet guardian = Set(User, System).oneOf()
    startBelow(guardian)
  }

  action failWorker = {
    nondet guardian = Set(User, System).oneOf()
    nondet failure = Set(Throws, Killed).oneOf()
    failBelow(guardian, failure)
  }

  // The event sink that the listener writes to throws.
  action failListener = {
    val answer = answerOf(System, Throws)
    all {
      listens,
      goOn(System, belowSystem, answer != DStop, answer == DEscalate),
      thrown' = thrown,
    }
  }

  // Nothing is left that can fail.
  action rest = all {
    down,
    goOn(System, belowSystem, listens, false),
    thrown' = thrown,
  }

  action step = any { start, failWorker, failListener, rest }

  // `/system` restarts its worker, whatever the setup names and whichever child came first.
  val systemRestarts = match belowSystem {
    | Runs(instance) => instance == thrown + 1
    | _ => true
  }

  // The setup decides below `/user`. Only a restart brings a new instance, and only a stop
  // or an escalation ends the worker. An escalation ends the system too.
  val userFollowsTheSetup = match belowUser {
    | Runs(instance) => configured == DRestart or instance == 1
    | Ended => configured == DStop or (configured == DEscalate and down)
    | _ => true
  }

  // Only a failure below `/user` can end the system.
  val onlyUserEndsTheSystem = down implies (configured == DEscalate and belowUser == Ended)

  val listensToTheEnd = listens == not(down)

  val invariant = and { systemRestarts, userFollowsTheSetup, onlyUserEndsTheSystem, listensToTheEnd }

  // #2606: the listener is the first child of `/system`, and the setup escalates.
  run systemActorIsRestartedWhateverTheSetupNamesTest = initWith(DEscalate, false)
    .then(startBelow(System))
    .then(failBelow(System, Throws))
    .expect(belowSystem == Runs(2) and not(down) and invariant)

  // #2606: the listener itself.
  run failingListenerLeavesTheSystemRunningTest = initWith(DEscalate, false)
    .then(startBelow(User))
    .then(failListener)
    .expect(listens and belowUser == Runs(1) and not(down) and invariant)

  run killedSystemActorStopsAloneTest = initWith(DResume, false)
    .then(startBelow(User))
    .then(startBelow(System))
    .then(failBelow(System, Killed))
    .expect(belowSystem == Ended and belowUser == Runs(1) and not(down) and invariant)

  run setupDecidesBelowUserTest = initWith(DEscalate, true)
    .then(startBelow(User))
    .then(startBelow(System))
    .then(failBelow(User, Throws))
    .expect(belowUser == Ended and belowSystem == Ended and down and invariant)
    .then(rest)
    .expect(down and invariant)
}
