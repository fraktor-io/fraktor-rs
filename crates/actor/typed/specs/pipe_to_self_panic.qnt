// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Who hears that a future piped with `pipe_to_self` panicked.
//
// Apache Pekko v2.0.0, `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal`:
// - `ActorContextImpl.scala:281-283`: the result of the future reaches the actor
//   that piped it as an `AdaptMessage`.
// - `adapter/ActorAdapter.scala:108-114,202-222`: the actor runs the function of
//   that message, and a function that fails is `MessageAdaptionFailure`.
// - `BehaviorImpl.scala:73-76`: a behavior that leaves that signal unhandled fails,
//   so its supervisor restarts it.
//
// Deliberate differences:
// - Pekko's `Future` turns a body that throws into a failed result, which the
//   function gets. A Rust future that panics has no result, so the function
//   does not run and the actor fails
//   (`docs/pekko-differences/2459-pipe-to-self-future-panic.yaml`).
// - A Rust future runs only when it is polled. `pipe_to_self` polls it once on
//   the stack of the actor; the poller of the system makes every later poll.
//   `typed_pipe_to_self.qnt` and `pipe_poller.qnt` cover those polls.
//
// One actor under a supervisor that restarts it pipes up to two futures at a
// time. A restart leaves the piped futures alone, as in Pekko.
//
// `rule` is "actorFails" for the model. The other values break it; the runs
// that start with their `init*` action show that `invariant` rejects them.
module pipe_to_self_panic {
  var rule: str
  // The futures whose source has not ended them, by number.
  var pending: Set[int]
  // Those of them that nothing polls any more.
  var abandoned: Set[int]
  var piped: int
  // The results the actor handled.
  var handled: List[int]
  var starts: int
  var stopped: bool
  // The results and the panics that found the actor stopped.
  var dead: int
  // The futures that panicked, and those that were completed.
  var panics: int
  var completed: int

  action initWith(broken: str): bool = all {
    rule' = broken,
    pending' = Set(),
    abandoned' = Set(),
    piped' = 0,
    handled' = [],
    starts' = 1,
    stopped' = false,
    dead' = 0,
    panics' = 0,
    completed' = 0,
  }

  action init = initWith("actorFails")
  // Before the fix: the panic of a later poll failed the poller of the system.
  action initSilentLaterPanic = initWith("silentLaterPanic")
  // The poller gives up every future with the one that panicked.
  action initPollerGivesUp = initWith("pollerGivesUp")

  action pipePending: bool = all {
    not(stopped),
    pending.size() < 2,
    pending' = pending.union(Set(piped + 1)),
    piped' = piped + 1,
    abandoned' = abandoned,
    rule' = rule, handled' = handled, starts' = starts, stopped' = stopped, dead' = dead,
    panics' = panics, completed' = completed,
  }

  // The future panics at the poll that `pipe_to_self` makes.
  action pipePanicking: bool = all {
    not(stopped),
    piped' = piped + 1,
    panics' = panics + 1,
    starts' = starts + 1,
    rule' = rule, pending' = pending, abandoned' = abandoned, handled' = handled, stopped' = stopped, dead' = dead,
    completed' = completed,
  }

  // The source of the future `number` completes it.
  action complete(number: int): bool = all {
    pending.contains(number),
    val polled = not(abandoned.contains(number))
    all {
      handled' = if (polled and not(stopped)) handled.append(number) else handled,
      dead' = if (polled and stopped) dead + 1 else dead,
    },
    pending' = pending.exclude(Set(number)),
    abandoned' = abandoned.exclude(Set(number)),
    completed' = completed + 1,
    rule' = rule, piped' = piped, starts' = starts, stopped' = stopped, panics' = panics,
  }

  // The future `number` panics at a later poll.
  action panic(number: int): bool = all {
    pending.contains(number),
    val heard = not(abandoned.contains(number)) and rule != "silentLaterPanic"
    val others = pending.exclude(Set(number))
    all {
      starts' = if (heard and not(stopped)) starts + 1 else starts,
      dead' = if (heard and stopped) dead + 1 else dead,
      pending' = others,
      abandoned' = if (rule == "pollerGivesUp") others else Set(),
    },
    panics' = panics + 1,
    rule' = rule, piped' = piped, handled' = handled, stopped' = stopped, completed' = completed,
  }

  // The pending future piped first or, unless `oldest`, last; 0 without one.
  def pendingOne(oldest: bool): int =
    pending.fold(0, (found, number) =>
      if (found == 0 or (oldest and number < found) or (not(oldest) and number > found)) number else found)

  action completeOldest = complete(pendingOne(true))
  action completeNewest = complete(pendingOne(false))
  action panicOldest = panic(pendingOne(true))
  action panicNewest = panic(pendingOne(false))

  action stop: bool = all {
    not(stopped),
    stopped' = true,
    rule' = rule, pending' = pending, abandoned' = abandoned, piped' = piped, handled' = handled, starts' = starts, dead' = dead,
    panics' = panics, completed' = completed,
  }

  action step = any {
    pipePending,
    pipePanicking,
    completeOldest,
    completeNewest,
    panicOldest,
    panicNewest,
    stop,
  }

  // Each result and each panic reaches the actor once, or finds it stopped.
  val everyEndIsHeard = panics + completed == starts - 1 + handled.length() + dead
  // A panic ends its own future only.
  val otherFuturesGoOn = abandoned == Set()
  val invariant = everyEndIsHeard and otherFuturesGoOn

  run laterPanicFailsTheActorTest =
    init.then(pipePending).then(panicOldest)
      .expect(starts == 2 and pending == Set() and handled == [] and invariant)

  run firstPanicFailsTheActorTest =
    init.then(pipePanicking).expect(starts == 2 and pending == Set() and invariant)

  run otherFutureStillDeliversTest =
    init.then(pipePending).then(pipePending).then(panicOldest).then(completeOldest)
      .expect(starts == 2 and handled == [2] and invariant)

  run panicAfterTheStopIsADeadLetterTest =
    init.then(pipePending).then(stop).then(panicNewest)
      .expect(starts == 1 and dead == 1 and invariant)

  // Negative controls: `invariant` rejects each broken rule.
  run brokenSilentLaterPanicTest =
    initSilentLaterPanic.then(pipePending).then(panicOldest)
      .expect(starts == 1 and not(everyEndIsHeard) and not(invariant))

  run brokenPollerGivesUpTest =
    initPollerGivesUp.then(pipePending).then(pipePending).then(panicNewest)
      .expect(not(otherFuturesGoOn) and not(invariant))
      .then(completeOldest)
      .expect(handled == [] and not(everyEndIsHeard) and not(invariant))
}
