// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// What an actor hears of a future piped with `pipe_to_self` that panics.
//
// Apache Pekko v2.0.0, `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal`:
// - `ActorContextImpl.scala:281-283`: the result of the future reaches the actor
//   that piped it as an `AdaptMessage`, a success or a failure.
// - `adapter/ActorAdapter.scala:108-114,202-222`: the actor runs the function of
//   that message and handles what it returns. It does not fail.
//
// Deliberate differences:
// - A Rust future that panics is a failed result here. Pekko's code does not say
//   so: that a body which throws completes a `Future` with a `Failure` is a rule
//   of `scala.concurrent.Future`, and a panic is taken for such an exception.
// - A Rust future runs only when it is polled. `pipe_to_self` polls it once on
//   the stack of the actor; each later poll runs as a `DetachedFuture` task on
//   the actor's dispatcher. `interface/typed_pipe_to_self_contract.qnt` and
//   `impl/typed_pipe_to_self_tasks_impl.qnt` cover those polls.
//
// One actor under a supervisor that restarts it pipes up to two futures at a
// time. It handles `n` for the value of the future `n`, and `-n` for its panic.
//
// `rule` is "panicIsAFailure" for the model. The other values break it; the runs
// that start with their `init*` action show that `invariant` rejects them.
module pipe_to_self_panic {
  var rule: str
  // The futures whose source has not ended them, by number.
  var pending: Set[int]
  // Those of them that nothing polls any more.
  var abandoned: Set[int]
  var piped: int
  // The values and, negative, the panics the actor handled.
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

  action init = initWith("panicIsAFailure")
  // Before the fix: the panic of a later poll failed the poller of the system.
  action initSilentLaterPanic = initWith("silentLaterPanic")
  // Before the fix: the panic of the first poll unwound into the actor.
  action initFirstPanicFailsTheActor = initWith("firstPanicFailsTheActor")
  // The panic of a later poll raises itself in the actor instead of the function.
  action initLaterPanicFailsTheActor = initWith("laterPanicFailsTheActor")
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
    val unwinds = rule == "firstPanicFailsTheActor"
    all {
      starts' = if (unwinds) starts + 1 else starts,
      handled' = if (unwinds) handled else handled.append(-(piped + 1)),
    },
    rule' = rule, pending' = pending, abandoned' = abandoned, stopped' = stopped, dead' = dead,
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
    val fails = rule == "laterPanicFailsTheActor"
    val others = pending.exclude(Set(number))
    all {
      handled' = if (heard and not(stopped) and not(fails)) handled.append(-number) else handled,
      starts' = if (not(stopped) and fails) starts + 1 else starts,
      dead' = if (heard and stopped) dead + 1 else dead,
      pending' = others,
      abandoned' = if (rule == "pollerGivesUp") others else Set(),
    },
    panics' = panics + 1,
    rule' = rule, piped' = piped, stopped' = stopped, completed' = completed,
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

  // Each value and each panic reaches the actor once, or finds it stopped.
  val everyEndIsHeard = panics + completed == handled.length() + dead
  // The panic of a piped future does not fail the actor.
  val actorDoesNotFail = starts == 1
  // A panic ends its own future only.
  val otherFuturesGoOn = abandoned == Set()
  val invariant = everyEndIsHeard and actorDoesNotFail and otherFuturesGoOn

  run laterPanicIsAFailureTest =
    init.then(pipePending).then(panicOldest)
      .expect(starts == 1 and pending == Set() and handled == [-1] and invariant)

  run firstPanicIsAFailureTest =
    init.then(pipePanicking).expect(starts == 1 and pending == Set() and handled == [-1] and invariant)

  run otherFutureStillDeliversTest =
    init.then(pipePending).then(pipePending).then(panicOldest).then(completeOldest)
      .expect(starts == 1 and handled == [-1, 2] and invariant)

  run panicAfterTheStopIsADeadLetterTest =
    init.then(pipePending).then(stop).then(panicNewest)
      .expect(starts == 1 and dead == 1 and invariant)

  // Negative controls: `invariant` rejects each broken rule.
  run brokenSilentLaterPanicTest =
    initSilentLaterPanic.then(pipePending).then(panicOldest)
      .expect(starts == 1 and not(everyEndIsHeard) and not(invariant))

  run brokenFirstPanicFailsTheActorTest =
    initFirstPanicFailsTheActor.then(pipePanicking)
      .expect(starts == 2 and handled == [] and not(everyEndIsHeard) and not(actorDoesNotFail) and not(invariant))

  run brokenLaterPanicFailsTheActorTest =
    initLaterPanicFailsTheActor.then(pipePending).then(panicOldest)
      .expect(starts == 2 and handled == [] and not(everyEndIsHeard) and not(actorDoesNotFail) and not(invariant))

  run brokenPollerGivesUpTest =
    initPollerGivesUp.then(pipePending).then(pipePending).then(panicNewest)
      .expect(not(otherFuturesGoOn) and not(invariant))
      .then(completeOldest)
      .expect(handled == [-2] and not(everyEndIsHeard) and not(invariant))
}
