// spec-kind: interface
// Which behavior a typed actor sends PostStop or PreRestart to when it fails
// while a stash hands its behavior the messages it unstashes (#1713, #1906).
//
// Pekko v2.0.0's `StashBufferImpl.interpretUnstashedMessages` wraps a failure
// of the behavior that handles an unstashed message in an `UnstashException`
// that carries that behavior. An unstash further out wraps it again on the way
// out, so the outermost unstash's behavior is the one `ActorAdapter` installs
// before it rethrows the cause (`PostStop` reaches it), and the one
// `RestartSupervisor` (`Behaviors.supervise(...).onFailure(restart)`) sends
// `PreRestart` to instead of `PostStop` (`Supervision.scala:322,331`). A
// failure outside any unstash leaves the actor's behavior as it was.
//
// fraktor's typed crate cannot catch a panic, so the stash keeps the behavior
// with the actor before it hands it a message and forgets it once the message
// is handled. An unstash nested in a message that an outer unstash hands out
// keeps nothing, as the outer one already keeps its behavior. The actor
// installs the kept behavior when it stops or restarts. `expected` is the
// behavior Pekko would send PostStop or PreRestart to, found from the
// unstashes in progress; `postStop` and `preRestart` record which behavior the
// kept behavior leads to under stop or restart supervision.
//
// Under `supervise(resume)` (#1295), Pekko's `ResumeSupervisor` returns the
// behavior of the `UnstashException` (`Supervision.scala:173-182`): the actor
// goes on with the kept behavior, sends no signal, and the messages the
// failed unstash did not hand out stay in the stash (`StashSpec` "handle
// resume correctly on failure unstashing"). Under restart the initial behavior
// runs again and its `withStash` builds a new, empty buffer (`StashSpec`
// `testPreRestart`'s "stash-size-0"). `stashed` counts the messages in the
// stash the actor reads; `resumedTo` is the behavior the last resume installed.
module stash_unstash_failure {
  pure val MaxId = 6
  pure val MaxDepth = 2
  pure val Messages = 4

  // An unstash in progress: the behavior it runs now, whether that behavior
  // is handling a message, and whether this unstash keeps the behavior.
  type Frame = { behavior: int, handling: bool, keeps: bool }

  var behavior: int
  var kept: int
  var frames: List[Frame]
  var started: bool
  var failed: bool
  var postStop: int
  var preRestart: int
  var expected: int
  var handlers: List[int]
  var nextId: int
  var stashed: int
  var resumedTo: int

  pure def top(list: List[Frame]): Frame = list[list.length() - 1]
  pure def withTop(list: List[Frame], frame: Frame): List[Frame] = list.slice(0, list.length() - 1).append(frame)
  // The messages left in the stash the actor reads after a failure: a
  // restart reads the new, empty stash of the initial behavior.
  pure def stashAfter(restart: bool, left: int): int = if (restart) 0 else left
  // The behavior of the outermost unstash that is handling a message.
  pure def outermostHandling(list: List[Frame]): int =
    list.foldl(0, (found, frame) => if (found == 0 and frame.handling) frame.behavior else found)

  action keepOutcome = all {
    failed' = failed,
    postStop' = postStop,
    preRestart' = preRestart,
    expected' = expected,
    resumedTo' = resumedTo,
  }

  action init = all {
    behavior' = 1,
    kept' = 0,
    frames' = [],
    started' = false,
    failed' = false,
    postStop' = 0,
    preRestart' = 0,
    expected' = 0,
    handlers' = [],
    nextId' = 2,
    stashed' = Messages,
    resumedTo' = 0,
  }

  // The actor's behavior, or the behavior handling a message of the
  // innermost unstash, unstashes with a new behavior.
  action unstash = all {
    not(failed),
    nextId <= MaxId,
    frames.length() < MaxDepth,
    if (frames.length() == 0) not(started) else top(frames).handling,
    frames' = frames.append({ behavior: nextId, handling: false, keeps: false }),
    nextId' = nextId + 1,
    started' = true,
    behavior' = behavior,
    kept' = kept,
    handlers' = handlers,
    stashed' = stashed,
    keepOutcome,
  }

  // The innermost unstash hands its behavior the next message.
  action handle = all {
    not(failed),
    frames.length() > 0,
    not(top(frames).handling),
    stashed > 0,
    val keeps = kept == 0
    all {
      frames' = withTop(frames, { ...top(frames), handling: true, keeps: keeps }),
      kept' = if (keeps) top(frames).behavior else kept,
    },
    handlers' = handlers.append(top(frames).behavior),
    behavior' = behavior,
    started' = started,
    nextId' = nextId,
    stashed' = stashed - 1,
    keepOutcome,
  }

  // The behavior handling the message returns: a new behavior when
  // `switch`, `same` otherwise.
  action handled(switch: bool): bool = all {
    not(failed),
    frames.length() > 0,
    top(frames).handling,
    not(switch) or nextId <= MaxId,
    val after = if (switch) nextId else top(frames).behavior
    frames' = withTop(frames, { behavior: after, handling: false, keeps: false }),
    kept' = if (top(frames).keeps) 0 else kept,
    nextId' = if (switch) nextId + 1 else nextId,
    behavior' = behavior,
    started' = started,
    handlers' = handlers,
    stashed' = stashed,
    keepOutcome,
  }

  // The innermost unstash has handed out its messages. The outermost one
  // returns its behavior to the actor.
  action finishUnstash = all {
    not(failed),
    frames.length() > 0,
    not(top(frames).handling),
    frames' = frames.slice(0, frames.length() - 1),
    behavior' = if (frames.length() == 1) top(frames).behavior else behavior,
    kept' = kept,
    started' = started,
    nextId' = nextId,
    handlers' = handlers,
    stashed' = stashed,
    keepOutcome,
  }

  // A behavior fails: inside the innermost unstash's message when one is
  // handling, and in a later message to the actor otherwise. Under stop
  // supervision (`restart == false`) the actor installs the kept behavior and
  // sends it PostStop; under `supervise(restart)` (`restart == true`), Pekko's
  // `RestartSupervisor` sends PreRestart to the same behavior and resets to
  // the initial behavior (`1`) without sending PostStop.
  action failWith(restart: bool): bool = all {
    not(failed),
    frames.length() == 0 or top(frames).handling,
    val installed = if (kept != 0) kept else behavior
    val outermost = outermostHandling(frames)
    all {
      behavior' = if (restart) 1 else installed,
      postStop' = if (restart) 0 else installed,
      preRestart' = if (restart) installed else 0,
      expected' = if (outermost != 0) outermost else behavior,
    },
    failed' = true,
    frames' = [],
    kept' = 0,
    started' = started,
    nextId' = nextId,
    handlers' = handlers,
    stashed' = stashAfter(restart, stashed),
    resumedTo' = resumedTo,
  }

  // A behavior fails by returning `Err(ActorError)` from `try_receive*` /
  // `try_unstash*` (#2195): converges identically to `failWith(restart)` for
  // both stop and restart supervision.
  action failByError(restart: bool): bool = all {
    not(failed),
    frames.length() == 0 or top(frames).handling,
    val installedErr = if (kept != 0) kept else behavior
    val outermost = outermostHandling(frames)
    all {
      behavior' = if (restart) 1 else installedErr,
      postStop' = if (restart) 0 else installedErr,
      preRestart' = if (restart) installedErr else 0,
      expected' = if (outermost != 0) outermost else behavior,
    },
    failed' = true,
    frames' = [],
    kept' = 0,
    started' = started,
    nextId' = nextId,
    handlers' = handlers,
    stashed' = stashAfter(restart, stashed),
    resumedTo' = resumedTo,
  }

  action crash = failWith(false)
  action crashRestart = failWith(true)
  action failError = failByError(false)
  action failErrorRestart = failByError(true)

  // A behavior fails under `supervise(resume)`: the actor goes on with the
  // kept behavior, or its behavior when no unstash keeps one, sends no
  // signal, and leaves the messages the unstash did not hand out in the
  // stash. It may unstash them again.
  action resumeFailure = all {
    not(failed),
    frames.length() == 0 or top(frames).handling,
    val installedResume = if (kept != 0) kept else behavior
    all {
      behavior' = installedResume,
      resumedTo' = installedResume,
    },
    expected' = if (outermostHandling(frames) != 0) outermostHandling(frames) else behavior,
    stashed' = stashed,
    postStop' = postStop,
    preRestart' = preRestart,
    failed' = false,
    frames' = [],
    kept' = 0,
    started' = false,
    nextId' = nextId,
    handlers' = handlers,
  }

  // The same failure, by a panic or by `Err(ActorError)`.
  action crashResume = resumeFailure
  action failErrorResume = resumeFailure

  action step = any {
    unstash,
    handle,
    nondet switch = Set(true, false).oneOf()
    handled(switch),
    finishUnstash,
    crash,
    crashRestart,
    failError,
    failErrorRestart,
    crashResume,
    failErrorResume,
  }

  // Broken transitions the invariant must reject (#1906). They are not steps.
  // Before #1713: ignores the kept behavior and sends PostStop to the actor's
  // previous behavior when failing inside an unstash.
  action crashBugDropsKept = all {
    not(failed),
    frames.length() == 0 or top(frames).handling,
    behavior' = behavior,
    postStop' = behavior,
    preRestart' = 0,
    expected' = if (outermostHandling(frames) != 0) outermostHandling(frames) else behavior,
    failed' = true,
    frames' = [],
    kept' = 0,
    started' = started,
    nextId' = nextId,
    handlers' = handlers,
    stashed' = stashed,
    resumedTo' = resumedTo,
  }

  // Under `supervise(restart)`, ignores the kept behavior and sends PreRestart
  // to the actor's previous behavior when failing inside an unstash.
  action crashRestartBugDropsKept = all {
    not(failed),
    frames.length() == 0 or top(frames).handling,
    behavior' = 1,
    postStop' = 0,
    preRestart' = behavior,
    expected' = if (outermostHandling(frames) != 0) outermostHandling(frames) else behavior,
    failed' = true,
    frames' = [],
    kept' = 0,
    started' = started,
    nextId' = nextId,
    handlers' = handlers,
    stashed' = 0,
    resumedTo' = resumedTo,
  }

  // Each nested unstash overwrites `kept` with its own behavior instead of
  // keeping the outermost unstash's behavior.
  action handleBugKeepsInnermost = all {
    not(failed),
    frames.length() > 0,
    not(top(frames).handling),
    frames' = withTop(frames, { ...top(frames), handling: true, keeps: true }),
    kept' = top(frames).behavior,
    handlers' = handlers.append(top(frames).behavior),
    behavior' = behavior,
    started' = started,
    nextId' = nextId,
    stashed' = stashed - 1,
    keepOutcome,
  }

  // Sends both PostStop and PreRestart on a supervised restart failure.
  action crashRestartBugSendsBothSignals = all {
    not(failed),
    frames.length() == 0 or top(frames).handling,
    val target = if (kept != 0) kept else behavior
    all {
      behavior' = 1,
      postStop' = target,
      preRestart' = target,
    },
    expected' = if (outermostHandling(frames) != 0) outermostHandling(frames) else behavior,
    failed' = true,
    frames' = [],
    kept' = 0,
    started' = started,
    nextId' = nextId,
    handlers' = handlers,
    stashed' = 0,
    resumedTo' = resumedTo,
  }

  // #2195: `try_unstash` mistakenly calls `forget_behavior_on_failure()` on
  // `Err(ActorError)`, dropping `kept` so PostStop goes to the old behavior.
  action failByErrorBugForgetsKept = all {
    not(failed),
    frames.length() == 0 or top(frames).handling,
    behavior' = behavior,
    postStop' = behavior,
    preRestart' = 0,
    expected' = if (outermostHandling(frames) != 0) outermostHandling(frames) else behavior,
    failed' = true,
    frames' = [],
    kept' = 0,
    started' = started,
    nextId' = nextId,
    handlers' = handlers,
    stashed' = stashed,
    resumedTo' = resumedTo,
  }

  // The behavior kept is that of the outermost unstash handling a message.
  val keptOutermost = failed or kept == outermostHandling(frames)
  // PostStop reaches the behavior Pekko sends it to (never sent on restart).
  val postStopAsPekko = postStop == 0 or (failed and preRestart == 0 and postStop == expected)
  // PreRestart reaches the behavior Pekko's RestartSupervisor sends it to (never sent on stop).
  val preRestartAsPekko = preRestart == 0 or (failed and postStop == 0 and preRestart == expected)
  // A failure delivers exactly one lifecycle signal: PostStop on stop, PreRestart on restart.
  val failureSignalsOnce = not(failed) or (postStop != 0) != (preRestart != 0)
  // A resume goes on with the behavior Pekko's ResumeSupervisor returns and sends no signal.
  val resumeAsPekko = failed or resumedTo == 0 or (resumedTo == expected and postStop == 0 and preRestart == 0)
  // The stash keeps every message no behavior has handled, a resume included.
  val stashKeepsTheRest = (failed and preRestart != 0) or stashed == Messages - handlers.length()
  // A restart starts over with the new, empty stash of the initial behavior.
  val restartEmptiesStash = not(failed and preRestart != 0) or stashed == 0
  val invariant = keptOutermost and postStopAsPekko and preRestartAsPekko and failureSignalsOnce and resumeAsPekko
    and stashKeepsTheRest and restartEmptiesStash

  // `StashSpec` "signal PostStop to the latest unstashed behavior on
  // failure": two messages move on to new behaviors, and the third fails.
  run failWhileUnstashingTest =
    init
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(crash)
      .expect(handlers == [2, 3, 4] and postStop == 4 and preRestart == 0 and expected == 4 and invariant)

  // A failure in an unstash nested in a message of an outer unstash reaches
  // the outer unstash's behavior.
  run failInNestedUnstashTest =
    init
      .then(unstash)
      .then(handle)
      .then(unstash)
      .then(handle)
      .then(crash)
      .expect(handlers == [2, 3] and postStop == 2 and preRestart == 0 and expected == 2 and invariant)

  // After a nested unstash returns, a failure of the outer behavior still
  // reaches it.
  run failAfterNestedUnstashTest =
    init
      .then(unstash)
      .then(handle)
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(finishUnstash)
      .then(handled(false))
      .then(handle)
      .then(crash)
      .expect(handlers == [2, 3, 2] and postStop == 2 and preRestart == 0 and expected == 2 and invariant)

  // Once the unstash returns, a later failure reaches the actor's behavior,
  // not the one the unstash kept.
  run failAfterUnstashTest =
    init
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(finishUnstash)
      .then(crash)
      .expect(handlers == [2] and behavior == 3 and postStop == 3 and preRestart == 0 and expected == 3 and invariant)

  // `StashSpec` "signal PreRestart to the latest unstashed behavior on failure
  // with restart supervision" (#1906): two messages switch behaviors, and the
  // third fails under `supervise(restart)`.
  run failWhileUnstashingRestartTest =
    init
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(crashRestart)
      .expect(handlers == [2, 3, 4] and preRestart == 4 and postStop == 0 and behavior == 1 and expected == 4 and invariant)

  // Under `supervise(restart)`, a failure in a nested unstash sends PreRestart
  // to the outer unstash's behavior.
  run failInNestedUnstashRestartTest =
    init
      .then(unstash)
      .then(handle)
      .then(unstash)
      .then(handle)
      .then(crashRestart)
      .expect(handlers == [2, 3] and preRestart == 2 and postStop == 0 and behavior == 1 and expected == 2 and invariant)

  // After an unstash returns, a later failure under `supervise(restart)` sends
  // PreRestart to the actor's current behavior.
  run failAfterUnstashRestartTest =
    init
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(finishUnstash)
      .then(crashRestart)
      .expect(handlers == [2] and preRestart == 3 and postStop == 0 and behavior == 1 and expected == 3 and invariant)

  // Negative controls (#1906): broken transitions must break `invariant`.
  // #1713: failing inside an unstash and sending PostStop to the old behavior.
  run bugPostStopDropsKeptTest =
    init
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(crashBugDropsKept)
      .expect(handlers == [2, 3, 4] and postStop == 1 and expected == 4 and not(postStopAsPekko) and not(invariant))

  // #1906: failing inside an unstash under `supervise(restart)` and sending
  // PreRestart to the old behavior instead of the kept unstashed behavior.
  run bugPreRestartDropsKeptTest =
    init
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(crashRestartBugDropsKept)
      .expect(handlers == [2, 3, 4] and preRestart == 1 and expected == 4 and not(preRestartAsPekko) and not(invariant))

  // #1906: nested unstash overwrites `kept` with the innermost behavior,
  // violating `keptOutermost` and sending PostStop to the innermost behavior.
  run bugNestedUnstashKeepsInnermostTest =
    init
      .then(unstash)
      .then(handle)
      .then(unstash)
      .then(handleBugKeepsInnermost)
      .expect(kept == 3 and outermostHandling(frames) == 2 and not(keptOutermost) and not(invariant))
      .then(crash)
      .expect(handlers == [2, 3] and postStop == 3 and expected == 2 and not(postStopAsPekko) and not(invariant))

  // #1906: supervised restart sends both PostStop and PreRestart.
  run bugRestartSendsBothSignalsTest =
    init
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(crashRestartBugSendsBothSignals)
      .expect(handlers == [2, 3, 4] and postStop == 4 and preRestart == 4 and not(failureSignalsOnce) and not(invariant))

  // #2195: `try_receive_with_signal` + `try_unstash` returning `Err(ActorError)`
  // keeps the exact same behavior as `panic!` for PostStop and PreRestart.
  run failByErrorWhileUnstashingTest =
    init
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(failError)
      .expect(handlers == [2, 3, 4] and postStop == 4 and preRestart == 0 and expected == 4 and invariant)

  run failByErrorInNestedUnstashTest =
    init
      .then(unstash)
      .then(handle)
      .then(unstash)
      .then(handle)
      .then(failError)
      .expect(handlers == [2, 3] and postStop == 2 and preRestart == 0 and expected == 2 and invariant)

  run failByErrorWhileUnstashingRestartTest =
    init
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(failErrorRestart)
      .expect(handlers == [2, 3, 4] and preRestart == 4 and postStop == 0 and behavior == 1 and expected == 4 and invariant)

  // Negative control (#2195): forgetting `kept` on `Err(ActorError)` breaks `invariant`.
  run bugErrorForgetsKeptTest =
    init
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(failByErrorBugForgetsKept)
      .expect(handlers == [2, 3, 4] and postStop == 1 and expected == 4 and not(postStopAsPekko) and not(invariant))

  // `StashSpec` "handle resume correctly on failure unstashing" (#1295): the
  // third message fails under `supervise(resume)`, the actor goes on with the
  // behavior that failed, and a later unstash hands out the rest.
  run resumeWhileUnstashingTest =
    init
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(crashResume)
      .expect(behavior == 4 and resumedTo == 4 and stashed == 1 and postStop == 0 and preRestart == 0 and invariant)
      .then(unstash)
      .then(handle)
      .then(handled(false))
      .then(finishUnstash)
      .expect(handlers == [2, 3, 4, 5] and behavior == 5 and stashed == 0 and not(failed) and invariant)

  // Under `supervise(resume)`, a failure in a nested unstash resumes with the
  // outer unstash's behavior.
  run resumeInNestedUnstashTest =
    init
      .then(unstash)
      .then(handle)
      .then(unstash)
      .then(handle)
      .then(crashResume)
      .expect(handlers == [2, 3] and behavior == 2 and resumedTo == 2 and stashed == 2 and invariant)

  // Once the unstash returns, a failure under `supervise(resume)` keeps the
  // actor's behavior and the messages no unstash took.
  run resumeAfterUnstashTest =
    init
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(finishUnstash)
      .then(crashResume)
      .expect(handlers == [2] and behavior == 3 and resumedTo == 3 and stashed == 3 and invariant)

  // The resume by `Err(ActorError)` goes the same way as by a panic.
  run resumeByErrorWhileUnstashingTest =
    init
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(failErrorResume)
      .expect(handlers == [2, 3] and behavior == 3 and resumedTo == 3 and stashed == 2 and invariant)
      .then(unstash)
      .then(handle)
      .then(handled(false))
      .then(finishUnstash)
      .expect(handlers == [2, 3, 4] and behavior == 4 and stashed == 1 and invariant)
}
