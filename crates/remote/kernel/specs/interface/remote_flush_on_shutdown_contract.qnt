// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// What the shutdown of the remote transport may rely on while it flushes its associations.
//
// Pekko v2.0.0, remote/src/test/scala/org/apache/pekko/remote/artery/FlushOnShutdownSpec.scala:
// - "flush messages enqueued before shutdown" (:29-60): messages that were sent before
//   `terminate()` arrive, and the system terminates within the limit of the test. The test needs a
//   transport, which this spec leaves out: it has the actor between the two.
//
// Pekko v2.0.0, remote/src/main/scala/org/apache/pekko/remote/artery/FlushOnShutdown.scala:
// - `props` (:31-34) needs at least one association.
// - The constructor (:49-50) books the timeout with the scheduler of the system, once.
// - `preStart` (:52-71) sends the hint to every association and adds up the
//   acknowledgements that it waits for. An association whose handshake was not completed gets
//   the hint, too, but nobody waits for it. With a sum of zero, `done` succeeds and the actor
//   stops. When a hint fails, `done` fails.
// - `postStop` (:73-77) cancels the timeout and completes `done`, whatever stopped the actor.
// - `receive` (:79-100) counts the acknowledgements of each system down, takes an unexpected
//   one as one of a system that owes none, and stops at the last one or at the timeout.
//
// Pekko v2.0.0, remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:
// - `shutdown` (:643-667) starts the actor and ends the transport only behind `done`,
//   whether it succeeded or failed.
//
// `remaining` keeps a system that owes no acknowledgement next to one that owes some
// (FlushOnShutdown.scala:57, :90). The actor then waits for an acknowledgement of both, or for
// the timeout. The model keeps this.
//
// Left out: the log lines, two associations with the same unique address, and which associations
// got the hint before the one whose hint fails (Pekko walks a `Set`): here every hint fails.
//
// The clock of the model counts halves of the timeout. No step asks the flush to look at the
// clock: when the second half has passed, the scheduler has delivered the timeout.
module remote_flush_on_shutdown_contract {
  type Cause = NotStopped | NothingToWaitFor | Flushed | TimedOut | StoppedFromOutside | HintFailed

  type State = {
    started: bool,
    // How many associations have received the hint.
    hinted: int,
    running: bool,
    // What each system still owes. `ABSENT` when the flush does not wait for it.
    remaining: str -> int,
    // "pending", "succeeded" or "failed".
    completion: str,
    halves: int,
  }

  pure val ABSENT = -1
  pure val SYSTEMS = Set("a", "b")
  // A system that has no association. Another incarnation of `a` is one, too.
  pure val STRANGER = "c"
  pure val SENDERS = SYSTEMS.union(Set(STRANGER))
  pure val TIMEOUT_HALVES = 2

  pure def waitsFor(remaining: str -> int): Set[str] =
    SENDERS.filter(s => remaining.get(s) != ABSENT)

  pure def owed(remaining: str -> int): int =
    waitsFor(remaining).fold(0, (sum, s) => sum + remaining.get(s))

  // One acknowledgement of `from` (FlushOnShutdown.scala:83-88).
  pure def acknowledged(remaining: str -> int, from: str): str -> int =
    remaining.set(from, if (remaining.get(from) <= 1) ABSENT else remaining.get(from) - 1)

  var s: State
  // What the invariants compare with: written by the steps, never read by them.
  var expected: str -> int
  var received: str -> int
  var cause: Cause
  // The rule that the replayed walks of a negative control break; "none" otherwise.
  var mutant: str

  pure val NOBODY: str -> int = SENDERS.mapBy(_ => ABSENT)
  pure val NONE: str -> int = SENDERS.mapBy(_ => 0)

  action initWith(broken: str): bool = all {
    mutant' = broken,
    s' = {
      started: false, hinted: 0, running: false, remaining: NOBODY,
      completion: "pending", halves: 0,
    },
    expected' = NOBODY,
    received' = NONE,
    cause' = NotStopped,
  }

  action init = initWith("none")
  action initForgetsSystemsThatOweNothing = initWith("forgetsSystemsThatOweNothing")
  action initSkipsUnknownPeers = initWith("skipsUnknownPeers")
  action initStrangerEndsTheFlush = initWith("strangerEndsTheFlush")
  action initTimeoutFails = initWith("timeoutFails")
  action initHidesTheFailedHint = initWith("hidesTheFailedHint")
  action initOutsideStopKeepsWaiting = initWith("outsideStopKeepsWaiting")

  // `a` and `b` are the acknowledgements that the hint to each system asks for, `ABSENT`
  // for an association without a completed handshake.
  action start(a: int, b: int): bool = {
    val asked = NOBODY.set("a", a).set("b", b)
    val nothing = owed(asked) == 0
    val kept = if (mutant == "forgetsSystemsThatOweNothing")
      asked.keys().mapBy(x => if (asked.get(x) == 0) ABSENT else asked.get(x)) else asked
    val hinted = if (mutant == "skipsUnknownPeers") SYSTEMS.filter(x => asked.get(x) != ABSENT) else SYSTEMS
    all {
      not(s.started),
      s' = {
        started: true, hinted: hinted.size(), running: not(nothing), remaining: kept,
        completion: if (nothing) "succeeded" else "pending", halves: 0,
      },
      mutant' = mutant,
      expected' = asked,
      cause' = if (nothing) NothingToWaitFor else NotStopped,
      received' = received,
    }
  }

  // The hint to an association fails.
  action startFails: bool = all {
    not(s.started),
    s' = { ...s, started: true, completion: if (mutant == "hidesTheFailedHint") "succeeded" else "failed" },
    cause' = HintFailed,
    mutant' = mutant,
    expected' = expected,
    received' = received,
  }

  action ack(from: str): bool = {
    val left = acknowledged(s.remaining, from)
    val last = waitsFor(left) == Set() or (mutant == "strangerEndsTheFlush" and from == STRANGER)
    all {
      s.started,
      received.get(from) < 3,
      if (s.running) all {
        s' = {
          ...s, remaining: left, running: not(last),
          completion: if (last) "succeeded" else s.completion,
        },
        received' = received.set(from, received.get(from) + 1),
        cause' = if (last) Flushed else cause,
      } else all {
        // A late acknowledgement reaches nobody.
        s' = s,
        received' = received,
        cause' = cause,
      },
      mutant' = mutant,
      expected' = expected,
    }
  }

  // Half of the timeout passes.
  action halfPasses: bool = {
    val due = s.running and s.halves + 1 == TIMEOUT_HALVES
    all {
      s.started,
      s.halves < TIMEOUT_HALVES,
      s' = {
        ...s, halves: s.halves + 1, running: s.running and not(due),
        completion: if (due and mutant == "timeoutFails") "failed" else if (due) "succeeded" else s.completion,
      },
      cause' = if (due) TimedOut else cause,
      mutant' = mutant,
      expected' = expected,
      received' = received,
    }
  }

  // Something else stops the actor, for example the end of the system.
  action stopFromOutside: bool = all {
    s.running,
    s' = { ...s, running: false, completion: if (mutant == "outsideStopKeepsWaiting") "pending" else "succeeded" },
    cause' = StoppedFromOutside,
    mutant' = mutant,
    expected' = expected,
    received' = received,
  }

  action step = {
    nondet a = Set(ABSENT, 0, 1, 2).oneOf()
    nondet b = Set(ABSENT, 0, 1, 2).oneOf()
    nondet from = SENDERS.oneOf()
    any { start(a, b), startFails, ack(from), halfPasses, stopFromOutside }
  }

  // The transport may go on exactly when the actor is gone.
  val doneFollowsTheActor = s.started implies ((s.completion == "pending") iff s.running)
  // A flush that did not time out was acknowledged by every system it waited for, as often as
  // that system was asked to.
  val flushedMeansAcknowledged = (cause == Flushed) implies SYSTEMS.forall(x =>
    expected.get(x) == ABSENT or received.get(x) >= expected.get(x))
  val neverLongerThanTheTimeout = s.running implies s.halves < TIMEOUT_HALVES
  val timeoutOnlyInTime = (cause == TimedOut) implies s.halves == TIMEOUT_HALVES
  val everyAssociationIsHinted = s.running implies s.hinted == SYSTEMS.size()
  val failsOnlyWithTheHint = (s.completion == "failed") iff (cause == HintFailed)

  val invariant = and {
    doneFollowsTheActor,
    flushedMeansAcknowledged,
    neverLongerThanTheTimeout,
    timeoutOnlyInTime,
    everyAssociationIsHinted,
    failsOnlyWithTheHint,
  }

  run everySystemAcknowledgesTest =
    init.then(start(2, 1)).then(ack("a")).then(ack("b")).then(ack("a"))
      .expect(and { cause == Flushed, s.completion == "succeeded", invariant })

  run nothingToWaitForTest =
    init.then(start(0, ABSENT)).expect(and { cause == NothingToWaitFor, s.completion == "succeeded", invariant })

  run timeoutEndsTheFlushTest =
    init.then(start(1, 1)).then(ack("a")).then(halfPasses)
      .expect(and { s.running, invariant })
      .then(halfPasses)
      .expect(and { cause == TimedOut, s.completion == "succeeded", invariant })

  run systemThatOwesNothingIsWaitedForTest =
    init.then(start(0, 1)).then(ack("b"))
      .expect(and { s.running, invariant })
      .then(ack("a"))
      .expect(and { cause == Flushed, invariant })

  run strangerIsIgnoredTest =
    init.then(start(1, ABSENT)).then(ack(STRANGER)).then(ack("b"))
      .expect(and { s.running, invariant })

  run failingHintFailsDoneTest =
    init.then(startFails).expect(and { s.completion == "failed", invariant })

  run stoppedActorReleasesTheShutdownTest =
    init.then(start(2, 2)).then(stopFromOutside).then(ack("a"))
      .expect(and { s.completion == "succeeded", invariant })
}
