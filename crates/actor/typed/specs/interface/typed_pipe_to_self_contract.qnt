// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Public contract of `ActorContext::pipe_to_self` (#2684), grounded in
// Apache Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/ActorContext.scala:331-338`
//   (`pipeToSelf`: pipes a future's outcome, adapted by `mapResult`, back to `self`).
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:280-294`
//   (`future.onComplete(value => self.unsafeUpcast ! AdaptMessage(value, mapResult))(ExecutionContext.parasitic)`).
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorContextAdapter.scala:138`
//   (`executionContext = classicActorContext.dispatcher`).
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:108-114`, `:202-222`
//   (`withSafelyAdapted`: `mapResult` runs inside the actor on its dispatcher; a failure emits `MessageAdaptionFailure`).
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/BehaviorImpl.scala:73-76`
//   (unhandled `MessageAdaptionFailure` rethrows its cause to supervision).
// - `actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:142`, `:208-262`
//   and `actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118`, `:135-138`
//   (dispatcher tasks outlive system termination; refused execution fails the future).
// - `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorContextPipeToSelfSpec.scala:45-102`
// - `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/javadsl/ActorContextPipeToSelfTest.java:61-159`
// - `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:1582-1615`
//
// CAUTION (2026-12-24, #2684): Because a Rust `Future` signals readiness via
// `Waker::wake` rather than a completion callback, two cross-future / message
// orderings may differ from Apache Pekko v2.0.0: (1) when one thread completes
// two pending piped futures in sequence, the actor may handle them in either
// order; (2) when one thread completes a pending piped future and then tells
// the actor a message, the actor may handle the message before the adapted
// result. An already-completed future still polls inside `pipe_to_self`, ahead
// of a message the actor sends itself afterwards, and `ctx.ask` keeps Pekko's
// order. Recorded in `docs/pekko-differences/2684-pipe-to-self-completion-order.yaml`.
//
// `rule` is "pekko" for the contract. The other values break one promise each
// and are rejected by both `invariant` and the `quint-connect` replay.
module typed_pipe_to_self_contract {
  pure val Running = "running"
  pure val Stopped = "stopped"

  var rule: str
  var status: str
  var systemUp: bool
  var starts: int
  var pending: int
  var handled: List[str]
  var signals: List[str]
  var mapRuns: int
  var mapOffActorThread: bool
  var mapAfterStop: bool
  var deadLettered: int
  var completions: int

  action initWith(broken: str): bool = all {
    rule' = broken,
    status' = Running,
    systemUp' = true,
    starts' = 1,
    pending' = 0,
    handled' = [],
    signals' = [],
    mapRuns' = 0,
    mapOffActorThread' = false,
    mapAfterStop' = false,
    deadLettered' = 0,
    completions' = 0,
  }

  action init = initWith("pekko")
  action initMapsOutsideActor = initWith("mapsOutsideActor")
  action initMapFailureSkipsSupervision = initWith("mapFailureSkipsSupervision")
  action initDeliversAfterStop = initWith("deliversAfterStop")
  action initDropsOnSystemStop = initWith("dropsOnSystemStop")
  action initReadyAfterSelfTell = initWith("readyAfterSelfTell")

  // Pipe an already-completed future and immediately tell `self` `"after"`.
  // The first poll runs inside `pipe_to_self`, so the adapted result arrives
  // ahead of `"after"`.
  action pipeReadyOk: bool = all {
    systemUp,
    status == Running,
    val swapped = rule == "readyAfterSelfTell"
    val nextHandled = if (swapped) handled.append("after").append("ok")
                      else handled.append("ok").append("after")
    all {
      handled' = nextHandled,
      mapRuns' = mapRuns + 1,
      completions' = completions + 1,
      rule' = rule, status' = status, systemUp' = systemUp, starts' = starts,
      pending' = pending, signals' = signals, mapOffActorThread' = mapOffActorThread, mapAfterStop' = mapAfterStop,
      deadLettered' = deadLettered,
    }
  }

  action pipeReadyKo: bool = all {
    systemUp,
    status == Running,
    handled' = handled.append("ko"),
    mapRuns' = mapRuns + 1,
    completions' = completions + 1,
    rule' = rule, status' = status, systemUp' = systemUp, starts' = starts,
    pending' = pending, signals' = signals, mapOffActorThread' = mapOffActorThread, mapAfterStop' = mapAfterStop,
    deadLettered' = deadLettered,
  }

  action pipeReadyMapFails: bool = all {
    systemUp,
    status == Running,
    val supervised = rule != "mapFailureSkipsSupervision"
    all {
      starts' = if (supervised) starts + 1 else starts,
      signals' = if (supervised) signals.append("PreRestart") else signals,
      mapRuns' = mapRuns + 1,
      completions' = completions + 1,
      rule' = rule, status' = status, systemUp' = systemUp, pending' = pending,
      handled' = handled, mapOffActorThread' = mapOffActorThread, mapAfterStop' = mapAfterStop, deadLettered' = deadLettered,
    }
  }

  // Pipe a pending future whose source will complete it from an outside thread.
  action pipePending: bool = all {
    systemUp,
    status == Running,
    pending == 0,
    pending' = 1,
    rule' = rule, status' = status, systemUp' = systemUp, starts' = starts,
    handled' = handled, signals' = signals, mapRuns' = mapRuns,
    mapOffActorThread' = mapOffActorThread, mapAfterStop' = mapAfterStop, deadLettered' = deadLettered,
    completions' = completions,
  }

  // Complete the pending future from an outside thread.
  action completeWith(outcome: str): bool = all {
    pending == 1,
    val reaches = systemUp and status == Running
    val wrongAfterStop = not(reaches) and systemUp and rule == "deliversAfterStop"
    val droppedAfterSystem = not(systemUp) and rule == "dropsOnSystemStop"
    val runsMap = reaches or wrongAfterStop
    val fails = runsMap and outcome == "map-fails"
    val supervised = fails and rule != "mapFailureSkipsSupervision"
    val offThread = runsMap and rule == "mapsOutsideActor"
    all {
      pending' = 0,
      starts' = if (supervised) starts + 1 else starts,
      signals' = if (supervised) signals.append("PreRestart") else signals,
      handled' = if (runsMap and not(fails)) handled.append(outcome) else handled,
      mapRuns' = if (runsMap) mapRuns + 1 else mapRuns,
      mapOffActorThread' = (mapOffActorThread or offThread),
      mapAfterStop' = (mapAfterStop or (runsMap and not(reaches))),
      deadLettered' = if (not(runsMap) and not(droppedAfterSystem)) deadLettered + 1 else deadLettered,
      completions' = completions + 1,
      rule' = rule, status' = status, systemUp' = systemUp,
    }
  }

  action completeOk = completeWith("ok")
  action completeKo = completeWith("ko")
  action completeMapFails = completeWith("map-fails")

  action stopActor: bool = all {
    systemUp,
    status == Running,
    status' = Stopped,
    rule' = rule, systemUp' = systemUp, starts' = starts, pending' = pending,
    handled' = handled, signals' = signals, mapRuns' = mapRuns,
    mapOffActorThread' = mapOffActorThread, mapAfterStop' = mapAfterStop, deadLettered' = deadLettered,
    completions' = completions,
  }

  // Terminate the system while a future may still be pending.
  // Per Pekko (`AbstractDispatcher.scala:142,208-262`), pending work continues
  // until completed and its adapted message goes to dead letters.
  action stopSystem: bool = all {
    systemUp,
    systemUp' = false,
    status' = Stopped,
    rule' = rule, starts' = starts, pending' = pending, handled' = handled,
    signals' = signals, mapRuns' = mapRuns, mapOffActorThread' = mapOffActorThread, mapAfterStop' = mapAfterStop,
    deadLettered' = deadLettered, completions' = completions,
  }

  action step = any {
    pipeReadyOk,
    pipeReadyKo,
    pipeReadyMapFails,
    pipePending,
    completeOk,
    completeKo,
    completeMapFails,
    stopActor,
    stopSystem,
  }

  // --- Invariants ---

  // `map_result` always runs on the actor's own dispatcher thread.
  val mapRunsOnActorThread = not(mapOffActorThread)

  // Every failure of `map_result` restarts the supervised actor (`PreRestart`).
  val mapFailureRestartsActor =
    all {
      signals.length() == starts - 1,
      mapRuns == handled.select(m => m != "after").length() + signals.length(),
    }

  // Every completed future is either adapted by a running actor or dead-lettered.
  val everyCompletionAccountedFor = completions == mapRuns + deadLettered

  // A stopped actor never runs `map_result` for later completions.
  val stoppedActorMapsNothing = not(mapAfterStop)

  // A future that was ready when it was piped is handled before a message that
  // the actor sends itself afterwards.
  val readyBeforeSelfTell =
    handled.indices().forall(i =>
      handled[i] == "after" implies (i > 0 and handled[i - 1] == "ok")
    )

  val invariant = all {
    mapRunsOnActorThread,
    mapFailureRestartsActor,
    everyCompletionAccountedFor,
    stoppedActorMapsNothing,
    readyBeforeSelfTell,
  }

  // --- Positive runs ---

  run readySuccessPrecedesSelfTellTest =
    init.then(pipeReadyOk).expect(all { handled == ["ok", "after"], mapRuns == 1, invariant })

  run pendingSuccessAndFailureTest =
    init.then(pipePending).then(completeOk).then(pipePending).then(completeKo)
      .expect(all { handled == ["ok", "ko"], mapRuns == 2, invariant })

  run mapFailureTriggersSupervisionTest =
    init.then(pipePending).then(completeMapFails).then(pipeReadyOk)
      .expect(all { starts == 2, signals == ["PreRestart"], handled == ["ok", "after"], invariant })

  run pendingSurvivesRestartTest =
    init.then(pipePending).then(pipeReadyMapFails).then(completeOk)
      .expect(all { starts == 2, handled == ["ok"], deadLettered == 0, invariant })

  run completionAfterActorStopDeadLettersTest =
    init.then(pipePending).then(stopActor).then(completeOk)
      .expect(all { status == Stopped, mapRuns == 0, deadLettered == 1, invariant })

  run completionAfterSystemStopDeadLettersTest =
    init.then(pipePending).then(stopSystem).then(completeOk)
      .expect(all { not(systemUp), mapRuns == 0, deadLettered == 1, invariant })

  // --- Negative controls ---

  run brokenMapsOutsideActorTest =
    initMapsOutsideActor.then(pipePending).then(completeOk)
      .expect(all { mapOffActorThread, not(mapRunsOnActorThread), not(invariant) })

  run brokenMapFailureSkipsSupervisionTest =
    initMapFailureSkipsSupervision.then(pipeReadyMapFails)
      .expect(all { starts == 1, signals == [], not(mapFailureRestartsActor), not(invariant) })

  run brokenDeliversAfterStopTest =
    initDeliversAfterStop.then(pipePending).then(stopActor).then(completeOk)
      .expect(all { mapRuns == 1, deadLettered == 0, not(stoppedActorMapsNothing), not(invariant) })

  run brokenDropsOnSystemStopTest =
    initDropsOnSystemStop.then(pipePending).then(stopSystem).then(completeOk)
      .expect(all { deadLettered == 0, not(everyCompletionAccountedFor), not(invariant) })

  run brokenReadyAfterSelfTellTest =
    initReadyAfterSelfTell.then(pipeReadyOk)
      .expect(all { handled == ["after", "ok"], not(readyBeforeSelfTell), not(invariant) })
}
