// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What is left of the timers of a graph when one of its stages stops, when the graph ends, and when it never runs.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1952-1992, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:801-823, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:859-868
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphStageTimersSpec.scala:51-242
// Differences: none.
//
// The graph has two timed stages without ports. Stage `A` has two timers and stage `B` has one. A stage holds a
// scheduler task for each timer, and the code of `onTimer`, which is its handler here.
//
// The JVM has no destructors. In Rust the release of a task or of a handler runs code of the user, and that may
// panic. Pekko releases without a condition, so such a panic changes nothing in what is released. It is a failure
// of the end of the stage, which Pekko catches and logs. A second panic while the first one unwinds would end the
// process, so no two of them may meet.
module stage_timer_release_contract {
  // fraktor-added: everything that the stages hold.
  pure val PARTS: Set[Part] = Set(TaskA1, TaskA2, HandlerA, TaskB, HandlerB)

  // fraktor-added: both stages.
  pure val STAGES: Set[Stage] = Set(A, B)

  // fraktor-added: the tasks and the handler of each stage.
  type Part = TaskA1 | TaskA2 | HandlerA | TaskB | HandlerB

  // fraktor-added: the stages of the graph.
  type Stage = A | B

  // `completeStage`, `failStage`, and an exception of `onTimer`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:597-604
  type Ending = Completes | Fails | TimerThrows

  // fraktor-added: how a graph that never ran goes. The JVM collects it. In Rust the materializer ends it, or its
  // owner drops it.
  type Leaving = Ended | Dropped

  // fraktor-added: what a replay compares: the parts that are still held, the stages whose end failed, how many
  // panics left the graph, and how many destructors would have panicked while another panic was unwinding.
  type Seen = { held: Set[Part], failedStops: Set[Stage], escaped: int, met: int }

  // fraktor-added: one record. `brittle` has the parts whose release panics.
  type State = { seen: Seen, brittle: Set[Part], started: bool, stopped: Set[Stage] }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ started: bool, brittle: Set[Part] })
    | StopStage({ stage: Stage, ending: Ending })
    | ShutDown
    | Abandon({ leaving: Leaving })
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: the stage that holds the part.
  pure def stageOf(part: Part): Stage = match part {
    | TaskA1 => A
    | TaskA2 => A
    | HandlerA => A
    | TaskB => B
    | HandlerB => B
  }

  // The task of the timer that throws. A timer that fires once has left the map when `onTimer` runs, so the end of
  // its stage does not cancel it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1966-1975
  pure def spentBy(stage: Stage, ending: Ending): Set[Part] =
    if (ending != TimerThrows) Set() else if (stage == A) Set(TaskA1) else Set(TaskB)

  // A graph has its handlers from its creation on. It has timers only once it runs.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1999-2006
  pure def initial(started: bool, brittle: Set[Part]): State = {
    seen: {
      held: if (started) PARTS else Set(HandlerA, HandlerB),
      failedStops: Set(), escaped: 0, met: 0,
    },
    brittle: brittle, started: started, stopped: Set(),
  }

  // The parts of a stage whose release panics.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:859-868
  pure def failing(s: State, stage: Stage, spent: Set[Part]): Set[Part] =
    s.seen.held.intersect(s.brittle).exclude(spent).filter(p => stageOf(p) == stage)

  // `afterPostStop` cancels every timer of the stage, and the stage is released. A failure of that is caught and
  // logged for the stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1986-1992
  pure def stoppedWith(s: State, stages: Set[Stage], spent: Set[Part]): State = {
    seen: {
      held: s.seen.held.filter(p => not(stages.contains(stageOf(p)))),
      failedStops: s.seen.failedStops.union(stages.filter(st => failing(s, st, spent) != Set())),
      escaped: 0,
      met: 0,
    },
    brittle: s.brittle, started: s.started, stopped: s.stopped.union(stages),
  }

  // fraktor-added: a graph that never ran has no stage to stop, so nothing is logged for one.
  pure def abandoned(s: State): State = {
    seen: { held: Set(), failedStops: Set(), escaped: 0, met: 0 },
    brittle: s.brittle, started: s.started, stopped: STAGES,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphStageTimersSpec.scala:51-94
  action init: bool = {
    nondet started = Set(true, false).oneOf()
    nondet brittle = PARTS.powerset().oneOf()
    initWith(started, brittle)
  }

  // fraktor-added: `init` with a fixed choice, for the runs.
  action initWith(started: bool, brittle: Set[Part]): bool = all {
    state' = initial(started, brittle), lastAction' = Begin({ started: started, brittle: brittle }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1986-1992
  action stopStage(stage: Stage, ending: Ending): bool = all {
    state.started,
    not(state.stopped.contains(stage)),
    state' = stoppedWith(state, Set(stage), spentBy(stage, ending)),
    lastAction' = StopStage({ stage: stage, ending: ending }),
  }

  // `finish` stops every stage that has not stopped yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410
  action shutDown: bool = all {
    state.started,
    state.stopped != STAGES,
    state' = stoppedWith(state, STAGES.exclude(state.stopped), Set()),
    lastAction' = ShutDown,
  }

  // fraktor-added: the materialization fails before the graph runs.
  action abandon(leaving: Leaving): bool = all {
    not(state.started),
    state.stopped != STAGES,
    state' = abandoned(state),
    lastAction' = Abandon({ leaving: leaving }),
  }

  // fraktor-added: terminal stutter once everything is over, so that Apalache reports no deadlock there.
  action idle: bool = all { state.stopped == STAGES, state' = state, lastAction' = Idle }

  // fraktor-added: a stage stops, the graph ends, or it never runs.
  action step: bool = {
    nondet stage = STAGES.oneOf()
    nondet ending = Set(Completes, Fails, TimerThrows).oneOf()
    nondet leaving = Set(Ended, Dropped).oneOf()
    any { stopStage(stage, ending), shutDown, abandon(leaving), idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1986-1992
  val aStoppedStageHoldsNothing: bool =
    state.seen.held.forall(p => not(state.stopped.contains(stageOf(p))))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:801-823
  val aSurvivorKeepsItsTimers: bool =
    state.started implies PARTS.forall(p => state.stopped.contains(stageOf(p)) or state.seen.held.contains(p))

  // The handler is always released with its stage, so its panic is always a failure of that end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:859-868
  val aFailedReleaseIsAFailureOfItsStage: bool = and {
    state.seen.failedStops.subseteq(state.stopped),
    (state.started and state.stopped.contains(A) and state.brittle.contains(HandlerA))
      implies state.seen.failedStops.contains(A),
    (state.started and state.stopped.contains(B) and state.brittle.contains(HandlerB))
      implies state.seen.failedStops.contains(B),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:859-868
  val noPanicLeavesTheGraph: bool = state.seen.escaped == 0

  // fraktor-added: two panics that meet abort the process.
  val noTwoPanicsMeet: bool = state.seen.met == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1986-1992
  val invariant: bool = and {
    aStoppedStageHoldsNothing,
    aSurvivorKeepsItsTimers,
    aFailedReleaseIsAFailureOfItsStage,
    noPanicLeavesTheGraph,
    noTwoPanicsMeet,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1986-1992
  run aStageThatCompletesLeavesNoTimerTest = initWith(true, Set())
    .then(stopStage(A, Completes)).expect(invariant and state.seen.held == Set(TaskB, HandlerB))
    .then(stopStage(B, Completes)).expect(invariant and state.seen.held == Set())

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:597-604
  run aStageWhoseTimerThrowsLeavesNoTimerTest = initWith(true, Set())
    .then(stopStage(A, TimerThrows)).expect(invariant and state.seen.held == Set(TaskB, HandlerB))
    .then(shutDown).expect(invariant and state.seen.held == Set())

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:859-868
  run everyPartOfAStageGoesBehindPanicsTest = initWith(true, PARTS)
    .then(stopStage(A, Fails))
    .expect(invariant and state.seen.held == Set(TaskB, HandlerB) and state.seen.failedStops == Set(A))
    .then(stopStage(B, Completes)).expect(invariant and state.seen.failedStops == STAGES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:859-868
  run oneBrittleTaskKeepsNothingTest = initWith(true, Set(TaskA1))
    .then(stopStage(A, Completes))
    .expect(invariant and state.seen.held == Set(TaskB, HandlerB) and state.seen.failedStops == Set(A))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:597-604
  run aHandlerGoesBehindTheExceptionOfItsTimerTest = initWith(true, Set(HandlerA, HandlerB))
    .then(stopStage(A, TimerThrows))
    .expect(invariant and state.seen.held == Set(TaskB, HandlerB) and state.seen.failedStops == Set(A))
    .then(stopStage(B, TimerThrows)).expect(invariant and state.seen.failedStops == STAGES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1966-1975
  run aTimerThatHasFiredFailsNoStageTest = initWith(true, Set(TaskA1, TaskB))
    .then(stopStage(A, TimerThrows)).expect(invariant and state.seen.failedStops == Set())
    .then(stopStage(B, TimerThrows)).expect(invariant and state.seen.failedStops == Set())

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410
  run aShutdownGoesOnBehindPanicsTest = initWith(true, PARTS)
    .then(shutDown).expect(invariant and state.seen.held == Set() and state.seen.failedStops == STAGES)

  // fraktor-added: one panic of a graph that never ran stays inside.
  run anEndedGraphKeepsItsPanicTest = initWith(false, Set(HandlerA))
    .then(abandon(Ended)).expect(invariant and state.seen.held == Set())

  // fraktor-added: the same for a graph that its owner drops.
  run aDroppedGraphKeepsItsPanicTest = initWith(false, Set(HandlerA))
    .then(abandon(Dropped)).expect(invariant and state.seen.held == Set())

  // fraktor-added: every handler of a graph that never ran panics.
  run noTwoPanicsMeetInAnEndedGraphTest = initWith(false, PARTS)
    .then(abandon(Ended)).expect(invariant and state.seen.held == Set())

  // fraktor-added: the same for a graph that its owner drops.
  run noTwoPanicsMeetInADroppedGraphTest = initWith(false, PARTS)
    .then(abandon(Dropped)).expect(invariant and state.seen.held == Set())
}
