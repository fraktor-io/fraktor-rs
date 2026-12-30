// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// Which stage `GraphInterpreter::active_stage` names after each public call, for `source ~> sink`.
//
// | spec | Rust |
// |---|---|
// | `active` | `GraphInterpreter::active_stage` |
// | `event` | the event in the queue, which `GraphInterpreter::is_suspended` shows |
// | `ran` | the answer of the last `GraphInterpreter::execute` |
// | `hasUnwound` | `execute` panicked |
// | `ask`, `give`, `end`, `leave` | `GraphInterpreter::with_stage_context`: a boundary stage acts from outside |
// | `execute(limit)` | `GraphInterpreter::execute`. A push is chased while the limit has something left |
// | `callBack` | an `AsyncCallback`, run by `GraphInterpreter::run_async_inputs` with the limit 0 |
// | `Fails`, `Panics` | the sink returns an error, or panics, in `on_push` |
// | `Breaks` | the sink returns an error, and the element that it did not grab panics when it is dropped |
//
// Rust catches the panics of a whole batch once, so `active_stage` alone does not say whose panic it was. `Breaks` is a
// panic outside a handler while a stage is named: `execute` has to hand it to its caller.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-823
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpec.scala:318-350, stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:243-276, stream-tests/src/test/scala/org/apache/pekko/stream/FusingSpec.scala:351-385
// Differences: an element has a `Drop` that can panic, which the JVM does not have.
module graph_interpreter_active_stage_impl {
  import graph_interpreter_active_stage_rules as contract from "../boundary/graph_interpreter_active_stage_boundary"

  // fraktor-added: whether the source answers a pull at once, or waits for `give`.
  type Upstream = Waits | Replies

  // fraktor-added: what the sink does with an element.
  type Downstream = Takes | Fails | Panics | Breaks

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:200-213
  type Event = Idle | Pull | Push | Ended | Cancelled

  // fraktor-added: one graph, and the contract state it has to keep.
  type State = {
    upstream: Upstream,
    downstream: Downstream,
    event: Event,
    hasDemand: bool,
    active: contract::Active,
    sourceReleased: bool,
    sinkReleased: bool,
    isFinished: bool,
    hasUnwound: bool,
    ran: int,
    seen: contract::Contract,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init({ upstream: Upstream, downstream: Downstream })
    | Ask
    | Give
    | End
    | Leave
    | Execute({ limit: int })
    | CallBack({ stage: contract::Active, isFailing: bool })
    | Finish

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:358-376
  pure def started(upstream: Upstream, downstream: Downstream): State = {
    upstream: upstream,
    downstream: downstream,
    event: Idle,
    hasDemand: false,
    active: contract::NoStage,
    sourceReleased: false,
    sinkReleased: false,
    isFinished: false,
    hasUnwound: false,
    ran: 0,
    seen: contract::initial,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:664-725
  pure def entered(s: State, stage: contract::Active): State =
    { ...s, active: stage, seen: contract::ran(s.seen, stage, stage) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:821
  pure def withoutName(active: contract::Active, stage: contract::Active): contract::Active =
    if (active == stage) contract::NoStage else active

  // fraktor-added: `stage` is released, and `active` is named after it.
  pure def releasedAs(s: State, stage: contract::Active, active: contract::Active): State = {
    ...s,
    active: active,
    sourceReleased: s.sourceReleased or stage == contract::Source,
    sinkReleased: s.sinkReleased or stage == contract::Sink,
    seen: contract::released(s.seen, stage, active),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:801-823
  pure def released(s: State, stage: contract::Active): State = releasedAs(s, stage, withoutName(s.active, stage))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  pure def delivered(s: State): State = {
    val at = { ...entered(s, contract::Sink), event: Idle, hasDemand: false }
    match s.downstream {
      | Takes => at
      | Breaks => { ...at, hasUnwound: true, seen: contract::panickedOutside(at.seen, true) }
      | _ => { ...released(at, contract::Sink), event: Cancelled }
    }
  }

  // `left` is what the limit still has after this event. Only then a push is chased.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:646-727
  pure def handled(s: State, left: int): State = {
    val pulled = { ...entered(s, contract::Source), event: if (s.upstream == Waits) Idle else Push }
    match s.event {
      | Idle => s
      | Pull => if (pulled.event == Push and left > 0) delivered(pulled) else pulled
      | Push => delivered(s)
      | Ended => { ...released(entered(s, contract::Sink), contract::Sink), event: Idle }
      | Cancelled => { ...released(entered(s, contract::Source), contract::Source), event: Idle }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:491-580
  pure def executed(s: State, limit: int): State = {
    val first = handled(s, limit - 1)
    val second = handled(first, 0)
    if (limit == 0 or s.event == Idle) { ...s, ran: 0 }
    else if (first.hasUnwound) { ...first, ran: 0 }
    else if (limit == 1 or first.event == Idle) { ...first, ran: 1 }
    else { ...second, ran: if (second.hasUnwound) 0 else 2 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:583-607
  pure def calledBack(s: State, stage: contract::Active, isFailing: bool): State = {
    val at = entered(s, stage)
    if (isFailing) { ...released(at, stage), event: if (stage == contract::Source) Ended else Cancelled }
    else at
  }

  // `finish` leaves the queue as it is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410
  pure def finishedAs(s: State, active: contract::Active): State = {
    ...s,
    active: active,
    sourceReleased: true,
    sinkReleased: true,
    isFinished: true,
    seen: contract::finished(s.seen, active),
  }

  // fraktor-added: a call that the replay can make.
  pure def isOpen(s: State): bool = not(s.isFinished) and not(s.hasUnwound)

  // fraktor-added: both stages run, and no event waits.
  pure def isResting(s: State): bool = isOpen(s) and s.event == Idle and not(s.sourceReleased) and not(s.sinkReleased)

  // fraktor-added: whether `stage` still runs.
  pure def isRunning(s: State, stage: contract::Active): bool =
    if (stage == contract::Source) not(s.sourceReleased) else not(s.sinkReleased)

  // fraktor-added: one graph after `init`.
  action build(upstream: Upstream, downstream: Downstream): bool = all {
    state' = started(upstream, downstream),
    lastAction' = Init({ upstream: upstream, downstream: downstream }),
  }

  // fraktor-added: every graph that the replay can build.
  action init: bool = {
    nondet upstream = oneOf(Set(Waits, Replies))
    nondet downstream = oneOf(Set(Takes, Fails, Panics, Breaks))
    build(upstream, downstream)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:418-422
  action ask: bool = all {
    isResting(state), not(state.hasDemand),
    state' = { ...state, event: Pull, hasDemand: true },
    lastAction' = Ask,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:387-391
  action give: bool = all {
    isResting(state), state.hasDemand,
    state' = { ...state, event: Push },
    lastAction' = Give,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:73-79
  action end: bool = all {
    isResting(state),
    state' = { ...released(state, contract::Source), event: Ended },
    lastAction' = End,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:73-79
  action leave: bool = all {
    isResting(state),
    state' = { ...released(state, contract::Sink), event: Cancelled },
    lastAction' = Leave,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:491-580
  action execute(limit: int): bool = all {
    isOpen(state),
    state' = executed(state, limit),
    lastAction' = Execute({ limit: limit }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:583-607
  action callBack(stage: contract::Active, isFailing: bool): bool = all {
    isOpen(state), isRunning(state, stage), isFailing implies isResting(state),
    state' = calledBack(state, stage, isFailing),
    lastAction' = CallBack({ stage: stage, isFailing: isFailing }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410
  action finish: bool = all {
    not(state.isFinished),
    state' = finishedAs(state, contract::NoStage),
    lastAction' = Finish,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet limit = oneOf(Set(0, 1, 2))
    nondet stage = oneOf(Set(contract::Source, contract::Sink))
    nondet isFailing = oneOf(Bool)
    any { ask, give, end, leave, execute(limit), callBack(stage, isFailing), finish }
  }

  // fraktor-added: negative control, the interpreter forgets the stage after its event, as it did before.
  action mutantForgetsAfterTheEvent(limit: int): bool = {
    val after = executed(state, limit)
    all {
      isOpen(state), after.active != contract::NoStage,
      state' = { ...after, active: contract::NoStage, seen: { ...after.seen, named: contract::NoStage } },
      lastAction' = Execute({ limit: limit }),
    }
  }

  // fraktor-added: negative control, the interpreter forgets the stage after its callback, as it did before.
  action mutantForgetsAfterTheCallback(stage: contract::Active): bool = {
    val after = calledBack(state, stage, false)
    all {
      isOpen(state), isRunning(state, stage),
      state' = { ...after, active: contract::NoStage, seen: { ...after.seen, named: contract::NoStage } },
      lastAction' = CallBack({ stage: stage, isFailing: false }),
    }
  }

  // fraktor-added: negative control, a released stage keeps its name.
  action mutantReleaseKeepsTheName: bool = all {
    isResting(state), state.active == contract::Source,
    state' = { ...releasedAs(state, contract::Source, contract::Source), event: Ended },
    lastAction' = End,
  }

  // fraktor-added: negative control, the release of one stage takes the name of the other one.
  action mutantReleaseTakesAnotherName: bool = all {
    isResting(state), state.active == contract::Sink,
    state' = { ...releasedAs(state, contract::Source, contract::NoStage), event: Ended },
    lastAction' = End,
  }

  // fraktor-added: negative control, `finish` keeps the name.
  action mutantFinishKeepsTheName: bool = all {
    not(state.isFinished), state.active != contract::NoStage,
    state' = finishedAs(state, state.active),
    lastAction' = Finish,
  }

  // fraktor-added: negative control, the stage that is named gets the blame for every panic.
  action mutantBlamesTheNamedStage(limit: int): bool = {
    val after = executed(state, limit)
    all {
      isOpen(state), after.hasUnwound,
      state' = { ...after, hasUnwound: false, seen: contract::panickedOutside(after.seen, false) },
      lastAction' = Execute({ limit: limit }),
    }
  }

  // fraktor-added: a released stage has no name.
  val releasedStageHasNoName: bool = state.active == contract::NoStage or isRunning(state, state.active)

  // fraktor-added: the promise, and what a user of the interpreter relies on.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    state.seen.named == state.active,
    releasedStageHasNoName,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpec.scala:318-350
  run aSuspendedInterpreterNamesTheLastStageTest = build(Waits, Takes)
    .then(ask).then(execute(2)).expect(state.active == contract::Source and state.ran == 1 and invariant)
    .then(give).then(execute(0)).expect(state.active == contract::Source and state.event == Push and invariant)
    .then(finish).expect(state.active == contract::NoStage and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:646-727
  run anEventLimitStopsBetweenTheStagesTest = build(Replies, Takes)
    .then(ask).expect(state.active == contract::NoStage and invariant)
    .then(execute(1)).expect(state.active == contract::Source and state.event == Push and invariant)
    .then(execute(1)).expect(state.active == contract::Sink and state.event == Idle and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:540-551
  run aChasedPushNamesTheSinkTest = build(Replies, Takes)
    .then(ask).then(execute(2)).expect(state.active == contract::Sink and state.ran == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:243-276
  run aReleasedStageLosesItsNameTest = build(Waits, Takes)
    .then(ask).then(execute(1)).expect(state.active == contract::Source and invariant)
    .then(end).expect(state.active == contract::NoStage and state.sourceReleased and invariant)
    .then(execute(1)).expect(state.active == contract::NoStage and state.sinkReleased and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:821
  run theReleaseOfAnotherStageLeavesTheNameTest = build(Replies, Takes)
    .then(ask).then(execute(2)).then(end).expect(state.active == contract::Sink and state.sourceReleased and invariant)
    .then(execute(0)).expect(state.active == contract::Sink and invariant)
    .then(execute(1)).expect(state.active == contract::NoStage and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:660-672
  run aCancellationReleasesTheSourceTest = build(Waits, Takes)
    .then(ask).then(execute(1)).then(leave).expect(state.active == contract::Source and state.sinkReleased and invariant)
    .then(execute(1)).expect(state.active == contract::NoStage and state.sourceReleased and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/FusingSpec.scala:351-385
  run aCallbackNamesItsStageTest = build(Waits, Takes)
    .then(callBack(contract::Sink, false)).expect(state.active == contract::Sink and invariant)
    .then(ask).then(callBack(contract::Source, false)).expect(state.active == contract::Source and invariant)
    .then(execute(1)).then(callBack(contract::Sink, true)).expect(state.active == contract::NoStage and invariant)
    .then(execute(1)).expect(state.active == contract::NoStage and state.sourceReleased and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  run aFailedStageLosesItsNameTest = build(Replies, Fails)
    .then(ask).then(execute(1)).then(execute(1))
    .expect(state.active == contract::NoStage and state.event == Cancelled and invariant)
    .then(execute(1)).expect(state.active == contract::NoStage and state.sourceReleased and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  run aPanickingStageLosesItsNameTest = build(Replies, Panics)
    .then(ask).then(execute(2)).expect(state.ran == 2 and state.active == contract::NoStage and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:509-515
  run aPanicOutsideAHandlerReachesTheCallerTest = build(Replies, Breaks)
    .then(ask).then(execute(1)).then(execute(1))
    .expect(state.hasUnwound and state.active == contract::Sink and invariant)
    .then(finish).expect(state.active == contract::NoStage and invariant)

  // fraktor-added: negative control.
  run mutantForgetsAfterTheEventTest = build(Waits, Takes)
    .then(ask).then(mutantForgetsAfterTheEvent(2)).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantForgetsAfterTheCallbackTest = build(Waits, Takes)
    .then(mutantForgetsAfterTheCallback(contract::Sink)).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantReleaseKeepsTheNameTest = build(Waits, Takes)
    .then(ask).then(execute(1)).then(mutantReleaseKeepsTheName).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantReleaseTakesAnotherNameTest = build(Replies, Takes)
    .then(ask).then(execute(2)).then(mutantReleaseTakesAnotherName).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantFinishKeepsTheNameTest = build(Waits, Takes)
    .then(ask).then(execute(1)).then(mutantFinishKeepsTheName).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantBlamesTheNamedStageTest = build(Replies, Breaks)
    .then(ask).then(execute(1)).then(mutantBlamesTheNamedStage(1)).expect(not(invariant))
}
