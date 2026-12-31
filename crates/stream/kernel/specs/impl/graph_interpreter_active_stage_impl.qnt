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
// | `received` | how many messages the stage actor of the sink got |
// | `waits` | a message that a drain has put off, until `execute` has emptied the queue and asks for another drain |
// | `hasBurst` | the destructor of `Breaks` or `Bursts` has panicked |
// | `hasUnwound` | a call panicked, and its caller caught that |
// | `ask`, `give`, `end`, `leave` | `GraphInterpreter::with_stage_context`: the test acts from outside |
// | `signalNext`, `signalEnd` | `AsyncInput::Boundary`, sent by the publisher in front of a real input boundary |
// | `execute(limit)` | `GraphInterpreter::execute`. A push is chased while the limit has something left |
// | `callBack` | `AsyncInput::Callback`, run by `GraphInterpreter::run_async_inputs` with the limit 0 |
// | `drain` | `AsyncInput::StageActorDrain` of the stage actor of the sink, run in the same way |
// | `Fails`, `Panics` | the sink returns an error, or panics, in `on_push` |
// | `Breaks` | the sink returns an error, and the element that it did not grab panics when it is dropped |
// | `Bursts` | the sink takes elements, and the destructor of its handler panics |
//
// `Breaks` and `Bursts` panic outside a handler, while the sink ends. The interpreter catches and logs that, as
// `finalizeStage` does with an exception of `postStop`. So the sink is released all the same, no call unwinds, and
// `finish` goes on to the boundary, which comes after the sink.
//
// No graph here has another panic outside a handler. Lean proves that `StagePanicDecision` hands one to the caller.
//
// Each action writes the whole record once, from values that it works out before: Apalache checks that faster than a
// chain of records. `named` is a parameter where a negative control names another stage.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-823, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:859-868, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:425-475, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:73-79
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpec.scala:318-350, stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:243-276, stream-tests/src/test/scala/org/apache/pekko/stream/FusingSpec.scala:351-385
// Differences: an element and a handler have a `Drop` that can panic, which the JVM does not have.
module graph_interpreter_active_stage_impl {
  import graph_interpreter_active_stage_rules as contract from "../boundary/graph_interpreter_active_stage_boundary"

  // fraktor-added: the source answers a pull at once, waits for `give`, or is a boundary that waits for a signal.
  type Upstream = Waits | Replies | Signals

  // fraktor-added: what the sink does with an element.
  type Downstream = Takes | Fails | Panics | Breaks | Bursts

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
    hasBurst: bool,
    hasUnwound: bool,
    ran: int,
    received: int,
    waits: bool,
    seen: contract::Contract,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init({ upstream: Upstream, downstream: Downstream })
    | Ask
    | Give
    | End
    | Leave
    | SignalNext
    | SignalEnd
    | Execute({ limit: int })
    | CallBack({ stage: contract::Active, isFailing: bool })
    | Drain
    | Finish

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:821
  pure def withoutName(active: contract::Active, stage: contract::Active): contract::Active =
    if (active == stage) contract::NoStage else active

  // fraktor-added: a call that the replay can make.
  pure def isOpen(s: State): bool = not(s.isFinished) and not(s.hasUnwound)

  // fraktor-added: both stages run, and neither an event nor a message waits.
  pure def isResting(s: State): bool =
    isOpen(s) and s.event == Idle and not(s.sourceReleased) and not(s.sinkReleased) and not(s.waits)

  // fraktor-added: whether `stage` still runs.
  pure def isRunning(s: State, stage: contract::Active): bool =
    if (stage == contract::Source) not(s.sourceReleased) else not(s.sinkReleased)

  // fraktor-added: whether an element reaches the sink in the first event of `execute(limit)`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:540-551
  pure def isDelivered(s: State, limit: int): bool =
    s.event == Push or (s.event == Pull and s.upstream == Replies and limit > 1)

  // fraktor-added: whether the sink fails with that element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  pure def isFailed(s: State, limit: int): bool = isDelivered(s, limit) and s.downstream.in(Set(Fails, Panics, Breaks))

  // fraktor-added: the stage that runs last in `execute(limit)`. A second event is always the cancellation by the sink.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:646-727
  pure def lastRun(s: State, limit: int): contract::Active =
    if (s.event == Ended or (isDelivered(s, limit) and not(isFailed(s, limit) and limit > 1))) contract::Sink
    else contract::Source

  // fraktor-added: whether that stage is released with its event.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:801-823
  pure def isLastRunReleased(s: State, limit: int): bool = s.event.in(Set(Ended, Cancelled)) or isFailed(s, limit)

  // fraktor-added: whether the release of `stage` drops a handler whose destructor panics.
  pure def isBurst(s: State, stage: contract::Active): bool =
    stage == contract::Sink and s.downstream == Bursts and not(s.sinkReleased)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:491-580
  pure def namedAfter(s: State, limit: int): contract::Active =
    if (limit == 0 or s.event == Idle) s.active
    else if (isLastRunReleased(s, limit)) contract::NoStage
    else lastRun(s, limit)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:358-376
  action build(upstream: Upstream, downstream: Downstream): bool = all {
    state' = {
      upstream: upstream,
      downstream: downstream,
      event: Idle,
      hasDemand: false,
      active: contract::NoStage,
      sourceReleased: false,
      sinkReleased: false,
      isFinished: false,
      hasBurst: false,
      hasUnwound: false,
      ran: 0,
      received: 0,
      waits: false,
      seen: contract::initial,
    },
    lastAction' = Init({ upstream: upstream, downstream: downstream }),
  }

  // fraktor-added: every graph that the replay can build.
  action init: bool = {
    nondet upstream = oneOf(Set(Waits, Replies, Signals))
    nondet downstream = oneOf(Set(Takes, Fails, Panics, Breaks, Bursts))
    build(upstream, downstream)
  }

  // fraktor-added: a pull or a push goes to the queue, and no stage runs.
  action queue(event: Event, named: contract::Active, call: Action): bool = all {
    isResting(state), state.hasDemand == (event == Push),
    state' = {
      upstream: state.upstream,
      downstream: state.downstream,
      event: event,
      hasDemand: true,
      active: named,
      sourceReleased: false,
      sinkReleased: false,
      isFinished: false,
      hasBurst: state.hasBurst,
      hasUnwound: false,
      ran: state.ran,
      received: state.received,
      waits: false,
      seen: contract::signalled(state.seen, named),
    },
    lastAction' = call,
  }

  // fraktor-added: `stage` stops from outside, and the event tells the other stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:801-823
  action stop(stage: contract::Active, named: contract::Active, call: Action): bool = all {
    isResting(state),
    state' = {
      upstream: state.upstream,
      downstream: state.downstream,
      event: if (stage == contract::Source) Ended else Cancelled,
      hasDemand: state.hasDemand,
      active: named,
      sourceReleased: stage == contract::Source,
      sinkReleased: stage == contract::Sink,
      isFinished: false,
      hasBurst: state.hasBurst or isBurst(state, stage),
      hasUnwound: false,
      ran: state.ran,
      received: state.received,
      waits: false,
      seen: contract::released(state.seen, stage, named),
    },
    lastAction' = call,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:491-580
  action executeAs(limit: int, named: contract::Active, reachesTheCaller: bool): bool = {
    val runs = limit > 0 and state.event != Idle
    val isSentOn = runs and isDelivered(state, limit)
    val fails = runs and isFailed(state, limit)
    val hasSecond = fails and limit > 1
    val isBroken = fails and state.downstream == Breaks
    val breaks = isBroken or (runs and state.event == Ended and isBurst(state, contract::Sink))
    val escapes = breaks and reachesTheCaller
    val stage = lastRun(state, limit)
    val ran = contract::ran(state.seen, stage, named)
    all {
      isOpen(state),
      state' = {
        upstream: state.upstream,
        downstream: state.downstream,
        event:
          if (not(runs)) state.event
          else if (fails and not(hasSecond)) Cancelled
          else if (state.event == Pull and state.upstream == Replies and not(isSentOn)) Push
          else Idle,
        hasDemand: state.hasDemand and not(isSentOn),
        active: named,
        sourceReleased: state.sourceReleased or hasSecond or (runs and state.event == Cancelled),
        sinkReleased: state.sinkReleased or fails or (runs and state.event == Ended),
        isFinished: false,
        hasBurst: state.hasBurst or breaks,
        hasUnwound: escapes,
        ran: if (not(runs) or escapes) 0 else if (hasSecond) 2 else 1,
        received: state.received,
        waits: state.waits and not(fails) and not(runs and state.event == Ended),
        seen:
          if (not(runs)) state.seen
          else contract::panickedOutside(
            if (isLastRunReleased(state, limit)) contract::released(ran, stage, named) else ran,
            true,
            escapes,
          ),
      },
      lastAction' = Execute({ limit: limit }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:583-607
  action callBackAs(stage: contract::Active, isFailing: bool, named: contract::Active): bool = {
    val ran = contract::ran(state.seen, stage, named)
    all {
      isOpen(state), isRunning(state, stage), not(state.waits), isFailing implies isResting(state),
      stage == contract::Source implies state.upstream != Signals,
      state' = {
        upstream: state.upstream,
        downstream: state.downstream,
        event: if (not(isFailing)) state.event else if (stage == contract::Source) Ended else Cancelled,
        hasDemand: state.hasDemand,
        active: named,
        sourceReleased: state.sourceReleased or (isFailing and stage == contract::Source),
        sinkReleased: state.sinkReleased or (isFailing and stage == contract::Sink),
        isFinished: false,
        hasBurst: state.hasBurst or (isFailing and isBurst(state, stage)),
        hasUnwound: false,
        ran: state.ran,
        received: state.received,
        waits: false,
        seen: if (isFailing) contract::released(ran, stage, named) else ran,
      },
      lastAction' = CallBack({ stage: stage, isFailing: isFailing }),
    }
  }

  // The sink gets one message. While an event waits, the drain puts the message off, and names the sink all the same.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:611-642
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:425-475
  action drainAs(named: contract::Active): bool = all {
    isOpen(state), isRunning(state, contract::Sink), state.waits implies state.event == Idle,
    state' = {
      upstream: state.upstream,
      downstream: state.downstream,
      event: state.event,
      hasDemand: state.hasDemand,
      active: named,
      sourceReleased: state.sourceReleased,
      sinkReleased: false,
      isFinished: false,
      hasBurst: state.hasBurst,
      hasUnwound: false,
      ran: state.ran,
      received: if (state.event == Idle) state.received + 1 else state.received,
      waits: state.event != Idle,
      seen: contract::ran(state.seen, contract::Sink, named),
    },
    lastAction' = Drain,
  }

  // `finish` leaves the queue as it is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410
  action finishAs(named: contract::Active, reachesTheCaller: bool): bool = {
    val bursts = isBurst(state, contract::Sink)
    val escapes = bursts and reachesTheCaller
    all {
      not(state.isFinished),
      state' = {
        upstream: state.upstream,
        downstream: state.downstream,
        event: state.event,
        hasDemand: state.hasDemand,
        active: named,
        sourceReleased: state.sourceReleased or state.upstream != Signals or not(escapes),
        sinkReleased: true,
        isFinished: true,
        hasBurst: state.hasBurst or bursts,
        hasUnwound: escapes,
        ran: state.ran,
        received: state.received,
        waits: false,
        seen: contract::panickedOutside(contract::finished(state.seen, named), true, escapes),
      },
      lastAction' = Finish,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:418-422
  action ask: bool = queue(Pull, state.active, Ask)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:387-391
  action give: bool = all { state.upstream != Signals, queue(Push, state.active, Give) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:73-79
  action end: bool = all {
    state.upstream != Signals,
    stop(contract::Source, withoutName(state.active, contract::Source), End),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:73-79
  action leave: bool = stop(contract::Sink, withoutName(state.active, contract::Sink), Leave)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:73-79
  action signalNextAs(named: contract::Active): bool = all {
    state.upstream == Signals,
    queue(Push, named, SignalNext),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:73-79
  action signalEnd: bool = all {
    state.upstream == Signals,
    stop(contract::Source, withoutName(state.active, contract::Source), SignalEnd),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:491-580
  action execute(limit: int): bool = executeAs(limit, namedAfter(state, limit), false)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:583-607
  action callBack(stage: contract::Active, isFailing: bool): bool =
    callBackAs(stage, isFailing, if (isFailing) contract::NoStage else stage)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:73-79
  action signalNext: bool = signalNextAs(state.active)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:611-642
  action drain: bool = drainAs(contract::Sink)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410
  action finish: bool = finishAs(contract::NoStage, false)

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet limit = oneOf(Set(0, 1, 2))
    nondet stage = oneOf(Set(contract::Source, contract::Sink))
    nondet isFailing = oneOf(Bool)
    any {
      ask, give, end, leave, signalNext, signalEnd, execute(limit), callBack(stage, isFailing), drain, finish,
    }
  }

  // fraktor-added: negative control, a released stage keeps its name, or its release takes the name of the other one.
  action mutantEndNames(named: contract::Active): bool = stop(contract::Source, named, End)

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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  run aPanickingElementLeavesNoNameTest = build(Replies, Breaks)
    .then(ask).then(execute(1)).then(execute(1))
    .expect(state.hasBurst and state.sinkReleased and state.active == contract::NoStage and invariant)
    .then(execute(1)).expect(state.sourceReleased and state.active == contract::NoStage and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:73-79
  run aBoundarySignalLeavesTheNameTest = build(Signals, Takes)
    .then(ask).then(execute(1)).expect(state.active == contract::Source and invariant)
    .then(callBack(contract::Sink, false)).then(signalNext)
    .expect(state.active == contract::Sink and state.event == Push and invariant)
    .then(execute(1)).then(signalEnd)
    .expect(state.active == contract::Sink and state.sourceReleased and invariant)
    .then(execute(1)).expect(state.active == contract::NoStage and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:821
  run aBoundarySignalReleasesTheNamedStageTest = build(Signals, Takes)
    .then(ask).then(execute(1)).then(signalEnd)
    .expect(state.active == contract::NoStage and state.sourceReleased and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:611-642
  run aDrainNamesItsStageTest = build(Waits, Takes)
    .then(ask).then(execute(1)).then(drain)
    .expect(state.active == contract::Sink and state.received == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:425-436
  run aDeferredDrainNamesItsStageTest = build(Waits, Takes)
    .then(ask).then(execute(1)).then(give).then(drain)
    .expect(state.active == contract::Sink and state.received == 0 and state.event == Push and invariant)
    .then(execute(1)).then(drain).expect(state.active == contract::Sink and state.received == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:425-436
  run anEventAfterADeferredDrainNamesItsOwnStageTest = build(Replies, Takes)
    .then(ask).then(drain).expect(state.active == contract::Sink and state.received == 0 and invariant)
    .then(execute(1)).expect(state.active == contract::Source and state.received == 0 and invariant)
    .then(execute(1)).then(drain).expect(state.received == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:419-423
  run aFailedStageDropsItsDeferredMessageTest = build(Waits, Fails)
    .then(ask).then(execute(1)).then(give).then(drain).then(execute(2))
    .expect(state.active == contract::NoStage and state.received == 0 and state.sinkReleased and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:583-607
  run aCallbackThatBurstsLeavesNoNameTest = build(Waits, Bursts)
    .then(callBack(contract::Sink, false)).then(callBack(contract::Sink, true))
    .expect(state.hasBurst and state.sinkReleased and state.active == contract::NoStage and invariant)
    .then(finish).expect(state.active == contract::NoStage and state.sourceReleased and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:801-823
  run anEventThatBurstsLeavesNoNameTest = build(Replies, Bursts)
    .then(ask).then(execute(2)).then(end).expect(state.active == contract::Sink and invariant)
    .then(execute(1))
    .expect(state.hasBurst and state.sinkReleased and state.active == contract::NoStage and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410
  run aFinishThatBurstsLeavesNoNameTest = build(Replies, Bursts)
    .then(ask).then(execute(2)).expect(state.active == contract::Sink and invariant)
    .then(finish)
    .expect(state.hasBurst and state.isFinished and state.active == contract::NoStage and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410
  run aFinishThatBurstsReleasesTheBoundaryTest = build(Signals, Bursts)
    .then(ask).then(execute(1)).expect(state.active == contract::Source and invariant)
    .then(finish)
    .expect(state.hasBurst and state.sourceReleased and state.active == contract::NoStage and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:821
  run aCancellationThatBurstsLeavesNoNameTest = build(Waits, Bursts)
    .then(callBack(contract::Sink, false)).then(leave)
    .expect(state.hasBurst and state.sinkReleased and state.active == contract::NoStage and invariant)

  // fraktor-added: negative control, the interpreter forgets the stage after its event, as it did before.
  run mutantForgetsAfterTheEventTest = build(Waits, Takes)
    .then(ask).then(executeAs(2, contract::NoStage, false)).expect(not(invariant))

  // fraktor-added: negative control, the interpreter forgets the stage after its callback, as it did before.
  run mutantForgetsAfterTheCallbackTest = build(Waits, Takes)
    .then(callBackAs(contract::Sink, false, contract::NoStage)).expect(not(invariant))

  // fraktor-added: negative control, a released stage keeps its name.
  run mutantReleaseKeepsTheNameTest = build(Waits, Takes)
    .then(ask).then(execute(1)).then(mutantEndNames(contract::Source)).expect(not(invariant))

  // fraktor-added: negative control, the release of one stage takes the name of the other one.
  run mutantReleaseTakesAnotherNameTest = build(Replies, Takes)
    .then(ask).then(execute(2)).then(mutantEndNames(contract::NoStage)).expect(not(invariant))

  // fraktor-added: negative control, `finish` keeps the name.
  run mutantFinishKeepsTheNameTest = build(Waits, Takes)
    .then(ask).then(execute(1)).then(finishAs(contract::Source, false)).expect(not(invariant))

  // fraktor-added: negative control, the panic of an element of the failing sink reaches the caller.
  run mutantElementPanicReachesTheCallerTest = build(Replies, Breaks)
    .then(ask).then(execute(1)).then(executeAs(1, contract::NoStage, true)).expect(not(invariant))

  // fraktor-added: negative control, `finish` stops at the panic of a handler and misses the boundary.
  run mutantFinishStopsAtThePanicTest = build(Signals, Bursts)
    .then(ask).then(execute(1)).then(finishAs(contract::NoStage, true)).expect(not(invariant))

  // fraktor-added: negative control, a boundary signal names the boundary stage, as a callback does.
  run mutantSignalNamesTheBoundaryTest = build(Signals, Takes)
    .then(ask).then(execute(1)).then(callBack(contract::Sink, false)).then(signalNextAs(contract::Source))
    .expect(not(invariant))

  // fraktor-added: negative control, a boundary signal takes the name of the stage that ran last.
  run mutantSignalTakesTheNameTest = build(Signals, Takes)
    .then(ask).then(execute(1)).then(callBack(contract::Sink, false)).then(signalNextAs(contract::NoStage))
    .expect(not(invariant))

  // fraktor-added: negative control, a drain that hands out its message leaves the name as it was.
  run mutantDrainKeepsTheNameTest = build(Waits, Takes)
    .then(ask).then(execute(1)).then(drainAs(contract::Source)).expect(not(invariant))

  // fraktor-added: negative control, a drain that puts off its message leaves the name as it was.
  run mutantDeferredDrainKeepsTheNameTest = build(Waits, Takes)
    .then(ask).then(execute(1)).then(give).then(drainAs(contract::Source)).expect(not(invariant))

  // fraktor-added: negative control, the panic of the handler skips the reset of the name in a callback.
  run mutantCallbackResetsAfterTheDropTest = build(Waits, Bursts)
    .then(callBack(contract::Sink, false)).then(callBackAs(contract::Sink, true, contract::Sink))
    .expect(not(invariant))

  // fraktor-added: negative control, the panic of the handler skips the reset of the name in an event.
  run mutantEventResetsAfterTheDropTest = build(Replies, Bursts)
    .then(ask).then(execute(2)).then(end).then(executeAs(1, contract::Sink, false)).expect(not(invariant))

  // fraktor-added: negative control, the panic of the handler skips the reset of the name in `finish`.
  run mutantFinishResetsAfterTheDropTest = build(Replies, Bursts)
    .then(ask).then(execute(2)).then(finishAs(contract::Sink, false)).expect(not(invariant))

  // fraktor-added: negative control, the panic of the handler skips the reset of the name in a cancellation.
  run mutantCancellationResetsAfterTheDropTest = build(Waits, Bursts)
    .then(callBack(contract::Sink, false)).then(stop(contract::Sink, contract::Sink, Leave)).expect(not(invariant))
}
