// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// `GraphInterpreter::execute` catches the panics of a whole batch once. This model says what a graph shows of it:
// `source ~> tested stage ~> sink`, where the sink asks for one element at a time.
//
// | spec | Rust |
// |---|---|
// | `Mapped`, `Folded`, `Paired` | `MapStage`, `AccumulateStage::fold`, `FlowWithContext::filter` (`EachPair`) |
// | `Concat`, `Stateful` | `FlowWithContext::map_concat`, `AccumulateStage::stateful_map`: they always catch themselves |
// | `Iterated` | `RecoverSource::from_iterator`, which takes the place of the source |
// | `Own` | a stage of the user with an `InOutHandler` |
// | `Relay` | `source ~> relay ~> sink` where the relay pushes and pulls at once, and the sink panics |
// | `Chased` | `source ~> relay ~> MapStage ~> sink`, where the function of the map panics |
// | `Eager` | `RecoverSource ~> eager ~> relay ~> sink`, where the eager stage pushes and pulls at once, and the iterator panics |
// | `Island` | an `ActorGraphInterpreter` with an endless shell that sends itself one async input |
// | `CustomStop` | `SupervisionDecider::new`, which counts its calls in `decisions` and answers `Stop` |
// | `cleanups` | runs of `InOutHandler::post_stop` of `Own` and of the closing function of `Stateful` |
// | `ran`, `sourceAsks` | the answer of `execute`, and the pulls that the source of `Relay` saw |
// | `buffered` | `ActorGraphInterpreter::short_circuit_len` after a turn |
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-580, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:804-862
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InterpreterSupervisionSpec.scala:38-48
// Differences: Pekko catches around every event, and Rust once around the batch, which a panic enters again.
module graph_interpreter_hoisted_catch_impl {
  import graph_interpreter_hoisted_catch_rules as contract from "../boundary/graph_interpreter_hoisted_catch_boundary"

  // fraktor-added: the element whose callback panics.
  pure val BAD = 2

  // fraktor-added: what `Stateful` emits when it closes its state.
  pure val TAIL = 9

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:718-722
  pure val SHELL_LIMIT = 16

  // fraktor-added: `SyncProcessingLimit` of `Island`: two shell batches and a rest.
  pure val SYNC_LIMIT = 40

  // fraktor-added: the stages that the interpreter runs.
  type Subject = Mapped | Folded | Paired | Concat | Stateful | Iterated | Own | Relay | Chased | Eager | Island

  // fraktor-added: the supervision of the stage.
  type Strategy = Stop | CustomStop | Resume

  // fraktor-added: where the code of the user panics.
  type Fault = Nowhere | InStart | InCallback | AfterCompletion | InFinish | InStop | InHint

  // fraktor-added: how the stream looks to the sink.
  type End = Flowing | Completed | Failed

  // fraktor-added: the events of `Relay`, `Chased` and `Eager`.
  type Event = PullRelay | PushRelay | CancelRelay | PullSource | FailSink | PullEager | FailEager | PushSink

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:973-978
  type ShortCircuit = Input | ResumeShell

  // fraktor-added: one graph, and the contract state it has to keep.
  type State = {
    subject: Subject,
    strategy: Strategy,
    fault: Fault,
    started: bool,
    demand: bool,
    asked: bool,
    sourceDone: bool,
    given: int,
    sum: int,
    broken: bool,
    logs: List[contract::Moment],
    got: List[int],
    end: End,
    stopped: bool,
    cleanups: int,
    decisions: int,
    events: List[Event],
    ran: int,
    handled: int,
    requests: int,
    sourceAsks: int,
    limit: int,
    buffer: List[ShortCircuit],
    buffered: int,
    seen: contract::Contract,
  }

  // fraktor-added: the step that a replay plays.
  type Action = Init({ subject: Subject, strategy: Strategy, fault: Fault }) | Start | Give | Ask | Finish | Batch | Turn

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: a graph before its start.
  pure def graphOf(subject: Subject, strategy: Strategy, fault: Fault): State = {
    subject: subject,
    strategy: strategy,
    fault: fault,
    started: false,
    demand: false,
    asked: false,
    sourceDone: false,
    given: 0,
    sum: 0,
    broken: false,
    logs: [],
    got: [],
    end: Flowing,
    stopped: false,
    cleanups: 0,
    decisions: 0,
    events: [],
    ran: 0,
    handled: 0,
    requests: 0,
    sourceAsks: 0,
    limit: 0,
    buffer: [],
    buffered: 0,
    seen: contract::initial,
  }

  // fraktor-added: the stages that own something to clean up.
  pure def cleanupsOwed(s: State): int = if (Set(Own, Stateful).contains(s.subject)) 1 else 0

  // fraktor-added: every subject but `Own` runs the function of the user under supervision.
  pure def isSupervised(s: State): bool = s.subject != Own

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:860-868
  pure def ended(s: State, end: End): State = {
    val stopLogs = if (s.fault == InStop) s.logs.append(contract::Stopping) else s.logs
    val closed = {
      ...s, end: end, demand: false, asked: false, stopped: true, cleanups: cleanupsOwed(s), logs: stopLogs,
      seen: contract::recordEnd(s.seen, true, cleanupsOwed(s), cleanupsOwed(s)),
    }
    if (s.fault == InStop) { ...closed, seen: contract::recordFailure(closed.seen, contract::Stopping, isSupervised(s), true) }
    else closed
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-471
  pure def failedAt(s: State, moment: contract::Moment, hasLog: bool, end: End): State = {
    val logged = {
      ...s, logs: if (hasLog) s.logs.append(moment) else s.logs,
      seen: contract::recordFailure(s.seen, moment, isSupervised(s), hasLog),
    }
    ended(logged, end)
  }

  // fraktor-added: the decider of `CustomStop` counts its calls.
  pure def decided(s: State): State = if (s.strategy == CustomStop) { ...s, decisions: s.decisions + 1 } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2512-2516
  pure def withTail(s: State, isEmitted: bool): State =
    if (s.subject == Stateful) {
      ...s, got: if (isEmitted) s.got.append(TAIL) else s.got, seen: contract::recordTail(s.seen, isEmitted),
    } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:73-81
  pure def supervisedPanic(s: State, hasLog: bool, hasTail: bool): State =
    if (s.strategy == Resume and s.sourceDone) ended(s, Completed)
    else if (s.strategy == Resume) { ...s, asked: true, broken: false }
    else failedAt(withTail(decided(s), hasTail), contract::PortEvent, hasLog, Failed)

  // fraktor-added: the callback of the user panics on the element that it just got.
  pure def callbackPanics(s: State): State =
    if (isSupervised(s)) supervisedPanic(s, false, true)
    else failedAt(s, contract::PortEvent, true, if (s.fault == AfterCompletion) Completed else Failed)

  // fraktor-added: the element reaches the sink.
  pure def delivered(s: State, element: int): State =
    { ...s, got: s.got.append(element), demand: false, asked: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:73-85
  pure def give(s: State): State = {
    val element = s.given + 1
    val after = { ...s, given: element }
    val isBad = element == BAD and Set(InCallback, AfterCompletion).contains(s.fault)
    if (s.subject == Concat) { ...delivered(after, element), broken: isBad }
    else if (isBad) callbackPanics(after)
    else if (s.subject == Folded) { ...after, sum: s.sum + element }
    else delivered(after, element)
  }

  // The upper bound of a Rust iterator takes the place of `hasNext`, and an iterator without one ends at the next pull.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IteratorSource.scala:46-90
  pure def iterate(s: State): State = {
    val element = s.given + 1
    val after = { ...s, given: element }
    if (element > BAD) ended(after, Completed)
    else if (element == BAD and s.fault == InCallback) callbackPanics(after)
    else if (s.fault == InHint) { ...delivered(after, element), seen: contract::recordHint(s.seen, false) }
    else delivered(after, element)
  }

  // `mapConcat` keeps the failure of its iterator until the sink asks.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:53-82
  pure def ask(s: State): State = {
    val open = { ...s, demand: true, asked: not(s.sourceDone) }
    if (s.subject == Iterated) iterate(open)
    else if (s.broken) callbackPanics(open)
    else open
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:654-693
  pure def finish(s: State): State = {
    val done = { ...s, sourceDone: true, asked: false }
    if (s.fault == InFinish) failedAt(done, contract::PortEvent, true, Failed)
    else if (s.broken) done
    else if (s.subject == Folded) ended({ ...done, got: s.got.append(s.sum) }, Completed)
    else ended(withTail(done, true), Completed)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:358-376
  pure def start(s: State): State = {
    val running = { ...s, started: true, demand: true, asked: true }
    if (s.fault == InStart) failedAt(running, contract::Starting, true, Failed)
    else match s.subject {
      | Iterated => iterate(running)
      | Relay => { ...running, asked: false, events: [PullRelay] }
      | Chased => { ...running, asked: false, events: [PullRelay] }
      | Eager => { ...running, asked: false, events: [PullEager] }
      | _ => running
    }
  }

  // The function of the map panics on the chased push, and `Map` itself fails its stage. That aborts no chasing, so
  // the source gets the chased pull in the same event.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:73-81
  pure def chasedPanic(s: State, keepsChase: bool): State = {
    val failed = {
      ...s, events: s.events.append(CancelRelay).append(FailSink), requests: s.requests + 1, stopped: true,
      seen: contract::recordChase(contract::recordFailure(s.seen, contract::PortEvent, true, false), true, not(keepsChase)),
    }
    if (keepsChase) { ...failed, sourceAsks: s.sourceAsks + 1 }
    else { ...failed, events: failed.events.append(PullSource) }
  }

  // The pull of `Eager` is a chased one. The iterator panics on the next one while the chased push of `Eager` waits. The loop over the pulls ends, and
  // then the push goes to the queue, behind the failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:553-569
  pure def eagerPanic(s: State, keepsOrder: bool): State = {
    val failed = {
      ...s, events: s.events.append(FailEager), stopped: true,
      seen: contract::recordChase(contract::recordFailure(s.seen, contract::PortEvent, true, false), true, not(keepsOrder)),
    }
    if (keepsOrder) { ...failed, events: failed.events.append(PushSink) }
    else { ...failed, got: s.got.append(1) }
  }

  // The sink of `Relay` panics on the chased push while the chased pull of the source waits. The failure is logged, so
  // the pull goes through the queue.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  pure def chainEvent(s: State, keepsChase: bool): State = {
    val left = { ...s, events: s.events.tail(), ran: s.ran + 1, handled: s.handled + 1 }
    match s.events.head() {
      | PullRelay => { ...left, events: left.events.append(PushRelay), requests: s.requests + 1, sourceAsks: s.sourceAsks + 1 }
      | PushRelay =>
          if (s.subject == Chased) chasedPanic(left, keepsChase)
          else {
            ...left, events: left.events.append(CancelRelay).append(PullSource), requests: s.requests + 1,
            logs: s.logs.append(contract::PortEvent),
            seen: contract::recordChase(contract::recordFailure(s.seen, contract::PortEvent, false, true), false, true),
          }
      | CancelRelay => left
      | PullSource => { ...left, sourceAsks: s.sourceAsks + 1 }
      | FailSink => { ...left, end: Failed }
      | PullEager => eagerPanic(left, keepsChase)
      | FailEager => left
      | PushSink => { ...left, got: s.got.append(1) }
    }
  }

  // fraktor-added: checks a whole batch.
  pure def batchDone(s: State): State = {
    val waiting = s.events.select(e => e == PullSource).length()
    { ...s, seen: contract::recordBatch(s.seen, s.handled, s.ran, s.requests, s.sourceAsks + waiting) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:491-580
  pure def batch(s: State, keepsChase: bool): State = batchDone(
    range(0, 6).foldl(s, (acc, _) => if (acc.events.length() > 0) chainEvent(acc, keepsChase) else acc))

  // fraktor-added: the graphs that run a batch in a step of its own.
  pure def isBatched(s: State): bool = Set(Relay, Chased, Eager).contains(s.subject)

  // fraktor-added: the smaller number.
  pure def least(a: int, b: int): int = if (a < b) a else b

  // The shell always has work left, so it asks for another run: here while the turn has a limit, else by a message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:847-862
  pure def runShell(s: State, own: int): State = {
    val left = s.limit - own - least(s.limit - own, SHELL_LIMIT)
    { ...s, limit: left, buffer: if (left > 0) s.buffer.append(ResumeShell) else s.buffer }
  }

  // An input that runs ahead of the queued `ResumeShell` of its shell takes it out of the buffer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:804-808
  pure def popEvent(s: State, removesResume: bool): State = {
    val rest = s.buffer.tail()
    match s.buffer.head() {
      | Input => {
          val kept = if (removesResume) rest.select(e => e != ResumeShell) else rest
          runShell({ ...s, buffer: kept }, 1)
        }
      | ResumeShell => runShell({ ...s, buffer: rest }, 0)
    }
  }

  // The turn ends without a limit, so one `ResumeShell` is in the mailbox beside those in the buffer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1012-1025
  pure def turn(s: State, first: List[ShortCircuit], removesResume: bool): State = {
    val began = runShell({ ...s, started: true, limit: SYNC_LIMIT, buffer: s.buffer.concat(first) }, 0)
    val over = range(0, 5).foldl(began, (acc, _) =>
      if (acc.limit > 0 and acc.buffer.length() > 0) popEvent(acc, removesResume) else acc)
    {
      ...over, buffered: over.buffer.length(),
      seen: contract::recordTurn(s.seen, 1 + over.buffer.select(e => e == ResumeShell).length()),
    }
  }

  // fraktor-added: the stages whose stream runs through `give`, `ask` and `finish`.
  pure def isStream(s: State): bool = and {
    s.started,
    s.end == Flowing,
    not(Set(Relay, Chased, Eager, Island).contains(s.subject)),
  }

  // fraktor-added: the combinations that the replay can build.
  pure def isBuildable(subject: Subject, strategy: Strategy, fault: Fault): bool = match subject {
    | Mapped => Set(Nowhere, InStart, InCallback, InStop).contains(fault)
    | Folded => Set(Nowhere, InStart, InCallback).contains(fault)
    | Paired => Set(Nowhere, InCallback).contains(fault)
    | Concat => Set(Nowhere, InCallback).contains(fault)
    | Stateful => Set(Nowhere, InCallback).contains(fault)
    | Iterated => strategy != Resume and Set(Nowhere, InCallback, InHint).contains(fault)
    | Own => strategy == Stop and fault != InHint
    | Relay => strategy == Stop and fault == InCallback
    | Chased => strategy == Stop and fault == InCallback
    | Eager => strategy == Stop and fault == InCallback
    | Island => strategy == Stop and fault == Nowhere
  }

  // fraktor-added: one graph with the given supervision and fault.
  action build(subject: Subject, strategy: Strategy, fault: Fault): bool = all {
    isBuildable(subject, strategy, fault),
    state' = graphOf(subject, strategy, fault),
    lastAction' = Init({ subject: subject, strategy: strategy, fault: fault }),
  }

  // fraktor-added: every graph that the replay can build.
  action init: bool = {
    nondet subject = oneOf(Set(Mapped, Folded, Paired, Concat, Stateful, Iterated, Own, Relay, Chased, Eager, Island))
    nondet strategy = oneOf(Set(Stop, CustomStop, Resume))
    nondet fault = oneOf(Set(Nowhere, InStart, InCallback, AfterCompletion, InFinish, InStop, InHint))
    build(subject, strategy, fault)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:358-376
  action startGraph: bool = all {
    not(state.started),
    state' = if (state.subject == Island) turn(state, [Input], true) else start(state),
    lastAction' = Start,
  }

  // fraktor-added: the source pushes the after number.
  action giveOne: bool = all {
    isStream(state), state.subject != Iterated, state.asked, state.given < 3,
    state' = give(state),
    lastAction' = Give,
  }

  // fraktor-added: the sink pulls.
  action askOne: bool = all {
    isStream(state), not(state.demand),
    state' = ask(state),
    lastAction' = Ask,
  }

  // fraktor-added: the source completes. `Stateful` and `Folded` then have an element left, so the sink has to have asked.
  action finishSource: bool = all {
    isStream(state), state.subject != Iterated, not(state.sourceDone),
    state.demand or not(Set(Stateful, Folded).contains(state.subject)),
    state' = finish(state),
    lastAction' = Finish,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:491-580
  action runBatch: bool = all {
    isBatched(state), state.started, state.ran == 0,
    state' = batch(state, true),
    lastAction' = Batch,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1028-1034
  action nextTurn: bool = all {
    state.subject == Island, state.started,
    state' = turn(state, [], true),
    lastAction' = Turn,
  }

  // fraktor-added: after-state relation of the model.
  action step: bool = any { startGraph, giveOne, askOne, finishSource, runBatch, nextTurn }

  // fraktor-added: negative control, a supervised stop is logged.
  action mutantLogsSupervisedStopPanic: bool = all {
    isStream(state), state.asked, state.given + 1 == BAD, state.fault == InCallback, state.strategy == Stop,
    state' = supervisedPanic({ ...state, given: BAD }, true, true),
    lastAction' = Give,
  }

  // fraktor-added: negative control, a silent stage hides the failure of its `preStart`.
  action mutantSilencesPreStart: bool = all {
    not(state.started), state.fault == InStart,
    state' = failedAt({ ...state, started: true }, contract::Starting, false, Failed),
    lastAction' = Start,
  }

  // fraktor-added: negative control, a silent stage hides the failure of its `postStop`.
  action mutantSilencesPostStop: bool = {
    val quiet = ended({ ...state, fault: Nowhere, sourceDone: true }, Completed)
    all {
      isStream(state), state.fault == InStop,
      state' = {
        ...quiet, fault: InStop, seen: contract::recordFailure(quiet.seen, contract::Stopping, true, false),
      },
      lastAction' = Finish,
    }
  }

  // fraktor-added: negative control, the unwinding drops the handler before its `post_stop`.
  action mutantDropsInOutHandlerPostStopOnPanic: bool = {
    val after = give(state)
    all {
      isStream(state), state.subject == Own, state.asked, state.given + 1 == BAD, state.fault == InCallback,
      state' = { ...after, cleanups: 0, seen: contract::recordEnd(after.seen, true, 1, 0) },
      lastAction' = Give,
    }
  }

  // fraktor-added: negative control, the panic of `Stateful` goes to the interpreter, which knows of no last element.
  action mutantSkipsStatefulMapCloseTailOnPanic: bool = all {
    isStream(state), state.subject == Stateful, state.asked, state.given + 1 == BAD, state.fault == InCallback,
    state' = supervisedPanic({ ...state, given: BAD }, false, false),
    lastAction' = Give,
  }

  // fraktor-added: negative control, the batch starts its count again after the panic.
  action mutantResetsBudgetOnPanic: bool = {
    val whole = batch(state, true)
    all {
      state.subject == Relay, state.started, state.ran == 0,
      state' = batchDone({ ...whole, ran: 2 }),
      lastAction' = Batch,
    }
  }

  // fraktor-added: negative control, the pull that waited to be chased is lost with the panic.
  action mutantDropsChasedOnPanic: bool = {
    val broken = chainEvent(chainEvent(state, true), true)
    all {
      state.subject == Relay, state.started, state.ran == 0,
      state' = batchDone(chainEvent({ ...broken, events: [CancelRelay] }, true)),
      lastAction' = Batch,
    }
  }

  // fraktor-added: negative control, a silent failure aborts chasing: the pull waits in the queue, or the push goes before the
  // failure.
  action mutantAbortsChaseOnSilentStop: bool = all {
    Set(Chased, Eager).contains(state.subject), state.started, state.ran == 0,
    state' = batch(state, false),
    lastAction' = Batch,
  }

  // fraktor-added: negative control, a stage whose ports have closed is not finalized.
  action mutantMissesFinalizationUnderPendingGuard: bool = {
    val after = if (state.fault == AfterCompletion) give(state) else finish(state)
    all {
      isStream(state), state.subject == Own, state.fault == AfterCompletion implies state.given + 1 == BAD,
      state' = { ...after, stopped: false, cleanups: 0, seen: contract::recordEnd(after.seen, false, 1, 0) },
      lastAction' = if (state.fault == AfterCompletion) Give else Finish,
    }
  }

  // fraktor-added: negative control, the panic of `size_hint` goes to the interpreter.
  action mutantFailsStageOnSizeHintPanic: bool = {
    val after = { ...state, started: true, given: 1, got: [1] }
    all {
      not(state.started), state.subject == Iterated, state.fault == InHint,
      state' = ended({ ...after, seen: contract::recordHint(after.seen, true) }, Failed),
      lastAction' = Start,
    }
  }

  // fraktor-added: negative control, an input leaves the queued `ResumeShell` of its shell in the buffer.
  action mutantDropsQueuedResumeOnBoundaryEvent: bool = all {
    state.subject == Island, not(state.started),
    state' = turn(state, [Input], false),
    lastAction' = Start,
  }

  // fraktor-added: the contract holds, and a graph that ended has stopped and cleaned up.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    state.end != Flowing implies (state.stopped and state.cleanups == cleanupsOwed(state)),
    state.subject == Island implies state.buffered == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InterpreterSupervisionSpec.scala:38-48
  run mapStopIsSilentTest = build(Mapped, Stop, InCallback)
    .then(startGraph).then(giveOne).expect(state.got == [1] and invariant)
    .then(askOne).then(giveOne).expect(state.end == Failed and state.logs == [] and state.stopped and invariant)

  // fraktor-added: the same for a context flow.
  run pairStopIsSilentTest = build(Paired, Stop, InCallback)
    .then(startGraph).then(giveOne).expect(state.got == [1] and invariant)
    .then(askOne).then(giveOne).expect(state.end == Failed and state.logs == [] and state.stopped and invariant)

  // fraktor-added: a fold emits nothing when it fails.
  run foldStopIsSilentTest = build(Folded, Stop, InCallback)
    .then(startGraph).then(giveOne).then(giveOne).expect(state.end == Failed and state.logs == [] and state.stopped and invariant and state.got == [])

  // fraktor-added: a fold emits its sum.
  run foldCompletesTest = build(Folded, Stop, Nowhere)
    .then(startGraph).then(giveOne).then(giveOne).then(finishSource)
    .expect(state.got == [3] and state.end == Completed and invariant)

  // fraktor-added: a decider of the user is always asked.
  run customDeciderIsAskedTest = build(Mapped, CustomStop, InCallback)
    .then(startGraph).then(giveOne).then(askOne).then(giveOne).expect(state.end == Failed and state.logs == [] and state.stopped and invariant and state.decisions == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InterpreterSupervisionSpec.scala:66-90
  run resumeSkipsTheElementTest = build(Mapped, Resume, InCallback)
    .then(startGraph).then(giveOne).then(askOne).then(giveOne).expect(state.end == Flowing and invariant)
    .then(giveOne).expect(state.got == [1, 3] and invariant)
    .then(finishSource).expect(state.end == Completed and invariant)

  // fraktor-added: the failure of the iterator waits for the demand, behind the completion of the source.
  run concatKeepsItsFailureTest = build(Concat, Stop, InCallback)
    .then(startGraph).then(giveOne).then(askOne).then(giveOne).expect(state.got == [1, 2] and invariant)
    .then(finishSource).expect(state.end == Flowing and not(state.stopped) and invariant)
    .then(askOne).expect(state.end == Failed and state.logs == [] and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2512-2516
  run statefulMapEmitsItsTailTest = build(Stateful, Stop, InCallback)
    .then(startGraph).then(giveOne).then(askOne).then(giveOne).expect(state.end == Failed and state.logs == [] and state.stopped and invariant and state.got == [1, TAIL])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IteratorSource.scala:46-90
  run iteratorStopIsSilentTest = build(Iterated, Stop, InCallback)
    .then(startGraph).expect(state.got == [1] and invariant)
    .then(askOne).expect(state.end == Failed and state.logs == [] and state.stopped and invariant)

  // fraktor-added: the stream goes on to the end of the iterator.
  run sizeHintPanicIsUnknownTest = build(Iterated, Stop, InHint)
    .then(startGraph).then(askOne).expect(state.got == [1, 2] and state.end == Flowing and invariant)
    .then(askOne).expect(state.end == Completed and state.logs == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:369
  run silentStageLogsItsStartTest = build(Mapped, Stop, InStart)
    .then(startGraph).expect(state.logs == [contract::Starting] and state.end == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:866
  run silentStageLogsItsStopTest = build(Mapped, Stop, InStop)
    .then(startGraph).then(giveOne).then(finishSource)
    .expect(state.logs == [contract::Stopping] and state.end == Completed and invariant)

  // fraktor-added: the seed of a fold runs in `preStart`.
  run foldSeedIsLoggedTest = build(Folded, Stop, InStart)
    .then(startGraph).expect(state.logs == [contract::Starting] and state.end == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-471
  run ownPanicStopsTheHandlerTest = build(Own, Stop, InCallback)
    .then(startGraph).then(giveOne).then(askOne).then(giveOne)
    .expect(state.logs == [contract::PortEvent] and state.cleanups == 1 and state.end == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:369
  run ownStartPanicStopsTheHandlerTest = build(Own, Stop, InStart)
    .then(startGraph).expect(state.logs == [contract::Starting] and state.cleanups == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:654-693
  run ownFinishPanicIsLoggedTest = build(Own, Stop, InFinish)
    .then(startGraph).then(finishSource)
    .expect(state.logs == [contract::PortEvent] and state.end == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:866
  run ownStopPanicIsLoggedTest = build(Own, Stop, InStop)
    .then(startGraph).then(finishSource)
    .expect(state.logs == [contract::Stopping] and state.end == Completed and invariant)

  // fraktor-added: the stage has completed, so the sink sees no failure.
  run completesThenPanicsTest = build(Own, Stop, AfterCompletion)
    .then(startGraph).then(giveOne).then(askOne).then(giveOne)
    .expect(state.logs == [contract::PortEvent] and state.end == Completed and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:756-778
  run ownCompletesTest = build(Own, Stop, Nowhere)
    .then(startGraph).then(giveOne).then(finishSource)
    .expect(state.end == Completed and state.stopped and state.logs == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:476-484
  run panicKeepsTheBatchTest = build(Relay, Stop, InCallback)
    .then(startGraph).then(runBatch)
    .expect(state.ran == 4 and state.sourceAsks == 2 and state.logs == [contract::PortEvent] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:804-808
  run inputRunsAheadOfTheResumeTest = build(Island, Stop, Nowhere)
    .then(startGraph).expect(state.buffered == 0 and invariant)
    .then(nextTurn).expect(state.buffered == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:73-81
  run silentStopKeepsTheChasedPullTest = build(Chased, Stop, InCallback)
    .then(startGraph).then(runBatch)
    .expect(state.ran == 4 and state.sourceAsks == 2 and state.logs == [] and state.end == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:553-569
  run silentStopQueuesTheChasedPushTest = build(Eager, Stop, InCallback)
    .then(startGraph).then(runBatch)
    .expect(state.ran == 3 and state.got == [1] and state.logs == [] and invariant)

  // fraktor-added: negative control.
  run mutantLogsMapStopTest = build(Mapped, Stop, InCallback)
    .then(startGraph).then(giveOne).then(askOne).then(mutantLogsSupervisedStopPanic).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantLogsPairStopTest = build(Paired, Stop, InCallback)
    .then(startGraph).then(giveOne).then(askOne).then(mutantLogsSupervisedStopPanic).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantLogsFoldStopTest = build(Folded, Stop, InCallback)
    .then(startGraph).then(giveOne).then(mutantLogsSupervisedStopPanic).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantSilencesPreStartTest = build(Mapped, Stop, InStart).then(mutantSilencesPreStart).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantSilencesPostStopTest = build(Mapped, Stop, InStop).then(startGraph).then(mutantSilencesPostStop).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantDropsPostStopTest = build(Own, Stop, InCallback)
    .then(startGraph).then(giveOne).then(askOne).then(mutantDropsInOutHandlerPostStopOnPanic).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantSkipsTailTest = build(Stateful, Stop, InCallback)
    .then(startGraph).then(giveOne).then(askOne).then(mutantSkipsStatefulMapCloseTailOnPanic).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantResetsBudgetTest = build(Relay, Stop, InCallback).then(startGraph).then(mutantResetsBudgetOnPanic).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantDropsChasedTest = build(Relay, Stop, InCallback).then(startGraph).then(mutantDropsChasedOnPanic).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantMissesFinalizationTest = build(Own, Stop, Nowhere)
    .then(startGraph).then(mutantMissesFinalizationUnderPendingGuard).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantMissesFinalizationAfterPanicTest = build(Own, Stop, AfterCompletion)
    .then(startGraph).then(giveOne).then(askOne).then(mutantMissesFinalizationUnderPendingGuard).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantFailsOnSizeHintTest = build(Iterated, Stop, InHint).then(mutantFailsStageOnSizeHintPanic).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantKeepsQueuedResumeTest = build(Island, Stop, Nowhere).then(mutantDropsQueuedResumeOnBoundaryEvent).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantRequeuesTheChasedPullTest = build(Chased, Stop, InCallback)
    .then(startGraph).then(mutantAbortsChaseOnSilentStop).expect(not(invariant))

  // fraktor-added: negative control.
  run mutantChasesThePushAgainTest = build(Eager, Stop, InCallback)
    .then(startGraph).then(mutantAbortsChaseOnSilentStop).expect(not(invariant))
}
