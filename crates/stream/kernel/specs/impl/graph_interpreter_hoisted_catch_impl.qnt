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
// | `got` | the elements that the sink got, as the digits of a number |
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

  // fraktor-added: a graph that logged nothing.
  pure val NO_LOGS: Logs = { starting: false, portEvent: false, stopping: false }

  // fraktor-added: the stages that the interpreter runs.
  type Subject = Mapped | Folded | Paired | Concat | Stateful | Iterated | Own | Relay | Chased | Eager | Island

  // fraktor-added: the supervision of the stage.
  type Strategy = Stop | CustomStop | Resume

  // fraktor-added: where the code of the user panics.
  type Fault = Nowhere | InStart | InCallback | AfterCompletion | InFinish | InStop | InHint

  // fraktor-added: how the stream looks to the sink.
  type End = Flowing | Completed | Failed

  // fraktor-added: what a batch did, and which events the panic left in the queue. No later event queues another one.
  type Batched = {
    ran: int,
    handled: int,
    requests: int,
    reached: int,
    hasCancel: bool,
    hasPull: bool,
    hasFailure: bool,
    hasPush: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:971-978
  type Quota = { limit: int, resumes: int }

  // fraktor-added: the logs of a graph. Each kind occurs at most once, in the order of the fields.
  type Logs = { starting: bool, portEvent: bool, stopping: bool }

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
    logs: Logs,
    got: int,
    end: End,
    stopped: bool,
    cleanups: int,
    decisions: int,
    ran: int,
    sourceAsks: int,
    buffered: int,
    seen: contract::Contract,
  }

  // fraktor-added: the step that a replay plays.
  type Action = Init({ subject: Subject, strategy: Strategy, fault: Fault }) | Start | Give | Ask | Finish | Batch | Turn

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: the logs with one more.
  pure def withLog(logs: Logs, moment: contract::Moment): Logs = {
    starting: logs.starting or moment == contract::Starting,
    portEvent: logs.portEvent or moment == contract::PortEvent,
    stopping: logs.stopping or moment == contract::Stopping,
  }

  // The elements that the sink got are the digits of a number, oldest first: 12 is 1 and then 2. Every element is
  // between 1 and 9. A list costs the verification much more.
  // fraktor-added: the elements with one more.
  pure def withElement(got: int, element: int): int = got * 10 + element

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
    logs: NO_LOGS,
    got: 0,
    end: Flowing,
    stopped: false,
    cleanups: 0,
    decisions: 0,
    ran: 0,
    sourceAsks: 0,
    buffered: 0,
    seen: contract::initial,
  }

  // fraktor-added: the stages that own something to clean up.
  pure def cleanupsOwed(s: State): int = if (s.subject == Own or s.subject == Stateful) 1 else 0

  // fraktor-added: the graphs that run a batch in a step of its own.
  pure def isBatched(s: State): bool = s.subject == Relay or s.subject == Chased or s.subject == Eager

  // fraktor-added: every subject but `Own` runs the function of the user under supervision.
  pure def isSupervised(s: State): bool = s.subject != Own

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:860-868
  pure def ended(s: State, end: End): State = {
    ...s, end: end, demand: false, asked: false, stopped: true, cleanups: cleanupsOwed(s),
    logs: if (s.fault == InStop) withLog(s.logs, contract::Stopping) else s.logs,
    seen: contract::recordEnd(
      if (s.fault == InStop) contract::recordFailure(s.seen, contract::Stopping, isSupervised(s), true) else s.seen,
      true, cleanupsOwed(s), cleanupsOwed(s)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-471
  pure def reported(s: State, moment: contract::Moment, hasLog: bool): State = {
    ...s, logs: if (hasLog) withLog(s.logs, moment) else s.logs,
    seen: contract::recordFailure(s.seen, moment, isSupervised(s), hasLog),
  }

  // fraktor-added: the decider of `CustomStop` counts its calls.
  pure def decided(s: State): State = if (s.strategy == CustomStop) { ...s, decisions: s.decisions + 1 } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2512-2516
  pure def withTail(s: State, isEmitted: bool): State =
    if (s.subject == Stateful) {
      ...s, got: if (isEmitted) withElement(s.got, TAIL) else s.got, seen: contract::recordTail(s.seen, isEmitted),
    } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:73-81
  pure def panicked(s: State, hasLog: bool, hasTail: bool): State = {
    val isResumed = s.strategy == Resume
    if (isResumed and not(s.sourceDone)) { ...s, asked: true, broken: false }
    else ended(
      if (isResumed) s else reported(withTail(decided(s), hasTail), contract::PortEvent, hasLog),
      if (isResumed or s.fault == AfterCompletion) Completed else Failed)
  }

  // fraktor-added: the callback of the user panics on the element that it just got.
  pure def callbackPanics(s: State): State = panicked(s, not(isSupervised(s)), true)

  // fraktor-added: the element reaches the sink.
  pure def delivered(s: State, element: int): State =
    { ...s, got: withElement(s.got, element), demand: false, asked: false }

  // Only `Concat` delivers its bad element, and keeps the failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:73-85
  pure def give(s: State): State = {
    val element = s.given + 1
    val after = { ...s, given: element }
    val isBad = element == BAD and (s.fault == InCallback or s.fault == AfterCompletion)
    if (isBad and s.subject != Concat) callbackPanics(after)
    else if (s.subject == Folded) { ...after, sum: s.sum + element }
    else { ...delivered(after, element), broken: isBad }
  }

  // The upper bound of a Rust iterator takes the place of `hasNext`, and its panic is no failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IteratorSource.scala:46-90
  pure def iterated(s: State, element: int): State = {
    ...delivered({ ...s, given: element }, element),
    seen: if (s.fault == InHint) contract::recordHint(s.seen, false) else s.seen,
  }

  // `mapConcat` keeps the failure of its iterator until the sink asks. `Iterated` runs its iterator for each demand, and
  // an iterator without an upper bound ends at the pull after its last element. Both are supervised and have no tail.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:53-82
  pure def ask(s: State): State = {
    val isIterated = s.subject == Iterated
    val element = s.given + 1
    val open = { ...s, demand: true, asked: not(s.sourceDone), given: if (isIterated) element else s.given }
    val panics = if (isIterated) element == BAD and s.fault == InCallback else s.broken
    val fails = panics and s.strategy != Resume
    if (panics and not(fails) and not(s.sourceDone)) { ...open, asked: true, broken: false }
    else if (panics or (isIterated and element > BAD))
      ended(
        if (fails) reported(decided(open), contract::PortEvent, false) else open,
        if (fails) Failed else Completed)
    else if (isIterated) iterated(open, element)
    else open
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:654-693
  pure def finish(s: State): State = {
    val done = { ...s, sourceDone: true, asked: false }
    val last =
      if (s.fault == InFinish) reported(done, contract::PortEvent, true)
      else if (s.subject == Folded) { ...done, got: withElement(s.got, s.sum) }
      else withTail(done, true)
    if (s.broken) done else ended(last, if (s.fault == InFinish) Failed else Completed)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:358-376
  pure def start(s: State): State = {
    val running = { ...s, started: true, demand: true, asked: not(isBatched(s)) }
    if (s.fault == InStart) ended(reported(running, contract::Starting, true), Failed)
    else if (s.subject == Iterated) iterated(running, 1)
    else running
  }

  // fraktor-added: 1 for a flag that holds.
  pure def one(isSet: bool): int = if (isSet) 1 else 0

  // The events up to the panic. `Relay` and `Chased` had one for the pull of the sink, which the source got as well,
  // and panic in the one for the element. The pull of the relay is chased by then:
  // - The sink of `Relay` fails with a log, which aborts chasing. The pull goes to the queue (`:473-484`).
  // - `Map` fails its own stage (`Ops.scala:73-81`), so the source gets the pull in the same event (`:553-564`).
  // The iterator of `Eager` panics in the first event, on a chased pull, while the push of `Eager` waits. The push goes
  // to the queue (`:566-569`), behind the failure. Without `keepsChase` a silent failure breaks these two rules.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-569
  pure def untilPanic(s: State, keepsChase: bool): Batched = {
    val isEager = s.subject == Eager
    val events = if (isEager) 1 else 2
    val requests = if (isEager) 0 else 2
    val isRequeued = s.subject == Relay or (s.subject == Chased and not(keepsChase))
    {
      ran: events, handled: events, requests: requests, reached: requests - one(isRequeued),
      hasCancel: not(isEager), hasPull: isRequeued, hasFailure: s.subject != Relay, hasPush: isEager and keepsChase,
    }
  }

  // The loop goes on with what is in the queue. Each of these events is one of the batch.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:491-580
  pure def drained(b: Batched): Batched = {
    val rest = one(b.hasCancel) + one(b.hasPull) + one(b.hasFailure) + one(b.hasPush)
    {
      ...b, ran: b.ran + rest, handled: b.handled + rest, reached: b.reached + one(b.hasPull),
      hasCancel: false, hasPull: false, hasFailure: false, hasPush: false,
    }
  }

  // fraktor-added: what the graph shows of a whole batch.
  pure def shown(s: State, b: Batched, keepsChase: bool): State = {
    val isSilent = s.subject != Relay
    val failure = contract::recordFailure(s.seen, contract::PortEvent, isSilent, not(isSilent))
    val chase = contract::recordChase(failure, isSilent, not(isSilent and keepsChase))
    {
      ...s, ran: b.ran, sourceAsks: b.reached, stopped: isSilent,
      logs: if (isSilent) s.logs else withLog(s.logs, contract::PortEvent),
      got: if (s.subject == Eager) withElement(s.got, 1) else s.got,
      end: if (s.subject == Chased) Failed else s.end,
      seen: contract::recordBatch(chase, b.handled, b.ran, b.requests, b.reached),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:491-580
  pure def batch(s: State, keepsChase: bool): State = shown(s, drained(untilPanic(s, keepsChase)), keepsChase)

  // fraktor-added: the smaller number.
  pure def least(a: int, b: int): int = if (a < b) a else b

  // The shell always has work left, so it asks for another run: here while the turn has a limit, else by a message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:847-862
  pure def runShell(q: Quota, own: int): Quota = {
    val left = q.limit - own - least(q.limit - own, SHELL_LIMIT)
    { limit: left, resumes: q.resumes + one(left > 0) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1012-1025
  pure def popResume(q: Quota): Quota =
    if (q.limit > 0 and q.resumes > 0) runShell({ ...q, resumes: q.resumes - 1 }, 0) else q

  // An input runs ahead of the queued `ResumeShell` of its shell and takes it out of the buffer (`:804-808`). After the
  // first run `SYNC_LIMIT` leaves a limit for two more. The turn ends without a limit, so one `ResumeShell` is in the
  // mailbox beside those in the buffer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1012-1025
  pure def turn(s: State, hasInput: bool, removesResume: bool): State = {
    val began = runShell({ limit: SYNC_LIMIT, resumes: s.buffered }, 0)
    val behind = if (hasInput) runShell({ ...began, resumes: if (removesResume) 0 else began.resumes }, 1) else began
    val over = popResume(popResume(behind))
    { ...s, started: true, buffered: over.resumes, seen: contract::recordTurn(s.seen, 1 + over.resumes) }
  }

  // fraktor-added: the stages whose stream runs through `give`, `ask` and `finish`.
  pure def isStream(s: State): bool = and {
    s.started,
    s.end == Flowing,
    s.subject != Relay, s.subject != Chased, s.subject != Eager, s.subject != Island,
  }

  // fraktor-added: the combinations that the replay can build.
  pure def isBuildable(subject: Subject, strategy: Strategy, fault: Fault): bool = match subject {
    | Mapped => fault == Nowhere or fault == InStart or fault == InCallback or fault == InStop
    | Folded => fault == Nowhere or fault == InStart or fault == InCallback
    | Paired => fault == Nowhere or fault == InCallback
    | Concat => fault == Nowhere or fault == InCallback
    | Stateful => fault == Nowhere or fault == InCallback
    | Iterated => strategy != Resume and (fault == Nowhere or fault == InCallback or fault == InHint)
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
    state' = if (state.subject == Island) turn(state, true, true) else start(state),
    lastAction' = Start,
  }

  // fraktor-added: the source pushes the next number.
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
    state.demand or (state.subject != Stateful and state.subject != Folded),
    state' = finish(state),
    lastAction' = Finish,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:491-580
  action runBatch: bool = all {
    isBatched(state), state.started, state.ran == 0,
    state' = batch(state, true),
    lastAction' = Batch,
  }

  // A turn leaves the state that it found, so one after the first shows all of them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1028-1034
  action nextTurn: bool = all {
    state.subject == Island, lastAction == Start,
    state' = turn(state, false, true),
    lastAction' = Turn,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { startGraph, giveOne, askOne, finishSource, runBatch, nextTurn }

  // fraktor-added: negative control, a supervised stop is logged.
  action mutantLogsSupervisedStopPanic: bool = all {
    isStream(state), state.asked, state.given + 1 == BAD, state.fault == InCallback, state.strategy == Stop,
    state' = panicked({ ...state, given: BAD }, true, true),
    lastAction' = Give,
  }

  // fraktor-added: negative control, a silent stage hides the failure of its `preStart`.
  action mutantSilencesPreStart: bool = all {
    not(state.started), state.fault == InStart,
    state' = ended(reported({ ...state, started: true }, contract::Starting, false), Failed),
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
    state' = panicked({ ...state, given: BAD }, false, false),
    lastAction' = Give,
  }

  // fraktor-added: negative control, the batch starts its count again after the panic.
  action mutantResetsBudgetOnPanic: bool = all {
    state.subject == Relay, state.started, state.ran == 0,
    state' = shown(state, { ...drained(untilPanic(state, true)), ran: 2 }, true),
    lastAction' = Batch,
  }

  // fraktor-added: negative control, the pull that waited to be chased is lost with the panic.
  action mutantDropsChasedOnPanic: bool = all {
    state.subject == Relay, state.started, state.ran == 0,
    state' = shown(state, drained({ ...untilPanic(state, true), hasPull: false }), true),
    lastAction' = Batch,
  }

  // fraktor-added: negative control, a silent failure aborts chasing: the pull waits in the queue, or the
  // push goes before the failure.
  action mutantAbortsChaseOnSilentStop: bool = all {
    state.subject == Chased or state.subject == Eager, state.started, state.ran == 0,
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
    val after = { ...state, started: true, given: 1, got: 1 }
    all {
      not(state.started), state.subject == Iterated, state.fault == InHint,
      state' = ended({ ...after, seen: contract::recordHint(after.seen, true) }, Failed),
      lastAction' = Start,
    }
  }

  // fraktor-added: negative control, an input leaves the queued `ResumeShell` of its shell in the buffer.
  action mutantDropsQueuedResumeOnBoundaryEvent: bool = all {
    state.subject == Island, not(state.started),
    state' = turn(state, true, false),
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
    .then(startGraph).then(giveOne).expect(state.got == 1 and invariant)
    .then(askOne).then(giveOne).expect(state.end == Failed and state.logs == NO_LOGS and state.stopped and invariant)

  // fraktor-added: the same for a context flow.
  run pairStopIsSilentTest = build(Paired, Stop, InCallback)
    .then(startGraph).then(giveOne).expect(state.got == 1 and invariant)
    .then(askOne).then(giveOne).expect(state.end == Failed and state.logs == NO_LOGS and state.stopped and invariant)

  // fraktor-added: a fold emits nothing when it fails.
  run foldStopIsSilentTest = build(Folded, Stop, InCallback)
    .then(startGraph).then(giveOne).then(giveOne).expect(state.end == Failed and state.logs == NO_LOGS and state.stopped and invariant and state.got == 0)

  // fraktor-added: a fold emits its sum.
  run foldCompletesTest = build(Folded, Stop, Nowhere)
    .then(startGraph).then(giveOne).then(giveOne).then(finishSource)
    .expect(state.got == 3 and state.end == Completed and invariant)

  // fraktor-added: a decider of the user is always asked.
  run customDeciderIsAskedTest = build(Mapped, CustomStop, InCallback)
    .then(startGraph).then(giveOne).then(askOne).then(giveOne).expect(state.end == Failed and state.logs == NO_LOGS and state.stopped and invariant and state.decisions == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InterpreterSupervisionSpec.scala:66-90
  run resumeSkipsTheElementTest = build(Mapped, Resume, InCallback)
    .then(startGraph).then(giveOne).then(askOne).then(giveOne).expect(state.end == Flowing and invariant)
    .then(giveOne).expect(state.got == 13 and invariant)
    .then(finishSource).expect(state.end == Completed and invariant)

  // fraktor-added: the failure of the iterator waits for the demand, behind the completion of the source.
  run concatKeepsItsFailureTest = build(Concat, Stop, InCallback)
    .then(startGraph).then(giveOne).then(askOne).then(giveOne).expect(state.got == 12 and invariant)
    .then(finishSource).expect(state.end == Flowing and not(state.stopped) and invariant)
    .then(askOne).expect(state.end == Failed and state.logs == NO_LOGS and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2512-2516
  run statefulMapEmitsItsTailTest = build(Stateful, Stop, InCallback)
    .then(startGraph).then(giveOne).then(askOne).then(giveOne).expect(state.end == Failed and state.logs == NO_LOGS and state.stopped and invariant and state.got == 19)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IteratorSource.scala:46-90
  run iteratorStopIsSilentTest = build(Iterated, Stop, InCallback)
    .then(startGraph).expect(state.got == 1 and invariant)
    .then(askOne).expect(state.end == Failed and state.logs == NO_LOGS and state.stopped and invariant)

  // fraktor-added: the stream goes on to the end of the iterator.
  run sizeHintPanicIsUnknownTest = build(Iterated, Stop, InHint)
    .then(startGraph).then(askOne).expect(state.got == 12 and state.end == Flowing and invariant)
    .then(askOne).expect(state.end == Completed and state.logs == NO_LOGS and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:369
  run silentStageLogsItsStartTest = build(Mapped, Stop, InStart)
    .then(startGraph).expect(state.logs == withLog(NO_LOGS, contract::Starting) and state.end == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:866
  run silentStageLogsItsStopTest = build(Mapped, Stop, InStop)
    .then(startGraph).then(giveOne).then(finishSource)
    .expect(state.logs == withLog(NO_LOGS, contract::Stopping) and state.end == Completed and invariant)

  // fraktor-added: the seed of a fold runs in `preStart`.
  run foldSeedIsLoggedTest = build(Folded, Stop, InStart)
    .then(startGraph).expect(state.logs == withLog(NO_LOGS, contract::Starting) and state.end == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-471
  run ownPanicStopsTheHandlerTest = build(Own, Stop, InCallback)
    .then(startGraph).then(giveOne).then(askOne).then(giveOne)
    .expect(state.logs == withLog(NO_LOGS, contract::PortEvent) and state.cleanups == 1 and state.end == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:369
  run ownStartPanicStopsTheHandlerTest = build(Own, Stop, InStart)
    .then(startGraph).expect(state.logs == withLog(NO_LOGS, contract::Starting) and state.cleanups == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:654-693
  run ownFinishPanicIsLoggedTest = build(Own, Stop, InFinish)
    .then(startGraph).then(finishSource)
    .expect(state.logs == withLog(NO_LOGS, contract::PortEvent) and state.end == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:866
  run ownStopPanicIsLoggedTest = build(Own, Stop, InStop)
    .then(startGraph).then(finishSource)
    .expect(state.logs == withLog(NO_LOGS, contract::Stopping) and state.end == Completed and invariant)

  // fraktor-added: the stage has completed, so the sink sees no failure.
  run completesThenPanicsTest = build(Own, Stop, AfterCompletion)
    .then(startGraph).then(giveOne).then(askOne).then(giveOne)
    .expect(state.logs == withLog(NO_LOGS, contract::PortEvent) and state.end == Completed and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:756-778
  run ownCompletesTest = build(Own, Stop, Nowhere)
    .then(startGraph).then(giveOne).then(finishSource)
    .expect(state.end == Completed and state.stopped and state.logs == NO_LOGS and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:476-484
  run panicKeepsTheBatchTest = build(Relay, Stop, InCallback)
    .then(startGraph).then(runBatch)
    .expect(state.ran == 4 and state.sourceAsks == 2 and state.logs == withLog(NO_LOGS, contract::PortEvent) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:804-808
  run inputRunsAheadOfTheResumeTest = build(Island, Stop, Nowhere)
    .then(startGraph).expect(state.buffered == 0 and invariant)
    .then(nextTurn).expect(state.buffered == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:73-81
  run silentStopKeepsTheChasedPullTest = build(Chased, Stop, InCallback)
    .then(startGraph).then(runBatch)
    .expect(state.ran == 4 and state.sourceAsks == 2 and state.logs == NO_LOGS and state.end == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:553-569
  run silentStopQueuesTheChasedPushTest = build(Eager, Stop, InCallback)
    .then(startGraph).then(runBatch)
    .expect(state.ran == 3 and state.got == 1 and state.logs == NO_LOGS and invariant)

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
