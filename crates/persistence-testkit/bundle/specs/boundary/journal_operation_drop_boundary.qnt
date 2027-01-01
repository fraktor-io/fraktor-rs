// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the journal of the testkit and the drops of the events that it shows to a
// processing policy. The journal reads them back from their bytes for the policy, so the operation
// holds their last references (#3947).
//
// Pekko leaves these events to the garbage collector. Rust drops them before the journal answers, and
// a `Drop` of the user may panic. Every event of this model does. An operation that dropped its events
// in one go would end the process with the second panic, and the first one alone would keep the answer
// from the persistent actor.
//
// So each event is dropped by itself, and its panic stays inside. The answer is the one that the policy
// has decided, whether the operation writes or reads.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:57-86, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:88-99, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:185-226, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/PersistenceTestKitPlugin.scala:47-90, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/PersistenceTestKitPlugin.scala:95-109
// spec: persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/CommonTestKitTests.scala:168-244, persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/CommonTestKitTests.scala:297-361
// Differences: an event may fail as it is dropped, which the garbage collector never does.
module journal_operation_drop_rules {
  // fraktor-added: the events of one operation. The second panic is the one that ends the process.
  pure val EVENTS: int = 2

  // fraktor-added: every operation with every decision.
  pure val REQUESTS: Set[Request] =
    tuples(Set(WriteEvents, ReadEvents), Set(Pass, Reject, Fail)).map(((o, v)) => { operation: o, verdict: v })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:185-226
  // fraktor-added: the two operations that hold events.
  type Operation = WriteEvents | ReadEvents

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:142-199
  // fraktor-added: what the policy decides about an operation.
  type Verdict = Pass | Reject | Fail

  // fraktor-added: one operation on two events, and the decision about it.
  type Request = { operation: Operation, verdict: Verdict }

  // fraktor-added: what the drops of the events and the persistent actors show outside. Of a request in `gone` the
  // operation dropped both events once, and of one in `cutShort` only some.
  type Contract = {
    asked: Set[Request],
    gone: Set[Request],
    cutShort: Set[Request],
    handled: int,
    rejected: int,
    writeFailures: int,
    replayed: int,
    recoveryFailures: int,
    othersRun: bool,
  }

  // fraktor-added: how many requests of `operation` have ended with one of `verdicts`.
  pure def count(c: Contract, operation: Operation, verdicts: Set[Verdict]): int =
    c.asked.filter(r => r.operation == operation and r.verdict.in(verdicts)).size()

  // fraktor-added: every operation that has ended has dropped each of its events once.
  pure def everyEventGoesOnce(c: Contract): bool = and { c.gone == c.asked, c.cutShort == Set() }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:57-86
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:893-908
  // fraktor-added: every write ends as its policy has decided.
  pure def everyWriteIsAnswered(c: Contract): bool = and {
    c.handled == EVENTS * count(c, WriteEvents, Set(Pass)),
    c.rejected == EVENTS * count(c, WriteEvents, Set(Reject)),
    c.writeFailures == count(c, WriteEvents, Set(Fail)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:88-99
  // fraktor-added: every replay ends as its policy has decided.
  pure def everyReplayIsAnswered(c: Contract): bool = and {
    c.replayed == EVENTS * count(c, ReadEvents, Set(Pass)),
    c.recoveryFailures == count(c, ReadEvents, Set(Reject, Fail)),
  }

  // fraktor-added: no operation ends the process.
  pure def systemGoesOn(c: Contract): bool = c.othersRun

  // fraktor-added: all four rules together.
  pure def contractHolds(c: Contract): bool =
    and { everyEventGoesOnce(c), everyWriteIsAnswered(c), everyReplayIsAnswered(c), systemGoesOn(c) }
}

module journal_operation_drop_boundary {
  import journal_operation_drop_rules.*

  // fraktor-added: the input that a replay gives to a persistent actor.
  type Action = Init | Ask({ request: Request }) | Rest

  // fraktor-added: what the drops of the events and the persistent actors have shown so far.
  type State = {
    asked: Set[Request],
    gone: Set[Request],
    cutShort: Set[Request],
    handled: int,
    rejected: int,
    writeFailures: int,
    replayed: int,
    recoveryFailures: int,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: a journal that nobody has asked.
  pure val initial: State = {
    asked: Set(),
    gone: Set(),
    cutShort: Set(),
    handled: 0,
    rejected: 0,
    writeFailures: 0,
    replayed: 0,
    recoveryFailures: 0,
    othersRun: true,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:57-86
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:893-908
  // fraktor-added: a rejection reaches the hook of each event, and a failure stops the actor.
  pure def written(s: State, verdict: Verdict): State = match verdict {
    | Pass => { ...s, handled: s.handled + EVENTS }
    | Reject => { ...s, rejected: s.rejected + EVENTS }
    | Fail => { ...s, writeFailures: s.writeFailures + 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:88-99
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/PersistenceTestKitPlugin.scala:95-109
  // fraktor-added: a replay has no rejection. Each refusal fails the recovery.
  pure def read(s: State, verdict: Verdict): State = match verdict {
    | Pass => { ...s, replayed: s.replayed + EVENTS }
    | Reject => { ...s, recoveryFailures: s.recoveryFailures + 1 }
    | Fail => { ...s, recoveryFailures: s.recoveryFailures + 1 }
  }

  // fraktor-added: the answer of the journal to `request`.
  pure def answered(s: State, request: Request): State = match request.operation {
    | WriteEvents => written(s, request.verdict)
    | ReadEvents => read(s, request.verdict)
  }

  // fraktor-added: the operation lets both events go.
  pure def emptied(s: State, request: Request): State =
    { ...s, asked: s.asked.union(Set(request)), gone: s.gone.union(Set(request)) }

  // fraktor-added: a broken operation leaves the event behind the first panic.
  pure def leaked(s: State, request: Request): State =
    { ...s, asked: s.asked.union(Set(request)), cutShort: s.cutShort.union(Set(request)) }

  // fraktor-added: sets the state and the label of a replay.
  action take(a: Action, s: State): bool = all { state' = s, lastAction' = a }

  // fraktor-added: the persistent actors have not started.
  action init: bool = take(Init, initial)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:57-86
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:88-99
  // fraktor-added: a new persistent actor writes two events in one batch, or replays two, once for each request.
  action ask(request: Request): bool = all {
    not(request.in(state.asked)),
    take(Ask({ request: request }), answered(emptied(state, request), request)),
  }

  // fraktor-added: any request.
  action askAny: bool = {
    nondet request = REQUESTS.oneOf()
    ask(request)
  }

  // fraktor-added: stutters once every request has been made.
  action rest: bool = all { state.asked == REQUESTS, take(Rest, state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { askAny, rest }

  // fraktor-added: broken version in which `operation` leaves its second event behind.
  action mutantCutsShort(operation: Operation): bool = {
    nondet verdict = Set(Pass, Reject, Fail).oneOf()
    val request = { operation: operation, verdict: verdict }
    all {
      not(request.in(state.asked)),
      take(Ask({ request: request }), answered(leaked(state, request), request)),
    }
  }

  // fraktor-added: broken version in which the panic of an event of `operation` ends the journal before it answers.
  action mutantGivesNoAnswer(operation: Operation): bool = {
    nondet verdict = Set(Pass, Reject, Fail).oneOf()
    val request = { operation: operation, verdict: verdict }
    all {
      not(request.in(state.asked)),
      take(Ask({ request: request }), emptied(state, request)),
    }
  }

  // fraktor-added: broken version in which the second panic of `operation` ends the process.
  action mutantAborts(operation: Operation): bool = {
    nondet verdict = Set(Pass, Reject, Fail).oneOf()
    val request = { operation: operation, verdict: verdict }
    all {
      not(request.in(state.asked)),
      take(Ask({ request: request }), { ...answered(emptied(state, request), request), othersRun: false }),
    }
  }

  // fraktor-added: walks in which the broken `WriteEvents` leaves its second event behind.
  action mutantWriteCutsShortStep: bool = any { step, mutantCutsShort(WriteEvents) }

  // fraktor-added: walks in which the broken `ReadEvents` leaves its second event behind.
  action mutantReadCutsShortStep: bool = any { step, mutantCutsShort(ReadEvents) }

  // fraktor-added: walks in which the broken `WriteEvents` gives no answer.
  action mutantWriteGivesNoAnswerStep: bool = any { step, mutantGivesNoAnswer(WriteEvents) }

  // fraktor-added: walks in which the broken `ReadEvents` gives no answer.
  action mutantReadGivesNoAnswerStep: bool = any { step, mutantGivesNoAnswer(ReadEvents) }

  // fraktor-added: walks in which the broken `WriteEvents` ends the process.
  action mutantWriteAbortsStep: bool = any { step, mutantAborts(WriteEvents) }

  // fraktor-added: walks in which the broken `ReadEvents` ends the process.
  action mutantReadAbortsStep: bool = any { step, mutantAborts(ReadEvents) }

  // fraktor-added: `everyEventGoesOnce` of the contract in the current state.
  val everyEventGoesOnceNow: bool = everyEventGoesOnce(state)

  // fraktor-added: `everyWriteIsAnswered` of the contract in the current state.
  val everyWriteIsAnsweredNow: bool = everyWriteIsAnswered(state)

  // fraktor-added: `everyReplayIsAnswered` of the contract in the current state.
  val everyReplayIsAnsweredNow: bool = everyReplayIsAnswered(state)

  // fraktor-added: `systemGoesOn` of the contract in the current state.
  val systemGoesOnNow: bool = systemGoesOn(state)

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = contractHolds(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:57-86
  run writesLetTheirEventsGoTest = init
    .then(ask({ operation: WriteEvents, verdict: Pass }))
    .then(ask({ operation: WriteEvents, verdict: Reject }))
    .then(ask({ operation: WriteEvents, verdict: Fail }))
    .expect(state.gone == state.asked and state.handled == 2 and state.rejected == 2 and state.writeFailures == 1)
    .expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:88-99
  run replaysLetTheirEventsGoTest = init
    .then(ask({ operation: ReadEvents, verdict: Fail }))
    .then(ask({ operation: ReadEvents, verdict: Reject }))
    .then(ask({ operation: ReadEvents, verdict: Pass }))
    .expect(state.gone == state.asked and state.recoveryFailures == 2 and state.replayed == 2 and invariant)

  // fraktor-added: each broken version breaks its own rule.
  run mutantsBreakTheirRulesTest = init
    .then(mutantCutsShort(WriteEvents)).expect(not(everyEventGoesOnceNow))
    .then(init).then(mutantCutsShort(ReadEvents)).expect(not(everyEventGoesOnceNow))
    .then(init).then(mutantGivesNoAnswer(WriteEvents)).expect(not(everyWriteIsAnsweredNow))
    .then(init).then(mutantGivesNoAnswer(ReadEvents)).expect(not(everyReplayIsAnsweredNow))
    .then(init).then(mutantAborts(WriteEvents)).expect(not(systemGoesOnNow))
    .then(init).then(mutantAborts(ReadEvents)).expect(not(systemGoesOnNow))
}
