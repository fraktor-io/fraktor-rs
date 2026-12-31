// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a `SinkValue` promises while the `Clone` of its user runs (#3842).
//
// Scope: one completed value and everything that can ask for it while one reader clones it: that `Clone` itself,
// which may come back to the same handle, and another thread. The user code runs behind the lock of the handle, never
// under it. A stage's completion, the wake of a waiting task, and a failed outcome are not here:
// `materialized_future_wake_contract.qnt` has them. `FlowMonitor.state` and `PullFuture.value` read through the same
// cell (`CloneCell`), and `cloned_value_test.rs` covers their handles.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:196-221, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:561-564, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:182-187
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:29-63
// Differences: a `Future` hands every reader the same reference, so nothing of the user runs and nobody waits. In Rust
// a reader gets a clone (#1745), and an element need only be `Send`, so two threads may not clone it at the same time:
// the second one waits for the first. `take_value` moves the element out, which Pekko does not have.
//
// Left out: which of the two comes first when another thread waits for the value and the running `Clone` takes it, and
// a host that does not name its contexts, where a nested read cannot be told from the read of another thread.
module sink_value_clone_rules {
  // fraktor-added: who asks: the running `Clone`, or somebody outside of it.
  type Asker = Inside | Outside

  // `IsOpen` and `IsCompleted` answer `isCompleted`. `Element`, `NoElement`, `NotYet` and `Gone` answer a read.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:561-564
  type Answer = NotAsked | Clones | IsOpen | IsCompleted | Element | NoElement | NotYet | Gone | Waits | Unwound

  // fraktor-added: what has happened to the value, and one flag for each broken promise, so that the last state still
  // shows it.
  type Contract = {
    completed: bool, taken: bool, insideWaited: bool, completionWaited: bool, completionForgotten: bool, lost: bool,
    cameBack: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:197
  pure val OPEN: Contract = {
    completed: false, taken: false, insideWaited: false, completionWaited: false, completionForgotten: false,
    lost: false, cameBack: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:201-204
  pure def completes(c: Contract): Contract = { ...c, completed: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:216-218
  pure def asksCompletion(c: Contract, asker: Asker, answer: Answer): Contract = {
    ...c,
    insideWaited: c.insideWaited or (asker == Inside and answer == Waits),
    completionWaited: c.completionWaited or answer == Waits,
    completionForgotten: c.completionForgotten or (c.completed and answer == IsOpen),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:561-564
  pure def reads(c: Contract, asker: Asker, answer: Answer): Contract = {
    ...c,
    insideWaited: c.insideWaited or (asker == Inside and answer == Waits),
    lost: c.lost or (c.completed and not(c.taken) and Set(NoElement, NotYet, Gone).contains(answer)),
    cameBack: c.cameBack or (c.taken and answer == Element),
  }

  // fraktor-added: a read that nobody else gets the value after.
  pure def takes(c: Contract, asker: Asker, answer: Answer): Contract =
    { ...reads(c, asker, answer), taken: c.taken or answer == Element }

  // fraktor-added: the promises.
  pure def contractHolds(c: Contract): bool = and {
    not(c.insideWaited),
    not(c.completionWaited),
    not(c.completionForgotten),
    not(c.lost),
    not(c.cameBack),
  }
}

module sink_value_clone_boundary {
  import sink_value_clone_rules.*

  // fraktor-added: where the element is, as the handle sees it.
  type Place = Pending | Ready | Taken

  // fraktor-added: how a caller reads the value: `value()`, or a poll of the handle as a future.
  type Read = Value | Poll

  // fraktor-added: what a replay compares: the last answer, the answer to the read of another thread, and how many
  // elements exist once the callers have dropped what they got.
  type Seen = { answer: Answer, other: Answer, live: int }

  // fraktor-added: one record for the handle, the running `Clone` and the contract.
  type State = { seen: Seen, place: Place, cloning: bool, contract: Contract }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | StageCompletes
    | AsksCompletion({ asker: Asker })
    | ReadsNothing({ by: Read })
    | CloneStarts({ by: Read })
    | ReadsInside({ by: Read })
    | TakesInside
    | TakesOutside
    | OtherReads
    | CloneReturns
    | CloneUnwinds

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:197
  pure val initial: State =
    { seen: { answer: NotAsked, other: NotAsked, live: 0 }, place: Pending, cloning: false, contract: OPEN }

  // `isCompleted` answers from the handle alone, also while the value is being cloned.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:216-218
  pure def completionOf(s: State): Answer = if (s.place == Pending) IsOpen else IsCompleted

  // fraktor-added: a read of a handle that has no value: `value()` gives nothing, and a poll tells why.
  pure def nothingFor(s: State, by: Read): Answer = match by {
    | Value => NoElement
    | Poll => if (s.place == Pending) NotYet else Gone
  }

  // fraktor-added: a read from inside of the running `Clone` clones the same value once more.
  pure def insideReadOf(s: State, by: Read): Answer = if (s.place == Ready) Element else nothingFor(s, by)

  // fraktor-added: a take gives the value once. Inside of the running `Clone` it gives a clone.
  pure def takenFrom(s: State): Answer = if (s.place == Ready) Element else NoElement

  // fraktor-added: the state in which the caller has got `answer`.
  pure def answered(s: State, answer: Answer): State = { ...s, seen: { ...s.seen, answer: answer } }

  // fraktor-added: the running `Clone` has ended, and with it the wait of the other thread. The element goes now if it
  // was taken meanwhile.
  pure def cloneEnded(s: State, answer: Answer): State = {
    ...s,
    seen: {
      answer: answer,
      other: if (s.seen.other == Waits) Element else s.seen.other,
      live: if (s.place == Taken) 0 else s.seen.live,
    },
    cloning: false,
  }

  // fraktor-added: the step to `target`, named `name`.
  action moves(target: State, name: Action): bool = all { state' = target, lastAction' = name }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:196-199
  action init: bool = moves(initial, Init)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:201-204
  action stageCompletes: bool = all {
    state.place == Pending,
    moves(
      { ...state, place: Ready, seen: { ...state.seen, answer: NotAsked, live: 1 }, contract: completes(state.contract) },
      StageCompletes
    ),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:216-218
  action asksCompletionOf(asker: Asker): bool = all {
    asker == Inside implies state.cloning,
    moves(
      { ...answered(state, completionOf(state)), contract: asksCompletion(state.contract, asker, completionOf(state)) },
      AsksCompletion({ asker: asker })
    ),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:561-564
  action readsNothing(by: Read): bool = all {
    state.place != Ready, not(state.cloning),
    moves(
      { ...answered(state, nothingFor(state, by)), contract: reads(state.contract, Outside, nothingFor(state, by)) },
      ReadsNothing({ by: by })
    ),
  }

  // fraktor-added: a caller reads the value, and the `Clone` of the user begins.
  action cloneStarts(by: Read): bool = all {
    state.place == Ready, not(state.cloning),
    moves({ ...answered(state, Clones), cloning: true }, CloneStarts({ by: by })),
  }

  // fraktor-added: the running `Clone` reads the same handle.
  action readsInside(by: Read): bool = all {
    state.cloning,
    moves(
      { ...answered(state, insideReadOf(state, by)), contract: reads(state.contract, Inside, insideReadOf(state, by)) },
      ReadsInside({ by: by })
    ),
  }

  // fraktor-added: the running `Clone` takes the value out of the same handle.
  action takesInside: bool = all {
    state.cloning, state.seen.other != Waits,
    moves(
      {
        ...answered(state, takenFrom(state)),
        place: Taken,
        contract: takes(state.contract, Inside, takenFrom(state)),
      },
      TakesInside
    ),
  }

  // fraktor-added: a caller takes the value while nobody clones it.
  action takesOutside: bool = all {
    state.place != Pending, not(state.cloning),
    moves(
      {
        ...state,
        place: Taken,
        seen: { ...state.seen, answer: takenFrom(state), live: 0 },
        contract: takes(state.contract, Outside, takenFrom(state)),
      },
      TakesOutside
    ),
  }

  // fraktor-added: another thread reads the value meanwhile. It has to wait, as the element need not be `Sync`.
  action otherReads: bool = all {
    state.cloning, state.place == Ready, state.seen.other != Waits,
    moves(
      { ...state, seen: { ...state.seen, other: Waits }, contract: reads(state.contract, Outside, Waits) },
      OtherReads
    ),
  }

  // fraktor-added: the outer read returns its clone, also when the value was taken meanwhile.
  action cloneReturns: bool = all { state.cloning, moves(cloneEnded(state, Element), CloneReturns) }

  // fraktor-added: the `Clone` of the user panics. The handle keeps the value.
  action cloneUnwinds: bool = all { state.cloning, moves(cloneEnded(state, Unwound), CloneUnwinds) }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet asker = Set(Inside, Outside).oneOf()
    nondet by = Set(Value, Poll).oneOf()
    any {
      stageCompletes,
      asksCompletionOf(asker),
      readsNothing(by),
      cloneStarts(by),
      readsInside(by),
      takesInside,
      takesOutside,
      otherReads,
      cloneReturns,
      cloneUnwinds,
    }
  }

  // fraktor-added: no call of the running `Clone` waits for the read that runs it.
  val insideNeverWaits: bool = not(state.contract.insideWaited)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:216-218
  val completionNeverWaits: bool = not(state.contract.completionWaited)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:216-218
  val completionStays: bool = not(state.contract.completionForgotten)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:51-63
  val valueIsNotLost: bool = not(state.contract.lost)

  // fraktor-added: a value that was taken is not read again.
  val takenValueStaysAway: bool = not(state.contract.cameBack)

  // fraktor-added: another thread waits only as long as the `Clone` runs.
  val waitEndsWithTheClone: bool = state.seen.other == Waits implies state.cloning

  // fraktor-added: the element exists exactly while the handle or a running `Clone` has it.
  val nobodyKeepsATakenElement: bool =
    state.seen.live == (if (state.place == Ready or (state.place == Taken and state.cloning)) 1 else 0)

  // fraktor-added: the contract, and what ties the state to it.
  val invariant: bool = and {
    contractHolds(state.contract),
    waitEndsWithTheClone,
    nobodyKeepsATakenElement,
    state.contract.completed == (state.place != Pending),
    state.contract.taken == (state.place == Taken),
  }

  // fraktor-added: the bug of #3842: `Clone` asks the handle whose value it clones.
  run cloneAsksForCompletionTest = init
    .then(asksCompletionOf(Outside)).expect(state.seen.answer == IsOpen and invariant)
    .then(stageCompletes).then(cloneStarts(Value))
    .then(asksCompletionOf(Inside)).expect(state.seen.answer == IsCompleted and invariant)
    .then(cloneReturns).expect(state.seen == { answer: Element, other: NotAsked, live: 1 } and invariant)

  // fraktor-added: the same inside of a poll, which the handle answers as a future.
  run cloneInsideAPollAsksForCompletionTest = init
    .then(readsNothing(Poll)).expect(state.seen.answer == NotYet and invariant)
    .then(stageCompletes).then(cloneStarts(Poll))
    .then(asksCompletionOf(Inside)).expect(state.seen.answer == IsCompleted and invariant)
    .then(cloneReturns).expect(state.seen.answer == Element and invariant)

  // fraktor-added: `Clone` reads the value that it clones, both ways.
  run cloneReadsTheValueTest = init
    .then(stageCompletes).then(cloneStarts(Value))
    .then(readsInside(Value)).expect(state.seen.answer == Element and invariant)
    .then(readsInside(Poll)).expect(state.seen.answer == Element and invariant)
    .then(cloneReturns).then(cloneStarts(Poll)).then(readsInside(Value)).then(cloneReturns)
    .expect(state.seen == { answer: Element, other: NotAsked, live: 1 } and invariant)

  // fraktor-added: `Clone` takes the value that it clones. The element goes when the outer read returns.
  run cloneTakesTheValueTest = init
    .then(stageCompletes).then(cloneStarts(Value))
    .then(takesInside).expect(state.seen == { answer: Element, other: NotAsked, live: 1 } and invariant)
    .then(takesInside).expect(state.seen.answer == NoElement and invariant)
    .then(readsInside(Poll)).expect(state.seen.answer == Gone and invariant)
    .then(asksCompletionOf(Inside)).expect(state.seen.answer == IsCompleted and invariant)
    .then(cloneReturns).expect(state.seen == { answer: Element, other: NotAsked, live: 0 } and invariant)
    .then(readsNothing(Value)).expect(state.seen.answer == NoElement and invariant)

  // fraktor-added: another thread learns at once that the sink has completed, and waits only for the value.
  run otherThreadAsksMeanwhileTest = init
    .then(stageCompletes).then(cloneStarts(Value))
    .then(asksCompletionOf(Outside)).expect(state.seen.answer == IsCompleted and invariant)
    .then(otherReads).expect(state.seen.other == Waits and invariant)
    .then(asksCompletionOf(Inside)).expect(state.seen.answer == IsCompleted and invariant)
    .then(cloneReturns).expect(state.seen == { answer: Element, other: Element, live: 1 } and invariant)
    .then(takesOutside).expect(state.seen.live == 0 and invariant)
    .then(readsNothing(Poll)).expect(state.seen.answer == Gone and invariant)

  // fraktor-added: a `Clone` that panics takes nothing from anybody.
  run cloneUnwindsTest = init
    .then(stageCompletes).then(cloneStarts(Value)).then(otherReads)
    .then(cloneUnwinds).expect(state.seen == { answer: Unwound, other: Element, live: 1 } and invariant)
    .then(cloneStarts(Poll)).then(cloneReturns).expect(state.seen.answer == Element and invariant)
    .then(takesOutside).expect(state.seen.answer == Element and state.seen.live == 0 and invariant)
}
