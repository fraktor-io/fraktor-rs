// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// An event whose boxed message a serializer keeps, while the `Clone` of the user runs (#4178).
//
// In Pekko an event refers to its message, and so do the serializer and every reader. Nobody copies it,
// and a reader may read it at any time, also in the middle of another reading. A typed message of fraktor
// only has to be `Send`, so its envelope lends it to one reader at a time. While a serializer keeps it
// too, a reader of its box and an actor that takes it get a clone. The `Clone` of the user is then a
// callback in the middle of a reading. It may read the same event, or wait for somebody who does, and it
// may panic while the kernel holds other values of the user.
//
// | spec | Rust |
// |---|---|
// | `readBox` | `DeadLetter::with_message::<Box<dyn Any + Send>>` |
// | `take` | an actor gets the envelope and takes the message, as `CarriedMessage::take` does |
// | `readInClone` | `Clone` reads the event by the type of its message, in its own thread |
// | `readMeanwhile` | the same reading in another thread, which `Clone` waits for |
// | `takeMeanwhile` | another actor takes the message, which `Clone` waits for |
// | `letGo` | the serializer drops its handle |
// | `cloneReturns` | `Clone` returns, and so does the reading or the taking |
// | `clonePanics` | `Clone` panics, and the drop of a value that the closure of the reader owns panics too |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the clone is in flight between
// any two other steps, `Clone` is a callback that re-enters the envelope, and `clonePanics` unwinds over
// the `Drop` of values that nobody has used. Without a serializer the message is lent to its reader, whose
// closure is the matter of `event_message_lending_impl.qnt`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-567
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:181-207
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:166-186
// Differences: none that this model adds. Pekko has no spec for a message that is copied.
module kept_message_clone_rules {
  // `Ended` is a process that two panics at once have ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-567
  type Process = Runs | Ended

  // Where the one message is: in its event, or with the actor that took it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-567
  type Place = InEvent | Taken

  // `begun` and `returned` count the calls that read or take the message. `got` counts the actors that
  // got it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-567
  type Contract = { process: Process, place: Place, begun: int, returned: int, got: int }

  // `waiting` is the number of calls that wait for a `Clone` at the moment.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-567
  pure def everyOtherCallReturns(c: Contract, waiting: int): bool = c.begun == c.returned + waiting

  // fraktor-added: an envelope has one message, which the first actor takes out of it.
  pure def oneActorGetsIt(c: Contract): bool = c.got == (if (c.place == Taken) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-567
  pure def contractHolds(c: Contract, waiting: int): bool = and {
    c.process == Runs,
    everyOtherCallReturns(c, waiting),
    oneActorGetsIt(c),
  }
}

module kept_message_clone_boundary {
  import kept_message_clone_rules.*

  // fraktor-added: a bound on the calls of one walk.
  pure val MAX_CALLS: int = 6

  // fraktor-added: the call that the clone is for.
  type Call = Reads | Takes

  // fraktor-added: `Cloning` is a `Clone` in flight.
  type Phase = Rests | Cloning(Call)

  // fraktor-added: how the last call ended. `Panicked` has the panic of the `Clone`, and no other one.
  type Answer = NotAsked | Got | Nothing | Panicked | Hangs

  // fraktor-added: one record for the contract, the clone in flight and the last answers.
  type State = {
    seen: Contract,
    isKept: bool,
    phase: Phase,
    answer: Answer,
    answerInClone: Answer,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:181-207
  pure val initial: State = {
    seen: { process: Runs, place: InEvent, begun: 0, returned: 0, got: 0 },
    isKept: true,
    phase: Rests,
    answer: NotAsked,
    answerInClone: NotAsked,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-567
  pure def found(s: State): Answer = if (s.seen.place == InEvent) Got else Nothing

  // fraktor-added: only a message that somebody else holds too has to be cloned.
  pure def begins(s: State, call: Call): State = {
    ...s,
    seen: { ...s.seen, begun: s.seen.begun + 1 },
    phase: if (s.isKept and s.seen.place == InEvent) Cloning(call) else Rests,
  }

  // fraktor-added: whoever takes the message first has it. Another actor gets nothing, also when it has cloned.
  pure def takes(c: Contract): Contract =
    if (c.place == InEvent) { ...c, place: Taken, got: c.got + 1 } else c

  // fraktor-added: a call returns what it has found in the event.
  pure def returns(s: State, call: Call): State = {
    val seen = if (call == Takes) takes(s.seen) else s.seen
    {
      ...s,
      seen: { ...seen, returned: seen.returned + 1 },
      phase: Rests,
      // A reader has its clone already, whoever takes the message meanwhile.
      answer: if (call == Reads and s.phase != Rests) Got else found(s),
    }
  }

  // fraktor-added: a call that needs no clone returns at once.
  pure def called(s: State, call: Call): State = {
    val begun = begins(s, call)
    if (begun.phase == Rests) returns(begun, call) else begun
  }

  // fraktor-added: a call from inside the `Clone`, or one that the `Clone` waits for.
  pure def calledInClone(s: State, call: Call): State = {
    val seen = if (call == Takes) takes(s.seen) else s.seen
    {
      ...s,
      seen: { ...seen, begun: seen.begun + 1, returned: seen.returned + 1 },
      answerInClone: found(s),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:181-207
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-567
  action readBox: bool = all {
    state.phase == Rests,
    state.seen.begun < MAX_CALLS,
    state' = called(state, Reads),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:276-293
  action take: bool = all {
    state.phase == Rests,
    state.seen.begun < MAX_CALLS,
    state' = called(state, Takes),
  }

  // fraktor-added: what the three steps in the middle of a `Clone` ask for.
  action duringClone(call: Call): bool = all {
    state.phase != Rests,
    state.seen.begun < MAX_CALLS,
    state' = calledInClone(state, call),
  }

  // A reader may read the message whoever else reads it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-567
  action readInClone: bool = duringClone(Reads)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-567
  action readMeanwhile: bool = duringClone(Reads)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:276-293
  action takeMeanwhile: bool = duringClone(Takes)

  // fraktor-added: the serializer forgets what it has read, which the JVM does not show to anybody.
  action letGo: bool = all {
    state.isKept,
    state' = { ...state, isKept: false },
  }

  // fraktor-added: the end of the callback.
  action cloneReturns: bool = match state.phase {
    | Rests => all { false, state' = state }
    | Cloning(call) => state' = returns(state, call)
  }

  // The panic goes to whoever asked, and the message stays where it is.
  // fraktor-added: nobody copies a message in Pekko, so no copy fails there.
  action clonePanics: bool = all {
    state.phase == Cloning(Reads),
    state' = {
      ...state,
      seen: { ...state.seen, returned: state.seen.returned + 1 },
      phase: Rests,
      answer: Panicked,
    },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    readBox, take, readInClone, readMeanwhile, takeMeanwhile, letGo, cloneReturns, clonePanics,
  }

  // fraktor-added: negative control, the message is still lent out while it is cloned.
  action mutantReadInCloneWaits: bool = all {
    state.phase != Rests,
    state.seen.place == InEvent,
    state' = { ...state, seen: { ...state.seen, begun: state.seen.begun + 1 }, answerInClone: Hangs },
  }

  // fraktor-added: negative control, the closure goes while the panic of the `Clone` unwinds.
  action mutantClonePanicEndsTheProcess: bool = all {
    state.phase == Cloning(Reads),
    state' = { ...state, seen: { ...state.seen, process: Ended }, phase: Rests, answer: Panicked },
  }

  // fraktor-added: negative control, an actor keeps its clone although another actor has the message.
  action mutantTwoActorsGetIt: bool = all {
    state.phase == Cloning(Takes),
    state.seen.place == Taken,
    state' = {
      ...state,
      seen: { ...state.seen, returned: state.seen.returned + 1, got: state.seen.got + 1 },
      phase: Rests,
      answer: Got,
    },
  }

  // fraktor-added: the walks of the first negative control.
  action mutantStepReadInCloneWaits: bool = any { step, mutantReadInCloneWaits }

  // fraktor-added: the walks of the second negative control.
  action mutantStepClonePanicEndsTheProcess: bool = any { step, mutantClonePanicEndsTheProcess }

  // fraktor-added: the walks of the third negative control.
  action mutantStepTwoActorsGetIt: bool = any { step, mutantTwoActorsGetIt }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-567
  val invariant: bool = contractHolds(state.seen, if (state.phase == Rests) 0 else 1)

  // fraktor-added: the `Clone` for a reader of the box reads the event, here and in another thread.
  run readInsideAReadingTest = init
    .then(readBox).then(readInClone).expect(state.answerInClone == Got and invariant)
    .then(readMeanwhile).expect(state.answerInClone == Got and invariant)
    .then(cloneReturns).expect(state.answer == Got and state.seen.place == InEvent and invariant)

  // fraktor-added: the `Clone` for an actor reads the event, and the message leaves the event behind it.
  run readInsideATakingTest = init
    .then(take).then(readInClone).expect(state.answerInClone == Got and invariant)
    .then(cloneReturns).expect(state.answer == Got and state.seen.place == Taken and invariant)
    .then(readBox).expect(state.answer == Nothing and invariant)

  // fraktor-added: the serializer lets go during the `Clone`, and the actor still gets the message once.
  run letGoInsideATakingTest = init
    .then(take).then(letGo).then(cloneReturns).expect(state.answer == Got and state.seen.got == 1 and invariant)
    .then(take).expect(state.answer == Nothing and invariant)

  // fraktor-added: another actor is faster than the one that clones.
  run takenMeanwhileTest = init
    .then(take).then(takeMeanwhile).expect(state.answerInClone == Got and invariant)
    .then(cloneReturns).expect(state.answer == Nothing and state.seen.got == 1 and invariant)

  // fraktor-added: the panic of the `Clone` leaves the message to the next reader.
  run clonePanicsTest = init
    .then(readBox).then(clonePanics).expect(state.answer == Panicked and invariant)
    .then(readBox).then(cloneReturns).expect(state.answer == Got and invariant)

  // fraktor-added: the first negative control breaks the invariant.
  run mutantReadInCloneWaitsTest = init.then(readBox).then(mutantReadInCloneWaits).expect(not(invariant))

  // fraktor-added: the second negative control breaks the invariant.
  run mutantClonePanicEndsTheProcessTest =
    init.then(readBox).then(mutantClonePanicEndsTheProcess).expect(not(invariant))

  // fraktor-added: the third negative control breaks the invariant.
  run mutantTwoActorsGetItTest =
    init.then(take).then(takeMeanwhile).then(mutantTwoActorsGetIt).expect(not(invariant))
}
