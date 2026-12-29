// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How the failure of a second registration of a typed watcher renders the
// registered and the requested termination message (#1574, #2604).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorContextAdapter.scala:118-121
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala:336-371
// Differences: none.
//
// `checkWatchingSame` throws an `IllegalStateException` that says "termination
// message was not overwritten from [$previous] to [$newMessage]". Each side is
// the `toString` of an `Option`: `None` for a plain watch, and `Some(message)`
// for a `watchWith`. A class without a `toString` of its own is named there.
//
// - `Values` is a watcher whose messages have `equals` and no `toString`.
// - `PrintedValues` is one whose messages have both.
// - `Objects` is one whose messages have neither, so that each request brings
//   another object. Two of them are different messages.
// - `SharedObjects` is one whose messages have neither, and that keeps two
//   objects to register them again. Each of them is the same message as itself.
//
// No side names the envelope in which the typed adapter hands the kernel the
// message. The envelope lends its message out while its text is made and gets
// it back also after a panic; the unit tests in erased_watch_message_test.rs
// cover that, and the one of an empty envelope. The registrations themselves
// are in watch_with_registration_contract.qnt.
module watch_with_failure_text_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132
  type Messages = Values | PrintedValues | Objects | SharedObjects

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala:310-334
  type Request = Plain | First | Second

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala:310-334
  type Watcher = NotStarted | Idle | Watching(Request) | Failed(Request)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:128-131
  type Side = NoText | NoneText | TypeName | FirstValue | SecondValue | Envelope

  // fraktor-added: one record for what the log of the system shows.
  type State = { messages: Messages, watcher: Watcher, fromText: Side, toText: Side }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the watcher that a walk has not started yet.
  pure val initial: State = { messages: Values, watcher: NotStarted, fromText: NoText, toText: NoText }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:128-131
  pure def label(messages: Messages, request: Request): Side =
    match request {
      | Plain => NoneText
      | First => if (messages == PrintedValues) FirstValue else TypeName
      | Second => if (messages == PrintedValues) SecondValue else TypeName
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132
  pure def isSame(messages: Messages, registered: Request, request: Request): bool =
    registered == request and (messages != Objects or request == Plain)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-66
  pure def requested(s: State, request: Request, same: bool, fromText: Side, toText: Side): State =
    match s.watcher {
      | Idle => { ...s, watcher: Watching(request) }
      | Watching(registered) =>
          if (same) s else { ...s, watcher: Failed(registered), fromText: fromText, toText: toText }
      | _ => s
    }

  // fraktor-added: the registered request, and the new one while there is none.
  pure def registeredOr(s: State, request: Request): Request =
    match s.watcher {
      | Watching(registered) => registered
      | _ => request
    }

  // fraktor-added: whether the watcher takes requests.
  pure def isRunning(s: State): bool =
    match s.watcher {
      | NotStarted => false
      | Failed(_) => false
      | _ => true
    }

  // fraktor-added: the walk starts without a watcher.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala:310-334
  action startWith(messages: Messages): bool = all {
    state.watcher == NotStarted,
    state' = { ...state, messages: messages, watcher: Idle },
  }

  // fraktor-added: picks the messages of the watcher.
  action start: bool = {
    nondet messages = Set(Values, PrintedValues, Objects, SharedObjects).oneOf()
    startWith(messages)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorContextAdapter.scala:118-121
  action requestOf(request: Request): bool = all {
    isRunning(state),
    val registered = registeredOr(state, request)
    state' = requested(
      state,
      request,
      isSame(state.messages, registered, request),
      label(state.messages, registered),
      label(state.messages, request)
    ),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorContextAdapter.scala:118-121
  action watchWith: bool = {
    nondet request = Set(Plain, First, Second).oneOf()
    requestOf(request)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { start, watchWith }

  // fraktor-added: negative control, the text from before #1574, which names the envelope of a message.
  action mutantRendersEnvelope: bool = {
    nondet request = Set(Plain, First, Second).oneOf()
    all {
      isRunning(state),
      val registered = registeredOr(state, request)
      state' = requested(
        state,
        request,
        isSame(state.messages, registered, request),
        if (registered == Plain) NoneText else Envelope,
        if (request == Plain) NoneText else Envelope
      ),
    }
  }

  // fraktor-added: negative control, a watcher that takes another object for the registered one (#2604).
  action mutantTakesAnotherObjectForTheSame: bool = {
    nondet request = Set(First, Second).oneOf()
    all {
      isRunning(state),
      state.messages == Objects,
      val registered = registeredOr(state, request)
      state' = requested(
        state,
        request,
        registered != Plain,
        label(state.messages, registered),
        label(state.messages, request)
      ),
    }
  }

  // fraktor-added: negative control, a watcher that refuses the registered object itself (#2604).
  action mutantRefusesTheSameObject: bool = {
    nondet request = Set(First, Second).oneOf()
    all {
      isRunning(state),
      state.messages == SharedObjects,
      val registered = registeredOr(state, request)
      state' = requested(state, request, false, label(state.messages, registered), label(state.messages, request)),
    }
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepRendersEnvelope: bool = any { step, mutantRendersEnvelope }

  // fraktor-added: walks that may take the mutant.
  action mutantStepTakesAnotherObjectForTheSame: bool = any { step, mutantTakesAnotherObjectForTheSame }

  // fraktor-added: walks that may take the mutant.
  action mutantStepRefusesTheSameObject: bool = any { step, mutantRefusesTheSameObject }

  // No side of a failure names the envelope.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:128-131
  val noEnvelope: bool = state.fromText != Envelope and state.toText != Envelope

  // The registered side renders the registration that the failure kept.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:127-131
  val fromIsRegistered: bool =
    match state.watcher {
      | Failed(registered) => state.fromText == label(state.messages, registered)
      | _ => state.fromText == NoText and state.toText == NoText
    }

  // A failure shows two texts, unless the texts are names of a type.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-131
  val failsOnAnotherMessage: bool =
    match state.watcher {
      | Failed(_) => state.fromText != state.toText or state.fromText == TypeName
      | _ => true
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132
  val invariant: bool = and { noEnvelope, fromIsRegistered, failsOnAnotherMessage }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala:349-360
  run differentMessageTest = init
    .then(startWith(Values))
    .then(requestOf(First))
    .then(requestOf(Second))
    .expect(state.watcher == Failed(First) and state.fromText == TypeName and state.toText == TypeName and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala:336-347
  run plainAfterMessageTest = init
    .then(startWith(Values))
    .then(requestOf(First))
    .then(requestOf(Plain))
    .expect(state.watcher == Failed(First) and state.fromText == TypeName and state.toText == NoneText and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala:361-371
  run messageAfterPlainTest = init
    .then(startWith(Values))
    .then(requestOf(Plain))
    .then(requestOf(First))
    .expect(state.watcher == Failed(Plain) and state.fromText == NoneText and state.toText == TypeName and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala:241-250
  run printedValuesTest = init
    .then(startWith(PrintedValues))
    .then(requestOf(First))
    .then(requestOf(First)).expect(state.watcher == Watching(First) and invariant)
    .then(requestOf(Second))
    .expect(state.watcher == Failed(First) and state.fromText == FirstValue and state.toText == SecondValue and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132
  run anotherObjectTest = init
    .then(startWith(Objects))
    .then(requestOf(First))
    .then(requestOf(First))
    .expect(state.watcher == Failed(First) and state.fromText == TypeName and state.toText == TypeName and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132
  run sameObjectTest = init
    .then(startWith(SharedObjects))
    .then(requestOf(First))
    .then(requestOf(First)).expect(state.watcher == Watching(First) and invariant)
    .then(requestOf(Second))
    .expect(state.watcher == Failed(First) and state.fromText == TypeName and state.toText == TypeName and invariant)

  // fraktor-added: the negative control of #1574 breaks the invariant.
  run bugRendersEnvelopeTest = init
    .then(startWith(Values))
    .then(requestOf(First))
    .then(state' = requested(state, Second, false, Envelope, Envelope))
    .expect(not(noEnvelope) and not(invariant))
}
