// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What becomes of a typed actor when a message that it was sent panics as it is dropped (#3919).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-585, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:130-184, actor-typed/src/main/scala/org/apache/pekko/actor/typed/Behavior.scala:288-326, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:45-67
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/BehaviorSpec.scala:241-266, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:141-201, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:389-397, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:518-532
// Differences: a message has a drop, which can panic, and an actor publishes or fails with that panic.
//
// Pekko only forgets a message (`currentMessage = null`), and the garbage collector fails nobody.
// So a message that no function of the user has taken leaves the actor as it is: the behavior goes
// on, and no supervisor decides. A failure in a function of the user reaches the supervisor.
//
// CAUTION (2026-12-31, #3919): The drop of a Rust value is code of the user that can panic, and
// Pekko has no such code. The kernel drops a message that no function of the user has taken, as
// under `Behaviors::ignore` or after `unhandled`. A panic of that drop is published as an `Error` of
// the actor and fails nobody. A function such as the one of `Behaviors::receive` takes the message
// by value and drops it as it returns. A panic of that drop is a panic of the function, so the actor
// fails and its supervisor decides, where a Pekko actor goes on.
// See docs/pekko-differences/3919-typed-message-drop-panic.yaml.
module typed_message_drop_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/Behavior.scala:297-326
  type Answer = Ignores | Declines | Takes

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:45-67
  type Strategy = Unsupervised | Resumes | Restarts

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:168-184
  type Life = NotStarted | Running | Stopped

  // fraktor-added: one record for the actor, its messages and the log of the system.
  type State = {
    answer: Answer, strategy: Strategy, life: Life, starts: int, handled: int, dropped: int, panicked: int, errors: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the actor that a walk has not started yet.
  pure val initial: State = {
    answer: Ignores, strategy: Unsupervised, life: NotStarted, starts: 0, handled: 0, dropped: 0, panicked: 0, errors: 0,
  }

  // A failure of the behavior: the supervisor resumes or restarts it, or the actor stops.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:173-182
  pure def failed(s: State): State =
    match s.strategy {
      | Unsupervised => { ...s, life: Stopped }
      | Resumes => s
      | Restarts => { ...s, starts: s.starts + 1 }
    }

  // The end of a message that does not panic: forgotten, with the actor as it was.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-578
  pure def forgotten(s: State): State =
    { ...s, dropped: s.dropped + 1, handled: if (s.answer == Takes) s.handled + 1 else s.handled }

  // fraktor-added: the end of a message that panics, which the log of the system shows.
  pure def published(s: State): State =
    { ...forgotten(s), panicked: s.panicked + 1, errors: s.errors + 1 }

  // fraktor-added: only the panic of a message that a function of the user has taken is a failure.
  pure def ended(s: State): State =
    if (s.answer == Takes) failed(published(s)) else published(s)

  // fraktor-added: the walk starts without an actor.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/Behaviors.scala:93-137
  action startWith(answer: Answer, strategy: Strategy): bool = all {
    state.life == NotStarted,
    state' = { ...state, answer: answer, strategy: strategy, life: Running, starts: 1 },
  }

  // fraktor-added: picks the behavior and its supervisor.
  action start: bool = {
    nondet answer = Set(Ignores, Declines, Takes).oneOf()
    nondet strategy = Set(Unsupervised, Resumes, Restarts).oneOf()
    startWith(answer, strategy)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-578
  action tellOrdinary: bool = all {
    state.life == Running,
    state' = forgotten(state),
  }

  // fraktor-added: a message whose drop panics.
  action tellBrittle: bool = all {
    state.life == Running,
    state' = ended(state),
  }

  // fraktor-added: a stopped actor ends the walk.
  action rest: bool = all {
    state.life == Stopped,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { start, tellOrdinary, tellBrittle, rest }

  // fraktor-added: negative control, the defect of #3919: an actor stops for a message that nobody took.
  action mutantUntakenStops: bool = all {
    state.life == Running, state.answer != Takes, state.strategy == Unsupervised,
    state' = failed(published(state)),
  }

  // fraktor-added: negative control, the defect of #3919 below a supervisor.
  action mutantUntakenRestarts: bool = all {
    state.life == Running, state.answer != Takes, state.strategy == Restarts,
    state' = failed(published(state)),
  }

  // fraktor-added: negative control, a panic that nobody hears of.
  action mutantUntakenIsSilent: bool = all {
    state.life == Running, state.answer != Takes,
    state' = { ...published(state), errors: state.errors },
  }

  // fraktor-added: negative control, an actor that keeps a message nobody took.
  action mutantUntakenIsKept: bool = all {
    state.life == Running, state.answer != Takes,
    state' = { ...forgotten(state), dropped: state.dropped },
  }

  // fraktor-added: negative control, a function of the user whose panic is no failure.
  action mutantTakenIsForgiven: bool = all {
    state.life == Running, state.answer == Takes, state.strategy == Unsupervised,
    state' = published(state),
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepUntakenStops: bool = any { step, mutantUntakenStops }

  // fraktor-added: walks that may take the mutant.
  action mutantStepUntakenRestarts: bool = any { step, mutantUntakenRestarts }

  // fraktor-added: walks that may take the mutant.
  action mutantStepUntakenIsSilent: bool = any { step, mutantUntakenIsSilent }

  // fraktor-added: walks that may take the mutant.
  action mutantStepUntakenIsKept: bool = any { step, mutantUntakenIsKept }

  // fraktor-added: walks that may take the mutant.
  action mutantStepTakenIsForgiven: bool = any { step, mutantTakenIsForgiven }

  // The end of a message that no function has taken changes nothing about the actor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-578
  val untakenFailsNobody: bool =
    (state.answer != Takes and state.life != NotStarted) implies (state.life == Running and state.starts == 1)

  // A failure of a function of the user reaches the supervisor, or stops the actor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:173-182
  val takenFailsTheActor: bool =
    state.answer == Takes implies match state.strategy {
      | Unsupervised => state.life == Stopped iff state.panicked > 0
      | Resumes => state.life != Stopped and state.starts <= 1
      | Restarts => state.life == Running implies state.starts == state.panicked + 1
    }

  // fraktor-added: no panic is lost, and none is published twice.
  val everyPanicIsPublished: bool = state.errors == state.panicked

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/Behavior.scala:297-326
  val onlyTakersHandle: bool = state.handled == (if (state.answer == Takes) state.dropped else 0)

  // fraktor-added: conjunction of the observable guarantees.
  val invariant: bool = and { untakenFailsNobody, takenFailsTheActor, everyPanicIsPublished, onlyTakersHandle }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-578
  run typedMessageDropFailsNobodyTest = init
    .then(startWith(Ignores, Unsupervised))
    .then(tellBrittle).expect(state.life == Running and state.errors == 1 and invariant)
    .then(tellOrdinary)
    .expect(state.life == Running and state.dropped == 2 and state.errors == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:168-171
  run declinedMessageFailsNobodyTest = init
    .then(startWith(Declines, Restarts))
    .then(tellBrittle)
    .then(tellOrdinary)
    .expect(state.life == Running and state.starts == 1 and state.dropped == 2 and state.errors == 1 and invariant)

  // fraktor-added: the function of the user drops the message, and the actor stops.
  run takenMessageStopsTheActorTest = init
    .then(startWith(Takes, Unsupervised))
    .then(tellOrdinary)
    .then(tellBrittle)
    .then(rest)
    .expect(state.life == Stopped and state.handled == 2 and state.errors == 1 and invariant)

  // fraktor-added: the function of the user drops the message, and the supervisor restarts the behavior.
  run takenMessageRestartsTheActorTest = init
    .then(startWith(Takes, Restarts))
    .then(tellBrittle)
    .then(tellOrdinary)
    .expect(state.life == Running and state.starts == 2 and state.handled == 2 and invariant)

  // fraktor-added: the function of the user drops the message, and the supervisor resumes the behavior.
  run takenMessageIsResumedTest = init
    .then(startWith(Takes, Resumes))
    .then(tellBrittle)
    .then(tellOrdinary)
    .expect(state.life == Running and state.starts == 1 and state.handled == 2 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run bugUntakenStopsTest = init.then(startWith(Ignores, Unsupervised)).then(mutantUntakenStops)
    .expect(not(untakenFailsNobody))

  // fraktor-added: the negative control breaks the invariant.
  run bugUntakenRestartsTest = init.then(startWith(Ignores, Restarts)).then(mutantUntakenRestarts)
    .expect(not(untakenFailsNobody))

  // fraktor-added: the negative control breaks the invariant.
  run bugUntakenIsSilentTest = init.then(startWith(Declines, Unsupervised)).then(mutantUntakenIsSilent)
    .expect(not(everyPanicIsPublished))

  // fraktor-added: the negative control breaks the invariant.
  run bugTakenIsForgivenTest = init.then(startWith(Takes, Unsupervised)).then(mutantTakenIsForgiven)
    .expect(not(takenFailsTheActor))
}
