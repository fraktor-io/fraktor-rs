// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// An actor whose behavior is used in a way that Pekko refuses while the actor handles a message (#3040).
// The run fails with a value that tells the misuse, and the supervisor decides by the type of that value:
// a supervisor that names it resumes or restarts the actor, and every other one lets the actor stop. A
// resumed actor goes on with the count and the stash that it had before the message.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/Behavior.scala:289-324, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:217-228, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/InterceptorImpl.scala:106-123, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/InterceptorImpl.scala:226-236, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:161-249, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:139-182, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-380
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:840-885, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/TransformMessagesSpec.scala:142-158, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashSpec.scala:565-600
// Differences: none.
//
// Pekko throws an `IllegalArgumentException` for each misuse here, and an `IllegalStateException` for
// `TransformedTwice`. "Names the misuse" stands for a supervisor that names the class of the failure.
//
// Every misuse here happens inside the handling of a message. A failure of the start is the subject of
// `typed_behavior_interceptor_contract.qnt`, and a behavior that fails on a message that an unstash
// hands it the subject of `stash_unstash_failure_contract.qnt`. `Behavior.scala:235-238`, a deferred
// behavior in a searched stack, has no action: `InterceptorImpl.scala:107` starts the stack first.
module typed_behavior_misuse_contract {
  // fraktor-added: bound of the messages that an actor holds and has counted.
  pure val MAX_MESSAGES: int = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/Behavior.scala:258-259
  type Phase = Unspawned | Running | Stopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:45-67
  // What the actor is supervised with. `ResumesOther` names the class of `OtherFailure` alone.
  type Supervisor = Unsupervised | ResumesMisuse | RestartsMisuse | ResumesOther

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/Behavior.scala:299-304
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/InterceptorImpl.scala:230-234
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:234-235
  // The last failure of the actor. `OtherFailure` is one that the handler returns itself.
  type Failure = NoFailure | NotExecutable | DeferredNotStarted | TransformedTwice | UnstashedIntoUnhandled
    | OtherFailure

  // fraktor-added: what a sender, the parent and the stash of the actor show between two messages.
  type State = { phase: Phase, supervisor: Supervisor, handled: int, stashed: int, failure: Failure }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no actor yet.
  pure val initial: State =
    { phase: Unspawned, supervisor: Unsupervised, handled: 0, stashed: 0, failure: NoFailure }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:148-151
  // Whether the class that the supervisor names is the one of `failure`.
  pure def handles(supervisor: Supervisor, failure: Failure): bool = match supervisor {
    | Unsupervised => false
    | ResumesMisuse => not(Set(NoFailure, OtherFailure).contains(failure))
    | RestartsMisuse => not(Set(NoFailure, OtherFailure).contains(failure))
    | ResumesOther => failure == OtherFailure
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:173-182
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-380
  // A resume leaves all as it was, and a restart runs the initial behavior with a new stash.
  pure def failed(s: State, failure: Failure): State =
    if (not(handles(s.supervisor, failure))) { ...s, phase: Stopped, stashed: 0, failure: failure }
    else if (s.supervisor == RestartsMisuse) { ...s, handled: 0, stashed: 0, failure: failure }
    else { ...s, failure: failure }

  // fraktor-added: starts each walk without an actor.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:840-843
  action spawnUnsupervised: bool = all {
    state.phase == Unspawned,
    state' = { ...state, phase: Running, supervisor: Unsupervised },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:840-843
  action spawnResumesMisuse: bool = all {
    state.phase == Unspawned,
    state' = { ...state, phase: Running, supervisor: ResumesMisuse },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:855-860
  action spawnRestartsMisuse: bool = all {
    state.phase == Unspawned,
    state' = { ...state, phase: Running, supervisor: RestartsMisuse },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:855-860
  action spawnResumesOther: bool = all {
    state.phase == Unspawned,
    state' = { ...state, phase: Running, supervisor: ResumesOther },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:844-846
  action count: bool = all {
    state.phase == Running,
    state.handled + state.stashed < MAX_MESSAGES,
    state' = { ...state, handled: state.handled + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashSpec.scala:570-577
  action stash: bool = all {
    state.phase == Running,
    state.handled + state.stashed < MAX_MESSAGES,
    state' = { ...state, stashed: state.stashed + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:161-229
  // The behavior that takes the stashed messages counts each of them.
  action unstash: bool = all {
    state.phase == Running,
    state' = { ...state, handled: state.handled + state.stashed, stashed: 0 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:217-222
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/Behavior.scala:299-300
  action delegateToSame: bool = all {
    state.phase == Running,
    state' = failed(state, NotExecutable),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:217-222
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/Behavior.scala:301-302
  action delegateToUnhandled: bool = all {
    state.phase == Running,
    state' = failed(state, NotExecutable),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/Behavior.scala:274-275
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/Behavior.scala:303-304
  // The handler interprets a behavior that it has not started.
  action interpretDeferred: bool = all {
    state.phase == Running,
    state' = failed(state, DeferredNotStarted),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/Behavior.scala:317-322
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/InterceptorImpl.scala:226-236
  // The next behavior has two different transformations. Its start is part of the handling of the message.
  action becomeTransformedTwice: bool = all {
    state.phase == Running,
    state' = failed(state, TransformedTwice),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:167-169
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:232-235
  // It fails before it takes a message. An empty stash gives `unhandled` back, which is no failure.
  action unstashIntoUnhandled: bool = all {
    state.phase == Running,
    state' = if (state.stashed == 0) state else failed(state, UnstashedIntoUnhandled),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:881-884
  action failOtherwise: bool = all {
    state.phase == Running,
    state' = failed(state, OtherFailure),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:881-884
  // A message to the actor that has stopped changes nothing.
  action tellStopped: bool = all { state.phase == Stopped, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    spawnUnsupervised, spawnResumesMisuse, spawnRestartsMisuse, spawnResumesOther, count, stash, unstash,
    delegateToSame, delegateToUnhandled, interpretDeferred, becomeTransformedTwice, unstashIntoUnhandled,
    failOtherwise, tellStopped,
  }

  // fraktor-added: negative control, a misuse ends the actor although its supervisor names it.
  action mutantMisuseStops: bool = all {
    state.phase == Running,
    state.supervisor == ResumesMisuse,
    state' = { ...state, phase: Stopped, failure: NotExecutable },
  }

  // fraktor-added: negative control, a supervisor that names another class resumes after a misuse.
  action mutantOtherClassResumes: bool = all {
    state.phase == Running,
    state.supervisor == ResumesOther,
    state.stashed == 0,
    state' = { ...state, failure: NotExecutable },
  }

  // fraktor-added: negative control, a resume forgets what the actor counted.
  action mutantResumeForgets: bool = all {
    state.phase == Running,
    state.supervisor == ResumesMisuse,
    state.handled > 0,
    state' = { ...state, handled: 0, failure: DeferredNotStarted },
  }

  // fraktor-added: negative control, a restart keeps what the actor counted.
  action mutantRestartKeeps: bool = all {
    state.phase == Running,
    state.supervisor == RestartsMisuse,
    state.handled > 0,
    state' = { ...state, stashed: 0, failure: DeferredNotStarted },
  }

  // fraktor-added: negative control, the refused unstash empties the stash.
  action mutantUnstashDrops: bool = all {
    state.phase == Running,
    state.supervisor == ResumesMisuse,
    state.stashed > 0,
    state' = { ...state, stashed: 0, failure: UnstashedIntoUnhandled },
  }

  // fraktor-added: negative control, the conflict of two transformations is told as another misuse.
  action mutantConflictMistold: bool = all {
    state.phase == Running,
    state.supervisor == ResumesMisuse,
    state' = { ...state, failure: NotExecutable },
  }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantMisuseStopsStep: bool = any { step, mutantMisuseStops }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantOtherClassResumesStep: bool = any { step, mutantOtherClassResumes }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantResumeForgetsStep: bool = any { step, mutantResumeForgets }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantRestartKeepsStep: bool = any { step, mutantRestartKeeps }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantUnstashDropsStep: bool = any { step, mutantUnstashDrops }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantConflictMistoldStep: bool = any { step, mutantConflictMistold }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:148-151
  // The actor ends by a failure that its supervisor does not name, and by nothing else.
  val stopsOnlyUnnamed: bool = and {
    state.phase == Stopped implies
      (state.failure != NoFailure and not(handles(state.supervisor, state.failure))),
    state.phase == Running implies
      (state.failure == NoFailure or handles(state.supervisor, state.failure)),
  }

  // fraktor-added: conjunction of the observable guarantees.
  val invariant: bool = and {
    stopsOnlyUnnamed,
    state.phase == Unspawned implies state == initial,
    state.phase == Stopped implies state.stashed == 0,
    0 <= state.handled,
    0 <= state.stashed,
    state.handled + state.stashed <= MAX_MESSAGES,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:840-853
  run resumeGoesOnAfterEveryMisuseTest = init.then(spawnResumesMisuse).then(count).then(stash)
    .then(delegateToSame).expect(state.failure == NotExecutable and state.phase == Running)
    .then(delegateToUnhandled).expect(state.failure == NotExecutable)
    .then(interpretDeferred).expect(state.failure == DeferredNotStarted)
    .then(becomeTransformedTwice).expect(state.failure == TransformedTwice)
    .then(unstashIntoUnhandled).expect(state.failure == UnstashedIntoUnhandled and state.stashed == 1)
    .then(unstash).expect(state.handled == 2 and state.stashed == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:873-879
  run restartStartsAnewTest = init.then(spawnRestartsMisuse).then(count).then(stash)
    .then(unstashIntoUnhandled)
    .expect(state.phase == Running and state.handled == 0 and state.stashed == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:881-884
  run otherClassDoesNotNameTheMisuseTest = init.then(spawnResumesOther)
    .then(failOtherwise).expect(state.phase == Running)
    .then(becomeTransformedTwice).expect(state.phase == Stopped)
    .then(tellStopped).expect(state.phase == Stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:881-884
  run misuseClassDoesNotNameOthersTest = init.then(spawnResumesMisuse)
    .then(failOtherwise).expect(state.phase == Stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:167-169
  run emptyStashHasNoMisuseTest = init.then(spawnUnsupervised)
    .then(unstashIntoUnhandled).expect(state.phase == Running and state.failure == NoFailure)
    .then(stash).then(unstashIntoUnhandled).expect(state.phase == Stopped and invariant)

  // fraktor-added: the invariant refuses an actor that ends by a misuse that its supervisor names.
  run mutantMisuseStopsTest = init.then(spawnResumesMisuse).then(mutantMisuseStops).expect(not(invariant))

  // fraktor-added: the invariant refuses an actor that goes on after a misuse that its supervisor does not name.
  run mutantOtherClassResumesTest = init.then(spawnResumesOther).then(mutantOtherClassResumes)
    .expect(not(invariant))
}
