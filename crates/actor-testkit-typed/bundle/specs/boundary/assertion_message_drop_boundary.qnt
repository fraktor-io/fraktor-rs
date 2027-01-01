// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a call of a test kit that fails and the drops of the values that it holds (#4003).
//
// A test sends messages to an inbox, a probe or a behavior, and one call of the test kit fails. The
// call holds what it took, and what the test gave it: a message, an expected one, an answer, or the
// input of an adapter. It also holds the function that looks at the messages, with what the function owns, and
// the error that an actor returns. Pekko throws an error and leaves these values to the garbage collector. Rust
// drops them while the failure unwinds, and the drop of a value may panic. Every one of this model
// does. One such panic ends the process of the test binary, and the other tests never run.
//
// So each call drops what it holds by itself and keeps the panics inside. The test fails with the
// message of the call. What the call did not take goes with its owner, while the same failure unwinds.
//
// One call gives the values no reason to go: `child_test_kit` of a child whose behavior is under
// `transform_messages`. The child has recorded values of the inner type. Pekko compares the reference
// and returns the test kit, so the call must not fail, and the values stay with their owner (#4062).
//
// `test_kit_queue_drop_boundary.qnt` is about the owners of waiting values, and when they end. This
// model is about one call each, and has one broken model for each call.
//
// `expect_effect` and `expect_effect_matching` hold an effect, and are no calls of this model (#3993).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:45-51, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:88-114, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:172-183, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:219-225, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:265-275, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:277-282, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:300-332, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:828-836, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:205-209, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:175-189, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:268-279, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/BehaviorTestKitImpl.scala:219-230, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:138-209, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:316-333, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/Effect.scala:55-92, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/Effect.scala:220, testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:105-117
// spec: actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:137-157, actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKitSpec.scala:422
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module assertion_message_drop_rules {
  // fraktor-added: what the test binary sees of one test. `made` counts the values of the test, `held`
  // those that the call or its owner still has, and `dropped` those that were dropped. `mayFail` tells
  // whether Pekko lets the call of the test fail.
  type Contract = {
    isOver: bool,
    mayFail: bool,
    made: int,
    held: int,
    dropped: int,
    failures: int,
    shown: int,
    testsGoOn: bool,
  }

  // fraktor-added: every value is held, or was dropped once.
  pure def noValueGoesTwice(c: Contract): bool = c.made == c.held + c.dropped

  // fraktor-added: a test that is over has left no value behind.
  pure def noValueStays(c: Contract): bool = c.isOver implies c.held == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:149-157
  // fraktor-added: the test fails with the message of its call, and no panic of a value takes its place.
  pure def everyFailureIsShown(c: Contract): bool = c.shown == c.failures

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:205-209
  // fraktor-added: a call that Pekko answers does not fail.
  pure def noAnswerIsRefused(c: Contract): bool = c.failures > 0 implies c.mayFail

  // fraktor-added: the other tests of the binary run.
  pure def binaryGoesOn(c: Contract): bool = c.testsGoOn

  // fraktor-added: all five rules together.
  pure def contractHolds(c: Contract): bool = and {
    noValueGoesTwice(c),
    noValueStays(c),
    everyFailureIsShown(c),
    noAnswerIsRefused(c),
    binaryGoesOn(c),
  }
}

module assertion_message_drop_boundary {
  import assertion_message_drop_rules.*

  // fraktor-added: the most values that wait. With two, one may stay behind the call.
  pure val MAX_WAITING: int = 2

  // fraktor-added: the calls that take every value that waits. An inbox for a reply goes with its replies.
  pure val TAKES_ALL: Set[Call] = Set(ReplyIsOther, ReplyIsUnexpected, FisherFails, FisherMatchesNothing,
    FishingTimesOut, ProbeReceivesTooFew, ClassicProbeReceivesTooFew)

  // fraktor-added: the calls that take the oldest value, if there is one.
  pure val TAKES_ONE: Set[Call] = Set(InboxFindsOther, ProbeFindsOther, ProbeFindsMessage, AdapterRefusesOther)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:205-209
  // fraktor-added: the calls that take no value and return. Their values stay with the child.
  pure val RETURNS: Set[Call] = Set(ChildKeepsOtherType, ChildKeepsOtherTimeout, ChildKeepsOtherTimer,
    ChildKeepsOtherUnhandled)

  // fraktor-added: the calls that are about a value that waits.
  pure val NEEDS_ONE: Set[Call] =
    Set(ReplyIsUnexpected, ProbeFindsMessage, FisherFails, FisherMatchesNothing, AdapterRefusesOther).union(RETURNS)

  // fraktor-added: the calls that the test gives a value, or that make one: the expected message, an answer, the
  // input or the output of a mapping, the message for an actor, the value that a fisher owns, or the error that
  // an actor returns.
  pure val BRINGS_ONE: Set[Call] = Set(InboxFindsOther, ReplyIsOther, ProbeFindsOther, FisherFails,
    FisherMatchesNothing, AskIsOver, AnswerHasOtherType, AnswerMapsToOtherType, InputHasOtherType, InputMapsToOtherType,
    SpawnedAdapterRefusesOther, ActorHasStopped, ActorIsBusy, SystemIsGone, ActorFails)

  // fraktor-added: every call of the model.
  pure val CALLS: Set[Call] = TAKES_ALL.union(TAKES_ONE).union(BRINGS_ONE).union(RETURNS)

  // fraktor-added: a call that fails while it holds values, or that must return although values wait.
  // - `InboxFindsOther`: `TestInbox::expect_message`, `ReplyIsOther` and `ReplyIsUnexpected`:
  //   `ReplyInbox::expect_reply` and `expect_no_reply`.
  // - `ProbeFindsOther`, `ProbeFindsMessage`, `FisherFails`, `FishingTimesOut`, `ProbeReceivesTooFew`:
  //   `expect_message`, `expect_no_message`, `fish_for_message` and `receive_messages` of a typed probe.
  // - `FisherMatchesNothing`: `fish_for_message_pf` of a typed probe, whose fisher has no outcome for the last
  //   message. The fishers of `FisherFails` and of this call own a value.
  // - `ClassicProbeReceivesTooFew`: `receive_n` of a Classic probe.
  // - `AskIsOver`, `AnswerHasOtherType`, `AnswerMapsToOtherType`: `respond_with` and `adapt_response` of an
  //   ask that a behavior has started.
  // - `InputHasOtherType`, `InputMapsToOtherType`: `adapt` of a message adapter.
  // - `AdapterRefusesOther`: `run_one` of a kit whose inbox has messages from the reference of a message
  //   adapter. The behavior has registered no adapter for their type.
  // - `SpawnedAdapterRefusesOther`: `tell` of the reference of a spawned message adapter, whose function takes
  //   another type.
  // - `ChildKeepsOtherType`, `ChildKeepsOtherTimeout`, `ChildKeepsOtherTimer`, `ChildKeepsOtherUnhandled`:
  //   `child_test_kit` of a child whose inner behavior has given messages of another type to `watch_with`,
  //   to `set_receive_timeout` and to timers, or has left them unhandled.
  // - `ActorHasStopped`, `ActorIsBusy`, `SystemIsGone`: `TestActorRef::receive`.
  // - `ActorFails`: `TestActorRef::receive` of an actor that returns an error, which owns a value.
  type Call =
    | InboxFindsOther
    | ReplyIsOther
    | ReplyIsUnexpected
    | ProbeFindsOther
    | ProbeFindsMessage
    | FisherFails
    | FisherMatchesNothing
    | FishingTimesOut
    | ProbeReceivesTooFew
    | ClassicProbeReceivesTooFew
    | AskIsOver
    | AnswerHasOtherType
    | AnswerMapsToOtherType
    | InputHasOtherType
    | InputMapsToOtherType
    | AdapterRefusesOther
    | SpawnedAdapterRefusesOther
    | ChildKeepsOtherType
    | ChildKeepsOtherTimeout
    | ChildKeepsOtherTimer
    | ChildKeepsOtherUnhandled
    | ActorHasStopped
    | ActorIsBusy
    | SystemIsGone
    | ActorFails

  // fraktor-added: how far the test is. `Holding` is the time between the taking and the end of the call,
  // `Unwinding` the time between a failure and the end of the test, and `Returned` the same time after a
  // call that has returned.
  type Progress = Idle | Waiting | Holding | Unwinding | Returned | Over

  // fraktor-added: one test, and what the test binary has seen of it. `waiting` counts the values that the
  // owner has, and `inHand` those of the call.
  type State = {
    progress: Progress,
    call: Call,
    made: int,
    waiting: int,
    inHand: int,
    dropped: int,
    failures: int,
    shown: int,
    testsGoOn: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no test has begun.
  pure val initial: State = {
    progress: Idle,
    call: InboxFindsOther,
    made: 0,
    waiting: 0,
    inHand: 0,
    dropped: 0,
    failures: 0,
    shown: 0,
    testsGoOn: true,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    isOver: s.progress == Over,
    mayFail: not(s.call.in(RETURNS)),
    made: s.made,
    held: s.waiting + s.inHand,
    dropped: s.dropped,
    failures: s.failures,
    shown: s.shown,
    testsGoOn: s.testsGoOn,
  }

  // fraktor-added: whether `call` can fail while `waiting` values wait.
  pure def canWait(call: Call, waiting: int): bool = and {
    waiting > 0 implies call.in(TAKES_ALL.union(TAKES_ONE).union(RETURNS)),
    call.in(NEEDS_ONE) implies waiting > 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:45-51
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:88-114
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:200-208
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:828-836
  // fraktor-added: what the call takes out of the queue is in its hand, beside what the test gave it.
  pure def taken(s: State): State = {
    val count = if (s.call.in(TAKES_ALL)) s.waiting else if (s.call.in(TAKES_ONE) and s.waiting > 0) 1 else 0
    val brought = if (s.call.in(BRINGS_ONE)) 1 else 0
    { ...s, progress: Holding, made: s.made + brought, waiting: s.waiting - count, inHand: count + brought }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:149-157
  // fraktor-added: the call fails with its own message, and each value in its hand goes by itself.
  pure def failed(s: State): State = {
    ...s,
    progress: Unwinding,
    dropped: s.dropped + s.inHand,
    inHand: 0,
    failures: s.failures + 1,
    shown: s.shown + 1,
  }

  // fraktor-added: no test yet.
  action init: bool = state' = initial

  // fraktor-added: the next test begins. It will make one of `calls`, and some values wait for it.
  action beginWith(calls: Set[Call]): bool = {
    nondet call = calls.oneOf()
    nondet waiting = 0.to(MAX_WAITING).filter(n => canWait(call, n)).oneOf()
    all {
      state.progress.in(Set(Idle, Over)),
      state' = {
        ...initial,
        progress: Waiting,
        call: call,
        made: waiting,
        waiting: waiting,
        testsGoOn: state.testsGoOn,
      },
    }
  }

  // fraktor-added: the next test may make any call.
  action begin: bool = beginWith(CALLS)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:200-208
  // fraktor-added: the call takes what it checks.
  action take: bool = all {
    state.progress == Waiting,
    state' = taken(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:172-183
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/Effect.scala:81-91
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:112-117
  // fraktor-added: the check fails.
  action refuse: bool = all {
    state.progress == Holding,
    not(state.call.in(RETURNS)),
    state' = failed(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:205-209
  // fraktor-added: the call returns, and has dropped nothing.
  action answer: bool = all {
    state.progress == Holding,
    state.call.in(RETURNS),
    state' = { ...state, progress: Returned },
  }

  // fraktor-added: the test ends, by its failure or after the call has returned. The owner goes, with the
  // values that the call did not take.
  action leave: bool = all {
    state.progress.in(Set(Unwinding, Returned)),
    state' = { ...state, progress: Over, dropped: state.dropped + state.waiting, waiting: 0 },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { begin, take, refuse, answer, leave }

  // fraktor-added: the defect of #4003. The call fails, the panic of a value in its hand meets the unwind, and
  // the process ends.
  action abortIn(call: Call): bool = all {
    state.progress == Holding,
    state.call == call,
    state.inHand > 0,
    state' = { ...failed(state), testsGoOn: false },
  }

  // fraktor-added: the defect of #4062. The call refuses a child that Pekko gives out, and the values of the
  // child go as it fails.
  action refuseIn(call: Call): bool = all {
    state.progress == Holding,
    state.call == call,
    state' = failed({ ...state, inHand: state.waiting, waiting: 0 }),
  }

  // fraktor-added: negative control, a call whose panicking value takes the place of its message.
  action mutantMessageIsHidden: bool = all {
    state.progress == Holding,
    state.inHand > 0,
    state' = { ...failed(state), shown: state.shown },
  }

  // fraktor-added: negative control, a call that leaves the values behind the first panic.
  action mutantRestIsLeaked: bool = all {
    state.progress == Holding,
    state.inHand > 1,
    state' = { ...failed(state), dropped: state.dropped + 1 },
  }

  // fraktor-added: negative control, an owner that goes without the values that the call did not take.
  action mutantOwnerKeepsValues: bool = all {
    state.progress == Unwinding,
    state.waiting > 0,
    state' = { ...state, progress: Over },
  }

  // fraktor-added: negative control, `TestInbox::expect_message` drops both messages as its failure unwinds.
  action mutantInboxFindsOther: bool = abortIn(InboxFindsOther)

  // fraktor-added: negative control, `ReplyInbox::expect_reply` drops both replies as its failure unwinds.
  action mutantReplyIsOther: bool = abortIn(ReplyIsOther)

  // fraktor-added: negative control, `ReplyInbox::expect_no_reply` drops the reply as its failure unwinds.
  action mutantReplyIsUnexpected: bool = abortIn(ReplyIsUnexpected)

  // fraktor-added: negative control, `TestProbe::expect_message` drops both messages as its failure unwinds.
  action mutantProbeFindsOther: bool = abortIn(ProbeFindsOther)

  // fraktor-added: negative control, `TestProbe::expect_no_message` drops the message as its failure unwinds.
  action mutantProbeFindsMessage: bool = abortIn(ProbeFindsMessage)

  // fraktor-added: negative control, `TestProbe::fish_for_message` drops its catch as the fisher fails.
  action mutantFisherFails: bool = abortIn(FisherFails)

  // fraktor-added: negative control, `TestProbe::fish_for_message_pf` drops the fisher, and the value that it
  // owns, as no outcome matches.
  action mutantFisherMatchesNothing: bool = abortIn(FisherMatchesNothing)

  // fraktor-added: negative control, `TestProbe::fish_for_message` drops its catch as the time is up.
  action mutantFishingTimesOut: bool = abortIn(FishingTimesOut)

  // fraktor-added: negative control, `TestProbe::receive_messages` drops what it has as the time is up.
  action mutantProbeReceivesTooFew: bool = abortIn(ProbeReceivesTooFew)

  // fraktor-added: negative control, the Classic `TestProbe::receive_n` drops what it has as the time is up.
  action mutantClassicProbeReceivesTooFew: bool = abortIn(ClassicProbeReceivesTooFew)

  // fraktor-added: negative control, `AskInitiated::respond_with` drops the second answer as it refuses it.
  action mutantAskIsOver: bool = abortIn(AskIsOver)

  // fraktor-added: negative control, `AskInitiated::adapt_response` drops an answer of another type.
  action mutantAnswerHasOtherType: bool = abortIn(AnswerHasOtherType)

  // fraktor-added: negative control, `AskInitiated::adapt_response` drops a message of another type.
  action mutantAnswerMapsToOtherType: bool = abortIn(AnswerMapsToOtherType)

  // fraktor-added: negative control, `MessageAdapter::adapt` drops an input of another type.
  action mutantInputHasOtherType: bool = abortIn(InputHasOtherType)

  // fraktor-added: negative control, `MessageAdapter::adapt` drops an output of another type.
  action mutantInputMapsToOtherType: bool = abortIn(InputMapsToOtherType)

  // fraktor-added: negative control, `run_one` drops the message that no adapter takes as its failure unwinds.
  action mutantAdapterRefusesOther: bool = abortIn(AdapterRefusesOther)

  // fraktor-added: negative control, a spawned adapter drops the message that its function does not take.
  action mutantSpawnedAdapterRefusesOther: bool = abortIn(SpawnedAdapterRefusesOther)

  // fraktor-added: negative control, `child_test_kit` refuses a message of `watch_with` of another type.
  action mutantChildKeepsOtherType: bool = refuseIn(ChildKeepsOtherType)

  // fraktor-added: negative control, `child_test_kit` refuses a message of a receive timeout of another type.
  action mutantChildKeepsOtherTimeout: bool = refuseIn(ChildKeepsOtherTimeout)

  // fraktor-added: negative control, `child_test_kit` refuses a message of a timer of another type.
  action mutantChildKeepsOtherTimer: bool = refuseIn(ChildKeepsOtherTimer)

  // fraktor-added: negative control, `child_test_kit` refuses an unhandled message of another type.
  action mutantChildKeepsOtherUnhandled: bool = refuseIn(ChildKeepsOtherUnhandled)

  // fraktor-added: negative control, `TestActorRef::receive` drops the message for a stopped actor.
  action mutantActorHasStopped: bool = abortIn(ActorHasStopped)

  // fraktor-added: negative control, `TestActorRef::receive` drops the message for an actor that runs.
  action mutantActorIsBusy: bool = abortIn(ActorIsBusy)

  // fraktor-added: negative control, `TestActorRef::receive` drops the message for an actor whose system is gone.
  action mutantSystemIsGone: bool = abortIn(SystemIsGone)

  // fraktor-added: negative control, `TestActorRef::receive` drops the error of the actor as it fails with the text.
  action mutantActorFails: bool = abortIn(ActorFails)

  // fraktor-added: walks whose tests all make `call`, so that few of them are enough to see it fail.
  action stepWith(call: Call): bool = any { beginWith(Set(call)), take, refuse, answer, leave }

  // fraktor-added: walks that may take the mutant.
  action mutantStepMessageIsHidden: bool = any { step, mutantMessageIsHidden }

  // fraktor-added: walks that may take the mutant.
  action mutantStepRestIsLeaked: bool = any { step, mutantRestIsLeaked }

  // fraktor-added: walks that may take the mutant. Their calls take one value, so that another one may stay.
  action mutantStepOwnerKeepsValues: bool =
    any { beginWith(TAKES_ONE), take, refuse, leave, mutantOwnerKeepsValues }

  // fraktor-added: walks that may take the mutant.
  action mutantStepInboxFindsOther: bool = any { stepWith(InboxFindsOther), mutantInboxFindsOther }

  // fraktor-added: walks that may take the mutant.
  action mutantStepReplyIsOther: bool = any { stepWith(ReplyIsOther), mutantReplyIsOther }

  // fraktor-added: walks that may take the mutant.
  action mutantStepReplyIsUnexpected: bool = any { stepWith(ReplyIsUnexpected), mutantReplyIsUnexpected }

  // fraktor-added: walks that may take the mutant.
  action mutantStepProbeFindsOther: bool = any { stepWith(ProbeFindsOther), mutantProbeFindsOther }

  // fraktor-added: walks that may take the mutant.
  action mutantStepProbeFindsMessage: bool = any { stepWith(ProbeFindsMessage), mutantProbeFindsMessage }

  // fraktor-added: walks that may take the mutant.
  action mutantStepFisherFails: bool = any { stepWith(FisherFails), mutantFisherFails }

  // fraktor-added: walks that may take the mutant.
  action mutantStepFisherMatchesNothing: bool =
    any { stepWith(FisherMatchesNothing), mutantFisherMatchesNothing }

  // fraktor-added: walks that may take the mutant.
  action mutantStepFishingTimesOut: bool = any { stepWith(FishingTimesOut), mutantFishingTimesOut }

  // fraktor-added: walks that may take the mutant.
  action mutantStepProbeReceivesTooFew: bool = any { stepWith(ProbeReceivesTooFew), mutantProbeReceivesTooFew }

  // fraktor-added: walks that may take the mutant.
  action mutantStepClassicProbeReceivesTooFew: bool =
    any { stepWith(ClassicProbeReceivesTooFew), mutantClassicProbeReceivesTooFew }

  // fraktor-added: walks that may take the mutant.
  action mutantStepAskIsOver: bool = any { stepWith(AskIsOver), mutantAskIsOver }

  // fraktor-added: walks that may take the mutant.
  action mutantStepAnswerHasOtherType: bool = any { stepWith(AnswerHasOtherType), mutantAnswerHasOtherType }

  // fraktor-added: walks that may take the mutant.
  action mutantStepAnswerMapsToOtherType: bool =
    any { stepWith(AnswerMapsToOtherType), mutantAnswerMapsToOtherType }

  // fraktor-added: walks that may take the mutant.
  action mutantStepInputHasOtherType: bool = any { stepWith(InputHasOtherType), mutantInputHasOtherType }

  // fraktor-added: walks that may take the mutant.
  action mutantStepInputMapsToOtherType: bool = any { stepWith(InputMapsToOtherType), mutantInputMapsToOtherType }

  // fraktor-added: walks that may take the mutant.
  action mutantStepAdapterRefusesOther: bool = any { stepWith(AdapterRefusesOther), mutantAdapterRefusesOther }

  // fraktor-added: walks that may take the mutant.
  action mutantStepSpawnedAdapterRefusesOther: bool =
    any { stepWith(SpawnedAdapterRefusesOther), mutantSpawnedAdapterRefusesOther }

  // fraktor-added: walks that may take the mutant.
  action mutantStepChildKeepsOtherType: bool = any { stepWith(ChildKeepsOtherType), mutantChildKeepsOtherType }

  // fraktor-added: walks that may take the mutant.
  action mutantStepChildKeepsOtherTimeout: bool =
    any { stepWith(ChildKeepsOtherTimeout), mutantChildKeepsOtherTimeout }

  // fraktor-added: walks that may take the mutant.
  action mutantStepChildKeepsOtherTimer: bool = any { stepWith(ChildKeepsOtherTimer), mutantChildKeepsOtherTimer }

  // fraktor-added: walks that may take the mutant.
  action mutantStepChildKeepsOtherUnhandled: bool =
    any { stepWith(ChildKeepsOtherUnhandled), mutantChildKeepsOtherUnhandled }

  // fraktor-added: walks that may take the mutant.
  action mutantStepActorHasStopped: bool = any { stepWith(ActorHasStopped), mutantActorHasStopped }

  // fraktor-added: walks that may take the mutant.
  action mutantStepActorIsBusy: bool = any { stepWith(ActorIsBusy), mutantActorIsBusy }

  // fraktor-added: walks that may take the mutant.
  action mutantStepSystemIsGone: bool = any { stepWith(SystemIsGone), mutantSystemIsGone }

  // fraktor-added: walks that may take the mutant.
  action mutantStepActorFails: bool = any { stepWith(ActorFails), mutantActorFails }

  // fraktor-added: one test makes `call` while `waiting` values wait.
  action waitFor(call: Call, waiting: int): bool = all {
    canWait(call, waiting),
    state' = { ...initial, progress: Waiting, call: call, made: waiting, waiting: waiting },
  }

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = contractHolds(view(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:45-51
  // fraktor-added: the call drops the oldest message and the expected one, and the inbox the other message.
  run inboxFindsOtherTest = init.then(waitFor(InboxFindsOther, 2)).then(take).then(refuse)
    .expect(state.dropped == 2 and state.waiting == 1 and state.shown == 1 and invariant)
    .then(leave)
    .expect(state.dropped == 3 and state.testsGoOn and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:97-107
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKitSpec.scala:422
  run replyIsOtherTest = init.then(waitFor(ReplyIsOther, 1)).then(take).then(refuse)
    .expect(state.dropped == 2 and state.shown == 1 and state.testsGoOn and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:149-157
  run probeReceivesTooFewTest = init.then(waitFor(ProbeReceivesTooFew, 2)).then(take).then(refuse)
    .expect(state.dropped == 2 and state.waiting == 0 and state.shown == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:300-332
  // fraktor-added: the call drops both messages, and the value that the fisher owns.
  run fisherFailsTest = init.then(waitFor(FisherFails, 2)).then(take).then(refuse)
    .expect(state.dropped == 3 and state.shown == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:300-332
  // fraktor-added: the fisher goes with its value, also when it has no outcome for a message.
  run fisherMatchesNothingTest = init.then(waitFor(FisherMatchesNothing, 2)).then(take).then(refuse)
    .expect(state.dropped == 3 and state.waiting == 0 and state.shown == 1 and state.testsGoOn and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:828-836
  run classicProbeReceivesTooFewTest = init.then(waitFor(ClassicProbeReceivesTooFew, 2)).then(take).then(refuse)
    .expect(state.dropped == 2 and state.shown == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/Effect.scala:81-91
  run askIsOverTest = init.then(waitFor(AskIsOver, 0)).then(take).then(refuse)
    .expect(state.dropped == 1 and state.shown == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/BehaviorTestKitImpl.scala:219-230
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:175-189
  // fraktor-added: the reference puts both messages into the inbox. The behavior fails as it takes the first
  // one, and the second one goes with the inbox.
  run adapterRefusesOtherTest = init.then(waitFor(AdapterRefusesOther, 2)).then(take).then(refuse)
    .expect(state.dropped == 1 and state.waiting == 1 and state.shown == 1 and invariant)
    .then(leave)
    .expect(state.dropped == 2 and state.testsGoOn and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:175-189
  // fraktor-added: the function of a spawned adapter runs as the test sends, so the sending fails.
  run spawnedAdapterRefusesOtherTest = init.then(waitFor(SpawnedAdapterRefusesOther, 0)).then(take).then(refuse)
    .expect(state.dropped == 1 and state.shown == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:205-209
  // fraktor-added: the test gets the test kit of the child, which has both values until the test ends.
  run childKeepsOtherTypeTest = init.then(waitFor(ChildKeepsOtherType, 2)).then(take).then(answer)
    .expect(state.dropped == 0 and state.waiting == 2 and state.failures == 0 and invariant)
    .then(leave)
    .expect(state.dropped == 2 and state.testsGoOn and invariant)

  // fraktor-added: a call that refuses such a child breaks the contract, although no value is lost.
  run refusedChildTest = init
    .then(waitFor(ChildKeepsOtherTimer, 1))
    .then(take)
    .then(mutantChildKeepsOtherTimer)
    .expect(not(invariant) and state.testsGoOn and state.dropped == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:112-117
  run actorHasStoppedTest = init.then(waitFor(ActorHasStopped, 0)).then(take).then(refuse)
    .expect(state.dropped == 1 and state.shown == 1 and state.testsGoOn and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:112-117
  // fraktor-added: the text of the error is the failure, and the error itself goes with the call.
  run actorFailsTest = init.then(waitFor(ActorFails, 0)).then(take).then(refuse)
    .expect(state.dropped == 1 and state.shown == 1 and state.testsGoOn and invariant)

  // fraktor-added: a call that lets the panic meet the unwind breaks the contract.
  run brokenCallTest = init
    .then(waitFor(AskIsOver, 0))
    .then(take)
    .then(mutantAskIsOver)
    .expect(not(invariant) and state.shown == 1)
}
