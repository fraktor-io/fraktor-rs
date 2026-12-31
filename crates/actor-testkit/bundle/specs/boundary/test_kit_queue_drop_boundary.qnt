// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a test kit that lets values of the user go and the drops of these values (#3964).
//
// A test probe, a test inbox, a Classic test kit and a manual scheduler keep values of the user: the
// messages that nobody has received, and the callbacks that have not come due. They let these values
// go when they end, and when one of their calls fails after it has taken some. Pekko leaves the
// values to the garbage collector. Rust drops them, and the drop of a value may panic. Every one of
// this model does. Dropped in one go, the second panic would end the test process. Dropped while a
// failed test unwinds, the first one would.
//
// So each value is dropped by itself, and its panic stays inside. The test fails with its own
// message, and the other tests of the process run.
//
// The queue of the inbox itself is not part of this model. So an inbox ends only when it is empty.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:86, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:219-223, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:265-275, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:35, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:45-60, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:174, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:757-761, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:828-836, testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:48-51, testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:94-108
// spec: actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:137-157, testkit/src/test/scala/org/apache/pekko/testkit/TestProbeSpec.scala:223-227
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module test_kit_queue_drop_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:86
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:35
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:174
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:51
  type Owner = Probe | Inbox | Kit | Scheduler

  // fraktor-added: what the test sees of an owner, and what the history of the walk asks of it. `waiting`
  // counts the values that the owner keeps, and `handed` those that the test has received.
  type Contract = {
    owner: Owner,
    isClosed: bool,
    put: int,
    waiting: int,
    handed: int,
    dropped: int,
    failures: int,
    shown: int,
    othersRun: bool,
  }

  // fraktor-added: a value waits, belongs to the test, or was dropped once.
  pure def noValueGoesTwice(c: Contract): bool = c.put == c.waiting + c.handed + c.dropped

  // fraktor-added: an owner drops nothing while it is open and no call has failed. A scheduler drops a
  // callback that has run.
  pure def noValueGoesEarly(c: Contract): bool =
    (not(c.isClosed) and c.failures == 0 and c.owner != Scheduler) implies c.dropped == 0

  // fraktor-added: an owner takes the values with it.
  pure def noValueStays(c: Contract): bool = c.isClosed implies c.waiting == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:149-157
  // fraktor-added: a test that fails shows its own message, and no panic of a value takes its place.
  pure def everyFailureIsShown(c: Contract): bool = c.shown == c.failures

  // fraktor-added: no panic of a value ends the test process.
  pure def testsGoOn(c: Contract): bool = c.othersRun

  // fraktor-added: all five rules together.
  pure def contractHolds(c: Contract): bool = and {
    noValueGoesTwice(c),
    noValueGoesEarly(c),
    noValueStays(c),
    everyFailureIsShown(c),
    testsGoOn(c),
  }
}

module test_kit_queue_drop_boundary {
  import test_kit_queue_drop_rules.*

  // fraktor-added: two values panic one after the other, and the third one shows that the rest goes, too.
  pure val MAX_PUTS: int = 3

  // fraktor-added: bound of the failures in one walk.
  pure val MAX_FAILURES: int = 2

  // fraktor-added: whether the test has an owner, and still holds it.
  type Handle = Unopened | Open | Closed

  // fraktor-added: how many values a failing call has taken when it fails.
  type Taken = TakesOne | TakesAll

  // fraktor-added: when the test lets the owner go.
  type Manner = BeforeItsSystem | AfterItsSystem | AsTheTestFails

  // fraktor-added: the owner, its values and what the test has seen of them.
  type State = {
    owner: Owner,
    handle: Handle,
    put: int,
    waiting: int,
    handed: int,
    dropped: int,
    failures: int,
    shown: int,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no owner yet.
  pure val initial: State = {
    owner: Probe,
    handle: Unopened,
    put: 0,
    waiting: 0,
    handed: 0,
    dropped: 0,
    failures: 0,
    shown: 0,
    othersRun: true,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    owner: s.owner,
    isClosed: s.handle == Closed,
    put: s.put,
    waiting: s.waiting,
    handed: s.handed,
    dropped: s.dropped,
    failures: s.failures,
    shown: s.shown,
    othersRun: s.othersRun,
  }

  // fraktor-added: drops `count` waiting values, one after the other.
  pure def released(s: State, count: int): State =
    { ...s, dropped: s.dropped + count, waiting: s.waiting - count }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:149-157
  // fraktor-added: the test fails with its own message.
  pure def failed(s: State): State = { ...s, failures: s.failures + 1, shown: s.shown + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:219-223
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:265-275
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:45-60
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:757-761
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:828-836
  // fraktor-added: what the call has taken goes with it.
  pure def callFailed(s: State, taken: Taken): State =
    failed(released(s, if (taken == TakesOne) 1 else s.waiting))

  // fraktor-added: the owner goes, and takes its values with it.
  pure def closed(s: State): State = { ...released(s, s.waiting), handle: Closed }

  // fraktor-added: whether a call of the owner can fail after it has taken so many values. A scheduler runs
  // one callback at a time, so its failure takes this one alone.
  pure def canFail(s: State, taken: Taken): bool = and {
    s.handle == Open,
    s.waiting > 0,
    s.failures < MAX_FAILURES,
    taken == TakesAll implies s.owner != Scheduler,
  }

  // fraktor-added: whether the test can let the owner go so. An inbox ends only when it is empty, and an inbox
  // and a scheduler have no system that could end before them.
  pure def canClose(s: State, manner: Manner): bool = and {
    s.handle == Open,
    s.owner == Inbox implies s.waiting == 0,
    manner == AfterItsSystem implies s.owner.in(Set(Probe, Kit)),
    manner == AsTheTestFails implies s.failures < MAX_FAILURES,
  }

  // fraktor-added: no owner yet.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:86
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:35
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:174
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:51
  action openAs(owner: Owner): bool = all {
    state.handle == Unopened,
    state' = { ...state, owner: owner, handle: Open },
  }

  // fraktor-added: the test makes an owner of any kind.
  action open: bool = {
    nondet owner = Set(Probe, Inbox, Kit, Scheduler).oneOf()
    openAs(owner)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:37
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:110-117
  // fraktor-added: a message arrives, or a callback is scheduled.
  action arrive: bool = all {
    state.handle == Open,
    state.put < MAX_PUTS,
    state' = { ...state, put: state.put + 1, waiting: state.waiting + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:137-147
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:53-60
  // fraktor-added: the test receives all messages, and owns them from now on.
  action receive: bool = all {
    state.handle == Open,
    state.owner != Scheduler,
    state.waiting > 0,
    state' = { ...state, handed: state.handed + state.waiting, waiting: 0 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:94-108
  // fraktor-added: every callback comes due, runs and goes.
  action runDue: bool = all {
    state.handle == Open,
    state.owner == Scheduler,
    state.waiting > 0,
    state' = released(state, state.waiting),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:149-157
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/test/scala/org/apache/pekko/testkit/TestProbeSpec.scala:223-227
  action failWith(taken: Taken): bool = all {
    canFail(state, taken),
    state' = callFailed(state, taken),
  }

  // fraktor-added: a call of the owner fails after it has taken one value or all of them.
  action failCall: bool = {
    nondet taken = Set(TakesOne, TakesAll).oneOf()
    failWith(taken)
  }

  // fraktor-added: the test lets the owner go.
  action closeAs(manner: Manner): bool = all {
    canClose(state, manner),
    state' = if (manner == AsTheTestFails) failed(closed(state)) else closed(state),
  }

  // fraktor-added: the owner goes before its system, after it, or while the test unwinds.
  action close: bool = {
    nondet manner = Set(BeforeItsSystem, AfterItsSystem, AsTheTestFails).oneOf()
    closeAs(manner)
  }

  // fraktor-added: a test without its owner ends the walk.
  action rest: bool = all { state.handle == Closed, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { open, arrive, receive, runDue, failCall, close, rest }

  // fraktor-added: negative control, the defect of #3964: the second panic of a close ends the process.
  action mutantSecondPanicAborts: bool = all {
    canClose(state, BeforeItsSystem),
    state.waiting > 1,
    state' = { ...closed(state), othersRun: false },
  }

  // fraktor-added: negative control, the defect of #3964: one panic ends the process of a failing test.
  action mutantPanicAbortsTheFailure: bool = all {
    canClose(state, AsTheTestFails),
    state.waiting > 0,
    state' = { ...failed(closed(state)), othersRun: false },
  }

  // fraktor-added: negative control, a failing call that leaves the values behind the first panic.
  action mutantPanicLeavesTheRest: bool = all {
    canFail(state, TakesAll),
    state.waiting > 1,
    state' = { ...failed(released(state, 1)), waiting: 0 },
  }

  // fraktor-added: negative control, the panic of a value takes the place of the message of the test.
  action mutantPanicHidesTheFailure: bool = all {
    canFail(state, TakesOne),
    state' = { ...callFailed(state, TakesOne), shown: state.shown },
  }

  // fraktor-added: negative control, an owner that drops its values a second time.
  action mutantValuesGoTwice: bool = all {
    canClose(state, BeforeItsSystem),
    state.waiting > 0,
    state' = { ...closed(state), dropped: state.dropped + 2 * state.waiting },
  }

  // fraktor-added: negative control, a call that drops the values it should hand over.
  action mutantReceiveDropsTheValues: bool = all {
    state.handle == Open,
    state.owner != Scheduler,
    state.waiting > 0,
    state' = released(state, state.waiting),
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepSecondPanicAborts: bool = any { step, mutantSecondPanicAborts }

  // fraktor-added: walks that may take the mutant.
  action mutantStepPanicAbortsTheFailure: bool = any { step, mutantPanicAbortsTheFailure }

  // fraktor-added: walks that may take the mutant.
  action mutantStepPanicLeavesTheRest: bool = any { step, mutantPanicLeavesTheRest }

  // fraktor-added: walks that may take the mutant.
  action mutantStepPanicHidesTheFailure: bool = any { step, mutantPanicHidesTheFailure }

  // fraktor-added: walks that may take the mutant.
  action mutantStepValuesGoTwice: bool = any { step, mutantValuesGoTwice }

  // fraktor-added: walks that may take the mutant.
  action mutantStepReceiveDropsTheValues: bool = any { step, mutantReceiveDropsTheValues }

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = contractHolds(view(state))

  // fraktor-added: the probe goes with two messages, and the test unwinds already.
  run probeGoesAsTheTestFailsTest = init
    .then(openAs(Probe))
    .then(arrive)
    .then(arrive)
    .then(closeAs(AsTheTestFails))
    .expect(state.dropped == 2 and state.shown == 1 and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:149-157
  run probeReceivesTooFewTest = init
    .then(openAs(Probe))
    .then(arrive)
    .then(arrive)
    .then(failWith(TakesAll))
    .expect(state.dropped == 2 and state.shown == 1 and invariant)
    .then(arrive)
    .then(closeAs(AfterItsSystem))
    .expect(state.dropped == 3 and state.handle == Closed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:53-60
  // fraktor-added: a message of another type fails the call.
  run inboxFindsAnotherTypeTest = init
    .then(openAs(Inbox))
    .then(arrive)
    .then(arrive)
    .then(failWith(TakesAll))
    .then(arrive)
    .then(receive)
    .then(closeAs(BeforeItsSystem))
    .expect(state.dropped == 2 and state.handed == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/test/scala/org/apache/pekko/testkit/TestProbeSpec.scala:223-227
  run kitExpectsNoMessageTest = init
    .then(openAs(Kit))
    .then(arrive)
    .then(arrive)
    .then(arrive)
    .then(failWith(TakesOne))
    .expect(state.dropped == 1 and state.waiting == 2 and invariant)
    .then(closeAs(BeforeItsSystem))
    .expect(state.dropped == 3 and state.shown == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:94-108
  run schedulerGoesWithItsCallbacksTest = init
    .then(openAs(Scheduler))
    .then(arrive)
    .then(runDue)
    .then(arrive)
    .then(arrive)
    .then(closeAs(BeforeItsSystem))
    .expect(state.dropped == 3 and state.failures == 0 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run bugSecondPanicAbortsTest = init.then(openAs(Probe)).then(arrive).then(arrive).then(mutantSecondPanicAborts)
    .expect(not(testsGoOn(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugPanicAbortsTheFailureTest = init.then(openAs(Kit)).then(arrive).then(mutantPanicAbortsTheFailure)
    .expect(not(testsGoOn(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugPanicLeavesTheRestTest = init.then(openAs(Probe)).then(arrive).then(arrive).then(mutantPanicLeavesTheRest)
    .expect(not(noValueGoesTwice(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugPanicHidesTheFailureTest = init.then(openAs(Scheduler)).then(arrive).then(mutantPanicHidesTheFailure)
    .expect(not(everyFailureIsShown(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugValuesGoTwiceTest = init.then(openAs(Kit)).then(arrive).then(mutantValuesGoTwice)
    .expect(not(noValueGoesTwice(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugReceiveDropsTheValuesTest = init.then(openAs(Inbox)).then(arrive).then(mutantReceiveDropsTheValues)
    .expect(not(noValueGoesEarly(view(state))))

  // fraktor-added: an owner whose value stays breaks the invariant.
  run bugValueStaysTest = init.then(openAs(Probe)).then(arrive)
    .expect(not(noValueStays({ ...view(state), isClosed: true })))
}
