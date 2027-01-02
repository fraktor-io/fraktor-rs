// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a test kit that lets values of the user go and the drops of these values (#3964).
//
// A test kit has values of the user in hand: the messages that nobody has received, the callbacks that
// have not come due, the functions that the test gave it, the last message of a Classic kit, and, while
// a call runs, what the call has taken or was given. It lets them go when it ends, when the test gives
// it another function, and when a call fails. Pekko leaves the values to the garbage collector. Rust
// drops them, and the drop of a value may panic. Every one of this model does. Dropped in one go, the
// second panic would end the test process. Dropped while a failed test unwinds, the first one would.
//
// So each value is dropped by itself, and its panic stays inside. The test fails with its own
// message, and the other tests of the process run.
//
// The queue of an inbox itself is not part of this model. So an inbox, also one for a reply, ends only
// when it is empty.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:86, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:135-157, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:172-183, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:219-223, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:265-275, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:300-332, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:375-402, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:412-414, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:35, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:45-60, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:97-113, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:98-121, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:166-167, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:122-140, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:175, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:414-437, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:659-665, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:684-690, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:736-765, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:786-815, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:828-836, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863, testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:126-138, testkit/src/main/scala/org/apache/pekko/testkit/package.scala:25-45, testkit/src/main/scala/org/apache/pekko/testkit/TestFSMRef.scala:66-90, testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:48-51, testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:94-134
// spec: actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:44-46, actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:137-157, actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKitSpec.scala:422, testkit/src/test/scala/org/apache/pekko/testkit/TestProbeSpec.scala:126-159, testkit/src/test/scala/org/apache/pekko/testkit/TestProbeSpec.scala:223-227, testkit/src/test/scala/org/apache/pekko/testkit/TestTimeSpec.scala:38-42, testkit/src/test/scala/org/apache/pekko/testkit/TestFSMRefSpec.scala:41-65
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module test_kit_queue_drop_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:86
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:35
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:97-113
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:175
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:51
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:98-121
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestFSMRef.scala:66-90
  // fraktor-added: a typed probe, an inbox, a Classic kit, a manual scheduler, an inbox for one reply, a logging
  // test kit, and the handle of a machine that has stopped.
  type Owner = Probe | Inbox | Kit | Scheduler | Reply | Logging | Machine

  // fraktor-added: what the test sees of an owner, and what the history of the walk asks of it. `waiting`
  // counts the values that the owner keeps, `handed` those that the test has received, and `retired` those
  // that had to go while the owner stayed and no call failed.
  type Contract = {
    owner: Owner,
    isClosed: bool,
    put: int,
    waiting: int,
    handed: int,
    dropped: int,
    retired: int,
    failures: int,
    shown: int,
    othersRun: bool,
  }

  // fraktor-added: a value waits, belongs to the test, or was dropped once.
  pure def noValueGoesTwice(c: Contract): bool = c.put == c.waiting + c.handed + c.dropped

  // fraktor-added: an open owner that no call has failed on has dropped the values that had to go, and no
  // other one: a callback that has run or was cancelled, a function or a last message that another one has
  // replaced, and an auto-pilot that has ended.
  pure def noValueGoesEarly(c: Contract): bool = (not(c.isClosed) and c.failures == 0) implies c.dropped == c.retired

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

  // fraktor-added: once so many values were made, none arrives or is given to the owner to keep. Two values
  // panic one after the other, and the next one shows that the rest goes, too.
  pure val MAX_PUTS: int = 4

  // fraktor-added: bound of the failures of one test.
  pure val MAX_FAILURES: int = 2

  // fraktor-added: the calls that fail only because a value waits.
  pure val NEEDS_ONE: Set[Call] = Set(ExpectNothing, FishRefused, FisherPanics, CallbackFails)

  // fraktor-added: the calls that take the oldest value, if there is one.
  pure val TAKES_ONE: Set[Call] = Set(ExpectNothing, ExpectOther, CallbackFails)

  // fraktor-added: the calls that take every value that waits. `TellOtherType` tells a probe a message of
  // another type, which waits behind the others, and fishes until the probe finds it (#4073).
  pure val TAKES_ALL: Set[Call] = Set(ReceiveTooMany, FishInVain, FishIgnoresAll, FishRefused, FisherPanics,
    TellOtherType, ReceiveOtherType, PickFails, ExpectAllOf)

  // fraktor-added: the calls that make a second value of each one that they take: what a function picks.
  pure val COPIES: Set[Call] = Set(PickFails)

  // fraktor-added: the calls that are given a value and make a second one of it: the spec itself gets a value
  // and a message of another class, and copies the one of the right class.
  pure val BRINGS_TWO: Set[Call] = Set(ExpectAllClassOf)

  // fraktor-added: the calls that are given a value: the expected one, the result of a block, a message of
  // another type, a callback, what a machine should get, or what a block that never runs or an assertion
  // that still fails owns (#4178).
  pure val BRINGS_ONE: Set[Call] = Set(ExpectOther, TellOtherType, BlockTooQuick, BlockTooSlow, BlockTooLate,
    AssertGivesUp, ReceiveOtherType, InterceptTooMany, FilterEventsTooMany, RepeatFails, RefuseLateStart, RefuseZeroInterval, ExpectTooFewEvents,
    ExpectTooManyEvents, SetState, StartSingleTimer, StartDelayTimer, StartRateTimer)

  // fraktor-added: whether the test has an owner, and still holds it.
  type Handle = Unopened | Open | Closed

  // fraktor-added: a value that an owner keeps beside those that wait. The filter of a Classic kit, its
  // auto-pilot, the last message that it handed out, and the function of a logging test kit.
  type Slot = Filter | Pilot | Last | Custom

  // fraktor-added: a call that fails while it has values in hand.
  type Call =
    | ExpectNothing
    | ExpectOther
    | ReceiveTooMany
    | FishInVain
    | FishIgnoresAll
    | FishRefused
    | FisherPanics
    | TellOtherType
    | BlockTooQuick
    | BlockTooSlow
    | BlockTooLate
    | AssertGivesUp
    | ReceiveOtherType
    | PickFails
    | ExpectAllOf
    | ExpectAllClassOf
    | InterceptTooMany
    | FilterEventsTooMany
    | CallbackFails
    | RepeatFails
    | RefuseLateStart
    | RefuseZeroInterval
    | ExpectTooFewEvents
    | ExpectTooManyEvents
    | SetState
    | StartSingleTimer
    | StartDelayTimer
    | StartRateTimer

  // fraktor-added: when the test lets the owner go.
  type Manner = BeforeItsSystem | AfterItsSystem | AfterItsActor | AsTheTestFails

  // fraktor-added: the owner, its values and what the test has seen of them.
  type State = {
    owner: Owner,
    handle: Handle,
    put: int,
    waiting: int,
    kept: Set[Slot],
    handed: int,
    dropped: int,
    retired: int,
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
    kept: Set(),
    handed: 0,
    dropped: 0,
    retired: 0,
    failures: 0,
    shown: 0,
    othersRun: true,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    owner: s.owner,
    isClosed: s.handle == Closed,
    put: s.put,
    waiting: s.waiting + s.kept.size(),
    handed: s.handed,
    dropped: s.dropped,
    retired: s.retired,
    failures: s.failures,
    shown: s.shown,
    othersRun: s.othersRun,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:135-157
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:172-183
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:219-223
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:265-275
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:300-332
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:375-402
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:45-60
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:97-113
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:414-437
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:659-665
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:684-690
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:736-765
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:786-815
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:828-836
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:126-138
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/package.scala:25-45
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:98-121
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestFSMRef.scala:66-90
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:94-120
  // fraktor-added: the calls of the owner that can fail with values in hand.
  pure def callsOf(owner: Owner): Set[Call] = match owner {
    | Probe =>
      Set(ExpectNothing, ExpectOther, ReceiveTooMany, FishInVain, FishIgnoresAll, FishRefused, FisherPanics,
        TellOtherType, BlockTooQuick, BlockTooSlow, BlockTooLate, AssertGivesUp)
    | Inbox => Set(ExpectOther, ReceiveOtherType)
    | Kit =>
      Set(ExpectNothing, ReceiveTooMany, PickFails, ExpectAllOf, ExpectAllClassOf, BlockTooQuick, BlockTooSlow,
        InterceptTooMany, FilterEventsTooMany)
    | Scheduler => Set(CallbackFails, RepeatFails, RefuseLateStart, RefuseZeroInterval)
    | Reply => Set(ExpectNothing, ExpectOther)
    | Logging => Set(ExpectTooFewEvents, ExpectTooManyEvents)
    | Machine => Set(SetState, StartSingleTimer, StartDelayTimer, StartRateTimer)
  }

  // fraktor-added: how many of `slot` the owner keeps.
  pure def held(s: State, slot: Slot): int = if (slot.in(s.kept)) 1 else 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:149-157
  // fraktor-added: the test fails with its own message.
  pure def failed(s: State): State = { ...s, failures: s.failures + 1, shown: s.shown + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  // fraktor-added: what the call has taken and was given goes with it. A call that waits for messages in vain,
  // or takes one of another kind, also leaves a Classic kit without its last message.
  pure def callFailed(s: State, call: Call): State = {
    val taken = if (call.in(TAKES_ALL)) s.waiting else if (call.in(TAKES_ONE) and s.waiting > 0) 1 else 0
    val brought =
      if (call.in(BRINGS_ONE)) 1 else if (call.in(BRINGS_TWO)) 2 else if (call.in(COPIES)) s.waiting else 0
    val last = if (call.in(TAKES_ALL)) held(s, Last) else 0
    val rest = if (call.in(TAKES_ALL)) s.kept.exclude(Set(Last)) else s.kept
    failed({
      ...s,
      put: s.put + brought,
      waiting: s.waiting - taken,
      kept: rest,
      dropped: s.dropped + taken + brought + last,
    })
  }

  // fraktor-added: values that had to go are dropped, one after the other.
  pure def letGo(s: State, count: int): State = { ...s, dropped: s.dropped + count, retired: s.retired + count }

  // fraktor-added: the owner goes, and takes its values with it.
  pure def closed(s: State): State =
    { ...s, dropped: s.dropped + s.waiting + s.kept.size(), waiting: 0, kept: Set(), handle: Closed }

  // fraktor-added: whether the call can fail now.
  pure def canFail(s: State, call: Call): bool = and {
    s.handle == Open,
    s.failures < MAX_FAILURES,
    call.in(NEEDS_ONE) implies s.waiting > 0,
  }

  // fraktor-added: whether the test can let the owner go so. An inbox ends only when it is empty. An inbox, a
  // scheduler and the handle of a machine have no system that could end before them, and only a typed probe
  // can stop its actor.
  pure def canClose(s: State, manner: Manner): bool = and {
    s.handle == Open,
    s.owner.in(Set(Inbox, Reply)) implies s.waiting == 0,
    manner == AfterItsSystem implies s.owner.in(Set(Probe, Kit, Logging)),
    manner == AfterItsActor implies s.owner == Probe,
    manner == AsTheTestFails implies s.failures < MAX_FAILURES,
  }

  // fraktor-added: whether the owner can get a value to keep in `slot`, which it does not take from its queue.
  pure def canInstall(s: State, slot: Slot): bool = and {
    s.handle == Open,
    s.put < MAX_PUTS,
    slot.in(Set(Filter, Pilot)) implies s.owner == Kit,
    slot == Custom implies s.owner == Logging,
    slot != Last,
  }

  // fraktor-added: no owner yet.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:86
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:35
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:175
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:51
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestFSMRef.scala:116-121
  // fraktor-added: a test makes the owner. Once it has let an owner go, the next test begins, with values of
  // its own.
  action openAs(owner: Owner): bool = all {
    state.handle != Open,
    state' = { ...initial, owner: owner, handle: Open, othersRun: state.othersRun },
  }

  // fraktor-added: the test makes a probe or a Classic kit. They have the most calls, so more walks begin
  // with one of them.
  action openLarge: bool = {
    nondet owner = Set(Probe, Kit).oneOf()
    openAs(owner)
  }

  // fraktor-added: the test makes an owner of any kind.
  action open: bool = {
    nondet owner = Set(Probe, Inbox, Kit, Scheduler, Reply, Logging, Machine).oneOf()
    openAs(owner)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:37
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:110-117
  // fraktor-added: a message arrives, a callback is scheduled, or a reply comes. An inbox for a reply gets one,
  // so the test asks again when it has none.
  action arrive: bool = all {
    state.handle == Open,
    state.owner.in(Set(Probe, Inbox, Kit, Scheduler, Reply)),
    state.owner == Reply implies state.waiting == 0,
    state.put < MAX_PUTS,
    state' = { ...state, put: state.put + 1, waiting: state.waiting + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:137-147
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:53-60
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  // fraktor-added: the test receives all messages, and owns them from now on. The last message that a Classic
  // kit kept goes when the next one takes its place.
  action receive: bool = all {
    state.handle == Open,
    state.owner.in(Set(Probe, Inbox, Kit, Reply)),
    state.waiting > 0,
    state' = {
      ...letGo(state, held(state, Last)),
      kept: state.kept.exclude(Set(Last)),
      handed: state.handed + state.waiting,
      waiting: 0,
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  // fraktor-added: the test receives one message and lets its share go. The kit still keeps it as the last one,
  // in place of the one before.
  action glance: bool = all {
    state.handle == Open,
    state.owner == Kit,
    state.waiting > 0,
    state' = {
      ...letGo(state, held(state, Last)),
      kept: state.kept.union(Set(Last)),
      waiting: state.waiting - 1,
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:127
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:130
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:166-167
  // fraktor-added: the owner gets a function to keep, and the one before goes.
  action installAs(slot: Slot): bool = all {
    canInstall(state, slot),
    state' = { ...letGo(state, held(state, slot)), kept: state.kept.union(Set(slot)), put: state.put + 1 },
  }

  // fraktor-added: the test gives the owner a filter, an auto-pilot or a function of its own.
  action install: bool = {
    nondet slot = Set(Filter, Pilot, Custom).oneOf()
    installAs(slot)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:135-140
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/test/scala/org/apache/pekko/testkit/TestProbeSpec.scala:126-148
  // fraktor-added: a message arrives, and the auto-pilot answers that it has no more to do.
  action endPilot: bool = all {
    state.handle == Open,
    Pilot.in(state.kept),
    state.put < MAX_PUTS,
    state' = {
      ...letGo(state, 1),
      kept: state.kept.exclude(Set(Pilot)),
      put: state.put + 1,
      waiting: state.waiting + 1,
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:94-108
  // fraktor-added: every callback comes due, runs and goes.
  action runDue: bool = all {
    state.handle == Open,
    state.owner == Scheduler,
    state.waiting > 0,
    state' = { ...letGo(state, state.waiting), waiting: 0 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:122-133
  // fraktor-added: the test cancels a callback, which goes.
  action cancel: bool = all {
    state.handle == Open,
    state.owner == Scheduler,
    state.waiting > 0,
    state' = { ...letGo(state, 1), waiting: state.waiting - 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:149-157
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/test/scala/org/apache/pekko/testkit/TestProbeSpec.scala:223-227
  // fraktor-added: the call fails.
  action failWith(call: Call): bool = all {
    canFail(state, call),
    state' = callFailed(state, call),
  }

  // fraktor-added: a call of the owner fails with values in hand.
  action failCall: bool = {
    nondet call = callsOf(state.owner).oneOf()
    failWith(call)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:412-414
  // fraktor-added: the test lets the owner go.
  action closeAs(manner: Manner): bool = all {
    canClose(state, manner),
    state' = if (manner == AsTheTestFails) failed(closed(state)) else closed(state),
  }

  // fraktor-added: the owner goes before its system, after it, after its actor, or while the test unwinds.
  action close: bool = {
    nondet manner = Set(BeforeItsSystem, AfterItsSystem, AfterItsActor, AsTheTestFails).oneOf()
    closeAs(manner)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool =
    any { open, openLarge, arrive, receive, glance, install, endPilot, runDue, cancel, failCall, close }

  // fraktor-added: a call of one of `owners` fails, and the panic of a value ends the process.
  action abortIn(owners: Set[Owner], calls: Set[Call]): bool = {
    nondet call = callsOf(state.owner).intersect(calls).oneOf()
    all {
      state.owner.in(owners),
      canFail(state, call),
      state' = { ...callFailed(state, call), othersRun: false },
    }
  }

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
    canFail(state, ReceiveTooMany),
    state.owner.in(Set(Probe, Kit)),
    state.waiting > 1,
    state' = { ...callFailed(state, ReceiveTooMany), dropped: state.dropped + 1 },
  }

  // fraktor-added: negative control, the panic of a value takes the place of the message of the test.
  action mutantPanicHidesTheFailure: bool = {
    nondet call = callsOf(state.owner).oneOf()
    all {
      canFail(state, call),
      state' = { ...callFailed(state, call), shown: state.shown },
    }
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
    state.owner.in(Set(Probe, Inbox, Kit, Reply)),
    not(Last.in(state.kept)),
    state.waiting > 0,
    state' = { ...state, dropped: state.dropped + state.waiting, waiting: 0 },
  }

  // fraktor-added: negative control, a function that stays when another one takes its place.
  action mutantReplacedFunctionStays: bool = {
    nondet slot = Set(Filter, Pilot, Custom).oneOf()
    all {
      canInstall(state, slot),
      slot.in(state.kept),
      state' = { ...state, put: state.put + 1, retired: state.retired + 1 },
    }
  }

  // fraktor-added: negative control, an auto-pilot that stays when it has no more to do.
  action mutantEndedPilotStays: bool = all {
    state.handle == Open,
    Pilot.in(state.kept),
    state.put < MAX_PUTS,
    state' = { ...state, put: state.put + 1, waiting: state.waiting + 1, retired: state.retired + 1 },
  }

  // fraktor-added: negative control, a call that receives the next message or none, and leaves the last message behind.
  action mutantLastMessageStays: bool = all {
    canFail(state, ReceiveTooMany),
    Last.in(state.kept),
    state' = { ...callFailed(state, ReceiveTooMany), dropped: state.dropped + state.waiting },
  }

  // fraktor-added: negative control, a callback that stays after the test has cancelled it.
  action mutantCancelledCallbackStays: bool = all {
    state.handle == Open,
    state.owner == Scheduler,
    state.waiting > 0,
    state' = { ...state, retired: state.retired + 1 },
  }

  // fraktor-added: negative control, a call that drops the values it has taken while its own failure unwinds.
  action mutantCollectedValuesAbort: bool = abortIn(Set(Probe, Inbox, Kit), TAKES_ONE.union(TAKES_ALL).union(BRINGS_TWO))

  // fraktor-added: negative control, an inbox that drops a reply while the failed expectation unwinds.
  action mutantReplyAborts: bool = abortIn(Set(Reply), TAKES_ONE)

  // fraktor-added: negative control, a message of another type that is dropped while its refusal unwinds.
  action mutantOtherTypeAborts: bool = abortIn(Set(Probe, Inbox), Set(TellOtherType, ReceiveOtherType))

  // fraktor-added: negative control, a `within` that drops the result of its block while the missed time unwinds.
  action mutantBlockResultAborts: bool = abortIn(Set(Probe, Kit), Set(BlockTooQuick, BlockTooSlow))

  // fraktor-added: negative control, the defect of #4178: a `within` that drops its block, or an `awaitAssert` that
  // drops its assertion, while the failure of the call unwinds.
  action mutantGivenFunctionAborts: bool = abortIn(Set(Probe), Set(BlockTooLate, AssertGivesUp))

  // fraktor-added: negative control, event filters that drop the result of the block while the wrong count unwinds.
  action mutantInterceptedResultAborts: bool = abortIn(Set(Kit), Set(InterceptTooMany, FilterEventsTooMany))

  // fraktor-added: negative control, a logging test kit that drops the result of the block while the wrong count unwinds.
  action mutantLoggedResultAborts: bool = abortIn(Set(Logging), Set(ExpectTooFewEvents, ExpectTooManyEvents))

  // fraktor-added: negative control, a scheduler that drops a callback while its failure or its refusal unwinds.
  action mutantCallbackAborts: bool = abortIn(Set(Scheduler), callsOf(Scheduler))

  // fraktor-added: negative control, a handle that drops what the stopped machine should get while the refusal unwinds.
  action mutantStoppedMachineAborts: bool = abortIn(Set(Machine), callsOf(Machine))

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

  // fraktor-added: walks that may take the mutant.
  action mutantStepReplacedFunctionStays: bool = any { step, mutantReplacedFunctionStays }

  // fraktor-added: walks that may take the mutant.
  action mutantStepEndedPilotStays: bool = any { step, mutantEndedPilotStays }

  // fraktor-added: walks that may take the mutant.
  action mutantStepLastMessageStays: bool = any { step, mutantLastMessageStays }

  // fraktor-added: walks that may take the mutant.
  action mutantStepCancelledCallbackStays: bool = any { step, mutantCancelledCallbackStays }

  // fraktor-added: walks that may take the mutant.
  action mutantStepCollectedValuesAbort: bool = any { step, mutantCollectedValuesAbort }

  // fraktor-added: walks that may take the mutant.
  action mutantStepReplyAborts: bool = any { step, mutantReplyAborts }

  // fraktor-added: walks that may take the mutant.
  action mutantStepOtherTypeAborts: bool = any { step, mutantOtherTypeAborts }

  // fraktor-added: walks that may take the mutant.
  action mutantStepBlockResultAborts: bool = any { step, mutantBlockResultAborts }

  // fraktor-added: walks that may take the mutant.
  action mutantStepGivenFunctionAborts: bool = any { step, mutantGivenFunctionAborts }

  // fraktor-added: walks that may take the mutant.
  action mutantStepInterceptedResultAborts: bool = any { step, mutantInterceptedResultAborts }

  // fraktor-added: walks that may take the mutant.
  action mutantStepLoggedResultAborts: bool = any { step, mutantLoggedResultAborts }

  // fraktor-added: walks that may take the mutant.
  action mutantStepCallbackAborts: bool = any { step, mutantCallbackAborts }

  // fraktor-added: walks that may take the mutant.
  action mutantStepStoppedMachineAborts: bool = any { step, mutantStoppedMachineAborts }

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
    .then(failWith(ReceiveTooMany))
    .expect(state.dropped == 2 and state.shown == 1 and invariant)
    .then(arrive)
    .then(closeAs(AfterItsSystem))
    .expect(state.dropped == 3 and state.handle == Closed and invariant)
    .then(openAs(Inbox))
    .expect(state.dropped == 0 and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:300-332
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:412-414
  run probeFishesInVainTest = init
    .then(openAs(Probe))
    .then(arrive)
    .then(arrive)
    .then(failWith(FishRefused))
    .then(arrive)
    .then(failWith(ExpectOther))
    .expect(state.dropped == 4 and state.shown == 2 and invariant)
    .then(closeAs(AfterItsActor))
    .expect(state.handle == Closed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:44-46
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/test/scala/org/apache/pekko/testkit/TestTimeSpec.scala:38-42
  // fraktor-added: the result of the block goes, and what waits stays.
  run blockMissesItsTimeTest = init
    .then(openAs(Probe))
    .then(arrive)
    .then(failWith(BlockTooQuick))
    .then(failWith(BlockTooSlow))
    .expect(state.dropped == 2 and state.waiting == 1 and state.shown == 2 and invariant)
    .then(receive)
    .expect(state.handed == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:135-157
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:375-402
  // fraktor-added: the block that never runs and the assertion that gives up go, and what waits stays.
  run givenFunctionsGoTest = init
    .then(openAs(Probe))
    .then(arrive)
    .then(failWith(BlockTooLate))
    .then(failWith(AssertGivesUp))
    .expect(state.dropped == 2 and state.waiting == 1 and state.shown == 2 and state.othersRun and invariant)
    .then(receive)
    .expect(state.handed == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:54-66
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:300-332
  // fraktor-added: the sender goes on, and the call that finds the message of another type fails.
  run probeFindsAnotherTypeTest = init
    .then(openAs(Probe))
    .then(arrive)
    .then(failWith(TellOtherType))
    .then(arrive)
    .then(receive)
    .then(closeAs(BeforeItsSystem))
    .expect(state.dropped == 2 and state.handed == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:53-60
  // fraktor-added: a message of another type fails the call.
  run inboxFindsAnotherTypeTest = init
    .then(openAs(Inbox))
    .then(arrive)
    .then(arrive)
    .then(failWith(ReceiveOtherType))
    .then(arrive)
    .then(receive)
    .then(closeAs(BeforeItsSystem))
    .expect(state.dropped == 3 and state.handed == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/test/scala/org/apache/pekko/testkit/TestProbeSpec.scala:223-227
  run kitExpectsNoMessageTest = init
    .then(openAs(Kit))
    .then(arrive)
    .then(arrive)
    .then(arrive)
    .then(failWith(ExpectNothing))
    .expect(state.dropped == 1 and state.waiting == 2 and invariant)
    .then(closeAs(BeforeItsSystem))
    .expect(state.dropped == 3 and state.shown == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:684-690
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:786-815
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  // fraktor-added: a value and its copy go, then one that waits, what the function picked, and the last message.
  run kitFindsAnotherClassTest = init
    .then(openAs(Kit))
    .then(arrive)
    .then(glance)
    .expect(state.dropped == 0 and view(state).waiting == 1 and invariant)
    .then(arrive)
    .then(failWith(ExpectAllClassOf))
    .expect(state.dropped == 2 and view(state).waiting == 2 and invariant)
    .then(failWith(PickFails))
    .expect(state.dropped == 5 and view(state).waiting == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
  // fraktor-added: the kit lets the last message go when it hands the next one out.
  run kitKeepsTheLastMessageTest = init
    .then(openAs(Kit))
    .then(arrive)
    .then(arrive)
    .then(glance)
    .then(glance)
    .expect(state.dropped == 1 and state.kept == Set(Last) and invariant)
    .then(arrive)
    .then(receive)
    .expect(state.dropped == 2 and state.handed == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:122-140
  // fraktor-added: the first pilot is replaced, the second one ends, and the filter goes with the kit.
  run kitLetsItsFunctionsGoTest = init
    .then(openAs(Kit))
    .then(installAs(Filter))
    .then(installAs(Pilot))
    .then(installAs(Pilot))
    .expect(state.dropped == 1 and invariant)
    .then(endPilot)
    .expect(state.dropped == 2 and state.waiting == 1 and invariant)
    .then(closeAs(AfterItsSystem))
    .expect(state.dropped == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:126-138
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/package.scala:25-45
  // fraktor-added: the result of the block goes when the count is wrong.
  run filtersCountTooManyTest = init
    .then(openAs(Kit))
    .then(failWith(InterceptTooMany))
    .then(failWith(FilterEventsTooMany))
    .expect(state.dropped == 2 and state.shown == 2 and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:98-121
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:166-167
  // fraktor-added: the result of the block goes, and the function when another one takes its place.
  run loggingKitMissesEventsTest = init
    .then(openAs(Logging))
    .then(installAs(Custom))
    .then(failWith(ExpectTooFewEvents))
    .then(failWith(ExpectTooManyEvents))
    .expect(state.dropped == 2 and view(state).waiting == 1 and invariant)
    .then(installAs(Custom))
    .expect(state.dropped == 3 and invariant)
    .then(closeAs(BeforeItsSystem))
    .expect(state.dropped == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestFSMRef.scala:66-90
  // fraktor-added: what the stopped machine should get goes.
  run stoppedMachineGetsValuesTest = init
    .then(openAs(Machine))
    .then(failWith(SetState))
    .then(failWith(StartSingleTimer))
    .then(closeAs(BeforeItsSystem))
    .expect(state.dropped == 2 and state.shown == 2 and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:97-113
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKitSpec.scala:422
  run replyIsAnotherOneTest = init
    .then(openAs(Reply))
    .then(arrive)
    .then(failWith(ExpectOther))
    .then(arrive)
    .then(failWith(ExpectNothing))
    .then(arrive)
    .then(receive)
    .expect(state.dropped == 3 and state.handed == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:94-134
  run schedulerGoesWithItsCallbacksTest = init
    .then(openAs(Scheduler))
    .then(arrive)
    .then(runDue)
    .then(arrive)
    .then(cancel)
    .expect(state.dropped == 2 and invariant)
    .then(arrive)
    .then(arrive)
    .then(closeAs(BeforeItsSystem))
    .expect(state.dropped == 4 and state.failures == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:94-120
  // fraktor-added: a callback that fails goes alone, and one that is refused never stays.
  run callbackFailsTest = init
    .then(openAs(Scheduler))
    .then(arrive)
    .then(arrive)
    .then(failWith(CallbackFails))
    .then(failWith(RefuseLateStart))
    .expect(state.dropped == 2 and state.waiting == 1 and state.shown == 2 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run bugSecondPanicAbortsTest = init
    .then(openAs(Probe))
    .then(arrive)
    .then(arrive)
    .then(mutantSecondPanicAborts)
    .expect(not(testsGoOn(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugPanicAbortsTheFailureTest = init
    .then(openAs(Kit))
    .then(arrive)
    .then(mutantPanicAbortsTheFailure)
    .expect(not(testsGoOn(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugPanicLeavesTheRestTest = init
    .then(openAs(Probe))
    .then(arrive)
    .then(arrive)
    .then(mutantPanicLeavesTheRest)
    .expect(not(noValueGoesTwice(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugPanicHidesTheFailureTest = init
    .then(openAs(Logging))
    .then(mutantPanicHidesTheFailure)
    .expect(not(everyFailureIsShown(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugValuesGoTwiceTest = init
    .then(openAs(Kit))
    .then(arrive)
    .then(mutantValuesGoTwice)
    .expect(not(noValueGoesTwice(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugReceiveDropsTheValuesTest = init
    .then(openAs(Inbox))
    .then(arrive)
    .then(mutantReceiveDropsTheValues)
    .expect(not(noValueGoesEarly(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugReplacedFunctionStaysTest = init
    .then(openAs(Logging))
    .then(installAs(Custom))
    .then(mutantReplacedFunctionStays)
    .expect(not(noValueGoesEarly(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugEndedPilotStaysTest = init
    .then(openAs(Kit))
    .then(installAs(Pilot))
    .then(mutantEndedPilotStays)
    .expect(not(noValueGoesEarly(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugLastMessageStaysTest = init
    .then(openAs(Kit))
    .then(arrive)
    .then(arrive)
    .then(glance)
    .then(mutantLastMessageStays)
    .expect(not(noValueGoesTwice(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugCancelledCallbackStaysTest = init
    .then(openAs(Scheduler))
    .then(arrive)
    .then(mutantCancelledCallbackStays)
    .expect(not(noValueGoesEarly(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugCollectedValuesAbortTest = init
    .then(openAs(Kit))
    .then(arrive)
    .then(mutantCollectedValuesAbort)
    .expect(not(testsGoOn(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugReplyAbortsTest = init
    .then(openAs(Reply))
    .then(arrive)
    .then(mutantReplyAborts)
    .expect(not(testsGoOn(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugOtherTypeAbortsTest = init
    .then(openAs(Inbox))
    .then(mutantOtherTypeAborts)
    .expect(not(testsGoOn(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugBlockResultAbortsTest = init
    .then(openAs(Kit))
    .then(mutantBlockResultAborts)
    .expect(not(testsGoOn(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugGivenFunctionAbortsTest = init
    .then(openAs(Probe))
    .then(mutantGivenFunctionAborts)
    .expect(not(testsGoOn(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugInterceptedResultAbortsTest = init
    .then(openAs(Kit))
    .then(mutantInterceptedResultAborts)
    .expect(not(testsGoOn(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugLoggedResultAbortsTest = init
    .then(openAs(Logging))
    .then(mutantLoggedResultAborts)
    .expect(not(testsGoOn(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugCallbackAbortsTest = init
    .then(openAs(Scheduler))
    .then(arrive)
    .then(mutantCallbackAborts)
    .expect(not(testsGoOn(view(state))))

  // fraktor-added: the negative control breaks the invariant.
  run bugStoppedMachineAbortsTest = init
    .then(openAs(Machine))
    .then(mutantStoppedMachineAborts)
    .expect(not(testsGoOn(view(state))))

  // fraktor-added: an owner whose value stays breaks the invariant.
  run bugValueStaysTest = init.then(openAs(Probe)).then(arrive)
    .expect(not(noValueStays({ ...view(state), isClosed: true })))
}
