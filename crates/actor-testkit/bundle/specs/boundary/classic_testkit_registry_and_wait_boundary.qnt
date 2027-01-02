// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the Classic test kit and the code and the events of a test (#4224).
//
// Pekko's `TestEventListener` is an actor. It alone reads and writes its filters, so an event whose
// methods take their time keeps nobody from the counts. The port keeps the filters in a registry that
// any thread reads, so it holds its lock only while none of the code of the test runs.
//
// A subclass of a cause is declared with two names of types that the test chooses. Converting one of
// them may panic while the other one is not converted yet, and its `Drop` may panic as well. Two
// panics at once end the process, so the kit keeps the panic of that drop inside.
//
// `awaitAssert` fails without another wait once the next wait would reach its deadline. `receiveWhile`
// with a `max` of its own waits that long, also past the end of the block of `within` around it. The
// listener turns a `Dropped` of the event stream into a warning.
//
// An `intercept` of Pekko gives its filters a leeway before it removes them. The event that another
// thread offers may be in the middle of its answer when the code of the intercept ends. The registry
// lists such an offer, and the intercept waits until the offer is over or the leeway is. An offer of
// its own thread cannot end before the intercept does, so it is not awaited. An event that panics ends
// its offer as well.
//
// A step makes one call on a real test kit. Only an offer of another thread stays open between steps.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:107-138, testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:557-609, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:268-280, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:329-358, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:786-815, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
// spec: testkit/src/test/scala/org/apache/pekko/testkit/TestTimeSpec.scala:36-43, testkit/src/test/scala/org/apache/pekko/testkit/PekkoSpecSpec.scala:97
// Differences: an intercept waits for the offers that are open, while Pekko asks its count again and
// again until the leeway is over. The names of a declared subclass stand for the classes of the JVM, and a name may panic
// as it is converted or dropped, which a class and the garbage collector never do.
module classic_testkit_registry_and_wait_rules {
  // fraktor-added: the three functions that declare a subclass, from the spec down to the hierarchy.
  type Layer = Spec | Registry | Hierarchy

  // fraktor-added: what goes wrong in a declaration: nothing, the conversion of either name, or the
  // system of the spec has a sink that is no registry.
  type Trouble = Fine | ChildPanics | ParentPanics | RegistryMissing

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:346-354
  // The assertion fails and the deadline leaves no time for a wait, or it holds after a wait.
  type Assertion = NeverHolds | HoldsAfterAWait

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:275-280
  // `receiveWhile` takes the time that is left in the block of `within`, or a `max` of its own.
  type Limit = LimitOfTheBlock | OwnLimit

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:107-110
  // The leeway of an intercept outlasts the offer, or it is over before the offer is.
  type Leeway = Ample | Brief

  // fraktor-added: how an offer ends: the event matches a filter, or it panics.
  type Ending = Matches | Panics

  // fraktor-added: the offer of an event to the filters.
  type Offer = NotOffered | InFlight | Matched | Panicked

  // fraktor-added: an intercept whose code is over: it waits for the offer, or it is back, and then it
  // used up its leeway or not.
  type Intercept = NotStarted | AwaitsOffer | Returned | GaveUp

  // fraktor-added: one call of the test. `dropPanics` tells whether the drop of a name panics that is not
  // converted yet. No rule depends on it.
  type Call =
    | NoCall
    | PublishesEvent
    | DeclaresSubclass({ layer: Layer, trouble: Trouble, dropPanics: bool })
    | AwaitsAssertion(Assertion)
    | ReceivesWhile(Limit)
    | ReportsDropped(bool)
    | BeginsOffer
    | ClosesIntercept(Leeway)
    | EndsOffer(Ending)
    | InterceptsInItsOwnEvent

  // fraktor-added: what the test hears of its call.
  type Told = Nothing | Value | CodePanic | KitFailure | DropPanic

  // fraktor-added: what a call shows outside. `waited` tells whether another thread had to wait for a
  // count while code of the test ran. `dropped` counts the names that are gone. `declared` tells
  // whether the filters know the subclass. `ran` tells whether the system ran during the call. `picked`
  // counts the messages and `warned` the warnings. `goesOn` tells whether the process is alive. `offer` and
  // `intercept` tell how far these two are, and `counted` is the count that the intercept reads at its end.
  type Contract = {
    call: Call,
    waited: bool,
    told: Told,
    dropped: int,
    declared: bool,
    ran: bool,
    picked: int,
    warned: int,
    goesOn: bool,
    offer: Offer,
    intercept: Intercept,
    counted: int,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:560-609
  // No code of the test keeps a reader of the counts waiting.
  pure def nobodyWaits(c: Contract): bool = not(c.waited)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:346
  // The test hears the first failure of its call alone, whatever the drops behind it do.
  pure def testHearsTheFirstFailure(c: Contract): bool = match c.call {
    | NoCall => c.told == Nothing
    | DeclaresSubclass(d) => match d.trouble {
      | Fine => c.told == Value
      | RegistryMissing => c.told == KitFailure
      | _ => c.told == CodePanic
    }
    | EndsOffer(e) => c.told == (if (e == Panics) CodePanic else Value)
    | AwaitsAssertion(a) => c.told == (if (a == NeverHolds) CodePanic else Value)
    | _ => c.told == Value
  }

  // fraktor-added: a declaration owns its two names, so each goes once. A failed one declares nothing.
  pure def namesGoOnce(c: Contract): bool = match c.call {
    | DeclaresSubclass(d) => c.dropped == 2 and c.declared == (d.trouble == Fine)
    | _ => c.dropped == 0 and not(c.declared)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:346-354
  // The system runs only in a wait between two attempts, and there is none before the last failure.
  pure def systemRunsOnlyInAWait(c: Contract): bool =
    c.ran == (c.call == AwaitsAssertion(HoldsAfterAWait))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:788-795
  // A message that comes after the block but within the `max` of the call is picked.
  pure def ownLimitCounts(c: Contract): bool = c.picked == (if (c.call == ReceivesWhile(OwnLimit)) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:585-588
  // A `Dropped` gives one warning, with and without a sender.
  pure def droppedWarnsOnce(c: Contract): bool = match c.call {
    | ReportsDropped(_) => c.warned == 1
    | _ => c.warned == 0
  }

  // fraktor-added: an intercept waits for an open offer of another thread, and only within its leeway.
  // No other call leaves it waiting, so neither a match nor a panic is waited for once it is over.
  pure def waitsOnlyForAnOpenOffer(c: Contract): bool =
    (c.intercept == AwaitsOffer) == (c.call == ClosesIntercept(Ample)) and
      (c.intercept == AwaitsOffer implies c.offer == InFlight)

  // fraktor-added: an intercept gives up only while an offer of another thread stays open.
  pure def givesUpOnlyOnAnOpenOffer(c: Contract): bool = match c.call {
    | ClosesIntercept(l) => (c.intercept == GaveUp) == (l == Brief)
    | EndsOffer(_) => c.intercept == Returned or c.intercept == GaveUp
    | InterceptsInItsOwnEvent => c.intercept == Returned
    | _ => c.intercept == NotStarted
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:107-110
  // The intercept that waited reads the match of the offer. One that gave up, or that runs in the event
  // itself, is over before that match.
  pure def interceptReadsTheMatch(c: Contract): bool = {
    val awaited = c.intercept == Returned and c.call != InterceptsInItsOwnEvent
    c.counted == (if (awaited and c.offer == Matched) 1 else 0)
  }

  // fraktor-added: all rules together. A failed call fails its own test alone.
  pure def contractHolds(c: Contract): bool = and {
    nobodyWaits(c),
    testHearsTheFirstFailure(c),
    namesGoOnce(c),
    systemRunsOnlyInAWait(c),
    ownLimitCounts(c),
    droppedWarnsOnce(c),
    waitsOnlyForAnOpenOffer(c),
    givesUpOnlyOnAnOpenOffer(c),
    interceptReadsTheMatch(c),
    c.goesOn,
  }
}

module classic_testkit_registry_and_wait_boundary {
  import classic_testkit_registry_and_wait_rules.*

  // fraktor-added: every function that declares a subclass.
  pure val LAYERS: Set[Layer] = Set(Spec, Registry, Hierarchy)

  // fraktor-added: everything that can go wrong in a declaration.
  pure val TROUBLES: Set[Trouble] = Set(Fine, ChildPanics, ParentPanics, RegistryMissing)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:788
  // The block ends at once, the message comes later, and the `max` of the call ends after both.
  pure val TIMES = { blockEnds: 0, messageComes: 1, ownLimitEnds: 2 }

  // fraktor-added: one call and what it has shown.
  type State = {
    call: Call,
    waited: bool,
    told: Told,
    dropped: int,
    declared: bool,
    ran: bool,
    picked: int,
    warned: int,
    goesOn: bool,
    offer: Offer,
    intercept: Intercept,
    counted: int,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no call has been made.
  pure val initial: State = {
    call: NoCall,
    waited: false,
    told: Nothing,
    dropped: 0,
    declared: false,
    ran: false,
    picked: 0,
    warned: 0,
    goesOn: true,
    offer: NotOffered,
    intercept: NotStarted,
    counted: 0,
  }

  // fraktor-added: the state shows every field of the contract as it is.
  pure def view(s: State): Contract = s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:569
  // The registry copies its filters, asks the event without its lock, and counts the match.
  pure def published: State = { ...initial, call: PublishesEvent, told: Value }

  // fraktor-added: the child is converted first and the parent second, both without the lock. What is
  // not converted goes with the call, and only two converted names reach the hierarchy.
  pure def declaredBy(layer: Layer, trouble: Trouble, dropPanics: bool): State = {
    val converted = match trouble {
      | Fine => 2
      | ParentPanics => 1
      | _ => 0
    }
    {
      ...initial,
      call: DeclaresSubclass({ layer: layer, trouble: trouble, dropPanics: dropPanics }),
      told: if (trouble == RegistryMissing) KitFailure else if (converted == 2) Value else CodePanic,
      dropped: converted + (2 - converted),
      declared: converted == 2,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:333-357
  // The assertion runs, and the system runs in each wait for the next attempt.
  pure def awaited(assertion: Assertion): State = {
    val waits = if (assertion == NeverHolds) 0 else 1
    {
      ...initial,
      call: AwaitsAssertion(assertion),
      told: if (waits == 0) CodePanic else Value,
      ran: waits > 0,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:786-815
  // The call stops at its limit, which is the end of the block only without a `max`.
  pure def received(limit: Limit): State = {
    val stop = if (limit == OwnLimit) TIMES.ownLimitEnds else TIMES.blockEnds
    {
      ...initial,
      call: ReceivesWhile(limit),
      told: Value,
      picked: if (TIMES.messageComes <= stop) 1 else 0,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:564-588
  // The listener is subscribed to `Dropped` and offers one warning to the filters.
  pure def reported(hasSender: bool): State =
    { ...initial, call: ReportsDropped(hasSender), told: Value, warned: 1 }

  // fraktor-added: another thread offers an event, which has not answered yet.
  pure def begun: State = { ...initial, call: BeginsOffer, told: Value, offer: InFlight }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:107-110
  // The code of the intercept is over while the offer `s` is open.
  pure def closed(s: State, leeway: Leeway): State =
    { ...s, call: ClosesIntercept(leeway), intercept: if (leeway == Ample) AwaitsOffer else GaveUp }

  // fraktor-added: the offer `s` ends. The match counts, the offer leaves the list, and an intercept that
  // waits wakes up. One that gave up has read its count before.
  pure def ended(s: State, ending: Ending): State = {
    val awaited = s.intercept == AwaitsOffer
    {
      ...s,
      call: EndsOffer(ending),
      told: if (ending == Panics) CodePanic else Value,
      offer: if (ending == Panics) Panicked else Matched,
      intercept: if (awaited) Returned else s.intercept,
      counted: if (awaited and ending == Matches) 1 else 0,
    }
  }

  // fraktor-added: the event runs an intercept as it answers, and matches after it.
  pure def nested: State =
    { ...initial, call: InterceptsInItsOwnEvent, told: Value, offer: Matched, intercept: Returned }

  // fraktor-added: no offer of another thread is open.
  pure def nothingInFlight(s: State): bool = s.offer != InFlight

  // fraktor-added: no call has been made.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:569
  // An event whose `level` has another thread read a count is published.
  action publish: bool = all { nothingInFlight(state), state' = published }

  // fraktor-added: a subclass is declared. Only the spec looks for a registry.
  action declare(layer: Layer, trouble: Trouble, dropPanics: bool): bool = all {
    nothingInFlight(state),
    trouble == RegistryMissing implies layer == Spec,
    state' = declaredBy(layer, trouble, dropPanics),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:329-358
  // `awaitAssert` runs while a message waits for its actor.
  action awaitAssert(assertion: Assertion): bool = all { nothingInFlight(state), state' = awaited(assertion) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:786-815
  // `receiveWhile` runs in a block of `within` that is over.
  action receiveWhile(limit: Limit): bool = all { nothingInFlight(state), state' = received(limit) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:585-588
  // A `Dropped` comes on the event stream.
  action reportDropped(hasSender: bool): bool = all { nothingInFlight(state), state' = reported(hasSender) }

  // fraktor-added: another thread begins to offer an event, which answers only later.
  action beginOffer: bool = all { nothingInFlight(state), state' = begun }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:126-138
  // The code of an intercept ends while the offer is open.
  action closeIntercept(leeway: Leeway): bool = all {
    state.offer == InFlight,
    state.intercept == NotStarted,
    state' = closed(state, leeway),
  }

  // fraktor-added: the event of the other thread answers behind the end of the code of the intercept.
  action endOffer(ending: Ending): bool = all {
    state.offer == InFlight,
    state.intercept != NotStarted,
    state' = ended(state, ending),
  }

  // fraktor-added: an event runs an intercept on the thread that offers the event.
  action interceptInOwnEvent: bool = all { nothingInFlight(state), state' = nested }

  // fraktor-added: next-state relation of the model. Every call ends in each way that it can.
  action step: bool = any {
    publish,
    nondet layer = LAYERS.oneOf()
    nondet trouble = TROUBLES.oneOf()
    nondet dropPanics = Bool.oneOf()
    declare(layer, trouble, dropPanics),
    nondet assertion = Set(NeverHolds, HoldsAfterAWait).oneOf()
    awaitAssert(assertion),
    nondet limit = Set(LimitOfTheBlock, OwnLimit).oneOf()
    receiveWhile(limit),
    nondet hasSender = Bool.oneOf()
    reportDropped(hasSender),
    beginOffer,
    nondet leeway = Set(Ample, Brief).oneOf()
    closeIntercept(leeway),
    nondet ending = Set(Matches, Panics).oneOf()
    endOffer(ending),
    interceptInOwnEvent,
  }

  // fraktor-added: negative control, the registry asks the event with its lock held.
  action mutantEventKeepsTheLock: bool = state' = { ...published, waited: true }

  // fraktor-added: negative control, the registry converts the names with its lock held.
  action mutantConversionKeepsTheLock: bool = {
    nondet layer = Set(Spec, Registry).oneOf()
    state' = { ...declaredBy(layer, Fine, true), waited: true }
  }

  // fraktor-added: negative control, the drop of the parent panics while the conversion of the child
  // unwinds, which ends the process. Nobody hears of anything.
  action mutantPanicsMeet: bool = {
    nondet layer = LAYERS.oneOf()
    state' = { ...declaredBy(layer, ChildPanics, true), told: Nothing, goesOn: false }
  }

  // fraktor-added: negative control, the system runs once more before the last failure is thrown.
  action mutantExtraWait: bool = state' = { ...awaited(NeverHolds), ran: true }

  // fraktor-added: negative control, the end of the block cuts the `max` of the call.
  action mutantBlockCutsTheLimit: bool = state' = { ...received(OwnLimit), picked: 0 }

  // fraktor-added: negative control, the listener is not subscribed to `Dropped`.
  action mutantDroppedIsSilent: bool = {
    nondet hasSender = Bool.oneOf()
    state' = { ...reported(hasSender), warned: 0 }
  }

  // fraktor-added: negative control, the intercept reads its counts at once and leaves the offer behind.
  action mutantWaitIsSkipped: bool = all {
    state.offer == InFlight,
    state' = { ...closed(state, Ample), intercept: Returned },
  }

  // fraktor-added: negative control, the intercept waits on when its leeway is over.
  action mutantLeewayIsIgnored: bool = all {
    state.offer == InFlight,
    state' = { ...closed(state, Brief), intercept: AwaitsOffer },
  }

  // fraktor-added: negative control, the intercept wakes up before the match counts.
  action mutantWakesBeforeTheCount: bool = all {
    state.intercept == AwaitsOffer,
    state' = { ...ended(state, Matches), counted: 0 },
  }

  // fraktor-added: negative control, the offer of an event that panics stays in the list.
  action mutantPanicKeepsTheOffer: bool = all {
    state.intercept == AwaitsOffer,
    state' = { ...ended(state, Panics), intercept: AwaitsOffer },
  }

  // fraktor-added: negative control, the intercept waits for the event that it runs in.
  action mutantOwnOfferIsAwaited: bool = state' = { ...nested, intercept: GaveUp }

  // fraktor-added: the way to a broken end of the code of an intercept.
  action stepToSkippedWait: bool = any { beginOffer, mutantWaitIsSkipped }

  // fraktor-added: the way to a broken end of the leeway.
  action stepToIgnoredLeeway: bool = any { beginOffer, mutantLeewayIsIgnored }

  // fraktor-added: the way to a match that is lost.
  action stepToEarlyWake: bool = any {
    beginOffer,
    nondet leeway = Set(Ample).oneOf()
    closeIntercept(leeway),
    mutantWakesBeforeTheCount,
  }

  // fraktor-added: the way to a panic that leaves its offer.
  action stepToKeptOffer: bool = any {
    beginOffer,
    nondet leeway = Set(Ample).oneOf()
    closeIntercept(leeway),
    mutantPanicKeepsTheOffer,
  }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = contractKept

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:569
  // A count is read while an event answers.
  run eventLeavesTheLockTest = init
    .then(publish)
    .expect(not(state.waited) and state.told == Value and invariant)

  // fraktor-added: the test hears of the conversion and not of the other name.
  run conversionPanicsTest = init
    .then(declare(Spec, ChildPanics, true))
    .expect(state.told == CodePanic and state.dropped == 2 and not(state.declared) and invariant)
    .then(declare(Registry, ParentPanics, true))
    .expect(state.told == CodePanic and state.dropped == 2 and not(state.declared) and invariant)
    .then(declare(Hierarchy, Fine, true))
    .expect(state.told == Value and state.dropped == 2 and state.declared and invariant)

  // fraktor-added: only the spec can miss its registry, and it says so.
  run registryIsMissingTest = init
    .then(declare(Spec, RegistryMissing, true))
    .expect(state.told == KitFailure and state.dropped == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/test/scala/org/apache/pekko/testkit/TestTimeSpec.scala:36-43
  // `awaitAssert` throws the last failure at once.
  run lastFailureComesAtOnceTest = init
    .then(awaitAssert(NeverHolds))
    .expect(state.told == CodePanic and not(state.ran) and invariant)
    .then(awaitAssert(HoldsAfterAWait))
    .expect(state.told == Value and state.ran and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/test/scala/org/apache/pekko/testkit/PekkoSpecSpec.scala:97
  // A `max` of its own outlives the block.
  run ownLimitOutlivesTheBlockTest = init
    .then(receiveWhile(OwnLimit))
    .expect(state.picked == 1 and invariant)
    .then(receiveWhile(LimitOfTheBlock))
    .expect(state.picked == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:585-588
  // Both forms of `Dropped` give a warning.
  run droppedWarnsTest = init
    .then(reportDropped(true))
    .expect(state.warned == 1 and invariant)
    .then(reportDropped(false))
    .expect(state.warned == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:107-138
  // The match of an open offer wakes the intercept, which reads it.
  run offerWakesTheInterceptTest = init
    .then(beginOffer)
    .expect(state.offer == InFlight and invariant)
    .then(closeIntercept(Ample))
    .expect(state.intercept == AwaitsOffer and invariant)
    .then(endOffer(Matches))
    .expect(state.intercept == Returned and state.counted == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:107-110
  // The leeway ends first, and the match comes too late.
  run leewayEndsTheWaitTest = init
    .then(beginOffer)
    .then(closeIntercept(Brief))
    .expect(state.intercept == GaveUp and state.offer == InFlight and invariant)
    .then(endOffer(Matches))
    .expect(state.intercept == GaveUp and state.counted == 0 and invariant)

  // fraktor-added: an event that panics wakes the intercept, and nothing counts.
  run panicEndsTheOfferTest = init
    .then(beginOffer)
    .then(closeIntercept(Ample))
    .then(endOffer(Panics))
    .expect(state.told == CodePanic and state.intercept == Returned and state.counted == 0 and invariant)
    .then(publish)
    .expect(invariant)

  // fraktor-added: an intercept in an event does not wait for that event.
  run ownOfferIsNotAwaitedTest = init
    .then(interceptInOwnEvent)
    .expect(state.intercept == Returned and state.counted == 0 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantWaitIsSkippedTest = init.then(beginOffer).then(mutantWaitIsSkipped).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantLeewayIsIgnoredTest = init.then(beginOffer).then(mutantLeewayIsIgnored).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantWakesBeforeTheCountTest = init
    .then(beginOffer)
    .then(closeIntercept(Ample))
    .then(mutantWakesBeforeTheCount)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantPanicKeepsTheOfferTest = init
    .then(beginOffer)
    .then(closeIntercept(Ample))
    .then(mutantPanicKeepsTheOffer)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantOwnOfferIsAwaitedTest = init.then(mutantOwnOfferIsAwaited).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantEventKeepsTheLockTest = init.then(mutantEventKeepsTheLock).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantConversionKeepsTheLockTest = init.then(mutantConversionKeepsTheLock).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantPanicsMeetTest = init.then(mutantPanicsMeet).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantExtraWaitTest = init.then(mutantExtraWait).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantBlockCutsTheLimitTest = init.then(mutantBlockCutsTheLimit).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantDroppedIsSilentTest = init.then(mutantDroppedIsSilent).expect(not(invariant))
}
