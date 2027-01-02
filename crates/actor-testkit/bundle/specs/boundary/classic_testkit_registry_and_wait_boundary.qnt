// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the Classic test kit and the code and the events of a test (#4224, #4240).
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
// An `intercept` of Pekko waits for the count of its own filter: it is over at once when the filter checks
// no count or has its matches, it fails at once with one match too many, and else it waits until the match
// comes or its leeway ends. Nothing else ends the wait or makes it longer. The event of another thread may
// be in the middle of its answer when the code of the intercept ends, or it may begin only then. An event
// that the filter does not take, one that only the sink gets, and one that panics do not count.
//
// A step makes one call on a real test kit. Only an intercept on a thread of its own and the offer of
// another thread stay open between steps. The model reads the count of the filter of that intercept.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:89-138, testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:557-609, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:268-280, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:329-358, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:786-815, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-863
// spec: testkit/src/test/scala/org/apache/pekko/testkit/TestTimeSpec.scala:36-43, testkit/src/test/scala/org/apache/pekko/testkit/PekkoSpecSpec.scala:97
// Differences: the names of a declared subclass stand for the classes of the JVM, and a name may panic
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:87-92
  // The `occurrences` of the filter of an intercept: no count is checked, or one match is expected.
  type Wanted = AnyNumber | Once

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:107-110
  // The leeway of an intercept is not over while the test runs, or it is soon over.
  type Leeway = Ample | Brief

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:100-105
  // The event that another thread offers: the filter takes it, its text is another one, or it goes to the
  // sink and not to the event stream.
  type Kind = Expected | OtherText | OfTheSink

  // fraktor-added: how an offer ends: the event answers the filters, or it panics.
  type Ending = Answers | Panics

  // fraktor-added: the offer of an event to the filters.
  type Offer = NotOffered | InFlight | Answered | Panicked

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:126-138
  // An intercept: its code runs, it waits for its match, it returned the value of its code, its leeway was
  // over without the match, or it had one match too many.
  type Intercept = NotStarted | Open | AwaitsMatch | Returned | TimedOut | TooMany

  // fraktor-added: one call of the test. `dropPanics` tells whether the drop of a name panics that is not
  // converted yet. No rule depends on it.
  type Call =
    | NoCall
    | PublishesEvent
    | DeclaresSubclass({ layer: Layer, trouble: Trouble, dropPanics: bool })
    | AwaitsAssertion(Assertion)
    | ReceivesWhile(Limit)
    | ReportsDropped(bool)
    | OpensIntercept
    | BeginsOffer
    | ClosesIntercept
    | EndsOffer(Ending)
    | InterceptsInItsOwnEvent

  // fraktor-added: what the test hears of its call.
  type Told = Nothing | Value | CodePanic | KitFailure | DropPanic

  // fraktor-added: what a call shows outside. `waited` tells whether another thread had to wait for a
  // count while code of the test ran. `dropped` counts the names that are gone. `declared` tells
  // whether the filters know the subclass. `ran` tells whether the system ran during the call. `picked`
  // counts the messages and `warned` the warnings. `goesOn` tells whether the process is alive. `wanted` and
  // `leeway` belong to the last intercept and `kind` to the last offer. `offer` and `intercept` tell how far
  // these two are. `counted` is the count of the filter of the intercept, and stays as it was at its end.
  // `due` is the number of events that had to count.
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
    wanted: Wanted,
    leeway: Leeway,
    kind: Kind,
    offer: Offer,
    intercept: Intercept,
    counted: int,
    due: int,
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:100-110
  // Only an event that the filter takes counts, and only until its intercept is over.
  pure def onlyExpectedEventsCount(c: Contract): bool = c.counted == c.due

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:107-110
  // Behind the end of its code, an intercept waits exactly while its one match is missing and its leeway is
  // not over. No offer appears in this rule: an open one does not make the wait longer, and the end of one
  // does not make it shorter.
  pure def waitsOnlyForItsMatch(c: Contract): bool = match c.intercept {
    | AwaitsMatch => c.wanted == Once and c.counted == 0 and c.leeway == Ample
    | TimedOut => c.wanted == Once and c.counted == 0 and c.leeway == Brief
    | TooMany => c.wanted == Once and c.counted > 1
    | Returned => c.wanted == AnyNumber or c.counted == 1
    | _ => true
  }

  // fraktor-added: only the calls around an intercept show one, and the end of its code ends `Open`.
  pure def interceptBelongsToItsCalls(c: Contract): bool = match c.call {
    | OpensIntercept => c.intercept == Open
    | BeginsOffer => c.intercept == Open or c.intercept == AwaitsMatch
    | ClosesIntercept => c.intercept != NotStarted and c.intercept != Open
    | EndsOffer(_) => c.intercept != NotStarted
    | InterceptsInItsOwnEvent => c.intercept == Returned
    | _ => c.intercept == NotStarted
  }

  // fraktor-added: all rules together. A failed call fails its own test alone.
  pure def contractHolds(c: Contract): bool = and {
    nobodyWaits(c),
    testHearsTheFirstFailure(c),
    namesGoOnce(c),
    systemRunsOnlyInAWait(c),
    ownLimitCounts(c),
    droppedWarnsOnce(c),
    onlyExpectedEventsCount(c),
    waitsOnlyForItsMatch(c),
    interceptBelongsToItsCalls(c),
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:87-92
  // Both kinds of `occurrences`.
  pure val WANTED: Set[Wanted] = Set(AnyNumber, Once)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:107-110
  // Both leeways.
  pure val LEEWAYS: Set[Leeway] = Set(Ample, Brief)

  // fraktor-added: every event of another thread.
  pure val KINDS: Set[Kind] = Set(Expected, OtherText, OfTheSink)

  // fraktor-added: both ends of an offer.
  pure val ENDINGS: Set[Ending] = Set(Answers, Panics)

  // fraktor-added: one match more than `Once` shows a surplus.
  pure val MOST_MATCHES: int = 2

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
    wanted: Wanted,
    leeway: Leeway,
    kind: Kind,
    offer: Offer,
    intercept: Intercept,
    counted: int,
    due: int,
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
    wanted: AnyNumber,
    leeway: Ample,
    kind: Expected,
    offer: NotOffered,
    intercept: NotStarted,
    counted: 0,
    due: 0,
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:126-130
  // An intercept mutes its filter and runs its code.
  pure def opened(wanted: Wanted, leeway: Leeway): State =
    { ...initial, call: OpensIntercept, told: Value, wanted: wanted, leeway: leeway, intercept: Open }

  // fraktor-added: another thread offers an event, which has not answered yet.
  pure def begun(s: State, kind: Kind): State =
    { ...s, call: BeginsOffer, told: Value, kind: kind, offer: InFlight }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:107-110
  // `awaitDone` looks at the count of its filter behind the end of the code.
  pure def closed(s: State): State = {
    val end =
      if (s.wanted == AnyNumber or s.counted == 1) Returned
      else if (s.counted > 1) TooMany
      else if (s.leeway == Ample) AwaitsMatch
      else TimedOut
    { ...s, call: ClosesIntercept, told: Value, intercept: end }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:100-110
  // The offer ends. Its match counts while the filter is armed, and it ends the wait.
  pure def ended(s: State, ending: Ending): State = {
    val armed = s.intercept == Open or s.intercept == AwaitsMatch
    val matches = if (armed and ending == Answers and s.kind == Expected) 1 else 0
    {
      ...s,
      call: EndsOffer(ending),
      told: if (ending == Panics) CodePanic else Value,
      offer: if (ending == Panics) Panicked else Answered,
      intercept: if (s.intercept == AwaitsMatch and matches == 1) Returned else s.intercept,
      counted: s.counted + matches,
      due: s.due + matches,
    }
  }

  // fraktor-added: the event runs an intercept as it answers, and matches after it.
  pure def nested: State =
    { ...initial, call: InterceptsInItsOwnEvent, told: Value, offer: Answered, intercept: Returned }

  // fraktor-added: the filter of an intercept is armed.
  pure def isArmed(s: State): bool = s.intercept == Open or s.intercept == AwaitsMatch

  // fraktor-added: neither an intercept nor an offer of another thread is open.
  pure def nothingInFlight(s: State): bool = s.offer != InFlight and not(isArmed(s))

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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:126-130
  // An intercept begins on a thread of its own.
  action openIntercept(wanted: Wanted, leeway: Leeway): bool = all {
    nothingInFlight(state),
    state' = opened(wanted, leeway),
  }

  // fraktor-added: another thread begins to offer an event, which answers only later. The code of the
  // intercept runs, or it is over and the match is to come.
  action beginOffer(kind: Kind): bool = all {
    isArmed(state),
    state.offer != InFlight,
    state.counted < MOST_MATCHES,
    state' = begun(state, kind),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:130-137
  // The code of the intercept ends, with and without an open offer.
  action closeIntercept: bool = all { state.intercept == Open, state' = closed(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:100-110
  // The event of the other thread answers or panics, before or behind the end of the code of the intercept.
  action endOffer(ending: Ending): bool = all { state.offer == InFlight, state' = ended(state, ending) }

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
    stepIntercept,
    interceptInOwnEvent,
  }

  // fraktor-added: next-state relation of the calls around an intercept with a thread of its own.
  action stepIntercept: bool = any {
    nondet wanted = WANTED.oneOf()
    nondet leeway = LEEWAYS.oneOf()
    openIntercept(wanted, leeway),
    nondet kind = KINDS.oneOf()
    beginOffer(kind),
    closeIntercept,
    nondet ending = ENDINGS.oneOf()
    endOffer(ending),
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

  // fraktor-added: negative control, the intercept reads its count once and misses the match to come.
  action mutantWaitIsSkipped: bool = all {
    state.intercept == Open,
    state' = { ...closed(state), intercept: TimedOut },
  }

  // fraktor-added: negative control, the intercept waits on when its leeway is over.
  action mutantLeewayIsIgnored: bool = all {
    state.intercept == Open,
    state' = { ...closed(state), intercept: AwaitsMatch },
  }

  // fraktor-added: negative control, an intercept that is done waits for the offer of an event that its
  // filter does not take.
  action mutantOtherOfferIsAwaited: bool = all {
    state.offer == InFlight,
    state' = { ...closed(state), intercept: AwaitsMatch },
  }

  // fraktor-added: negative control, the end of an event that the filter does not take ends the wait.
  action mutantOtherOfferEndsTheWait: bool = all {
    state.offer == InFlight,
    state' = { ...ended(state, Answers), intercept: TimedOut },
  }

  // fraktor-added: negative control, an event that the filter does not take counts.
  action mutantOtherEventCounts: bool = all {
    state.offer == InFlight,
    state' = { ...ended(state, Answers), counted: 1 },
  }

  // fraktor-added: negative control, the match of an event that began behind the end of the code is lost.
  action mutantFutureMatchIsLost: bool = all {
    state.offer == InFlight,
    state' = { ...ended(state, Answers), intercept: AwaitsMatch, counted: 0 },
  }

  // fraktor-added: negative control, an event that panics counts.
  action mutantPanicCounts: bool = all {
    state.offer == InFlight,
    state' = { ...ended(state, Panics), counted: 1 },
  }

  // fraktor-added: negative control, a match too many ends the intercept well.
  action mutantSurplusIsSilent: bool = all {
    state.counted == MOST_MATCHES,
    state' = { ...closed(state), intercept: Returned },
  }

  // fraktor-added: negative control, the intercept waits for the event that it runs in.
  action mutantOwnOfferIsAwaited: bool = state' = { ...nested, intercept: TimedOut }

  // fraktor-added: the way to a wait that does not begin.
  action stepToSkippedWait: bool = any {
    nondet wanted = Set(Once).oneOf()
    nondet leeway = Set(Ample).oneOf()
    all { state.intercept == NotStarted, openIntercept(wanted, leeway) },
    mutantWaitIsSkipped,
  }

  // fraktor-added: the way to a wait that does not end.
  action stepToIgnoredLeeway: bool = any {
    nondet wanted = Set(Once).oneOf()
    nondet leeway = Set(Brief).oneOf()
    all { state.intercept == NotStarted, openIntercept(wanted, leeway) },
    mutantLeewayIsIgnored,
  }

  // fraktor-added: the way to a wait for an offer that does not matter.
  action stepToAwaitedOffer: bool = any {
    nondet wanted = Set(AnyNumber).oneOf()
    nondet leeway = Set(Ample).oneOf()
    all { state.intercept == NotStarted, openIntercept(wanted, leeway) },
    nondet kind = Set(OtherText, OfTheSink).oneOf()
    all { state.intercept == Open, beginOffer(kind) },
    mutantOtherOfferIsAwaited,
  }

  // fraktor-added: the way to a wait that the end of another offer ends.
  action stepToEndedWait: bool = any {
    nondet wanted = Set(Once).oneOf()
    nondet leeway = Set(Ample).oneOf()
    all { state.intercept == NotStarted, openIntercept(wanted, leeway) },
    closeIntercept,
    nondet kind = Set(OtherText, OfTheSink).oneOf()
    all { state.intercept == AwaitsMatch, beginOffer(kind) },
    mutantOtherOfferEndsTheWait,
  }

  // fraktor-added: the way to the count of an event that the filter does not take.
  action stepToCountedOther: bool = any {
    nondet wanted = Set(Once).oneOf()
    nondet leeway = Set(Ample).oneOf()
    all { state.intercept == NotStarted, openIntercept(wanted, leeway) },
    nondet kind = Set(OtherText, OfTheSink).oneOf()
    all { state.intercept == Open, beginOffer(kind) },
    mutantOtherEventCounts,
  }

  // fraktor-added: the way to a match that is lost.
  action stepToLostMatch: bool = any {
    nondet wanted = Set(Once).oneOf()
    nondet leeway = Set(Ample).oneOf()
    all { state.intercept == NotStarted, openIntercept(wanted, leeway) },
    closeIntercept,
    nondet kind = Set(Expected).oneOf()
    all { state.intercept == AwaitsMatch, beginOffer(kind) },
    mutantFutureMatchIsLost,
  }

  // fraktor-added: the way to the count of an event that panics.
  action stepToCountedPanic: bool = any {
    nondet wanted = Set(Once).oneOf()
    nondet leeway = Set(Ample).oneOf()
    all { state.intercept == NotStarted, openIntercept(wanted, leeway) },
    nondet kind = Set(Expected).oneOf()
    all { state.intercept == Open, beginOffer(kind) },
    mutantPanicCounts,
  }

  // fraktor-added: the way to a surplus that nobody hears of.
  action stepToSilentSurplus: bool = any {
    nondet wanted = Set(Once).oneOf()
    nondet leeway = Set(Ample).oneOf()
    all { state.intercept == NotStarted, openIntercept(wanted, leeway) },
    nondet kind = Set(Expected).oneOf()
    beginOffer(kind),
    nondet ending = Set(Answers).oneOf()
    endOffer(ending),
    mutantSurplusIsSilent,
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:107-110
  // The match of an open offer ends the wait.
  run offerEndsTheWaitTest = init
    .then(openIntercept(Once, Ample))
    .then(beginOffer(Expected))
    .then(closeIntercept)
    .expect(state.intercept == AwaitsMatch and invariant)
    .then(endOffer(Answers))
    .expect(state.intercept == Returned and state.counted == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:107-110
  // The match may begin behind the end of the code, also when another event has answered by then.
  run futureMatchCountsTest = init
    .then(openIntercept(Once, Ample))
    .then(beginOffer(OfTheSink))
    .then(closeIntercept)
    .expect(state.intercept == AwaitsMatch and invariant)
    .then(endOffer(Answers))
    .expect(state.intercept == AwaitsMatch and state.counted == 0 and invariant)
    .then(beginOffer(Expected))
    .then(endOffer(Answers))
    .expect(state.intercept == Returned and state.counted == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:108-109
  // A filter that is done, or that checks no count, does not wait for an offer.
  run doneFilterDoesNotWaitTest = init
    .then(openIntercept(Once, Ample))
    .then(beginOffer(Expected))
    .then(endOffer(Answers))
    .then(beginOffer(OfTheSink))
    .then(closeIntercept)
    .expect(state.intercept == Returned and state.offer == InFlight and invariant)
    .then(endOffer(Answers))
    .then(openIntercept(AnyNumber, Ample))
    .then(beginOffer(Expected))
    .then(closeIntercept)
    .expect(state.intercept == Returned and state.offer == InFlight and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:107-110
  // The leeway ends first, and the match comes too late.
  run leewayEndsTheWaitTest = init
    .then(openIntercept(Once, Brief))
    .then(beginOffer(Expected))
    .then(closeIntercept)
    .expect(state.intercept == TimedOut and state.offer == InFlight and invariant)
    .then(endOffer(Answers))
    .expect(state.intercept == TimedOut and state.counted == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:134-135
  // Two matches are one too many, and the intercept does not wait.
  run surplusFailsTest = init
    .then(openIntercept(Once, Ample))
    .then(beginOffer(Expected))
    .then(endOffer(Answers))
    .then(beginOffer(Expected))
    .then(endOffer(Answers))
    .then(closeIntercept)
    .expect(state.intercept == TooMany and state.counted == 2 and invariant)

  // fraktor-added: an event that panics does not count, and the intercept waits on.
  run panicDoesNotCountTest = init
    .then(openIntercept(Once, Ample))
    .then(closeIntercept)
    .then(beginOffer(Expected))
    .then(endOffer(Panics))
    .expect(state.told == CodePanic and state.intercept == AwaitsMatch and state.counted == 0 and invariant)

  // fraktor-added: an intercept in an event does not wait for that event.
  run ownOfferIsNotAwaitedTest = init
    .then(interceptInOwnEvent)
    .expect(state.intercept == Returned and state.counted == 0 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantWaitIsSkippedTest = init
    .then(openIntercept(Once, Ample))
    .then(mutantWaitIsSkipped)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantLeewayIsIgnoredTest = init
    .then(openIntercept(Once, Brief))
    .then(mutantLeewayIsIgnored)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantOtherOfferIsAwaitedTest = init
    .then(openIntercept(AnyNumber, Ample))
    .then(beginOffer(OfTheSink))
    .then(mutantOtherOfferIsAwaited)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantOtherOfferEndsTheWaitTest = init
    .then(openIntercept(Once, Ample))
    .then(closeIntercept)
    .then(beginOffer(OfTheSink))
    .then(mutantOtherOfferEndsTheWait)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantOtherEventCountsTest = init
    .then(openIntercept(Once, Ample))
    .then(beginOffer(OtherText))
    .then(mutantOtherEventCounts)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantFutureMatchIsLostTest = init
    .then(openIntercept(Once, Ample))
    .then(closeIntercept)
    .then(beginOffer(Expected))
    .then(mutantFutureMatchIsLost)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantPanicCountsTest = init
    .then(openIntercept(Once, Ample))
    .then(beginOffer(Expected))
    .then(mutantPanicCounts)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSurplusIsSilentTest = init
    .then(openIntercept(Once, Ample))
    .then(beginOffer(Expected))
    .then(endOffer(Answers))
    .then(beginOffer(Expected))
    .then(endOffer(Answers))
    .then(mutantSurplusIsSilent)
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
