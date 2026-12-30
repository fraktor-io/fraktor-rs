// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Where at-least-once delivery sends: to a path, or to the one actor that a selection names. It refuses a
// selection with a wildcard. The ticks that make it send again are invisible to the rest of the actor: they
// do not put off its receive timeout, and one that finds the actor stopped is a suppressed dead letter.
//
// Time passes in halves of the redeliver interval, which is the period of the ticks.
// at_least_once_delivery_lifecycle_contract.qnt has the redeliveries, the warnings and the restarts.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:85-88, persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:249-347, persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:395-401, actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala:50-95
// spec: persistence/src/test/scala/org/apache/pekko/persistence/AtLeastOnceDeliverySpec.scala:194-257, persistence/src/test/scala/org/apache/pekko/persistence/AtLeastOnceDeliverySpec.scala:259-262
// Differences: none.
module at_least_once_delivery_destination_contract {
  // fraktor-added: the most deliveries that may wait for a confirmation.
  pure val MAX_UNCONFIRMED = 2

  // fraktor-added: the delivery ids of the model. An actor that has used them all delivers no more.
  pure val IDS = 1.to(6)

  // fraktor-added: the receive timeout of the actor passes between its second and its third tick.
  pure val TICKS_TO_TIMEOUT = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:166-176
  // The actor names a path, a selection from the root, a selection from itself, or one with `*`.
  type Destination = Path | Selection | RelativeSelection | Wildcard

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:271-302
  type Answer = Accepted | WildcardRefused | LimitReached

  // fraktor-added: what the last step asked for.
  type Asked = Nothing | Delivery(Destination)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:395-401
  type Phase = NotStarted | Running | Stopped

  // fraktor-added: a message that a destination has received at least once.
  type Arrival = { id: int, by: Destination }

  // fraktor-added: what a replay compares. `lost` and `suppressed` count the dead letters of the actor.
  type Observed = {
    phase: Phase, lastId: int, unconfirmed: Set[int], arrived: Set[Arrival], answer: Answer,
    timeouts: int, lost: int, suppressed: int,
  }

  // fraktor-added: one record. `quiet` counts the ticks since the last message that is no tick.
  type State = { asked: Asked, quiet: int, observed: Observed }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no actor has started.
  pure val initial: State = {
    asked: Nothing,
    quiet: 0,
    observed: {
      phase: NotStarted, lastId: 0, unconfirmed: Set(), arrived: Set(), answer: Accepted,
      timeouts: 0, lost: 0, suppressed: 0,
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:271-302
  // The wildcard comes first, and a refusal leaves the deliveries alone.
  pure def answer(by: Destination, unconfirmed: Set[int]): Answer =
    if (by == Wildcard) WildcardRefused else if (unconfirmed.size() >= MAX_UNCONFIRMED) LimitReached else Accepted

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:276-287
  pure def delivered(observed: Observed, by: Destination): Observed = {
    val given = answer(by, observed.unconfirmed)
    val id = observed.lastId + 1
    if (given != Accepted) { ...observed, answer: given } else {
      ...observed,
      answer: Accepted,
      lastId: id,
      unconfirmed: observed.unconfirmed.union(Set(id)),
      arrived: observed.arrived.union(Set({ id: id, by: by })),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala:50-78
  // The receive timeout is itself a message that starts the time again.
  pure def ticked(before: State): State =
    if (before.quiet + 1 < TICKS_TO_TIMEOUT) { ...before, asked: Nothing, quiet: before.quiet + 1 }
    else {
      asked: Nothing,
      quiet: 0,
      observed: { ...before.observed, timeouts: before.observed.timeouts + 1 },
    }

  // fraktor-added: no actor has started.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:281-287
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:395-401
  // The one event of the journal asks for a delivery. It is sent when the recovery ends.
  action recover(by: Destination): bool = all {
    state.observed.phase == NotStarted,
    state' = { asked: Delivery(by), quiet: 0, observed: delivered({ ...state.observed, phase: Running }, by) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:166-176
  action deliver(by: Destination): bool = all {
    state.observed.phase == Running,
    IDS.contains(state.observed.lastId + 1),
    state' = { asked: Delivery(by), quiet: 0, observed: delivered(state.observed, by) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:309-316
  action confirm(id: int): bool = all {
    state.observed.phase == Running,
    state.observed.unconfirmed.contains(id),
    state' = {
      asked: Nothing,
      quiet: 0,
      observed: { ...state.observed, unconfirmed: state.observed.unconfirmed.exclude(Set(id)) },
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:87
  // The time of one tick passes. The actor gets the tick only while a delivery waits for its confirmation.
  action pass: bool = all {
    state.observed.phase == Running,
    state' = ticked(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:87
  // The actor stops while a tick is on its way.
  action stopBeforeTheTick: bool = all {
    state.observed.phase == Running,
    state.quiet + 1 < TICKS_TO_TIMEOUT,
    state' = {
      asked: Nothing,
      quiet: 0,
      observed: {
        ...state.observed,
        phase: Stopped,
        suppressed: if (state.observed.unconfirmed == Set()) 0 else 1,
      },
    },
  }

  // fraktor-added: nothing happens to a stopped actor.
  action rest: bool = all {
    state.observed.phase == Stopped,
    state' = { ...state, asked: Nothing },
  }

  // fraktor-added: an actor recovers, delivers, waits and stops in any order.
  action step: bool = {
    nondet by = Set(Path, Selection, RelativeSelection, Wildcard).oneOf()
    nondet id = IDS.oneOf()
    any { recover(by), deliver(by), confirm(id), pass, stopBeforeTheTick, rest }
  }

  // fraktor-added: negative control, a refused selection uses up a delivery id.
  action mutantRefusalTakesAnId: bool = all {
    state.observed.phase == Running,
    IDS.contains(state.observed.lastId + 1),
    state' = {
      asked: Delivery(Wildcard),
      quiet: 0,
      observed: { ...state.observed, answer: WildcardRefused, lastId: state.observed.lastId + 1 },
    },
  }

  // fraktor-added: negative control, the limit is checked before the wildcard.
  action mutantLimitHidesTheWildcard: bool = all {
    state.observed.phase == Running,
    state.observed.unconfirmed.size() >= MAX_UNCONFIRMED,
    state' = { asked: Delivery(Wildcard), quiet: 0, observed: { ...state.observed, answer: LimitReached } },
  }

  // fraktor-added: negative control, a tick puts the receive timeout off.
  action mutantTickKeepsTheActorAwake: bool = all {
    state.observed.phase == Running,
    state.observed.unconfirmed != Set(),
    state.quiet + 1 == TICKS_TO_TIMEOUT,
    state' = { ...state, asked: Nothing, quiet: state.quiet + 1 },
  }

  // fraktor-added: negative control, a tick that no actor receives is an ordinary dead letter.
  action mutantTickIsADeadLetter: bool = all {
    state.observed.phase == Running,
    state.observed.unconfirmed != Set(),
    state.quiet + 1 < TICKS_TO_TIMEOUT,
    state' = { asked: Nothing, quiet: 0, observed: { ...state.observed, phase: Stopped, lost: 1 } },
  }

  // fraktor-added: negative control, a delivery of the recovery is not sent when it ends.
  action mutantRecoverySkipsTheDelivery: bool = all {
    state.observed.phase == NotStarted,
    state' = {
      asked: Delivery(Selection),
      quiet: 0,
      observed: { ...delivered({ ...state.observed, phase: Running }, Selection), arrived: Set() },
    },
  }

  // fraktor-added: the walks of this negative control.
  action mutantRefusalTakesAnIdStep: bool = any { step, mutantRefusalTakesAnId }

  // fraktor-added: the walks of this negative control.
  action mutantLimitHidesTheWildcardStep: bool = any { step, mutantLimitHidesTheWildcard }

  // fraktor-added: the walks of this negative control.
  action mutantTickKeepsTheActorAwakeStep: bool = any { step, mutantTickKeepsTheActorAwake }

  // fraktor-added: the walks of this negative control.
  action mutantTickIsADeadLetterStep: bool = any { step, mutantTickIsADeadLetter }

  // fraktor-added: the walks of this negative control.
  action mutantRecoverySkipsTheDeliveryStep: bool = any { step, mutantRecoverySkipsTheDelivery }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:276-302
  // Every id that was given out names one message that arrived, so a refusal uses up none.
  val everyIdArrives: bool =
    IDS.filter(id => id <= state.observed.lastId) == state.observed.arrived.map(a => a.id) and
      state.observed.arrived.size() == state.observed.lastId

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:271-274
  val waitsForAFew: bool = and {
    state.observed.unconfirmed.size() <= MAX_UNCONFIRMED,
    state.observed.unconfirmed.forall(id => IDS.contains(id) and id <= state.observed.lastId),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:294-302
  // A selection with a wildcard is refused as such, also when the limit is reached.
  val refusesWildcards: bool = and {
    not(state.observed.arrived.exists(a => a.by == Wildcard)),
    state.asked == Delivery(Wildcard) implies state.observed.answer == WildcardRefused,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala:50-54
  // The receive timeout comes in its time, with ticks and without.
  val ticksDoNotKeepAwake: bool = state.quiet < TICKS_TO_TIMEOUT

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:87
  val ticksAreNoDeadLetters: bool = and {
    state.observed.lost == 0,
    state.observed.suppressed > 0 implies state.observed.phase == Stopped,
  }

  // fraktor-added: what `quint verify` checks.
  val invariant: bool = and {
    everyIdArrives,
    waitsForAFew,
    refusesWildcards,
    ticksDoNotKeepAwake,
    ticksAreNoDeadLetters,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/AtLeastOnceDeliverySpec.scala:259-262
  run wildcardIsRefusedAndTakesNoIdTest = init
    .then(recover(Wildcard))
    .then(deliver(Wildcard))
    .then(deliver(Selection))
    .expect(state.observed.lastId == 1 and state.observed.arrived == Set({ id: 1, by: Selection }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:271-302
  run limitIsForAllDestinationsTest = init
    .then(recover(Path))
    .then(deliver(RelativeSelection))
    .then(deliver(Selection))
    .expect(state.observed.answer == LimitReached and state.observed.lastId == 2)
    .then(deliver(Wildcard))
    .expect(state.observed.answer == WildcardRefused and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:87
  run ticksLeaveTheReceiveTimeoutAloneTest = init
    .then(recover(Path))
    .then(6.reps(_ => pass))
    .expect(state.observed.timeouts == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:87
  run tickOfAStoppedActorIsSuppressedTest = init
    .then(recover(Selection))
    .then(stopBeforeTheTick)
    .expect(state.observed.suppressed == 1 and state.observed.lost == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:309-316
  run confirmedDeliveryHasNoTickTest = init
    .then(recover(Selection))
    .then(confirm(1))
    .then(stopBeforeTheTick)
    .expect(state.observed.suppressed == 0 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantRefusalTakesAnIdTest = init.then(recover(Path)).then(mutantRefusalTakesAnId).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantLimitHidesTheWildcardTest = init.then(recover(Path)).then(deliver(Path)).then(mutantLimitHidesTheWildcard).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTickKeepsTheActorAwakeTest = init.then(recover(Path)).then(2.reps(_ => pass)).then(mutantTickKeepsTheActorAwake).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTickIsADeadLetterTest = init.then(recover(Path)).then(mutantTickIsADeadLetter).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRecoverySkipsTheDeliveryTest = init.then(mutantRecoverySkipsTheDelivery).expect(not(invariant))
}
