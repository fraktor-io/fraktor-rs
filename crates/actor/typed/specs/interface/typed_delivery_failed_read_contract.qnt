// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A consumer controller under a supervisor that resumes, when a message in chunks cannot be read once
// (#3168). The failure leaves the state before the message in place: a new message leaves the state it
// arrived in, and a held message leaves the state after the confirmation that took it. The retry timer
// is no part of that state, so the reset at the arrival of the message stands. The next retry brings the
// message again.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:233-266, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:298-345, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:498-605, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:193-240, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:173-182
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ConsumerControllerSpec.scala:565-616, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashSpec.scala:565-590
// Differences: none.
//
// Every message is one chunk, at most one is held, and none is sent behind an unread one.
// `typed_delivery_chunked_contract.qnt` covers longer messages and gaps, and
// `typed_delivery_retry_interval_contract.qnt` the time between two retries. Here time passes only in
// `retryFires`, so the timer always starts anew before it.
//
// The contract is `init` and `walk`, which the replays play. `quint verify` takes `init` and `step`, in two
// steps: `enterAnywhere` goes to any state that `isConsistent` allows, and every action from there has to
// keep `invariant`. So it holds after any number of steps.
module typed_delivery_failed_read_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ConsumerControllerSpec.scala:565-616
  // The last sequence of a walk.
  pure val LAST: int = 6

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:233-237
  // `resend-interval-min` in milliseconds.
  pure val SHORTEST: int = 200

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:233-237
  // `resend-interval-max` in milliseconds.
  pure val LONGEST: int = 450

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:607-629
  // The message behind a delivery that waits for its confirmation.
  type Held = NothingHeld | Readable | Unreadable

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:656-668
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:722-735
  // What a retry sends to the producer controller. `Asked` carries the last confirmation.
  type Retry = NotRetried | Registered | Asked(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:94-103
  // `delivered` is 0 when no message waits for its confirmation. `unread`: the message behind `received`
  // could not be read, and only the producer controller still has it. `waited`: the time up to the retry
  // of the last step.
  type State = {
    received: int, confirmed: int, delivered: int, held: Held, unread: bool,
    interval: int, waited: int, retry: Retry,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:211-226
  pure val initial: State = {
    received: 0, confirmed: 0, delivered: 0, held: NothingHeld, unread: false,
    interval: SHORTEST, waited: 0, retry: NotRetried,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:247-260
  pure def grown(interval: int): int =
    if (interval * 3 / 2 < LONGEST) interval * 3 / 2 else LONGEST

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:308
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:498-504
  pure def deliver(s: State): State =
    { ...s, received: s.received + 1, delivered: s.received + 1, unread: false, interval: SHORTEST }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:233-266
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:308
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:535-549
  // The timer is reset before the message is read, and the state with the new sequence is never installed.
  pure def failToRead(s: State): State =
    { ...s, unread: true, interval: SHORTEST }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:601-604
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-212
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:173-182
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:463-489
  // The held message is taken by the state that already has the confirmation. The request that confirms
  // the first message makes the producer controller send the rest again at once.
  pure def confirmDelivered(s: State): State = {
    val done = { ...s, confirmed: s.delivered, delivered: 0, held: NothingHeld }
    match s.held {
      | NothingHeld => done
      | Readable => deliver(done)
      | Unreadable => {
        val failed = failToRead(done)
        if (s.delivered == 1) deliver(failed) else failed
      }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:656-668
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:722-735
  // The producer controller answers with what is not confirmed, which can be read now.
  pure def fireRetry(s: State): State = {
    val fired = {
      ...s,
      waited: s.interval,
      interval: grown(s.interval),
      retry: if (s.received == 0) Registered else Asked(s.confirmed),
    }
    if (s.unread) deliver(fired) else fired
  }

  // fraktor-added: forgets what the last step showed.
  pure def quiet(s: State): State = { ...s, waited: 0, retry: NotRetried }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:553-605
  // What every reachable state keeps, for any number of steps.
  pure def isConsistent(s: State): bool = and {
    0 <= s.confirmed,
    s.received <= LAST,
    if (s.delivered == 0) s.received == s.confirmed
    else (s.delivered == s.received and s.received == s.confirmed + 1),
    s.held != NothingHeld implies (s.delivered > 0 and s.received < LAST),
    s.unread implies (s.delivered == 0 and s.received < LAST),
    Set(200, 300, 450).contains(s.interval),
    // A message arrived, read or not, and no retry fired since.
    (s.delivered > 0 or s.unread) implies s.interval == SHORTEST,
    Set(0, 200, 300, 450).contains(s.waited),
    match s.retry {
      | NotRetried => s.waited == 0
      | Registered => s.waited > 0 and s.confirmed == 0
      | Asked(confirmed) => s.waited > 0 and confirmed == s.confirmed
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:211-226
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ConsumerControllerSpec.scala:565-616
  action readableArrives: bool = all {
    state.delivered == 0,
    not(state.unread),
    state.received < LAST,
    val s = quiet(state)
    state' = deliver(s),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:535-549
  action unreadableArrives: bool = all {
    state.delivered == 0,
    not(state.unread),
    state.received < LAST,
    val s = quiet(state)
    state' = failToRead(s),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:607-629
  action readableIsHeld: bool = all {
    state.delivered > 0,
    state.held == NothingHeld,
    state.received < LAST,
    val s = quiet(state)
    state' = { ...s, held: Readable },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:607-629
  action unreadableIsHeld: bool = all {
    state.delivered > 0,
    state.held == NothingHeld,
    state.received < LAST,
    val s = quiet(state)
    state' = { ...s, held: Unreadable },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:553-605
  action confirm: bool = all {
    state.delivered > 0,
    val s = quiet(state)
    state' = confirmDelivered(s),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:347-348
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:631-633
  // A retry does nothing while a message waits for its confirmation.
  action retryFires: bool = all {
    state.delivered == 0,
    state' = fireRetry(state),
  }

  // fraktor-added: next-state relation of the contract. The replays play it from `init`.
  action walk: bool = any {
    readableArrives, unreadableArrives, readableIsHeld, unreadableIsHeld, confirm, retryFires,
  }

  // fraktor-added: `quint verify` starts here, with any state that `isConsistent` allows.
  action enterAnywhere: bool = {
    nondet confirmed = 0.to(LAST).oneOf()
    nondet delivers = Set(false, true).oneOf()
    nondet held = Set(NothingHeld, Readable, Unreadable).oneOf()
    nondet unread = Set(false, true).oneOf()
    nondet interval = Set(200, 300, 450).oneOf()
    nondet waited = Set(0, 200, 300, 450).oneOf()
    nondet retry = Set(NotRetried, Registered, Asked(confirmed)).oneOf()
    val received = if (delivers) confirmed + 1 else confirmed
    val anywhere = {
      received: received, confirmed: confirmed, delivered: if (delivers) received else 0,
      held: held, unread: unread, interval: interval, waited: waited, retry: retry,
    }
    all { state == initial, isConsistent(anywhere), state' = anywhere }
  }

  // fraktor-added: one step from anywhere.
  action step: bool = any { enterAnywhere, walk }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:553-605
  val invariant: bool = isConsistent(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:308
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:498-504
  run failedReadLeavesTheStateAndResetsTheIntervalTest = init
    .then(readableArrives).then(confirm).then(retryFires).then(retryFires)
    .expect(state.interval == 450 and state.waited == 300)
    .then(unreadableArrives).expect(state.received == 1 and state.confirmed == 1 and state.unread)
    .then(retryFires).expect(and {
      state.waited == 200,
      state.retry == Asked(1),
      state.delivered == 2,
      invariant,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:601-604
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:204-212
  run failedHeldReadKeepsTheConfirmationTest = init
    .then(readableArrives).then(confirm).then(readableArrives).then(unreadableIsHeld)
    .then(confirm).expect(state.confirmed == 2 and state.delivered == 0 and state.unread)
    .then(retryFires).expect(state.retry == Asked(2) and state.delivered == 3)
    .then(confirm).expect(state.confirmed == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:463-489
  run firstConfirmationBringsTheUnreadMessageAgainTest = init
    .then(readableArrives).then(unreadableIsHeld)
    .then(confirm).expect(state.confirmed == 1 and state.delivered == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:376-393
  // The association with the producer controller is part of the state that is never installed.
  run failedFirstReadKeepsRegisteringTest = init
    .then(retryFires).then(unreadableArrives)
    .then(retryFires).expect(state.waited == 200 and state.retry == Registered and state.delivered == 1)
    .expect(invariant)

  // fraktor-added: walks of the contract.
  run walkKeepsTheInvariantTest = init
    .then(20.reps(_ => all { assert(invariant), any { walk, state' = initial } }))
    .expect(invariant)
}
