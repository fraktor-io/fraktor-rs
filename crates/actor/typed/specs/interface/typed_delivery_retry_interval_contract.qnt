// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Interval of the `Retry` timer of a Reliable Delivery consumer controller: it
// stays at the minimum before `Start`, starts anew with `Start`, grows while
// nothing arrives, and starts anew when a confirmation extends the window (#2394).
//
// Pekko v2.0.0 source (commit 9fbd2283b1cf701c90a1223bf621942c191db61f), in
// actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal:
// - ConsumerControllerImpl.scala:180-185,195 (before `Start`, `Retry` only repeats
//   `RegisterConsumer` with the fixed delay `resendIntervalMin`), :151-154,293
//   (`Start` makes a new `RetryTimer` and starts it), :233-267 (`start`,
//   `scheduleNext` grows by 1.5 up to the maximum, `reset`), :575-584 (extending
//   the window starts the timer again), :656-666 (`receiveRetry`).
// - ConsumerControllerSpec.scala:52-88 (`RegisterConsumer` is repeated).
//
// Added by fraktor: the time between two retries is a value of the model, in
// milliseconds, and part of an interval may pass before the next event.
module typed_delivery_retry_interval {
  pure val MIN: int = 200
  pure val MAX: int = 450
  pure val PART: int = 50

  pure def grown(interval: int): int = {
    val longer = interval + interval / 2
    if (longer > MAX) MAX else longer
  }

  var started: bool
  var interval: int
  // Time that has passed since the timer was started or fired last.
  var elapsed: int
  // Time that the last step waited for a retry; 0 if it saw none.
  var waited: int
  // Messages that were delivered and confirmed.
  var confirmed: int

  action init = all {
    started' = false,
    interval' = MIN,
    elapsed' = 0,
    waited' = 0,
    confirmed' = 0,
  }

  // Less than an interval passes, and no retry is sent.
  action partPasses = all {
    elapsed == 0,
    started' = started,
    interval' = interval,
    elapsed' = PART,
    waited' = 0,
    confirmed' = confirmed,
  }

  // The rest of the interval passes, and one retry is sent.
  action retryFires = all {
    val growing = started
    all {
      started' = started,
      interval' = if (growing) grown(interval) else interval,
      elapsed' = 0,
      waited' = interval - elapsed,
      confirmed' = confirmed,
    },
  }

  action start = all {
    not(started),
    val elapsedAfterStart = 0
    all {
      started' = true,
      interval' = MIN,
      elapsed' = elapsedAfterStart,
      waited' = 0,
      confirmed' = confirmed,
    },
  }

  // The next message arrives and is confirmed. With a window of 4, confirming
  // every second message extends the window.
  action messageIsConfirmed = all {
    started,
    val seq = confirmed + 1
    val extendsWindow = seq % 2 == 0
    val restarts = interval != MIN or extendsWindow
    all {
      started' = started,
      interval' = MIN,
      elapsed' = if (restarts) 0 else elapsed,
      waited' = 0,
      confirmed' = seq,
    },
  }

  action step = any {
    partPasses,
    retryFires,
    start,
    messageIsConfirmed,
  }

  val invariant = all {
    interval == MIN or interval == grown(MIN) or interval == MAX,
    not(started) implies interval == MIN and confirmed == 0,
    elapsed == 0 or elapsed == PART,
    waited >= 0 and waited <= MAX,
    confirmed >= 0,
  }

  run fixedIntervalBeforeStartTest =
    init
      .then(retryFires)
      .then(retryFires)
      .expect(waited == MIN and invariant)
      .then(partPasses)
      .then(start)
      .then(retryFires)
      .expect(waited == MIN and invariant)
      .then(retryFires)
      .expect(waited == grown(MIN) and invariant)

  run extendedWindowStartsTimerTest =
    init
      .then(start)
      .then(messageIsConfirmed)
      .then(partPasses)
      .then(messageIsConfirmed)
      .then(retryFires)
      .expect(waited == MIN and invariant)
}
