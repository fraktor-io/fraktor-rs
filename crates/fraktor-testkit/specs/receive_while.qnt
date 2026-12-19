// spec-kind: interface
// receive_while, fish_for_message / fish_for_specific_message, and
// expect_no_message (crates/fraktor-testkit/src/test_kit/test_kit_base.rs).
// receive_while is from Pekko v2.0.0 `TestKit.scala:786`
// (`TestKitBase.receiveWhile`).
//
// Messages are integers; `accepts` accepts the even ones. Each call runs in one
// mode:
// - MODE_FISH (1, TestProbeSpec.scala:162,177): consumes and discards
//   non-matching heads (updating `last` for each), stops and returns the first
//   matching head (leaving later messages queued), or fails on timeout
//   (clearing `last` to -1).
// - MODE_EXPECT_NO_MESSAGE (2, TestProbeSpec.scala:223): succeeds on an empty
//   queue, or fails and pulls one unexpected head off the queue without
//   changing `last` (`last` stays `lastBefore`).
// - MODE_RECEIVE_WHILE (0), described below. The `max` / `idle` timing model
//   applies to this mode only.
//
// MODE_RECEIVE_WHILE: the call takes the head
// of the queue while it is accepted and fewer than LIMIT have been picked. A
// rejected head goes back to the front of the queue. Each wait uses
// `min(stop - now, idle)` when the queue is empty. A queued head is polled
// immediately, even with a zero wait. `maxBudget` bounds time since the call
// started. `idleBudget` (-1 for `Duration.Inf`) bounds each empty wait.
// Accepting a message resets `idleElapsed`. If a tick reaches either deadline,
// the empty wait ends before another arrival can enter the call. Later arrivals
// stay queued. LIMIT -1 is "no limit". With LIMIT 0 the call keeps its
// previous last message.
//
// The `*Bug*` actions are broken transitions not connected to `step`; they
// serve as negative controls showing that `invariant` catches dropped rejected
// messages (`m15_ctrl_drop_rejected`), exceeding `limit`, and misclassified
// `max`/`idle` timeouts.
module receive_while {
  pure val MESSAGES = Set(1, 2, 3, 4)
  pure val MODE_RECEIVE_WHILE = 0
  pure val MODE_FISH = 1
  pure val MODE_EXPECT_NO_MESSAGE = 2
  pure val MODES = Set(MODE_RECEIVE_WHILE, MODE_FISH, MODE_EXPECT_NO_MESSAGE)

  var mode: int
  var queue: List[int]
  var picked: List[int]
  var discarded: List[int]
  var done: bool
  var failed: bool
  // Every message that ever arrived, in arrival order.
  var arrived: List[int]
  // The last message the kit reports as taken (-1 is "none").
  var last: int
  // The last message before the call, and the limit of the call.
  var lastBefore: int
  var limit: int
  // Total (`max`) and per-wait (`idle`, -1 = unbounded) timeout budgets,
  // elapsed counters, and why the call ended ("none" while running).
  var maxBudget: int
  var idleBudget: int
  var elapsed: int
  var idleElapsed: int
  var endReason: str

  pure def accepts(m: int): bool = m % 2 == 0
  def underLimit: bool = limit < 0 or picked.length() < limit
  val waitingForMessage = mode == MODE_RECEIVE_WHILE and not(done) and underLimit and queue.length() == 0
  val beforeDeadlines = elapsed < maxBudget and (idleBudget < 0 or idleElapsed < idleBudget)

  action init = {
    nondet first = MESSAGES.oneOf()
    nondet second = MESSAGES.oneOf()
    nondet previous = Set(-1).union(MESSAGES).oneOf()
    nondet l = (-1).to(3).oneOf()
    nondet maxB = Set(1, 2).oneOf()
    nondet idleB = Set(-1, 1, 2).oneOf()
    nondet callMode = MODES.oneOf()
    nondet startEmpty = Set(false, true).oneOf()
    val messages = if (callMode != MODE_RECEIVE_WHILE and startEmpty) [] else [first, second]
    all {
      mode' = callMode,
      discarded' = [],
      failed' = false,
      queue' = messages,
      arrived' = messages,
      picked' = [],
      done' = false,
      last' = previous,
      lastBefore' = previous,
      limit' = if (callMode == MODE_RECEIVE_WHILE) l else -1,
      maxBudget' = maxB,
      idleBudget' = idleB,
      elapsed' = 0,
      idleElapsed' = 0,
      endReason' = "none",
    }
  }

  action arrive = {
    nondet m = MESSAGES.oneOf()
    enqueue(m)
  }

  action enqueue(m: int): bool = all {
    arrived.length() < 5,
    not(waitingForMessage) or beforeDeadlines,
    queue' = queue.append(m),
    arrived' = arrived.append(m),
    picked' = picked,
    done' = done,
    last' = last,
    lastBefore' = lastBefore,
    limit' = limit,
    mode' = mode,
    discarded' = discarded,
    failed' = failed,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
    endReason' = endReason,
  }

  action tick = all {
    waitingForMessage,
    beforeDeadlines,
    elapsed' = elapsed + 1,
    idleElapsed' = idleElapsed + 1,
    queue' = queue,
    picked' = picked,
    done' = done,
    arrived' = arrived,
    last' = last,
    lastBefore' = lastBefore,
    limit' = limit,
    mode' = mode,
    discarded' = discarded,
    failed' = failed,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    endReason' = endReason,
  }

  // Taking an accepted message resets the idle wait timer while keeping total
  // elapsed time against `maxBudget`.
  action takeAccepted = all {
    mode == MODE_RECEIVE_WHILE,
    not(done),
    underLimit,
    queue.length() > 0,
    accepts(queue.head()),
    picked' = picked.append(queue.head()),
    last' = queue.head(),
    queue' = queue.tail(),
    idleElapsed' = 0,
    done' = done,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    mode' = mode,
    discarded' = discarded,
    failed' = failed,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    endReason' = endReason,
  }

  // The loop condition fails: the limit is reached (at once when it is 0).
  action limitReached = all {
    mode == MODE_RECEIVE_WHILE,
    not(done),
    not(underLimit),
    done' = true,
    endReason' = "limit",
    queue' = queue,
    picked' = picked,
    last' = last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    mode' = mode,
    discarded' = discarded,
    failed' = failed,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  // The rejected head is taken and put back at the front: the queue is unchanged.
  action putBackRejected = all {
    mode == MODE_RECEIVE_WHILE,
    not(done),
    underLimit,
    queue.length() > 0,
    not(accepts(queue.head())),
    queue' = queue,
    done' = true,
    endReason' = "rejected",
    picked' = picked,
    last' = if (picked.length() == 0) -1 else last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    mode' = mode,
    discarded' = discarded,
    failed' = failed,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  // The total `max` deadline (`stop - now`) has expired.
  action timeOutMax = all {
    waitingForMessage,
    elapsed >= maxBudget,
    done' = true,
    endReason' = "max",
    queue' = queue,
    picked' = picked,
    last' = if (picked.length() == 0) -1 else last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    mode' = mode,
    discarded' = discarded,
    failed' = failed,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  // The per-wait `idle` deadline expired strictly before `max` (only when
  // `idle` is finite).
  action timeOutIdle = all {
    waitingForMessage,
    idleBudget >= 0,
    idleElapsed >= idleBudget,
    elapsed < maxBudget,
    done' = true,
    endReason' = "idle",
    queue' = queue,
    picked' = picked,
    last' = if (picked.length() == 0) -1 else last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    mode' = mode,
    discarded' = discarded,
    failed' = failed,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  // fishForMessage / fishForSpecificMessage: non-matching head is consumed and discarded.
  action fishDiscard = all {
    mode == MODE_FISH,
    not(done),
    queue.length() > 0,
    not(accepts(queue.head())),
    mode' = mode,
    queue' = queue.tail(),
    picked' = picked,
    discarded' = discarded.append(queue.head()),
    done' = false,
    failed' = false,
    last' = queue.head(),
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
    endReason' = endReason,
  }

  // fishForMessage / fishForSpecificMessage: matching head ends the call and is returned.
  action fishMatchWithRetainedDiscards(retainDiscards: bool): bool = all {
    mode == MODE_FISH,
    not(done),
    queue.length() > 0,
    accepts(queue.head()),
    mode' = mode,
    queue' = if (retainDiscards) discarded.concat(queue.tail()) else queue.tail(),
    picked' = [queue.head()],
    discarded' = discarded,
    done' = true,
    failed' = false,
    last' = queue.head(),
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
    endReason' = "matched",
  }

  action fishMatch = fishMatchWithRetainedDiscards(false)

  // fishForMessage / fishForSpecificMessage: timeout fails and clears last.
  action fishTimeOut = all {
    mode == MODE_FISH,
    not(done),
    queue.length() == 0,
    mode' = mode,
    queue' = queue,
    picked' = picked,
    discarded' = discarded,
    done' = true,
    failed' = true,
    last' = -1,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
    endReason' = "fishTimeout",
  }

  // expectNoMessage: unexpected head fails the call and is pulled off the queue
  // without changing `last`.
  action expectNoMessageFailWithRetainedHead(retainHead: bool): bool = all {
    mode == MODE_EXPECT_NO_MESSAGE,
    not(done),
    queue.length() > 0,
    mode' = mode,
    queue' = if (retainHead) queue else queue.tail(),
    picked' = picked,
    discarded' = [queue.head()],
    done' = true,
    failed' = true,
    last' = lastBefore,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
    endReason' = "unexpected",
  }

  action expectNoMessageFail = expectNoMessageFailWithRetainedHead(false)

  // expectNoMessage: no message arrived before the deadline.
  action expectNoMessagePass = all {
    mode == MODE_EXPECT_NO_MESSAGE,
    not(done),
    queue.length() == 0,
    mode' = mode,
    queue' = queue,
    picked' = picked,
    discarded' = discarded,
    done' = true,
    failed' = false,
    last' = lastBefore,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
    endReason' = "noMessage",
  }

  action step = any {
    arrive,
    tick,
    takeAccepted,
    limitReached,
    putBackRejected,
    timeOutMax,
    timeOutIdle,
    fishDiscard,
    fishMatch,
    fishTimeOut,
    expectNoMessageFail,
    expectNoMessagePass,
  }

  // Negative-control broken transitions (never wired into `step`).

  // m15_ctrl_drop_rejected: drops the rejected head instead of putting it back.
  action putBackRejectedBugDropsRejected = all {
    mode == MODE_RECEIVE_WHILE,
    not(done),
    underLimit,
    queue.length() > 0,
    not(accepts(queue.head())),
    queue' = queue.tail(),
    done' = true,
    endReason' = "rejected",
    picked' = picked,
    last' = if (picked.length() == 0) -1 else last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    mode' = mode,
    discarded' = discarded,
    failed' = failed,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  // Takes an accepted message even after reaching `limit`.
  action takeAcceptedBugPastLimit = all {
    mode == MODE_RECEIVE_WHILE,
    not(done),
    queue.length() > 0,
    accepts(queue.head()),
    picked' = picked.append(queue.head()),
    last' = queue.head(),
    queue' = queue.tail(),
    idleElapsed' = 0,
    done' = done,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    mode' = mode,
    discarded' = discarded,
    failed' = failed,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    endReason' = endReason,
  }

  // Ends with `max` timeout before `maxBudget` has elapsed.
  action timeOutMaxBugBeforeDeadline = all {
    mode == MODE_RECEIVE_WHILE,
    not(done),
    underLimit,
    elapsed < maxBudget,
    done' = true,
    endReason' = "max",
    queue' = queue,
    picked' = picked,
    last' = if (picked.length() == 0) -1 else last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    mode' = mode,
    discarded' = discarded,
    failed' = failed,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  // Ends with `idle` timeout even when `idle` is unbounded (`Duration.Inf`).
  action timeOutIdleBugWhenUnbounded = all {
    mode == MODE_RECEIVE_WHILE,
    not(done),
    underLimit,
    idleBudget < 0,
    done' = true,
    endReason' = "idle",
    queue' = queue,
    picked' = picked,
    last' = if (picked.length() == 0) -1 else last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    mode' = mode,
    discarded' = discarded,
    failed' = failed,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  // Ends with `idle` timeout before `idleBudget` has elapsed since the last
  // accepted message.
  action timeOutIdleBugBeforeIdleDeadline = all {
    mode == MODE_RECEIVE_WHILE,
    not(done),
    underLimit,
    idleBudget >= 0,
    idleElapsed < idleBudget,
    done' = true,
    endReason' = "idle",
    queue' = queue,
    picked' = picked,
    last' = if (picked.length() == 0) -1 else last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    mode' = mode,
    discarded' = discarded,
    failed' = failed,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  // Nothing is lost or reordered: discarded, followed by picked, followed by
  // what is still queued, is exactly what arrived.
  val nothingLostOrReordered = discarded.concat(picked).concat(queue) == arrived
  val pickedOnlyAccepted = picked.indices().forall(i => accepts(picked[i]))
  val withinLimit =
    if (mode == MODE_RECEIVE_WHILE) (limit < 0 or picked.length() <= limit)
    else if (mode == MODE_FISH) picked.length() <= 1
    else picked.length() == 0
  val discardedMatchesMode =
    if (mode == MODE_RECEIVE_WHILE) discarded.length() == 0
    else if (mode == MODE_FISH) discarded.indices().forall(i => not(accepts(discarded[i])))
    else discarded.length() <= 1
  // receive_while: while running and after a wait, `last` is the last picked
  // message, or none. A limit of 0 ends the call before any wait, so `last`
  // stays as before.
  val lastMatchesContract =
    if (mode == MODE_RECEIVE_WHILE)
      if (picked.length() > 0) last == picked[picked.length() - 1]
      else if (limit == 0 or not(done)) last == lastBefore
      else last == -1
    else if (mode == MODE_FISH)
      if (picked.length() > 0) last == picked[0]
      else if (failed) last == -1
      else if (discarded.length() > 0) last == discarded[discarded.length() - 1]
      else last == lastBefore
    else
      last == lastBefore
  val timeoutMatchesDeadlines = and {
    elapsed >= 0,
    elapsed <= maxBudget,
    idleElapsed >= 0,
    idleElapsed <= elapsed,
    idleBudget >= 0 implies idleElapsed <= idleBudget,
    not(done) iff endReason == "none",
    mode != MODE_RECEIVE_WHILE implies (elapsed == 0 and idleElapsed == 0),
    endReason == "limit" implies not(underLimit),
    endReason == "rejected" implies (underLimit and queue.length() > 0 and not(accepts(queue.head()))),
    endReason == "max" implies (underLimit and elapsed >= maxBudget),
    endReason == "idle" implies (underLimit and idleBudget >= 0 and idleElapsed >= idleBudget and elapsed < maxBudget),
  }
  val invariant = and {
    nothingLostOrReordered,
    pickedOnlyAccepted,
    withinLimit,
    discardedMatchesMode,
    lastMatchesContract,
    timeoutMatchesDeadlines,
  }

  action initWithModeAndTimeouts(callMode: int, messages: List[int], l: int, maxB: int, idleB: int): bool = all {
    mode' = callMode,
    discarded' = [],
    failed' = false,
    queue' = messages,
    arrived' = messages,
    picked' = [],
    done' = false,
    last' = 9,
    lastBefore' = 9,
    limit' = l,
    maxBudget' = maxB,
    idleBudget' = idleB,
    elapsed' = 0,
    idleElapsed' = 0,
    endReason' = "none",
  }

  action initWithTimeouts(messages: List[int], l: int, maxB: int, idleB: int): bool =
    initWithModeAndTimeouts(MODE_RECEIVE_WHILE, messages, l, maxB, idleB)

  action initWithMode(callMode: int, messages: List[int], l: int): bool =
    initWithModeAndTimeouts(callMode, messages, l, 1, -1)

  action initWith(messages: List[int], l: int): bool =
    initWithTimeouts(messages, l, 1, -1)

  run rejectedStaysAtHeadTest =
    initWith([2, 3], -1).then(takeAccepted).then(putBackRejected)
      .expect(picked == [2] and queue == [3] and done and endReason == "rejected" and last == 2 and invariant)

  run limitEndsTheCallTest =
    initWith([2, 4, 6], 2).then(takeAccepted).then(takeAccepted).then(limitReached)
      .expect(picked == [2, 4] and queue == [6] and done and endReason == "limit" and last == 4 and invariant)

  run timeOutKeepsTheQueueTest =
    initWith([], -1).then(tick).then(timeOutMax)
      .expect(picked == [] and queue == [] and done and endReason == "max" and last == -1 and invariant)

  run zeroLimitKeepsTheLastMessageTest =
    initWith([2], 0).then(limitReached)
      .expect(picked == [] and queue == [2] and done and endReason == "limit" and last == 9 and invariant)

  run idleTimeOutEndsBeforeMaxTest =
    initWithTimeouts([], -1, 2, 1).then(tick).then(timeOutIdle).then(enqueue(2))
      .expect(picked == [] and queue == [2] and done and endReason == "idle" and elapsed == 1 and idleElapsed == 1 and last == -1 and invariant)

  run queuedHeadPreventsTickTest =
    initWithTimeouts([2], -1, 2, 1).then(tick.fail())

  run idleExpiryPrecedesArrivalTest =
    initWithTimeouts([], -1, 2, 1).then(tick).then(arrive.fail())

  run zeroIdlePollsTheQueuedHeadTest =
    initWithTimeouts([2], -1, 2, 0).then(takeAccepted).then(timeOutIdle)
      .expect(picked == [2] and done and endReason == "idle" and elapsed == 0 and last == 2 and invariant)

  run acceptedMessageResetsIdleUntilMaxTest =
    initWithTimeouts([], -1, 2, 2).then(tick).then(enqueue(2)).then(takeAccepted).then(tick).then(timeOutMax)
      .expect(picked == [2] and queue == [] and done and endReason == "max" and elapsed == 2 and idleElapsed == 1 and last == 2 and invariant)

  // Negative controls: each broken transition must violate `invariant`.

  run bugDropRejectedViolatesInvariantTest =
    initWithTimeouts([2, 3], -1, 2, 1).then(takeAccepted).then(putBackRejectedBugDropsRejected)
      .expect(picked == [2] and queue == [] and done and not(nothingLostOrReordered) and not(invariant))

  run bugTakePastLimitViolatesInvariantTest =
    initWithTimeouts([2, 4, 2], 1, 2, -1).then(takeAccepted).then(takeAcceptedBugPastLimit)
      .expect(picked == [2, 4] and not(withinLimit) and not(invariant))

  run bugMaxTimeoutBeforeDeadlineViolatesInvariantTest =
    initWithTimeouts([], -1, 2, 1).then(tick).then(timeOutMaxBugBeforeDeadline)
      .expect(done and endReason == "max" and elapsed == 1 and not(timeoutMatchesDeadlines) and not(invariant))

  run bugIdleTimeoutWhenUnboundedViolatesInvariantTest =
    initWithTimeouts([], -1, 2, -1).then(tick).then(timeOutIdleBugWhenUnbounded)
      .expect(done and endReason == "idle" and idleBudget == -1 and not(timeoutMatchesDeadlines) and not(invariant))

  run bugIdleTimeoutBeforeIdleDeadlineViolatesInvariantTest =
    initWithTimeouts([], -1, 2, 2).then(tick).then(enqueue(2)).then(takeAccepted).then(timeOutIdleBugBeforeIdleDeadline)
      .expect(done and endReason == "idle" and idleElapsed == 0 and not(timeoutMatchesDeadlines) and not(invariant))

  // Pekko TestProbeSpec.scala:162,177
  run fishConsumesNonMatchingAndReturnsMatchTest =
    initWithMode(MODE_FISH, [1, 3, 2, 4], -1)
      .then(fishDiscard)
      .then(fishDiscard)
      .then(fishMatch)
      .expect(discarded == [1, 3] and picked == [2] and queue == [4] and done and not(failed) and last == 2 and invariant)

  run fishTimeOutClearsLastAfterConsumingTest =
    initWithMode(MODE_FISH, [1, 3], -1)
      .then(fishDiscard)
      .then(fishDiscard)
      .then(fishTimeOut)
      .expect(discarded == [1, 3] and picked == [] and queue == [] and done and failed and last == -1 and invariant)

  run fishCannotTimeOutWithAQueuedHeadTest =
    initWithMode(MODE_FISH, [1, 2], -1).then(fishTimeOut.fail())

  // Pekko TestProbeSpec.scala:223
  run expectNoMessagePullsUnexpectedHeadTest =
    initWithMode(MODE_EXPECT_NO_MESSAGE, [1, 2], -1)
      .then(expectNoMessageFail)
      .expect(discarded == [1] and picked == [] and queue == [2] and done and failed and last == 9 and invariant)

  run expectNoMessagePassesOnEmptyQueueTest =
    initWithMode(MODE_EXPECT_NO_MESSAGE, [], -1)
      .then(expectNoMessagePass)
      .expect(discarded == [] and picked == [] and queue == [] and done and not(failed) and last == 9 and invariant)

  run expectNoMessageCannotPassWithAQueuedHeadTest =
    initWithMode(MODE_EXPECT_NO_MESSAGE, [1, 2], -1).then(expectNoMessagePass.fail())

  run bugFishKeepingDiscardsViolatesInvariantTest =
    initWithMode(MODE_FISH, [1, 2, 4], -1).then(fishDiscard).then(fishMatchWithRetainedDiscards(true))
      .expect(picked == [2] and queue == [1, 4] and not(nothingLostOrReordered) and not(invariant))

  run bugExpectNoMessageKeepingHeadViolatesInvariantTest =
    initWithMode(MODE_EXPECT_NO_MESSAGE, [1, 2], -1).then(expectNoMessageFailWithRetainedHead(true))
      .expect(failed and queue == [1, 2] and not(nothingLostOrReordered) and not(invariant))
}
