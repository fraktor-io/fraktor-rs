// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the sender and the receiver of `throttle` of a flow with context see while time passes. The rate
// limits the elements, and each context stays with its element.
//
// Time moves in ticks, and one tick is the time between two tokens of the rate. An element pays its cost
// from a bucket. Shaping holds an element back until the missing tokens have come, and Enforcing fails.
// The cost of an element is one, or what the cost function of the user makes of the element alone.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:473-508, stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:31-115, actor/src/main/scala/org/apache/pekko/util/TokenBucket.scala:19-98
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextThrottleSpec.scala:32-216
// Differences: none.
module with_context_throttle_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:32
  pure val AUTOMATIC = -1

  // fraktor-added: bound of the time in one run of the model.
  pure val MAX_NOW = 5

  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 3

  // `cost` tokens in the time `per`. Fast is 2 in 100 ms and Slow is 1 in 200 ms. The others are no rates:
  // 0 or -1 tokens, no time, and 2 tokens in 1 ns.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:46-48
  type Rate = Fast | Slow | ZeroCost | NegativeCost | ZeroTime | AboveOnePerNano

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/ThrottleMode.scala:24-37
  type Mode = Shaping | Enforcing

  // `throttle(elements, ...)` and `throttle(cost, ..., costCalculation, ...)`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:486-508
  type Price = OneEach | ByElement

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:23-61
  type Strategy = Stop | Resume | Restart

  // fraktor-added: the elements, by what the cost function makes of them; it throws for Bad.
  type Element = Free | Light | Heavy | Refund | Bad

  // fraktor-added: the arguments of one `throttle`, and the supervision strategy of the stream.
  type Settings = { rate: Rate, burst: int, mode: Mode, price: Price, strategy: Strategy }

  // The requirement that the arguments break, or that of the bucket when the stream starts.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:46-63
  type Beginning = Started | CostRefused | TimeRefused | RateRefused | BurstRefused | BucketRefused

  // fraktor-added: an element and its context, which is the number of the element.
  type Pair = { element: Element, context: int }

  // `currentElement` and the time at which its timer fires.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:97-98
  type Held = Nothing | Waiting({ pair: Pair, due: int })

  // fraktor-added: how the sender ended, by itself or not.
  type Sender = Sending | Completed | Failed | Cancelled

  // fraktor-added: what the receiver knows about the end.
  type Receiver =
    | Receiving
    | GotCompletion
    | GotSenderFailure
    | GotCostFailure
    | GotNegativeCost
    | GotRateExceeded
    | Left

  // fraktor-added: one record for the operator and its two neighbours.
  type State = {
    settings: Settings,
    beginning: Beginning,
    now: int,
    tokens: int,
    given: List[Element],
    held: Held,
    asked: bool,
    wanted: bool,
    got: List[Pair],
    sender: Sender,
    receiver: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start(Settings)
    | TimePasses
    | ReceiverAsks
    | ReceiverLeaves
    | SenderGives({ element: Element })
    | SenderCompletes
    | SenderFails

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: the arguments `cost` and `per` of a rate, the time in nanoseconds.
  pure def figuresOf(rate: Rate): { cost: int, per: int } = match rate {
    | Fast => { cost: 2, per: 100000000 }
    | Slow => { cost: 1, per: 200000000 }
    | ZeroCost => { cost: 0, per: 100000000 }
    | NegativeCost => { cost: -1, per: 100000000 }
    | ZeroTime => { cost: 1, per: 0 }
    | AboveOnePerNano => { cost: 2, per: 1 }
  }

  // The tokens that come in 100 ms, but at least one: a token comes every 50 ms with Fast.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:53-58
  pure def capacityOf(settings: Settings): int =
    if (settings.burst != AUTOMATIC) settings.burst
    else if (settings.rate == Fast) 2
    else 1

  // The first requirement that does not hold decides.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:46-63
  pure def beginningOf(settings: Settings): Beginning = {
    val figures = figuresOf(settings.rate)
    if (figures.cost <= 0) CostRefused
    else if (figures.per <= 0) TimeRefused
    else if (figures.per < figures.cost) RateRefused
    else if (capacityOf(settings) >= 0) Started
    else if (settings.mode == Enforcing) BurstRefused
    else BucketRefused
  }

  // The bucket is full at the start.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TokenBucket.scala:29-32
  pure def initialOf(settings: Settings): State = {
    settings: settings,
    beginning: beginningOf(settings),
    now: 0,
    tokens: capacityOf(settings),
    given: [],
    held: Nothing,
    asked: false,
    wanted: false,
    got: [],
    sender: Sending,
    receiver: Receiving,
  }

  // The cost function gets the element without its context.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:508
  pure def costOf(price: Price, element: Element): int =
    if (price == OneEach) 1
    else match element {
      | Free => 0
      | Light => 1
      | Heavy => 3
      | Refund => -1
      | Bad => 0
    }

  // fraktor-added: only the function of the user throws.
  pure def costFails(price: Price, element: Element): bool = price == ByElement and element == Bad

  // fraktor-added: `completeStage`, `failStage` and a cancellation close both neighbours and stop the timer.
  pure def ended(s: State, how: Receiver): State = {
    ...s,
    held: Nothing,
    asked: false,
    wanted: false,
    sender: if (s.sender == Sending) Cancelled else s.sender,
    receiver: how,
  }

  // fraktor-added: `push(out, pair)`.
  pure def emitted(s: State, pair: Pair): State =
    { ...s, held: Nothing, wanted: false, got: s.got.append(pair) }

  // Restart keeps the bucket as Resume does.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:78-90
  pure def failed(s: State): State = match s.settings.strategy {
    | Stop => ended(s, GotCostFailure)
    | Resume => { ...s, asked: true }
    | Restart => { ...s, asked: true }
  }

  // The element has the tokens that are there, and has to wait for one tick for each token that is missing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:94-100
  pure def overdrawn(s: State, pair: Pair, missing: int): State =
    if (s.settings.mode == Enforcing) ended(s, GotRateExceeded)
    else { ...s, tokens: 0, held: Waiting({ pair: pair, due: s.now + missing }) }

  // A negative cost is a failure of the bucket, so the strategy has no say in it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:74-101
  pure def pushed(before: State, element: Element): State = {
    val s = { ...before, asked: false, given: before.given.append(element) }
    val pair = { element: element, context: s.given.length() }
    val cost = costOf(s.settings.price, element)
    if (costFails(s.settings.price, element)) failed(s)
    else if (cost < 0) ended(s, GotNegativeCost)
    else if (cost <= s.tokens) emitted({ ...s, tokens: s.tokens - cost }, pair)
    else overdrawn(s, pair, cost - s.tokens)
  }

  // One token comes, unless the bucket is full.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TokenBucket.scala:57-75
  pure def refilled(s: State): State =
    if (s.tokens < capacityOf(s.settings)) { ...s, tokens: s.tokens + 1 } else s

  // The tokens that come while an element waits are spent on it. The timer emits the element, and ends the
  // stream if the sender has completed in the meantime.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:105-109
  pure def ticked(before: State): State = {
    val s = { ...before, now: before.now + 1 }
    match s.held {
      | Nothing => refilled(s)
      | Waiting(waiting) =>
        if (s.now < waiting.due) s
        else {
          val after = emitted(s, waiting.pair)
          if (after.sender == Completed) ended(after, GotCompletion) else after
        }
    }
  }

  // The completion waits for an element that is held back.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:69-72
  pure def finished(before: State): State = {
    val s = { ...before, asked: false, sender: Completed }
    if (s.held == Nothing) ended(s, GotCompletion) else s
  }

  // fraktor-added: calls `throttle` and starts the stream.
  action start(settings: Settings): bool = all {
    state' = initialOf(settings),
    lastAction' = Start(settings),
  }

  // fraktor-added: every combination of the settings.
  action init: bool = {
    nondet rate = Set(Fast, Slow, ZeroCost, NegativeCost, ZeroTime, AboveOnePerNano).oneOf()
    nondet burst = Set(-2, AUTOMATIC, 0, 1, 3).oneOf()
    nondet mode = Set(Shaping, Enforcing).oneOf()
    nondet price = Set(OneEach, ByElement).oneOf()
    nondet strategy = Set(Stop, Resume, Restart).oneOf()
    start({ rate: rate, burst: burst, mode: mode, price: price, strategy: strategy })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TokenBucket.scala:57-75
  action timePasses: bool = all {
    state.beginning == Started,
    state.now < MAX_NOW,
    state' = ticked(state),
    lastAction' = TimePasses,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:103
  action receiverAsks: bool = all {
    state.beginning == Started,
    state.receiver == Receiving,
    not(state.wanted),
    state' = { ...state, wanted: true, asked: true },
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2160
  action receiverLeaves: bool = all {
    state.beginning == Started,
    state.receiver == Receiving,
    state' = ended(state, Left),
    lastAction' = ReceiverLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:74-101
  action senderGives(element: Element): bool = all {
    state.asked,
    state.given.length() < MAX_GIVEN,
    state' = pushed(state, element),
    lastAction' = SenderGives({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:69-72
  action senderCompletes: bool = all {
    state.beginning == Started,
    state.sender == Sending,
    state' = finished(state),
    lastAction' = SenderCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  action senderFails: bool = all {
    state.beginning == Started,
    state.sender == Sending,
    state' = ended({ ...state, sender: Failed }, GotSenderFailure),
    lastAction' = SenderFails,
  }

  // fraktor-added: one choice for all ends, so that most random runs go on for a while.
  action streamEnds: bool = any { receiverLeaves, senderCompletes, senderFails }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet element = Set(Free, Light, Heavy, Refund, Bad).oneOf()
    any { timePasses, receiverAsks, senderGives(element), streamEnds }
  }

  // A stream runs only with a positive rate of at most one token per nanosecond and a bucket.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:46-63
  val onlyAValidRateStarts: bool = {
    val figures = figuresOf(state.settings.rate)
    state.beginning == Started iff
      (figures.cost > 0 and figures.per > 0 and figures.per >= figures.cost and state.settings.burst >= AUTOMATIC)
  }

  // Every pair whose cost could be told passes in its order and with its context. Only the last one is
  // missing, when it waits or when the stream failed or was left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:502-508
  val pairsKeepOrderAndContext: bool = {
    val passing = state.given.foldl({ context: 1, pairs: [] }, (seen, element) => {
      context: seen.context + 1,
      pairs: if (costFails(state.settings.price, element)) seen.pairs
        else seen.pairs.append({ element: element, context: seen.context }),
    }).pairs
    val mayMissOne = match state.held {
      | Nothing => state.receiver != Receiving and state.receiver != GotCompletion
      | Waiting(waiting) => passing.length() > 0 and passing[passing.length() - 1] == waiting.pair
    }
    if (state.got.length() == passing.length()) state.got == passing and state.held == Nothing
    else mayMissOne and state.got.length() + 1 == passing.length() and state.got == passing.slice(0, state.got.length())
  }

  // The tokens in the bucket, those of the elements that passed and those that the held element has got by
  // now are at most the tokens of the first bucket and one for each tick.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TokenBucket.scala:75-88
  val rateIsKept: bool = {
    val passed = state.got.foldl(0, (sum, pair) => sum + costOf(state.settings.price, pair.element))
    val paid = match state.held {
      | Nothing => 0
      | Waiting(waiting) => costOf(state.settings.price, waiting.pair.element) - (waiting.due - state.now)
    }
    state.beginning == Started implies state.tokens + passed + paid <= capacityOf(state.settings) + state.now
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TokenBucket.scala:75-88
  val bucketDoesNotOverflow: bool = state.beginning == Started implies
    (0 <= state.tokens and state.tokens <= capacityOf(state.settings))

  // Shaping never fails for the rate, and Enforcing never holds an element back.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:94-100
  val modeDecidesAboutTheRate: bool = and {
    state.receiver == GotRateExceeded implies state.settings.mode == Enforcing,
    state.held != Nothing implies state.settings.mode == Shaping,
  }

  // An element waits only for tokens that are still missing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:97-98
  val nothingWaitsForTooLong: bool = match state.held {
    | Nothing => true
    | Waiting(waiting) => state.receiver == Receiving and state.now < waiting.due
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:78-90
  val onlyStopFails: bool = state.receiver == GotCostFailure iff (state.settings.strategy == Stop and
    state.given.indices().exists(i => costFails(state.settings.price, state.given[i])))

  // No strategy resumes behind a negative cost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TokenBucket.scala:55
  val negativeCostFails: bool = state.receiver == GotNegativeCost iff
    state.given.indices().exists(i => costOf(state.settings.price, state.given[i]) < 0)

  // The demand of the receiver outlives a failure of the cost function.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:86-103
  val demandReachesTheSender: bool =
    state.asked == (state.wanted and state.sender == Sending and state.held == Nothing)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:39-115
  val invariant: bool = and {
    onlyAValidRateStarts,
    pairsKeepOrderAndContext,
    rateIsKept,
    bucketDoesNotOverflow,
    modeDecidesAboutTheRate,
    nothingWaitsForTooLong,
    onlyStopFails,
    negativeCostFails,
    demandReachesTheSender,
  }

  // A rate of one token in 50 ms has a burst of two.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:54-58
  run automaticBurstPassesAtOnceTest =
    start({ rate: Fast, burst: AUTOMATIC, mode: Shaping, price: OneEach, strategy: Stop })
      .then(receiverAsks).then(senderGives(Bad)).then(receiverAsks).then(senderGives(Refund))
      .expect(state.got == [{ element: Bad, context: 1 }, { element: Refund, context: 2 }] and invariant)
      .then(receiverAsks).then(senderGives(Heavy)).expect(state.got.length() == 2 and invariant)
      .then(timePasses).then(senderCompletes)
      .expect(state.got.length() == 3 and state.receiver == GotCompletion and invariant)

  // A rate with less than one token in 100 ms has a burst of one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:54-58
  run slowRateHasABurstOfOneTest =
    start({ rate: Slow, burst: AUTOMATIC, mode: Shaping, price: ByElement, strategy: Stop })
      .then(receiverAsks).then(senderGives(Light)).expect(state.got == [{ element: Light, context: 1 }] and invariant)
      .then(receiverAsks).then(senderGives(Light)).expect(state.got.length() == 1 and invariant)
      .then(timePasses).expect(state.got[1] == { element: Light, context: 2 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextThrottleSpec.scala:64-78
  run slowRateHoldsTheSecondElementTest =
    start({ rate: Slow, burst: AUTOMATIC, mode: Shaping, price: OneEach, strategy: Stop })
      .then(receiverAsks).then(senderGives(Light)).then(receiverAsks).then(senderGives(Light))
      .expect(state.got == [{ element: Light, context: 1 }] and state.held != Nothing and invariant)
      .then(receiverLeaves).expect(state.sender == Cancelled and state.held == Nothing and invariant)

  // Without a burst every element waits for its own token, also behind a pause.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextThrottleSpec.scala:80-103
  run singleElementPerTickTest =
    start({ rate: Fast, burst: 0, mode: Shaping, price: OneEach, strategy: Stop })
      .then(receiverAsks).then(senderGives(Light)).expect(state.got == [] and invariant)
      .then(timePasses).expect(state.got == [{ element: Light, context: 1 }] and invariant)
      .then(timePasses).then(receiverAsks).then(senderGives(Light)).expect(state.got.length() == 1 and invariant)
      .then(timePasses).expect(state.got.length() == 2 and invariant)
      .then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextThrottleSpec.scala:105-124
  run elementsWaitForTheirCostTest =
    start({ rate: Fast, burst: 0, mode: Shaping, price: ByElement, strategy: Stop })
      .then(receiverAsks).then(senderGives(Free)).expect(state.got == [{ element: Free, context: 1 }] and invariant)
      .then(receiverAsks).then(senderGives(Heavy))
      .then(timePasses).then(timePasses).expect(state.got.length() == 1 and invariant)
      .then(timePasses).expect(state.got[1] == { element: Heavy, context: 2 } and invariant)
      .then(receiverAsks).then(senderGives(Light)).then(timePasses).expect(state.got.length() == 3 and invariant)

  // The bucket pays a part of the cost, and is empty behind the element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TokenBucket.scala:77-88
  run bucketPaysAPartTest =
    start({ rate: Slow, burst: 1, mode: Shaping, price: ByElement, strategy: Stop })
      .then(receiverAsks).then(senderGives(Heavy)).then(timePasses).expect(state.got == [] and invariant)
      .then(timePasses).expect(state.got.length() == 1 and state.tokens == 0 and invariant)
      .then(receiverAsks).then(senderGives(Light)).expect(state.got.length() == 1 and invariant)
      .then(timePasses).expect(state.got.length() == 2 and invariant)

  // A pause fills the bucket up to the burst and no further.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowThrottleSpec.scala:144-159
  run pauseFillsTheBucketTest =
    start({ rate: Fast, burst: 1, mode: Shaping, price: OneEach, strategy: Stop })
      .then(receiverAsks).then(senderGives(Light)).then(timePasses).then(timePasses).then(timePasses)
      .then(receiverAsks).then(senderGives(Light)).expect(state.got.length() == 2 and invariant)
      .then(receiverAsks).then(senderGives(Light)).expect(state.got.length() == 2 and invariant)
      .then(timePasses).expect(state.got.length() == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:69-72
  run completionWaitsForTheHeldElementTest =
    start({ rate: Fast, burst: 0, mode: Shaping, price: OneEach, strategy: Stop })
      .then(receiverAsks).then(senderGives(Light)).then(senderCompletes)
      .expect(state.receiver == Receiving and state.got == [] and invariant)
      .then(timePasses).expect(state.receiver == GotCompletion and state.got.length() == 1 and invariant)

  // The failure of the sender does not wait, and the element is lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  run senderFailureDropsTheHeldElementTest =
    start({ rate: Fast, burst: 0, mode: Shaping, price: OneEach, strategy: Resume })
      .then(receiverAsks).then(senderGives(Light)).then(senderFails)
      .expect(state.receiver == GotSenderFailure and state.got == [] and invariant)
      .then(timePasses).expect(state.got == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:94-95
  run enforcingFailsAboveTheRateTest =
    start({ rate: Fast, burst: 1, mode: Enforcing, price: OneEach, strategy: Resume })
      .then(receiverAsks).then(senderGives(Light)).then(timePasses)
      .then(receiverAsks).then(senderGives(Light)).expect(state.got.length() == 2 and invariant)
      .then(receiverAsks).then(senderGives(Light))
      .expect(state.receiver == GotRateExceeded and state.sender == Cancelled and state.got.length() == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:81-83
  run costFailureStopsTest =
    start({ rate: Fast, burst: 1, mode: Shaping, price: ByElement, strategy: Stop })
      .then(receiverAsks).then(senderGives(Bad))
      .expect(state.receiver == GotCostFailure and state.sender == Cancelled and invariant)

  // The bucket is empty behind the first element and stays so.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:84-88
  run resumeKeepsTheBucketTest =
    start({ rate: Fast, burst: 1, mode: Shaping, price: ByElement, strategy: Resume })
      .then(receiverAsks).then(senderGives(Light))
      .then(receiverAsks).then(senderGives(Bad)).expect(state.asked and invariant)
      .then(senderGives(Light)).expect(state.got == [{ element: Light, context: 1 }] and invariant)
      .then(timePasses).expect(state.got[1] == { element: Light, context: 3 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:84-88
  run restartKeepsTheBucketTest =
    start({ rate: Fast, burst: 1, mode: Enforcing, price: ByElement, strategy: Restart })
      .then(receiverAsks).then(senderGives(Light))
      .then(receiverAsks).then(senderGives(Bad)).expect(state.asked and invariant)
      .then(senderGives(Light)).expect(state.receiver == GotRateExceeded and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TokenBucket.scala:55
  run negativeCostFailsUnderResumeTest =
    start({ rate: Fast, burst: 3, mode: Shaping, price: ByElement, strategy: Resume })
      .then(receiverAsks).then(senderGives(Refund))
      .expect(state.receiver == GotNegativeCost and state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:46
  run zeroCostIsRefusedTest =
    start({ rate: ZeroCost, burst: AUTOMATIC, mode: Shaping, price: OneEach, strategy: Stop })
      .expect(state.beginning == CostRefused and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:46
  run negativeRateIsRefusedTest =
    start({ rate: NegativeCost, burst: -2, mode: Enforcing, price: ByElement, strategy: Stop })
      .expect(state.beginning == CostRefused and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:47
  run zeroTimeIsRefusedTest =
    start({ rate: ZeroTime, burst: 0, mode: Shaping, price: ByElement, strategy: Stop })
      .expect(state.beginning == TimeRefused and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:48
  run rateAboveOnePerNanoIsRefusedTest =
    start({ rate: AboveOnePerNano, burst: 0, mode: Enforcing, price: OneEach, strategy: Stop })
      .expect(state.beginning == RateRefused and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:59
  run negativeBurstIsRefusedInEnforcingTest =
    start({ rate: Fast, burst: -2, mode: Enforcing, price: OneEach, strategy: Stop })
      .expect(state.beginning == BurstRefused and invariant)

  // `throttle` takes the burst, and the bucket refuses it when the stream starts.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:59-63
  run negativeBurstFailsTheStartInShapingTest =
    start({ rate: Fast, burst: -2, mode: Shaping, price: OneEach, strategy: Stop })
      .expect(state.beginning == BucketRefused and invariant)
}
