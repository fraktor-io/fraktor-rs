// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How the publisher probe at the upstream end of a stream and the waits of both probes behave on a clock that
// the test moves (#4206). The publisher sends into the input boundary of the stream, which asks for a whole input
// buffer first and for more as it passes elements on. A call that waits takes the first signal that it finds, or
// fails once the time of an expectation is over.
//
// The elements are numbered in the order in which the stream gets them, so the counts say which ones arrived. The
// input buffer has two places, so the boundary asks again behind each element. The batches of larger buffers are
// in `boundary_demand_contract.qnt`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:313-355, stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:897-903, stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1110-1124, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:485-491, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:535-546, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:786-815, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:209-318, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1411-1450, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:89-127, stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:210-232
// spec: stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala:33-83
// Differences: none.
module async_time_publisher_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:162-163
  // The places of the input buffer, which are asked for first.
  pure val BUFFER: int = 2

  // fraktor-added: the elements of the list in front of a publisher.
  pure val LISTED: int = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:252
  // `pekko.test.single-expect-default` in seconds.
  pure val EXPECT: int = 3

  // fraktor-added: the delay of `initialDelay` in seconds. A wait of an expectation is longer.
  pure val DELAY: int = 2

  // fraktor-added: the demand without an element, and the elements sent, that bound the model.
  pure val MAX_DEMAND: int = 4

  // fraktor-added: the demand without an element, and the elements sent, that bound the model.
  pure val MAX_SENT: int = 5

  // fraktor-added: a publisher alone, one in front of an `initialDelay`, and `Source(elements) ++ publisher`.
  type Setup = Alone | Delayed | BehindList

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:386-388
  // The end that the subscriber has got.
  type End = NoEnd | Completed | Failed

  // fraktor-added: the last call of the test, as far as a rule is about it.
  type Call = OtherCall | ExpectRequest | ExpectCancellation | ReceiveWithin({ window: int, max: int })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:485-491
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:535-546
  // What the last call gave to the test. `Refused` is a cancellation in the place of a request.
  type Verdict = Passed | Refused | TimedOut | Collected({ elements: int, signals: int })

  // fraktor-added: one record for the stream with its two probes.
  // `listed`, `held` and `buffered` are the elements that wait in the list, in the `Detacher` and in the input buffer.
  // `prefetch`, `replenished` and `cancelQueued` are the signals that the publisher probe has not taken. They come in
  // this order. `lost` is the demand of the requests that `expectCancellation` skipped.
  type State = {
    setup: Setup,
    clock: int,
    gateOpen: bool,
    demand: int,
    listed: int,
    held: int,
    buffered: int,
    sent: int,
    upstreamCompleted: bool,
    errorSent: bool,
    cancelled: bool,
    signalled: bool,
    prefetch: bool,
    replenished: int,
    cancelQueued: bool,
    cancelsTaken: int,
    pending: int,
    lost: int,
    arrived: int,
    taken: int,
    end: End,
    endTaken: bool,
    call: Call,
    since: int,
    verdict: Verdict,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:285-300
  // The boundary has its subscription and has asked for a whole input buffer.
  pure def started(setup: Setup): State = {
    setup: setup, clock: 0, gateOpen: setup != Delayed, demand: 0,
    listed: if (setup == BehindList) LISTED else 0, held: 0, buffered: 0, sent: 0,
    upstreamCompleted: false, errorSent: false, cancelled: false, signalled: false,
    prefetch: true, replenished: 0, cancelQueued: false, cancelsTaken: 0, pending: 0, lost: 0,
    arrived: 0, taken: 0, end: NoEnd, endTaken: false,
    call: OtherCall, since: 0, verdict: Passed,
  }

  // fraktor-added: the smaller of two numbers.
  pure def least(a: int, b: int): int = if (a < b) a else b

  // fraktor-added: whether the stream can still send anything to the subscriber.
  pure def running(s: State): bool = s.end == NoEnd and not(s.cancelled)

  // fraktor-added: the elements that the subscriber has not got.
  pure def waiting(s: State): int = s.listed + s.held + s.buffered

  // fraktor-added: the demand of the requests that the publisher probe has not taken.
  pure def queued(s: State): int = s.replenished + (if (s.prefetch) BUFFER else 0)

  // fraktor-added: a call starts.
  pure def asked(s: State, call: Call): State = { ...s, call: call, since: s.clock, verdict: Passed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:209-223
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:279-283
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:304-318
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1436-1446
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:89-127
  // The stream passes on what the subscriber wants: first the list, then what the publisher sent. The `Detacher` in
  // front of `concat` takes an element ahead. Each element that leaves the input buffer makes a request. The stream
  // completes with its last element if the publisher has completed, and it needs no demand for that.
  pure def settled(s: State): State = {
    pure val moved = if (s.gateOpen and running(s)) least(s.demand, waiting(s)) else 0
    pure val fromList = least(moved, s.listed)
    pure val left = s.held + s.buffered - (moved - fromList)
    pure val held = if (s.setup == BehindList and left > 0) 1 else 0
    pure val dequeued = if (s.upstreamCompleted) 0 else s.buffered - (left - held)
    pure val ends = running(s) and s.upstreamCompleted and moved == waiting(s)
    {
      ...s,
      demand: s.demand - moved,
      listed: s.listed - fromList,
      held: held,
      buffered: left - held,
      replenished: s.replenished + dequeued,
      arrived: s.arrived + moved,
      end: if (ends) Completed else s.end,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:226-231
  // The timer of `initialDelay` fires, and the operator pulls if the subscriber wants an element.
  pure def fired(s: State): State = settled({ ...s, gateOpen: true, clock: DELAY })

  // fraktor-added: whether the publisher probe finds a signal.
  pure def hasSignal(s: State): bool = s.prefetch or s.replenished > 0 or s.cancelQueued

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:485-488
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:844-857
  // A wait for a signal of the publisher probe. It goes on for as long as an expectation waits.
  pure def awaited(s: State): State = {
    pure val later = if (hasSignal(s) or s.gateOpen) s else fired(s)
    if (hasSignal(later)) later else { ...later, clock: s.clock + EXPECT }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:346-350
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1117-1119
  // `expectRequest` takes one signal. The demand of a request is added to the current pending requests.
  pure def requested(s: State): State = {
    pure val a = awaited(s)
    if (a.prefetch) { ...a, prefetch: false, pending: a.pending + BUFFER }
    else if (a.replenished > 0) { ...a, replenished: a.replenished - 1, pending: a.pending + 1 }
    else if (a.cancelQueued) { ...a, cancelQueued: false, cancelsTaken: a.cancelsTaken + 1, verdict: Refused }
    else { ...a, verdict: TimedOut }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:324-329
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:241-248
  // `sendNext` uses one of the pending requests and waits for a request without one. The boundary ignores an
  // element behind the end.
  pure def offered(s: State): State = {
    pure val ready = if (s.pending > 0) s else requested(s)
    pure val accepted = if (ready.upstreamCompleted) 0 else 1
    if (ready.verdict != Passed) ready
    else settled({
      ...ready,
      pending: ready.pending - 1,
      buffered: ready.buffered + accepted,
      sent: ready.sent + accepted,
    })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:263-268
  // `sendError` clears what waits and fails the stream at once. `Concat` fails as well, and its list is gone.
  pure def failed(s: State): State =
    if (not(running(s))) s
    else { ...s, listed: 0, held: 0, buffered: 0, upstreamCompleted: true, errorSent: true, end: Failed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:231-239
  // A publisher that has completed gets no signal of the cancellation.
  pure def stopped(s: State): State =
    if (not(running(s))) s
    else {
      ...s,
      listed: 0, held: 0, buffered: 0,
      upstreamCompleted: true,
      cancelled: true,
      signalled: not(s.upstreamCompleted),
      cancelQueued: not(s.upstreamCompleted),
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:352-355
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1121-1124
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:535-546
  // `expectCancellation` skips each request and takes the cancellation, or it waits until its time is over.
  pure def cancellationExpected(s: State): State = {
    pure val later = if (s.cancelQueued or s.gateOpen) s else fired(s)
    {
      ...later,
      clock: if (s.cancelQueued) s.clock else s.clock + EXPECT,
      prefetch: false,
      replenished: 0,
      lost: later.lost + queued(later),
      cancelQueued: false,
      cancelsTaken: s.cancelsTaken + (if (s.cancelQueued) 1 else 0),
      verdict: if (s.cancelQueued) Passed else TimedOut,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:897-903
  // The signals that the subscriber probe has and the test has not taken. An end is one of them.
  pure def unread(s: State): int = s.arrived - s.taken + (if (s.end != NoEnd and not(s.endTaken)) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:897-903
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:786-815
  // `receiveWithin` takes every signal until it has `max` or its time is over, and returns the elements.
  pure def received(s: State, window: int, max: int): State = {
    pure val later = if (unread(s) >= max or s.gateOpen or window < DELAY) s else fired(s)
    pure val signals = least(max, unread(later))
    pure val elements = least(signals, later.arrived - later.taken)
    {
      ...later,
      clock: if (signals == max) later.clock else s.clock + window,
      taken: later.taken + elements,
      endTaken: later.endTaken or signals > elements,
      verdict: Collected({ elements: elements, signals: signals }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1133-1138
  action init: bool = {
    nondet setup = Set(Alone, Delayed, BehindList).oneOf()
    state' = started(setup)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1040-1043
  action request: bool = {
    nondet amount = Set(1, 3).oneOf()
    all {
      state.demand + amount <= MAX_DEMAND,
      state' = settled({ ...asked(state, OtherCall), demand: state.demand + amount }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:231-239
  action cancel: bool = state' = stopped(asked(state, OtherCall))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:324-329
  action sendNext: bool = all {
    state.sent < MAX_SENT,
    state' = offered(asked(state, OtherCall)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:336-339
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:279-283
  action sendComplete: bool = state' = settled({ ...asked(state, OtherCall), upstreamCompleted: true })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:341-344
  action sendError: bool = state' = failed(asked(state, OtherCall))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:346-350
  action expectRequest: bool = state' = requested(asked(state, ExpectRequest))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:352-355
  action expectCancellation: bool = state' = cancellationExpected(asked(state, ExpectCancellation))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:897-903
  action receiveWithin: bool = {
    nondet window = Set(0, 3).oneOf()
    nondet max = Set(1, 4).oneOf()
    state' = received(asked(state, ReceiveWithin({ window: window, max: max })), window, max)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    request, cancel, sendNext, sendComplete, sendError, expectRequest, expectCancellation, receiveWithin,
  }

  // fraktor-added: negative control, an error waits behind the elements of the input buffer.
  action mutantHoldErrorBack: bool = all {
    running(state), state.buffered > 0,
    state' = { ...asked(state, OtherCall), upstreamCompleted: true, errorSent: true },
  }

  // fraktor-added: negative control, `receiveWithin` stops at the end of the stream and leaves it.
  action mutantStopAtEnd: bool = all {
    state.end != NoEnd, not(state.endTaken), state.arrived - state.taken < 4,
    state' = {
      ...asked(state, ReceiveWithin({ window: 3, max: 4 })),
      taken: state.arrived,
      verdict: Collected({ elements: state.arrived - state.taken, signals: state.arrived - state.taken }),
    },
  }

  // fraktor-added: negative control, a completion drops the list that is not delivered.
  action mutantDropList: bool = all {
    running(state), state.listed > 0, state.held == 0,
    state' = { ...asked(state, OtherCall), upstreamCompleted: true, listed: 0, end: Completed },
  }

  // fraktor-added: negative control, `expectRequest` looks at a request and does not take it.
  action mutantPeekRequest: bool = all {
    state.prefetch or state.replenished > 0, state.pending == 0,
    state' = asked(state, ExpectRequest),
  }

  // fraktor-added: negative control, `sendNext` without demand fails at once.
  action mutantRefuseAtOnce: bool = all {
    state.pending == 0, not(hasSignal(state)),
    state' = { ...asked(state, OtherCall), verdict: TimedOut },
  }

  // fraktor-added: negative control, `expectCancellation` looks at the cancellation and does not take it.
  action mutantPeekCancellation: bool = all {
    state.cancelQueued,
    state' = asked(state, ExpectCancellation),
  }

  // fraktor-added: negative control, `expectCancellation` without a cancellation fails at once.
  action mutantExpectAtOnce: bool = all {
    not(state.cancelQueued), not(state.prefetch), state.replenished == 0,
    state' = { ...asked(state, ExpectCancellation), verdict: TimedOut },
  }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantHoldErrorBackStep: bool = any { step, mutantHoldErrorBack }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantStopAtEndStep: bool = any { step, mutantStopAtEnd }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantDropListStep: bool = any { step, mutantDropList }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantPeekRequestStep: bool = any { step, mutantPeekRequest }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantRefuseAtOnceStep: bool = any { step, mutantRefuseAtOnce }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantPeekCancellationStep: bool = any { step, mutantPeekCancellation }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantExpectAtOnceStep: bool = any { step, mutantExpectAtOnce }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:263-268
  // An error reaches the subscriber at once, and nothing waits behind it.
  val errorIsNotHeldBack: bool = state.errorSent implies (state.end == Failed and waiting(state) == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1439-1446
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:279-283
  // A completion comes behind the whole list and each element that the publisher sent.
  val completionLosesNothing: bool =
    state.end == Completed implies state.arrived == state.sent + (if (state.setup == BehindList) LISTED else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:209-223
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:324-350
  // While the publisher is open, each place of the input buffer is taken by an element or by demand that the probe
  // still has, has not taken yet, or has skipped.
  val demandFillsTheBuffer: bool = not(state.upstreamCompleted) implies
    state.buffered + state.pending + queued(state) + state.lost == BUFFER

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:346-350
  // `expectRequest` passes with demand that `sendNext` can use.
  val requestBringsDemand: bool = (state.call == ExpectRequest and state.verdict == Passed) implies state.pending > 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:485-488
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:535-543
  // A call that finds no signal fails only once the time of an expectation is over.
  val timeoutTakesItsTime: bool = state.verdict == TimedOut implies state.clock == state.since + EXPECT

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1121-1124
  // The signal of a cancellation is taken once at most.
  val cancellationIsTakenOnce: bool = and {
    state.cancelsTaken + (if (state.cancelQueued) 1 else 0) == (if (state.signalled) 1 else 0),
    (state.call == ExpectCancellation and state.verdict == Passed) implies
      (state.cancelsTaken == 1 and not(state.cancelQueued)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:897-903
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:792-804
  // `receiveWithin` ends with `max` signals, or with no signal left and its time over.
  val receiveWithinEndsInTime: bool = match state.call {
    | ReceiveWithin(asked) => match state.verdict {
        | Collected(got) =>
          got.signals == asked.max or (unread(state) == 0 and state.clock == state.since + asked.window)
        | _ => false
      }
    | _ => true
  }

  // fraktor-added: conjunction of the observable guarantees.
  val invariant: bool = and {
    errorIsNotHeldBack,
    completionLosesNothing,
    demandFillsTheBuffer,
    requestBringsDemand,
    timeoutTakesItsTime,
    cancellationIsTakenOnce,
    receiveWithinEndsInTime,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:263-268
  run errorOvertakesTheInputBufferTest = (state' = started(Alone))
    .then(sendNext).then(sendNext).expect(state.buffered == BUFFER and invariant)
    .then(sendError).expect(state.end == Failed and state.arrived == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:897-903
  run receiveWithinTakesTheEndTest = (state' = started(Alone))
    .then(sendComplete).expect(state.end == Completed)
    .then(state' = received(asked(state, ReceiveWithin({ window: 3, max: 4 })), 3, 4))
    .expect(state.verdict == Collected({ elements: 0, signals: 1 }) and state.clock == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1439-1446
  run completionWaitsForTheListTest = (state' = started(BehindList))
    .then(sendComplete).expect(state.end == NoEnd and invariant)
    .then(all { state.demand == 0, state' = settled({ ...asked(state, OtherCall), demand: 3 }) })
    .expect(state.end == Completed and state.arrived == LISTED and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:346-350
  run requestIsTakenOnceTest = (state' = started(Alone))
    .then(expectRequest).expect(state.verdict == Passed and state.pending == BUFFER and invariant)
    .then(expectRequest).expect(state.verdict == TimedOut and state.clock == EXPECT and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:324-329
  run sendNextWaitsForTheTimerTest = (state' = started(Delayed))
    .then(all { state.demand == 0, state' = settled({ ...asked(state, OtherCall), demand: 1 }) })
    .then(sendNext).then(sendNext).expect(state.clock == 0 and state.arrived == 0 and invariant)
    .then(sendNext).expect(state.verdict == Passed and state.clock == DELAY and state.arrived == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:324-329
  run sendNextWithoutDemandTest = (state' = started(Alone))
    .then(sendNext).then(sendNext).then(sendNext)
    .expect(state.verdict == TimedOut and state.sent == 2 and state.clock == EXPECT and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:352-355
  run cancellationIsTakenOnceTest = (state' = started(Alone))
    .then(cancel).then(expectCancellation).expect(state.verdict == Passed and state.lost == BUFFER and invariant)
    .then(expectCancellation).expect(state.verdict == TimedOut and state.clock == EXPECT and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1117-1119
  run cancellationIsNoRequestTest = (state' = started(Alone))
    .then(expectRequest).then(cancel).then(expectRequest)
    .expect(state.verdict == Refused and not(state.cancelQueued) and invariant)

  // fraktor-added: the invariants refuse an error that waits.
  run mutantHoldErrorBackTest = (state' = started(Alone)).then(sendNext).then(mutantHoldErrorBack)
    .expect(not(errorIsNotHeldBack))

  // fraktor-added: the invariants refuse a `receiveWithin` that leaves the end.
  run mutantStopAtEndTest = (state' = started(Alone)).then(sendComplete).then(mutantStopAtEnd)
    .expect(not(receiveWithinEndsInTime))

  // fraktor-added: the invariants refuse a completion without the list.
  run mutantDropListTest = (state' = started(BehindList)).then(mutantDropList)
    .expect(not(completionLosesNothing))

  // fraktor-added: the invariants refuse a request that stays.
  run mutantPeekRequestTest = (state' = started(Alone)).then(mutantPeekRequest)
    .expect(not(requestBringsDemand))

  // fraktor-added: the invariants refuse a `sendNext` that does not wait.
  run mutantRefuseAtOnceTest = (state' = started(Alone)).then(sendNext).then(sendNext).then(mutantRefuseAtOnce)
    .expect(not(timeoutTakesItsTime))

  // fraktor-added: the invariants refuse a cancellation that stays.
  run mutantPeekCancellationTest = (state' = started(Alone)).then(cancel).then(mutantPeekCancellation)
    .expect(not(cancellationIsTakenOnce))

  // fraktor-added: the invariants refuse an `expectCancellation` that does not wait.
  run mutantExpectAtOnceTest = (state' = started(Alone)).then(expectRequest).then(mutantExpectAtOnce)
    .expect(not(timeoutTakesItsTime))
}
