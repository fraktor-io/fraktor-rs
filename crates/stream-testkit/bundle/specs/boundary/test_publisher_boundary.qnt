// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a manual `TestPublisher` and a manual `TestSubscriber` show to a test that connects them
// directly (#1267). Each probe keeps the signals of the other side in the order of their arrival. A wait
// takes the signal at the head, whether it is the one that the call wants or not, and it times out only
// when no signal is left.
//
// The test sends elements and terminal signals only through the subscription that it took from the
// publisher probe, and sends nothing after a terminal signal. It requests and cancels only through the
// subscription that it took from the subscriber probe.
//
// Out of scope: the convenience probes, and the calls that want one element or terminal signal
// (`expectNext`, `expectComplete`, `expectError`, `expectNoMessage`).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:117-163, stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:423-448, stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1010-1013, stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1110-1131, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:561-583
// spec: stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala:33-55
// Differences: none.
module test_publisher_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:120
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:426
  // What one probe owes to its test: how many signals it got and gave away, and each broken promise.
  type Contract = { arrived: int, taken: int, outOfOrder: bool, wrongSignal: bool, lostSignal: bool }

  // fraktor-added: a probe that has no signal yet.
  pure val FRESH: Contract = { arrived: 0, taken: 0, outOfOrder: false, wrongSignal: false, lostSignal: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1010-1013
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1113-1114
  pure def arrive(c: Contract): Contract = { ...c, arrived: c.arrived + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:578-583
  // The signal number `place` leaves the probe. `accepted` says that the call passed with it, and `wanted`
  // that it is a signal which the call wants.
  pure def take(c: Contract, place: int, accepted: bool, wanted: bool): Contract = {
    ...c,
    taken: c.taken + 1,
    outOfOrder: c.outOfOrder or place != c.taken,
    wrongSignal: c.wrongSignal or accepted != wanted,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:580
  pure def timeOut(c: Contract): Contract = { ...c, lostSignal: c.lostSignal or c.taken != c.arrived }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:578-583
  pure def contractHolds(c: Contract): bool = and {
    c.taken <= c.arrived,
    not(c.outOfOrder),
    not(c.wrongSignal),
    not(c.lostSignal),
  }
}

module test_publisher_boundary {
  import test_publisher_rules.*

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala:42
  // fraktor-added: a second demand, which tells two requests apart.
  pure val AMOUNTS: Set[int] = Set(1, 10)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala:41
  // fraktor-added: a second element, which tells two elements apart.
  pure val ELEMENTS: Set[int] = Set(1, 2)

  // fraktor-added: the most signals that wait in one probe. It bounds the model.
  pure val MAX_WAITING: int = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:49-52
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:384-388
  // The signals of both sides. A subscription and the cause of an error are compared in the replay.
  type Signal =
    | Subscribe
    | RequestMore(int)
    | CancelSubscription
    | OnSubscribe
    | OnNext(int)
    | OnComplete
    | OnError

  // fraktor-added: a signal with the number of its arrival at the probe.
  type Arrived = { signal: Signal, place: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:578-583
  // What the last call gave to the test, with the signal that it took.
  type Verdict = NotAsked | Accepted(Signal) | Rejected(Signal) | TimedOut

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:120-140
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:426-436
  // One probe: the signals that wait in it, whether the test has its subscription, and its contract.
  type Probe = { waiting: List[Arrived], subscribed: bool, seen: Contract }

  // fraktor-added: both probes, the signals that end a direction, and what the test sees.
  type State = { publisher: Probe, subscriber: Probe, finished: bool, cancelled: bool, verdict: Verdict }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1010-1013
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1113-1114
  pure def signalled(p: Probe, signal: Signal): Probe = {
    ...p,
    waiting: p.waiting.append({ signal: signal, place: p.seen.arrived }),
    seen: arrive(p.seen),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:135-140
  // `subscribe` signals both probes, and the test has looked at neither.
  pure val initial: State = {
    publisher: signalled({ waiting: [], subscribed: false, seen: FRESH }, Subscribe),
    subscriber: signalled({ waiting: [], subscribed: false, seen: FRESH }, OnSubscribe),
    finished: false,
    cancelled: false,
    verdict: NotAsked,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:50
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:385
  // The signals that carry a subscription.
  pure def givesSubscription(signal: Signal): bool = signal == Subscribe or signal == OnSubscribe

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:160-163
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:433-448
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:578-583
  // The signal at the head leaves the probe. With `anySignal` the call wants any signal, otherwise a subscription.
  pure def afterTaking(p: Probe, anySignal: bool): Probe = {
    pure val front = p.waiting[0]
    pure val wanted = anySignal or givesSubscription(front.signal)
    {
      waiting: p.waiting.tail(),
      subscribed: p.subscribed or givesSubscription(front.signal),
      seen: take(p.seen, front.place, wanted, wanted),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:581-582
  pure def verdictOnHead(p: Probe, anySignal: bool): Verdict =
    if (anySignal or givesSubscription(p.waiting[0].signal)) Accepted(p.waiting[0].signal) else Rejected(p.waiting[0].signal)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala:34-36
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:160-163
  action publisherExpectSubscription: bool = all {
    state.publisher.waiting.length() > 0,
    state' = {
      ...state,
      publisher: afterTaking(state.publisher, false),
      verdict: verdictOnHead(state.publisher, false),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:226-229
  action publisherExpectEvent: bool = all {
    state.publisher.waiting.length() > 0,
    state' = {
      ...state,
      publisher: afterTaking(state.publisher, true),
      verdict: verdictOnHead(state.publisher, true),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:433-436
  action subscriberExpectSubscription: bool = all {
    state.subscriber.waiting.length() > 0,
    state' = {
      ...state,
      subscriber: afterTaking(state.subscriber, false),
      verdict: verdictOnHead(state.subscriber, false),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:441-442
  action subscriberExpectEvent: bool = all {
    state.subscriber.waiting.length() > 0,
    state' = {
      ...state,
      subscriber: afterTaking(state.subscriber, true),
      verdict: verdictOnHead(state.subscriber, true),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:447-448
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:580
  // A wait of its own length, which may find no signal.
  action subscriberExpectEventWithin: bool =
    if (state.subscriber.waiting.length() > 0) subscriberExpectEvent
    else all {
      state.verdict != TimedOut,
      state' = {
        ...state,
        subscriber: { ...state.subscriber, seen: timeOut(state.subscriber.seen) },
        verdict: TimedOut,
      },
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1113
  action request: bool = {
    nondet amount = AMOUNTS.oneOf()
    all {
      state.subscriber.subscribed,
      not(state.cancelled),
      state.publisher.waiting.length() < MAX_WAITING,
      state' = { ...state, publisher: signalled(state.publisher, RequestMore(amount)), verdict: NotAsked },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1114
  action cancel: bool = all {
    state.subscriber.subscribed,
    not(state.cancelled),
    state.publisher.waiting.length() < MAX_WAITING,
    state' = {
      ...state,
      publisher: signalled(state.publisher, CancelSubscription),
      cancelled: true,
      verdict: NotAsked,
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1126
  action sendNext: bool = {
    nondet element = ELEMENTS.oneOf()
    all {
      state.publisher.subscribed,
      not(state.finished),
      state.subscriber.waiting.length() < MAX_WAITING,
      state' = { ...state, subscriber: signalled(state.subscriber, OnNext(element)), verdict: NotAsked },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1127
  action sendComplete: bool = all {
    state.publisher.subscribed,
    not(state.finished),
    state.subscriber.waiting.length() < MAX_WAITING,
    state' = {
      ...state,
      subscriber: signalled(state.subscriber, OnComplete),
      finished: true,
      verdict: NotAsked,
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1128
  action sendError: bool = all {
    state.publisher.subscribed,
    not(state.finished),
    state.subscriber.waiting.length() < MAX_WAITING,
    state' = {
      ...state,
      subscriber: signalled(state.subscriber, OnError),
      finished: true,
      verdict: NotAsked,
    },
  }

  // fraktor-added: a test that timed out may end, and the next one has probes of its own.
  action openNextPair: bool = all {
    state.verdict == TimedOut,
    state' = initial,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    publisherExpectSubscription,
    publisherExpectEvent,
    subscriberExpectSubscription,
    subscriberExpectEvent,
    subscriberExpectEventWithin,
    request,
    cancel,
    sendNext,
    sendComplete,
    sendError,
    openNextPair,
  }

  // fraktor-added: negative control, a cancellation overtakes the signal before it in the publisher probe.
  action mutantOvertake: bool = all {
    state.publisher.waiting.length() >= 2,
    state.publisher.waiting[1].signal == CancelSubscription,
    state' = {
      ...state,
      publisher: {
        ...state.publisher,
        waiting: [state.publisher.waiting[0]].concat(state.publisher.waiting.tail().tail()),
        seen: take(state.publisher.seen, state.publisher.waiting[1].place, true, true),
      },
      verdict: Accepted(CancelSubscription),
    },
  }

  // fraktor-added: negative control, a wait times out although the completion is there.
  action mutantLoseCompletion: bool = all {
    state.subscriber.waiting.length() > 0,
    state.subscriber.waiting[0].signal == OnComplete,
    state' = {
      ...state,
      subscriber: {
        ...state.subscriber,
        waiting: [],
        seen: timeOut(state.subscriber.seen),
      },
      verdict: TimedOut,
    },
  }

  // fraktor-added: negative control, a completion overtakes the element that waits in the subscriber probe.
  action mutantReorderCompletion: bool = all {
    state.publisher.subscribed,
    not(state.finished),
    state.subscriber.waiting.length() == 1,
    ELEMENTS.exists(element => state.subscriber.waiting[0].signal == OnNext(element)),
    state' = {
      ...state,
      subscriber: {
        ...state.subscriber,
        waiting: [{ signal: OnComplete, place: state.subscriber.seen.arrived }].concat(state.subscriber.waiting),
        seen: arrive(state.subscriber.seen),
      },
      finished: true,
      verdict: NotAsked,
    },
  }

  // fraktor-added: negative control, the publisher probe takes a request for its subscription.
  action mutantAcceptRequest: bool = all {
    state.publisher.waiting.length() > 0,
    AMOUNTS.exists(amount => state.publisher.waiting[0].signal == RequestMore(amount)),
    state' = {
      ...state,
      publisher: {
        ...state.publisher,
        waiting: state.publisher.waiting.tail(),
        seen: take(state.publisher.seen, state.publisher.waiting[0].place, true, false),
      },
      verdict: Accepted(state.publisher.waiting[0].signal),
    },
  }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantOvertakeStep: bool = any { step, mutantOvertake }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantLoseCompletionStep: bool = any { step, mutantLoseCompletion }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantReorderCompletionStep: bool = any { step, mutantReorderCompletion }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantAcceptRequestStep: bool = any { step, mutantAcceptRequest }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:120
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:426
  // A probe keeps every signal until a call takes it.
  val everySignalIsKept: bool = and {
    state.publisher.seen.arrived == state.publisher.seen.taken + state.publisher.waiting.length(),
    state.subscriber.seen.arrived == state.subscriber.seen.taken + state.subscriber.waiting.length(),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1126-1128
  // The terminal signal is the last one that the subscriber probe has.
  val nothingFollowsTheEnd: bool = state.subscriber.waiting.indices().forall(i =>
    (state.subscriber.waiting[i].signal == OnComplete or state.subscriber.waiting[i].signal == OnError)
      implies i == state.subscriber.waiting.length() - 1
  )

  // fraktor-added: conjunction of the guarantees.
  val invariant: bool = and {
    contractHolds(state.publisher.seen),
    contractHolds(state.subscriber.seen),
    everySignalIsKept,
    nothingFollowsTheEnd,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala:33-55
  run everySignalIsVisibleTest = init
    .then(publisherExpectSubscription).expect(state.verdict == Accepted(Subscribe) and invariant)
    .then(subscriberExpectEvent).expect(state.verdict == Accepted(OnSubscribe) and invariant)
    .then(sendNext).expect(invariant)
    .then(request).expect(invariant)
    .then(publisherExpectEvent)
    .expect(AMOUNTS.exists(amount => state.verdict == Accepted(RequestMore(amount))) and invariant)
    .then(subscriberExpectEvent)
    .expect(ELEMENTS.exists(element => state.verdict == Accepted(OnNext(element))) and invariant)
    .then(sendComplete).expect(invariant)
    .then(subscriberExpectEvent).expect(state.verdict == Accepted(OnComplete) and invariant)
    .then(subscriberExpectEventWithin).expect(state.verdict == TimedOut and invariant)
    .then(openNextPair).expect(state == initial and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:581
  // The signal that is no subscription is gone, and the next call sees the one behind it.
  run wrongSignalIsGoneTest = init
    .then(publisherExpectEvent)
    .then(subscriberExpectSubscription).expect(state.verdict == Accepted(OnSubscribe) and invariant)
    .then(request).then(cancel)
    .then(publisherExpectSubscription)
    .expect(AMOUNTS.exists(amount => state.verdict == Rejected(RequestMore(amount))) and invariant)
    .then(publisherExpectEvent).expect(state.verdict == Accepted(CancelSubscription) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1128
  run errorComesBehindTheElementsTest = init
    .then(publisherExpectSubscription).then(subscriberExpectSubscription)
    .then(sendNext).then(sendError)
    .then(subscriberExpectSubscription)
    .expect(ELEMENTS.exists(element => state.verdict == Rejected(OnNext(element))) and invariant)
    .then(subscriberExpectEventWithin).expect(state.verdict == Accepted(OnError) and invariant)

  // fraktor-added: the contract refuses a signal that overtakes another one.
  run mutantOvertakeTest = init
    .then(subscriberExpectSubscription).then(cancel).then(mutantOvertake)
    .expect(state.publisher.seen.outOfOrder and not(contractHolds(state.publisher.seen)))

  // fraktor-added: the contract refuses a timeout with a signal at hand.
  run mutantLoseCompletionTest = init
    .then(publisherExpectSubscription).then(subscriberExpectSubscription).then(sendComplete)
    .then(mutantLoseCompletion)
    .expect(state.subscriber.seen.lostSignal and not(contractHolds(state.subscriber.seen)))

  // fraktor-added: only the rule about the end refuses a completion before an element. The probe has kept
  // every signal, and no call has taken one of the two yet.
  run mutantReorderCompletionTest = init
    .then(publisherExpectSubscription).then(subscriberExpectSubscription).then(sendNext)
    .then(mutantReorderCompletion)
    .expect(and {
      not(nothingFollowsTheEnd),
      everySignalIsKept,
      contractHolds(state.publisher.seen),
      contractHolds(state.subscriber.seen),
    })

  // fraktor-added: the contract refuses a request that passes for a subscription.
  run mutantAcceptRequestTest = init
    .then(publisherExpectSubscription).then(subscriberExpectSubscription).then(request)
    .then(mutantAcceptRequest)
    .expect(state.publisher.seen.wrongSignal and not(contractHolds(state.publisher.seen)))
}
