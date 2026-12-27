// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What `expectEventPF` and `expectRequest` of a `TestPublisher.Probe` do with the signals that its
// subscriber sends (#677). Each wait takes one event from the head of the queue. The event passes the
// call, or it is gone and the call fails. A wait that finds no event fails with a timeout.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:117-163, stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:226-229, stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:310-350, stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1110-1119, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:485-491
// spec: stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala:33-83
// Differences: none.
module test_publisher_probe_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala:42
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala:78
  // The demands that the spec of Pekko signals.
  pure val AMOUNTS: Set[int] = Set(1, 10)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:49-52
  type PubEvent = Subscribe | RequestMore(int) | CancelSubscription

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:49-52
  // The case of an event that a partial function is defined for.
  type EventCase = SubscribeCase | RequestMoreCase | CancelSubscriptionCase

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:226
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:346
  // The last call, with the case that its last wait was for.
  type Call = NoCall | ExpectEventPF(EventCase) | ExpectRequest(EventCase)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:485-491
  // What the last call gave to the test, with the event that it took.
  type Verdict = NotAsked | Accepted(PubEvent) | Rejected(PubEvent) | TimedOut

  // fraktor-added: what the subscriber has sent. One request and one cancellation bound the model.
  type Sent = NothingSent | RequestSent | CancelSent

  // fraktor-added: the probe with its events, and what its test sees.
  type State = { queue: List[PubEvent], sent: Sent, subscribed: bool, pendingRequest: int, call: Call, verdict: Verdict }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:135-140
  // The subscriber has its subscription, and the test has not looked at the probe yet.
  pure val initial: State = {
    queue: [Subscribe], sent: NothingSent, subscribed: false, pendingRequest: 0, call: NoCall, verdict: NotAsked,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:49-52
  pure def caseOf(event: PubEvent): EventCase = match event {
    | Subscribe => SubscribeCase
    | RequestMore(_) => RequestMoreCase
    | CancelSubscription => CancelSubscriptionCase
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:485-491
  // One wait: it takes the head of the queue whether the event passes or not.
  pure def waited(s: State, call: Call, wanted: EventCase): State =
    if (s.queue.length() == 0) { ...s, call: call, verdict: TimedOut }
    else {
      pure val event = s.queue[0]
      {
        ...s,
        queue: s.queue.tail(),
        call: call,
        verdict: if (caseOf(event) == wanted) Accepted(event) else Rejected(event),
      }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:314
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:160-163
  // The first use of the subscription waits for `Subscribe`. A failed wait leaves the next use to try again.
  pure def withSubscription(s: State): State =
    if (s.subscribed) s
    else {
      pure val after = waited(s, ExpectRequest(SubscribeCase), SubscribeCase)
      { ...after, subscribed: after.verdict == Accepted(Subscribe) }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:346-350
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1117-1119
  pure def requestExpected(s: State): State = {
    pure val ready = withSubscription(s)
    if (not(ready.subscribed)) ready
    else {
      pure val after = waited(ready, ExpectRequest(RequestMoreCase), RequestMoreCase)
      match after.verdict {
        | Accepted(event) => match event {
            | RequestMore(n) => { ...after, pendingRequest: after.pendingRequest + n }
            | _ => after
          }
        | _ => after
      }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:91-92
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1113
  action request: bool = {
    nondet amount = AMOUNTS.oneOf()
    all {
      state.verdict != TimedOut,
      state.sent == NothingSent,
      state' = { ...state, queue: state.queue.append(RequestMore(amount)), sent: RequestSent },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1114
  action cancel: bool = all {
    state.verdict != TimedOut,
    state.sent != CancelSent,
    state' = { ...state, queue: state.queue.append(CancelSubscription), sent: CancelSent },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:226-229
  action expectEventPF: bool = {
    nondet wanted = Set(SubscribeCase, RequestMoreCase, CancelSubscriptionCase).oneOf()
    all {
      state.verdict != TimedOut,
      state' = waited(state, ExpectEventPF(wanted), wanted),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:346-350
  action expectRequest: bool = all {
    state.verdict != TimedOut,
    state' = requestExpected(state),
  }

  // fraktor-added: a timeout ends the test of a probe, and the next test has a probe of its own. This
  // bounds the timeouts of a walk, each of which takes the default timeout in a replay.
  action openNextProbe: bool = all {
    state.verdict == TimedOut,
    state' = initial,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { request, cancel, expectEventPF, expectRequest, openNextProbe }

  // fraktor-added: negative control, a partial function for `Subscribe` accepts a `RequestMore`.
  action mutantAcceptUnmatched: bool = all {
    state.verdict != TimedOut,
    state.queue.length() > 0,
    caseOf(state.queue[0]) == RequestMoreCase,
    state' = {
      ...state,
      queue: state.queue.tail(),
      call: ExpectEventPF(SubscribeCase),
      verdict: Accepted(state.queue[0]),
    },
  }

  // fraktor-added: negative control, `expectRequest` returns the demand and does not add it.
  action mutantForgetDemand: bool = all {
    state.verdict != TimedOut,
    requestExpected(state).pendingRequest != state.pendingRequest,
    state' = { ...requestExpected(state), pendingRequest: state.pendingRequest },
  }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantAcceptUnmatchedStep: bool = any { step, mutantAcceptUnmatched }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantForgetDemandStep: bool = any { step, mutantForgetDemand }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:489
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala:66
  // A call passes only with an event of the case that it waited for, and fails with any other event.
  val unmatchedEventAlwaysRejects: bool = {
    val wanted = match state.call {
      | NoCall => Set()
      | ExpectEventPF(c) => Set(c)
      | ExpectRequest(c) => Set(c)
    }
    match state.verdict {
      | Accepted(event) => wanted == Set(caseOf(event))
      | Rejected(event) => wanted != Set() and not(wanted.contains(caseOf(event)))
      | _ => true
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala:80
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:346-350
  // `expectRequest` adds exactly the demand that it returns, and a partial function adds none.
  val expectRequestUpdatesPending: bool = match state.verdict {
    | Accepted(event) => match event {
        | RequestMore(n) => state.pendingRequest == (if (state.call == ExpectRequest(RequestMoreCase)) n else 0)
        | _ => true
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:487-488
  // A call fails with a timeout only when no event is left.
  val timesOutOnlyWithoutEvent: bool = state.verdict == TimedOut implies state.queue == []

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:313-350
  // Demand is known only to a probe that has its subscription.
  val demandNeedsSubscription: bool = state.pendingRequest != 0 implies state.subscribed

  // fraktor-added: conjunction of the observable guarantees.
  val invariant: bool = and {
    unmatchedEventAlwaysRejects,
    expectRequestUpdatesPending,
    timesOutOnlyWithoutEvent,
    demandNeedsSubscription,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala:57-70
  // The rejected event is gone, and the next call sees the event after it.
  run unmatchedEventRejectedTest = init
    .then(state' = waited(state, ExpectEventPF(SubscribeCase), SubscribeCase))
    .expect(state.verdict == Accepted(Subscribe) and invariant)
    .then(request).expect(invariant)
    .then(state' = waited(state, ExpectEventPF(SubscribeCase), SubscribeCase))
    .expect(state.verdict == Rejected(RequestMore(1)) or state.verdict == Rejected(RequestMore(10)))
    .expect(state.queue == [] and state.pendingRequest == 0 and invariant)
    .then(cancel)
    .then(state' = waited(state, ExpectEventPF(CancelSubscriptionCase), CancelSubscriptionCase))
    .expect(state.verdict == Accepted(CancelSubscription) and state.pendingRequest == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala:72-83
  run expectRequestAddsDemandTest = init
    .then(all { state.sent == NothingSent, state' = { ...state, queue: [Subscribe, RequestMore(10)], sent: RequestSent } })
    .then(expectRequest)
    .expect(state.verdict == Accepted(RequestMore(10)) and state.pendingRequest == 10 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:314
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:160-163
  // A partial function took `Subscribe`, so `expectRequest` finds a request in its place.
  run requestWithoutSubscriptionRejectedTest = init
    .then(state' = waited(state, ExpectEventPF(SubscribeCase), SubscribeCase))
    .then(request).then(expectRequest)
    .expect(state.call == ExpectRequest(SubscribeCase) and state.pendingRequest == 0 and invariant)
    .expect(state.verdict == Rejected(RequestMore(1)) or state.verdict == Rejected(RequestMore(10)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:1117-1119
  run cancellationIsNoRequestTest = init.then(cancel).then(expectRequest)
    .expect(state.verdict == Rejected(CancelSubscription) and state.subscribed and state.pendingRequest == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:487-488
  run emptyQueueTimesOutTest = init.then(expectRequest)
    .expect(state.verdict == TimedOut and state.subscribed and invariant)
    .then(openNextProbe).expect(state == initial and invariant)

  // fraktor-added: the invariant refuses a partial function that accepts another event.
  run mutantAcceptUnmatchedTest = init
    .then(state' = waited(state, ExpectEventPF(SubscribeCase), SubscribeCase))
    .then(request).then(mutantAcceptUnmatched)
    .expect(not(unmatchedEventAlwaysRejects))

  // fraktor-added: the invariant refuses a request whose demand is not added.
  run mutantForgetDemandTest = init.then(request).then(mutantForgetDemand)
    .expect(not(expectRequestUpdatesPending))
}
