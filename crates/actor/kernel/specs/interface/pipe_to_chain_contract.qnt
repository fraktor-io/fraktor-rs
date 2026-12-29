// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// One future whose result goes to several recipients, `future.pipeTo(a).pipeTo(b)` and
// `pipe(future).to(c)`.
//
// `pipeTo` returns the future of `Future.andThen`: it has the result of the first future,
// and it gets it after the send. So `b` gets the result after `a`. `to` returns the future
// it was called on, so `c` waits for no other recipient. A context that refuses the send to
// `a` fails the future of that send, and `b` gets the refusal.
//
// The context runs one task at a time, when the walk lets it. A user sees what the recipients
// got, and what each future ended with: the first one, which `to` returns, and those that the
// two `pipeTo` return. `T` of `Future[T]` is any type, so all of this holds as well for a value
// that is a message already.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:30-53
// spec: actor-tests/src/test/scala/org/apache/pekko/dataflow/Future2Actor.scala:32-62, actor-tests/src/test/scala/org/apache/pekko/pattern/PipeToSpec.scala:29-102
// Differences: none.
module pipe_to_chain_contract {
  // fraktor-added: no recipient has got anything.
  pure val NOTHING_RECEIVED: List[Received] = []

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/dataflow/Future2Actor.scala:32-48
  type Recipient = First | Second | Aside

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:32-35
  type Content = Value | Failure | Refusal

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:30
  type Outcome = Running | Ended(Content)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:32
  type Send = NotAsked | Asked(Content) | Sent | Refused

  // fraktor-added: what one recipient got.
  type Received = { recipient: Recipient, content: Content }

  // fraktor-added: one record for the future, its sends, and what arrived.
  type State = {
    future: Outcome,
    refusesNext: bool,
    first: Send,
    second: Send,
    aside: Send,
    afterFirst: Outcome,
    afterSecond: Outcome,
    received: List[Received],
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:30
  pure val initial: State = {
    future: Running,
    refusesNext: false,
    first: NotAsked,
    second: NotAsked,
    aside: NotAsked,
    afterFirst: Running,
    afterSecond: Running,
    received: NOTHING_RECEIVED,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:33-34
  pure def delivered(s: State, recipient: Recipient, content: Content): State =
    { ...s, received: s.received.append({ recipient: recipient, content: content }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:32
  pure def ended(s: State, content: Content): State =
    if (s.refusesNext)
      {
        ...s,
        future: Ended(content),
        refusesNext: false,
        first: Refused,
        second: Asked(Refusal),
        aside: Asked(content),
        afterFirst: Ended(Refusal),
      }
    else { ...s, future: Ended(content), first: Asked(content), aside: Asked(content) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:31-36
  pure def sentToFirst(s: State, content: Content): State =
    { ...delivered(s, First, content), first: Sent, second: Asked(content), afterFirst: Ended(content) }

  // fraktor-added: whether the context has the task of `send`.
  pure def isAsked(send: Send): bool = match send {
    | Asked(_) => true
    | _ => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:30-53
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:33
  action succeed: bool = all { state.future == Running, state' = ended(state, Value) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:34
  action failTheFuture: bool = all { state.future == Running, state' = ended(state, Failure) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118
  action refuseNext: bool = all {
    state.future == Running,
    not(state.refusesNext),
    state' = { ...state, refusesNext: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:31-36
  action sendToFirst: bool = match state.first {
    | Asked(content) => state' = sentToFirst(state, content)
    | _ => all { false, state' = state }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:31-36
  action sendToSecond: bool = match state.second {
    | Asked(content) => state' = { ...delivered(state, Second, content), second: Sent, afterSecond: Ended(content) }
    | _ => all { false, state' = state }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:44-47
  action sendAside: bool = match state.aside {
    | Asked(content) => state' = { ...delivered(state, Aside, content), aside: Sent }
    | _ => all { false, state' = state }
  }

  // fraktor-added: nothing is left to do, so that a walk never ends early.
  action rest: bool = all {
    state.future != Running,
    Set(state.first, state.second, state.aside).forall(send => not(isAsked(send))),
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { succeed, failTheFuture, refuseNext, sendToFirst, sendToSecond, sendAside, rest }

  // fraktor-added: negative control, the returned future ends with the first one.
  action mutantSecondDoesNotWait: bool = all {
    state.future == Running,
    not(state.refusesNext),
    state' = { ...ended(state, Value), second: Asked(Value) },
  }

  // fraktor-added: negative control, `pipeTo` returns a future that has no result.
  action mutantSecondGetsNothing: bool = match state.first {
    | Asked(content) => state' = { ...delivered(state, First, content), first: Sent, second: Sent }
    | _ => all { false, state' = state }
  }

  // fraktor-added: negative control, a refused send leaves the returned future running.
  action mutantRefusalIsForgotten: bool = all {
    state.future == Running,
    state.refusesNext,
    state' = { ...ended(state, Value), second: Refused, afterFirst: Running },
  }

  // fraktor-added: negative control, `to` returns the future of its send.
  action mutantAsideWaits: bool = all {
    state.future == Running,
    not(state.refusesNext),
    state' = { ...ended(state, Value), aside: NotAsked },
  }

  // fraktor-added: negative control, the send takes the value, and whoever awaits the returned future gets none.
  action mutantAwaitedValueIsLost: bool = match state.first {
    | Asked(content) => state' = { ...sentToFirst(state, content), afterFirst: Running }
    | _ => all { false, state' = state }
  }

  // fraktor-added: the walks of `mutantSecondDoesNotWait`.
  action mutantStepSecondDoesNotWait: bool = any { step, mutantSecondDoesNotWait }

  // fraktor-added: the walks of `mutantSecondGetsNothing`.
  action mutantStepSecondGetsNothing: bool = any { step, mutantSecondGetsNothing }

  // fraktor-added: the walks of `mutantRefusalIsForgotten`.
  action mutantStepRefusalIsForgotten: bool = any { step, mutantRefusalIsForgotten }

  // fraktor-added: the walks of `mutantAsideWaits`.
  action mutantStepAsideWaits: bool = any { step, mutantAsideWaits }

  // fraktor-added: the walks of `mutantAwaitedValueIsLost`.
  action mutantStepAwaitedValueIsLost: bool = any { step, mutantAwaitedValueIsLost }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:31-36
  val eachRecipientGetsOneMessage: bool =
    Set(First, Second, Aside).forall(recipient =>
      state.received.select(message => message.recipient == recipient).length() <= 1
    )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:32
  val secondComesAfterFirst: bool =
    state.second != NotAsked implies state.first.in(Set(Sent, Refused))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:33-34
  val recipientsGetTheResult: bool =
    state.received.indices().forall(index => {
      val message = state.received[index]
      or {
        state.future == Ended(message.content),
        message == { recipient: Second, content: Refusal } and state.first == Refused,
      }
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:44-47
  val asideWaitsForTheFutureAlone: bool = (state.future == Running) iff (state.aside == NotAsked)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:31-36
  val chainGoesOn: bool = state.first.in(Set(Sent, Refused)) implies state.second != NotAsked

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:31-36
  val returnedFuturesEndAfterTheirSends: bool = and {
    (state.afterFirst != Running) iff state.first.in(Set(Sent, Refused)),
    (state.afterSecond != Running) iff state.second == Sent,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:31-36
  val returnedFuturesHaveTheResult: bool = and {
    state.afterFirst.in(Set(Running, state.future)) or (state.first == Refused and state.afterFirst == Ended(Refusal)),
    state.afterSecond.in(Set(Running, state.afterFirst)),
  }

  // fraktor-added: the whole contract.
  val invariant: bool = and {
    eachRecipientGetsOneMessage,
    secondComesAfterFirst,
    recipientsGetTheResult,
    asideWaitsForTheFutureAlone,
    chainGoesOn,
    returnedFuturesEndAfterTheirSends,
    returnedFuturesHaveTheResult,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/dataflow/Future2Actor.scala:32-35
  run bothRecipientsGetTheValueTest = init
    .then(succeed).then(sendToFirst).then(sendToSecond)
    .expect(state.received == [{ recipient: First, content: Value }, { recipient: Second, content: Value }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/pattern/PipeToSpec.scala:39-43
  run bothRecipientsGetTheFailureTest = init
    .then(failTheFuture).then(sendToFirst).then(sendToSecond)
    .expect(state.received == [{ recipient: First, content: Failure }, { recipient: Second, content: Failure }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:44-47
  run toDoesNotWaitForTheChainTest = init
    .then(succeed).then(sendAside)
    .expect(state.received == [{ recipient: Aside, content: Value }] and state.first == Asked(Value) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:32
  run aRefusedSendFailsTheReturnedFutureTest = init
    .then(refuseNext).then(succeed).then(sendToSecond).then(sendAside)
    .expect(state.received == [{ recipient: Second, content: Refusal }, { recipient: Aside, content: Value }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:31-36
  run whoeverAwaitsGetsTheValueAfterTheSendTest = init
    .then(succeed).expect(state.future == Ended(Value) and state.afterFirst == Running and invariant)
    .then(sendToFirst).expect(state.afterFirst == Ended(Value) and state.afterSecond == Running and invariant)
    .then(sendToSecond).expect(state.afterSecond == Ended(Value) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:31-36
  run whoeverAwaitsGetsTheFailureTest = init
    .then(failTheFuture).then(sendToFirst).then(sendToSecond)
    .expect(Set(state.future, state.afterFirst, state.afterSecond) == Set(Ended(Failure)) and invariant)

  // fraktor-added: the negative control sends to the second before the first.
  run mutantSecondDoesNotWaitTest = init.then(mutantSecondDoesNotWait).expect(not(secondComesAfterFirst))

  // fraktor-added: the negative control stops the chain without a message to the second.
  run mutantSecondGetsNothingTest = init
    .then(succeed).then(mutantSecondGetsNothing).expect(state.second == Sent and state.received.length() == 1)

  // fraktor-added: the negative control keeps the refusal from the second.
  run mutantRefusalIsForgottenTest = init
    .then(refuseNext).then(mutantRefusalIsForgotten).expect(state.second == Refused and state.received == NOTHING_RECEIVED)

  // fraktor-added: the negative control has `to` wait.
  run mutantAsideWaitsTest = init.then(mutantAsideWaits).expect(not(asideWaitsForTheFutureAlone))

  // fraktor-added: the negative control leaves the returned future without the value that was sent.
  run mutantAwaitedValueIsLostTest = init
    .then(succeed).then(mutantAwaitedValueIsLost)
    .expect(state.received.length() == 1 and not(returnedFuturesEndAfterTheirSends))
}
