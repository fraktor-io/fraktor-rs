// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A promise with an address: `PromiseRef(system, timeout)`.
//
// The first message to the address completes the promise, and so do the timeout, a stop of the
// address, and whoever has the promise. The first of them wins. The address stops with the
// promise: its watcher is told once, its timer is cancelled, its temporary name goes, and each
// later message to it is a dead letter. A timeout that is not positive makes no address.
//
// The result and the end of the address are one step here, because Pekko stops the address in
// `onComplete` on the calling thread. The time between them, which another thread can see, is
// not in this model.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/pattern/PromiseRef.scala:43-171, actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:514-747
// spec: actor-tests/src/test/scala/org/apache/pekko/pattern/PromiseRefSpec.scala:37-85
// Differences: none.
module promise_ref_contract {
  // fraktor-added: how many late messages one walk sends.
  pure val MOST_LATE: int = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:621-625
  type Result = Message | Failure | TimedOut | Killed | Given

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PromiseRef.scala:55
  type Promise = NotMade | Open | Completed(Result)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:656-661
  type Watcher = Unregistered | Watching | Told

  // fraktor-added: one record for the promise and its address.
  type State = {
    promise: Promise,
    refused: bool,
    hasName: bool,
    hasTimer: bool,
    watcher: Watcher,
    deadLetters: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PromiseRef.scala:87
  pure val initial: State = {
    promise: NotMade,
    refused: false,
    hasName: false,
    hasTimer: false,
    watcher: Unregistered,
    deadLetters: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:742-745
  pure def completed(s: State, result: Result): State = {
    ...s,
    promise: Completed(result),
    hasName: false,
    hasTimer: false,
    watcher: if (s.watcher == Watching) Told else s.watcher,
  }

  // fraktor-added: whether there is a promise with a result.
  pure def isCompleted(s: State): bool = match s.promise {
    | Completed(_) => true
    | _ => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PromiseRef.scala:87-90
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PromiseRef.scala:166-169
  action make: bool = all {
    state.promise == NotMade,
    state' = { ...state, promise: Open, hasName: true, hasTimer: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PromiseRef.scala:170-171
  action makeWithoutTime: bool = all {
    state.promise == NotMade,
    not(state.refused),
    state' = { ...state, refused: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:621-626
  action send: bool = all { state.promise == Open, state' = completed(state, Message) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:623
  action sendFailure: bool = all { state.promise == Open, state' = completed(state, Failure) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:616-618
  action sendLate: bool = all {
    isCompleted(state),
    state.deadLetters < MOST_LATE,
    state' = { ...state, deadLetters: state.deadLetters + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:728-737
  action expire: bool = all { state.promise == Open, state' = completed(state, TimedOut) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:654-661
  action stopAddress: bool = all { state.promise == Open, state' = completed(state, Killed) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PromiseRef.scala:52-55
  action completePromise: bool = all { state.promise == Open, state' = completed(state, Given) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:635-641
  action watch: bool = all {
    state.promise != NotMade,
    state.watcher == Unregistered,
    state' = { ...state, watcher: if (isCompleted(state)) Told else Watching },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:642-645
  action unwatch: bool = all { state.watcher == Watching, state' = { ...state, watcher: Unregistered } }

  // fraktor-added: nothing is left to do, so that a walk never ends early.
  action rest: bool = all {
    isCompleted(state),
    state.watcher == Told,
    state.deadLetters == MOST_LATE,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    make, makeWithoutTime, send, sendFailure, sendLate, expire, stopAddress, completePromise, watch, unwatch, rest,
  }

  // fraktor-added: negative control, a refused timeout makes the address all the same.
  action mutantMakeWithoutTime: bool = all {
    state.promise == NotMade,
    state' = { ...state, promise: Open, hasName: true, hasTimer: true },
  }

  // fraktor-added: negative control, a failure arrives as a message.
  action mutantFailureIsAMessage: bool = all { state.promise == Open, state' = completed(state, Message) }

  // fraktor-added: negative control, a later message takes the place of the result.
  action mutantLateMessageWins: bool = all {
    isCompleted(state),
    state.promise != Completed(Message),
    state' = { ...state, promise: Completed(Message) },
  }

  // fraktor-added: negative control, the address outlives a promise that was completed by hand.
  action mutantAddressOutlivesThePromise: bool = all {
    state.promise == Open,
    state.watcher == Watching,
    state' = { ...state, promise: Completed(Given), watcher: Watching },
  }

  // fraktor-added: negative control, the timer outlives the reply.
  action mutantTimerOutlivesTheReply: bool = all {
    state.promise == Open,
    state' = { ...completed(state, Message), hasTimer: true },
  }

  // fraktor-added: negative control, a watcher that comes late hears nothing.
  action mutantLateWatcherWaits: bool = all {
    isCompleted(state),
    state.watcher == Unregistered,
    state' = { ...state, watcher: Watching },
  }

  // fraktor-added: the walks of `mutantMakeWithoutTime`.
  action mutantStepMakeWithoutTime: bool = any { step, mutantMakeWithoutTime }

  // fraktor-added: the walks of `mutantFailureIsAMessage`.
  action mutantStepFailureIsAMessage: bool = any { step, mutantFailureIsAMessage }

  // fraktor-added: the walks of `mutantLateMessageWins`.
  action mutantStepLateMessageWins: bool = any { step, mutantLateMessageWins }

  // fraktor-added: the walks of `mutantAddressOutlivesThePromise`.
  action mutantStepAddressOutlivesThePromise: bool = any { step, mutantAddressOutlivesThePromise }

  // fraktor-added: the walks of `mutantTimerOutlivesTheReply`.
  action mutantStepTimerOutlivesTheReply: bool = any { step, mutantTimerOutlivesTheReply }

  // fraktor-added: the walks of `mutantLateWatcherWaits`.
  action mutantStepLateWatcherWaits: bool = any { step, mutantLateWatcherWaits }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:742-745
  val addressStopsWithThePromise: bool = and {
    state.hasName iff state.promise == Open,
    state.hasTimer iff state.promise == Open,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:656-661
  val noWatcherWaitsForAnEndedAddress: bool = state.watcher == Watching implies state.promise == Open

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:616-618
  val onlyLateMessagesAreDeadLetters: bool = state.deadLetters > 0 implies isCompleted(state)

  // fraktor-added: the whole contract.
  val invariant: bool = and {
    addressStopsWithThePromise,
    noWatcherWaitsForAnEndedAddress,
    onlyLateMessagesAreDeadLetters,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/pattern/PromiseRefSpec.scala:37-46
  run aMessageCompletesThePromiseTest = init
    .then(make).then(send)
    .expect(state.promise == Completed(Message) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/pattern/PromiseRefSpec.scala:48-52
  run aTimeoutThatIsNotPositiveMakesNoAddressTest = init
    .then(makeWithoutTime)
    .expect(state.promise == NotMade and state.refused and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/pattern/PromiseRefSpec.scala:54-65
  run onlyTheFirstMessageCountsTest = init
    .then(make).then(send).then(sendLate)
    .expect(state.promise == Completed(Message) and state.deadLetters == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:742-745
  run aPromiseCompletedByHandStopsTheAddressTest = init
    .then(make).then(watch).then(completePromise).then(sendLate)
    .expect(state.watcher == Told and state.deadLetters == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:635-641
  run aLateWatcherIsToldAtOnceTest = init
    .then(make).then(expire).then(watch)
    .expect(state.watcher == Told and state.promise == Completed(TimedOut) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:654-661
  run aStopFailsThePromiseTest = init
    .then(make).then(watch).then(unwatch).then(stopAddress)
    .expect(state.watcher == Unregistered and state.promise == Completed(Killed) and invariant)

  // fraktor-added: the negative control makes an address without a positive timeout.
  run mutantMakeWithoutTimeTest = init.then(mutantMakeWithoutTime).expect(state.promise == Open and not(state.refused))

  // fraktor-added: the negative control takes a failure for a message.
  run mutantFailureIsAMessageTest = init
    .then(make).then(mutantFailureIsAMessage).expect(state.promise == Completed(Message))

  // fraktor-added: the negative control replaces the result.
  run mutantLateMessageWinsTest = init
    .then(make).then(expire).then(mutantLateMessageWins).expect(state.promise == Completed(Message))

  // fraktor-added: the negative control leaves the address and its watcher behind.
  run mutantAddressOutlivesThePromiseTest = init
    .then(make).then(watch).then(mutantAddressOutlivesThePromise)
    .expect(not(addressStopsWithThePromise) and not(noWatcherWaitsForAnEndedAddress))

  // fraktor-added: the negative control leaves the timer behind.
  run mutantTimerOutlivesTheReplyTest = init
    .then(make).then(mutantTimerOutlivesTheReply).expect(not(addressStopsWithThePromise))

  // fraktor-added: the negative control never tells the late watcher.
  run mutantLateWatcherWaitsTest = init
    .then(make).then(send).then(mutantLateWatcherWaits).expect(not(noWatcherWaitsForAnEndedAddress))
}
