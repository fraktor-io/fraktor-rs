// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Each round of a tail-chopping delivery is an ask of its own (#4240): its reply address ends with the first
// reply or `within` after the round began, and not with the delivery. One unit of time is the interval.
//
// | spec | Rust |
// |---|---|
// | `send` | `Router::route` with a `TailChoppingRoutingLogic` and two running routees |
// | `sendToTerminated` | the same with two routees that have stopped |
// | `tick` | the clock moves on by one interval |
// | `replyToFirst`, `replyToSecond` | a routee answers the sender of its question |
// | `first`, `second` | `ActorRef::is_terminated` of that sender |
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// spec: actor-tests/src/test/scala/org/apache/pekko/routing/TailChoppingSpec.scala:96-151
// impl: actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:83-113
// impl: actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:371-382
// impl: actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:615-630
// impl: actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:724-746
// Differences: none.
module tail_chopping_ask_contract {
  // fraktor-added: `within` in intervals, so that the second address outlives the delivery by one.
  pure val WITHIN: int = 3

  // fraktor-added: a bound on the time of one walk.
  pure val MAX_TIME: int = 5

  // fraktor-added: a bound on the replies of one walk.
  pure val MAX_REPLIES: int = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:644-648
  type Address = Unasked | Waiting | Ended

  // What the sender of the message hears.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:95-112
  type Outcome = Pending | Replied | TimedOut | RecipientTerminated

  // fraktor-added: one record. `elapsed` counts from the send, and `replies` is what the routees have sent.
  type State = {
    sent: bool,
    elapsed: int,
    first: Address,
    second: Address,
    outcome: Outcome,
    answers: int,
    replies: int,
    deadLetters: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: nobody has sent a message yet.
  pure val initial: State = {
    sent: false,
    elapsed: 0,
    first: Unasked,
    second: Unasked,
    outcome: Pending,
    answers: 0,
    replies: 0,
    deadLetters: 0,
  }

  // The first completion of the promise wins.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:95-112
  pure def completed(s: State, outcome: Outcome): State =
    if (s.outcome == Pending) { ...s, outcome: outcome, answers: s.answers + 1 } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:727-745
  pure def expired(address: Address, isDue: bool): Address =
    if (isDue and address == Waiting) Ended else address

  // The deadline of the delivery, the next round, and the deadline of each round.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:91-104
  pure def afterTick(s: State): State = {
    val time = s.elapsed + 1
    val timed = if (time >= WITHIN) completed(s, TimedOut) else s
    val asksSecond = timed.outcome == Pending and timed.second == Unasked
    {
      ...timed,
      elapsed: time,
      first: expired(timed.first, time >= WITHIN),
      second: if (asksSecond) Waiting else expired(timed.second, time >= WITHIN + 1),
    }
  }

  // A waiting address takes the reply, also when the delivery has its answer. An ended one makes it a dead letter.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:615-630
  pure def afterReply(s: State, address: Address): State =
    if (address == Waiting) { ...completed(s, Replied), replies: s.replies + 1 }
    else { ...s, replies: s.replies + 1, deadLetters: s.deadLetters + 1 }

  // fraktor-added: initial state of the model.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:91-98
  action send: bool = all {
    not(state.sent),
    state' = { ...state, sent: true, first: Waiting },
  }

  // The routee still gets the question, which is a dead letter, and the failed ask completes the promise.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:371-374
  action sendToTerminated: bool = all {
    not(state.sent),
    state' = { ...completed(state, RecipientTerminated), sent: true, deadLetters: state.deadLetters + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:91-104
  action tick: bool = all {
    state.sent,
    state.elapsed < MAX_TIME,
    state' = afterTick(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:615-630
  action replyToFirst: bool = all {
    state.first != Unasked,
    state.replies < MAX_REPLIES,
    state' = { ...afterReply(state, state.first), first: Ended },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:615-630
  action replyToSecond: bool = all {
    state.second != Unasked,
    state.replies < MAX_REPLIES,
    state' = { ...afterReply(state, state.second), second: Ended },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { send, sendToTerminated, tick, replyToFirst, replyToSecond }

  // fraktor-added: negative control, a round without a deadline of its own, as before the fix.
  action mutantRoundHasNoDeadline: bool = all {
    state.first == Waiting,
    state.elapsed == WITHIN - 1,
    state' = { ...afterTick(state), first: Waiting },
  }

  // fraktor-added: negative control, a terminated routee is asked like a running one, as before the fix.
  action mutantWaitsForTerminated: bool = all {
    not(state.sent),
    state' = { ...state, sent: true, first: Waiting, deadLetters: state.deadLetters + 1 },
  }

  // fraktor-added: negative control, the deadline of the delivery ends the address of the second round.
  action mutantEndsWithDelivery: bool = all {
    state.second == Waiting,
    state.outcome == Pending,
    state.elapsed == WITHIN - 1,
    state' = { ...afterTick(state), second: Ended },
  }

  // fraktor-added: the walks of the first negative control.
  action mutantStepRoundHasNoDeadline: bool = any { step, mutantRoundHasNoDeadline }

  // fraktor-added: the walks of the second negative control.
  action mutantStepWaitsForTerminated: bool = any { step, mutantWaitsForTerminated }

  // fraktor-added: the walks of the third negative control.
  action mutantStepEndsWithDelivery: bool = any { step, mutantEndsWithDelivery }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:112
  val answeredOnce: bool = state.answers == (if (state.outcome == Pending) 0 else 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:727-745
  val roundsEndInTime: bool = and {
    state.elapsed >= WITHIN implies state.first != Waiting,
    state.elapsed >= WITHIN + 1 implies state.second != Waiting,
  }

  // Nothing but a reply ends an address before its deadline.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:742-745
  val roundsEndByThemselves: bool = and {
    (state.first == Ended and state.elapsed < WITHIN) implies state.replies > 0,
    (state.second == Ended and state.elapsed < WITHIN + 1) implies state.replies > 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:615-630
  val deadLettersHaveACause: bool =
    state.deadLetters == 0 or state.outcome == RecipientTerminated or state.deadLetters < state.replies
      or state.first == Ended

  // fraktor-added: all rules together.
  val invariant: bool = and { answeredOnce, roundsEndInTime, roundsEndByThemselves, deadLettersHaveACause }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:371-374
  run terminatedRouteeFailsAtOnceTest = init
    .then(sendToTerminated).expect(state.outcome == RecipientTerminated and state.deadLetters == 1 and invariant)
    .then(tick).expect(state.second == Unasked and state.answers == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:615-619
  run lateReplyIsADeadLetterTest = init.then(send).then(3.reps(_ => tick))
    .expect(state.outcome == TimedOut and state.first == Ended and invariant)
    .then(replyToFirst).expect(state.deadLetters == 1 and state.answers == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:615-630
  run secondRoundOutlivesTheDeliveryTest = init.then(send).then(3.reps(_ => tick))
    .expect(state.outcome == TimedOut and state.second == Waiting and invariant)
    .then(replyToSecond).expect(state.deadLetters == 0 and state.second == Ended and invariant)
    .then(replyToSecond).expect(state.deadLetters == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/TailChoppingSpec.scala:96-110
  run secondRouteeRepliesTest = init.then(send).then(tick).then(replyToSecond)
    .expect(state.outcome == Replied and state.first == Waiting and invariant)
    .then(2.reps(_ => tick)).expect(state.first == Ended and state.answers == 1 and invariant)

  // fraktor-added: the first negative control breaks the invariant.
  run mutantRoundHasNoDeadlineTest = init.then(send).then(2.reps(_ => tick)).then(mutantRoundHasNoDeadline)
    .expect(not(invariant))

  // fraktor-added: the second negative control breaks the invariant.
  run mutantWaitsForTerminatedTest = init.then(mutantWaitsForTerminated).expect(not(invariant))

  // fraktor-added: the third negative control breaks the invariant.
  run mutantEndsWithDeliveryTest = init.then(send).then(2.reps(_ => tick)).then(mutantEndsWithDelivery)
    .expect(not(invariant))
}
