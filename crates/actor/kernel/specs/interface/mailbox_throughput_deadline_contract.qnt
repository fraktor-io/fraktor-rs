// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// When a mailbox gives its thread back before its throughput is used up (`throughput-deadline-time`).
//
// Two actors share the one thread of their dispatcher. The busy one has several messages, and the rival
// waits with one. A turn of the busy actor ends at its throughput, or after the message during which the
// deadline passed. No message is interrupted, and a turn always handles one message.
//
// A dispatcher takes the time of the default dispatcher when its own section names none. A time of zero
// is no deadline, also in front of a default dispatcher that has one.
//
// `mailbox_throughput_contract.qnt` states the limit of the messages, and leaves the time out.
//
// The model leaves out a pinned dispatcher, which has no deadline (PinnedDispatcher.scala:35-44). Its
// actor has its thread alone, so nobody can see where a turn ends.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:277-294, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:367-372, actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:223-232, actor/src/main/resources/reference.conf:620-625
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatcherActorSpec.scala:113-142
// Differences: none.
module mailbox_throughput_deadline_contract {
  // fraktor-added: the throughput of the dispatcher.
  pure val THROUGHPUT: int = 3

  // fraktor-added: the deadline, in milliseconds.
  pure val DEADLINE: int = 10

  // fraktor-added: the messages of the busy actor.
  pure val MESSAGES: int = 5

  // What a section says about `throughput-deadline-time`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:624-625
  type Section = Unset | Zero | Positive

  // Who has the thread. `Closed` is before the system starts, and `Free` after the last message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatcherActorSpec.scala:122-133
  type Holder = Closed | Busy | Rival | Free

  // `taken` and `elapsed` are of the latest turn of the busy actor: the messages that it began, and the
  // time from its start to the latest end of a message in it.
  // fraktor-added: one record for the settings, the thread, what waits, and who began a message.
  type State = {
    own: Section,
    inherited: Section,
    holder: Holder,
    busyWaiting: int,
    rivalWaiting: int,
    taken: int,
    elapsed: int,
    began: List[str],
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no system yet.
  pure val initial: State = {
    own: Unset, inherited: Unset, holder: Closed, busyWaiting: 0, rivalWaiting: 0, taken: 0, elapsed: 0,
    began: List(),
  }

  // The section of the dispatcher falls back to the one of the default dispatcher.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:223-232
  pure def hasDeadline(s: State): bool =
    if (s.own == Unset) s.inherited == Positive else s.own == Positive

  // The deadline has passed when the time is not below it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:291
  pure def hasPassed(s: State, elapsed: int): bool = hasDeadline(s) and elapsed >= DEADLINE

  // The busy actor has begun its first message when the others are sent.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatcherActorSpec.scala:135-138
  pure def opened(own: Section, inherited: Section): State = {
    own: own, inherited: inherited, holder: Busy, busyWaiting: MESSAGES - 1, rivalWaiting: 1, taken: 1, elapsed: 0,
    began: List("busy"),
  }

  // The turn may take another message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:291-292
  pure def mayGoOn(s: State): bool = s.holder == Busy and s.busyWaiting > 0 and s.taken < THROUGHPUT

  // The message that runs ends after `spent`, and the thread takes the next one. The turns take the
  // thread in the order in which they asked for it. `stops` says that the turn takes no further message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:283-294
  pure def finished(s: State, spent: int, stops: bool): State = {
    pure val elapsed = if (s.holder == Busy) s.elapsed + spent else s.elapsed
    if (mayGoOn(s) and not(stops))
      { ...s, busyWaiting: s.busyWaiting - 1, taken: s.taken + 1, elapsed: elapsed, began: s.began.append("busy") }
    else if (s.rivalWaiting > 0)
      { ...s, holder: Rival, rivalWaiting: s.rivalWaiting - 1, elapsed: elapsed, began: s.began.append("rival") }
    else if (s.busyWaiting > 0)
      { ...s, holder: Busy, busyWaiting: s.busyWaiting - 1, taken: 1, elapsed: 0, began: s.began.append("busy") }
    else { ...s, holder: Free, elapsed: elapsed }
  }

  // fraktor-added: the start of the model.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatcherActorSpec.scala:113-138
  action openWith(own: Section, inherited: Section): bool = all {
    state.holder == Closed,
    state' = opened(own, inherited),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:624-625
  action openSystem: bool = {
    nondet own = Set(Unset, Zero, Positive).oneOf()
    nondet inherited = Set(Unset, Zero, Positive).oneOf()
    openWith(own, inherited)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:283-294
  action finishAfter(spent: int): bool = all {
    state.holder.in(Set(Busy, Rival)),
    state' = finished(state, spent, hasPassed(state, state.elapsed + spent)),
  }

  // The times reach the deadline exactly, pass it, and stay below it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:283-294
  action finishMessage: bool = {
    nondet spent = Set(0, 4, 6, 10).oneOf()
    finishAfter(spent)
  }

  // fraktor-added: nothing is left to do, and nothing changes.
  action rest: bool = all { state.holder == Free, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { openSystem, finishMessage, rest }

  // fraktor-added: negative control, a turn goes on although its deadline has passed.
  action mutantGoesOnAfter(spent: int): bool = all {
    mayGoOn(state),
    state.rivalWaiting > 0,
    hasPassed(state, state.elapsed + spent),
    state' = finished(state, spent, false),
  }

  // fraktor-added: the first negative control for a time that a walk picks.
  action mutantGoesOnAfterTheDeadline: bool = {
    nondet spent = Set(4, 6, 10).oneOf()
    mutantGoesOnAfter(spent)
  }

  // fraktor-added: negative control, a time of zero leaves the deadline of the default dispatcher on.
  action mutantZeroStopsAfter(spent: int): bool = all {
    mayGoOn(state),
    state.rivalWaiting > 0,
    state.own == Zero,
    state.inherited == Positive,
    state.elapsed + spent >= DEADLINE,
    state' = finished(state, spent, true),
  }

  // fraktor-added: the second negative control for a time that a walk picks.
  action mutantZeroIsNotASetting: bool = {
    nondet spent = Set(4, 6, 10).oneOf()
    mutantZeroStopsAfter(spent)
  }

  // fraktor-added: the walks that the first negative control is in.
  action mutantStepGoesOn: bool = any { step, mutantGoesOnAfterTheDeadline }

  // fraktor-added: the walks that the second negative control is in.
  action mutantStepZero: bool = any { step, mutantZeroIsNotASetting }

  // No message begins in a turn whose time is over, but for the first one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:291-292
  val noMessageAfterTheDeadline: bool =
    state.holder == Busy and state.taken > 1 implies not(hasPassed(state, state.elapsed))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:620-622
  val noTurnAboveTheThroughput: bool = state.taken <= THROUGHPUT

  // The rival gets the thread only from a turn that had to end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:291-292
  val noTurnEndsEarly: bool =
    state.holder == Rival and state.busyWaiting > 0 implies
      state.taken == THROUGHPUT or hasPassed(state, state.elapsed)

  // fraktor-added: every rule of the contract.
  val invariant: bool = and { noMessageAfterTheDeadline, noTurnAboveTheThroughput, noTurnEndsEarly }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatcherActorSpec.scala:113-142
  run givesTheThreadBackAfterTheDeadlineTest = init
    .then(openWith(Positive, Unset))
    .then(finishAfter(10)).expect(state.began == List("busy", "rival") and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:291
  run aDeadlineIsPassedAtItsVeryMomentTest = init
    .then(openWith(Unset, Positive))
    .then(finishAfter(4)).expect(state.began == List("busy", "busy") and invariant)
    .then(finishAfter(6)).expect(state.began == List("busy", "busy", "rival") and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:372
  run zeroIsNoDeadlineTest = init
    .then(openWith(Zero, Positive))
    .then(finishAfter(10)).then(finishAfter(10)).expect(state.began == List("busy", "busy", "busy") and invariant)
    .then(finishAfter(10)).expect(state.began == List("busy", "busy", "busy", "rival") and invariant)

  // Each turn has a deadline of its own.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:277-282
  run aNewTurnStartsItsTimeAgainTest = init
    .then(openWith(Positive, Zero))
    .then(finishAfter(10)).then(finishAfter(10)).expect(state.holder == Busy and state.elapsed == 0 and invariant)
    .then(finishAfter(4)).expect(state.taken == 2 and invariant)

  // fraktor-added: the walk ends when every message has been handled.
  run comesToRestTest = init
    .then(openWith(Unset, Unset))
    .then(6.reps(_ => finishAfter(0))).then(rest)
    .expect(state.holder == Free and state.began == List("busy", "busy", "busy", "rival", "busy", "busy") and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantGoesOnAfterTheDeadlineTest = init
    .then(openWith(Positive, Unset))
    .then(mutantGoesOnAfter(10)).expect(not(noMessageAfterTheDeadline))

  // fraktor-added: the second negative control breaks the contract.
  run mutantZeroIsNotASettingTest = init
    .then(openWith(Zero, Positive))
    .then(finishAfter(4))
    .then(mutantZeroStopsAfter(6)).expect(not(noTurnEndsEarly))
}
