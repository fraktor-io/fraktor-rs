// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a test and the messages of another type that the typed test kit holds for it (#4073).
//
// Two holders get such messages. The reference of a probe takes them through `unsafe_upcast`, and the
// context of a behavior under `transform_messages` gets the ones of the inner type that the behavior leaves
// unhandled. Pekko erases the types, so both holders keep every message in one list. The sender goes on,
// the next check of the probe fails, and the test reads every unhandled message in the order of the calls.
//
// Every message of this model panics as it is dropped. A failing check holds what it took, and that panic
// must not meet the unwind of the failure, which would end the process of the test binary.
//
// The context belongs to the test kit of the behavior itself, or to the one of a child. Of a child the kit
// learns the message type only when the test reads it, and the order has to outlive this moment.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:54-66, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:172-225, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:265-332, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:98, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:205-209, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:268-279, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:217-228
// spec: actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:111-165
// Differences: `receiveMessage`, `receiveMessages` and a fisher give the test a message of another type, and a
// cast in the test fails later. Rust has no such cast, so these calls fail by themselves. A failure shows the
// type of the message, because a value behind `dyn Any` has no text. A value may fail as it is dropped,
// which the garbage collector never does.
module other_type_message_rules {
  // fraktor-added: what the test sees. `made` counts the messages, `held` those that a holder has, and
  // `dropped` those that are gone. `hidden` tells whether a check took a message of another type and did not
  // name it, `missed` counts the unhandled messages that the last read did not show, and `inOrder` tells
  // whether it showed the others in the order of the calls.
  type Contract = {
    made: int,
    held: int,
    dropped: int,
    senderFailures: int,
    hidden: bool,
    missed: int,
    inOrder: bool,
    testsGoOn: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:63-65
  pure def senderGoesOn(c: Contract): bool = c.senderFailures == 0

  // fraktor-added: every message is held, or was dropped once.
  pure def noMessageGoesTwice(c: Contract): bool = c.made == c.held + c.dropped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:178-182
  pure def otherTypeIsNamed(c: Contract): bool = not(c.hidden)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:274
  pure def unhandledIsReadable(c: Contract): bool = c.missed == 0 and c.inOrder

  // fraktor-added: the other tests of the binary run.
  pure def binaryGoesOn(c: Contract): bool = c.testsGoOn

  // fraktor-added: all five rules together.
  pure def contractHolds(c: Contract): bool = and {
    senderGoesOn(c),
    noMessageGoesTwice(c),
    otherTypeIsNamed(c),
    unhandledIsReadable(c),
    binaryGoesOn(c),
  }
}

module other_type_message_boundary {
  import other_type_message_rules.*

  // fraktor-added: the most messages of one walk. Three are enough to put one of each type around another.
  pure val MAX_MADE: int = 5

  // fraktor-added: every check of the model.
  pure val CHECKS: Set[Check] =
    Set(ExpectMessage, ExpectNoMessage, ReceiveMessage, ReceiveMessages, FishForMessage, FishForMessagePf)

  // fraktor-added: whether a message has the type of its holder.
  type Origin = Own | Other

  // fraktor-added: the calls of a probe that look at its queue. `ReceiveMessages` asks for two messages.
  // The fishers go on after each message that they see.
  type Check =
    | ExpectMessage
    | ExpectNoMessage
    | ReceiveMessage
    | ReceiveMessages
    | FishForMessage
    | FishForMessagePf

  // fraktor-added: how the last check ended. It returned, or failed with a message that names one of the
  // messages of the probe, one of another type, or the time that is up.
  type Outcome = Unchecked | Returned | NamedOwn | NamedOther | TimedOut

  // fraktor-added: whose context the unhandled messages are in.
  type Owner = Kit | Child

  // fraktor-added: a message, with its place among all messages of the walk.
  type Letter = { id: int, origin: Origin }

  // fraktor-added: what a check has done so far.
  type Scan = { taken: int, isOver: bool, outcome: Outcome }

  // fraktor-added: the probe with the letters in its queue, the context with the unhandled ones, and what the
  // test has seen of both. `read` has the letters of the last read, and `missed` counts those it left out.
  type State = {
    made: int,
    queue: List[Letter],
    senderFailures: int,
    outcome: Outcome,
    hidden: bool,
    owner: Owner,
    unhandled: List[Letter],
    read: List[int],
    missed: int,
    dropped: int,
    testsGoOn: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: nothing was sent yet, and the context belongs to `owner`.
  pure def fresh(owner: Owner): State = {
    made: 0,
    queue: List(),
    senderFailures: 0,
    outcome: Unchecked,
    hidden: false,
    owner: owner,
    unhandled: List(),
    read: List(),
    missed: 0,
    dropped: 0,
    testsGoOn: true,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    made: s.made,
    held: s.queue.length() + s.unhandled.length(),
    dropped: s.dropped,
    senderFailures: s.senderFailures,
    hidden: s.hidden,
    missed: s.missed,
    inOrder: s.read.indices().forall(i => i > 0 implies s.read[i - 1] < s.read[i]),
    testsGoOn: s.testsGoOn,
  }

  // fraktor-added: the letter that the next message becomes.
  pure def letter(s: State, origin: Origin): Letter = { id: s.made, origin: origin }

  // fraktor-added: how many letters `check` takes before it returns.
  pure def wanted(check: Check): int = match check {
    | ReceiveMessages => 2
    | FishForMessage => MAX_MADE + 1
    | FishForMessagePf => MAX_MADE + 1
    | _ => 1
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:172-225
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:265-332
  // fraktor-added: the check takes the oldest letters one by one. It ends at one of another type, at the last
  // one that it asks for, or as the queue runs dry. Only `expect_no_message` is content with an empty queue.
  pure def scan(queue: List[Letter], check: Check): Scan = {
    val dry: Scan = { taken: 0, isOver: false, outcome: if (check == ExpectNoMessage) Returned else TimedOut }
    queue.foldl(dry, (sofar, one) =>
      if (sofar.isOver) sofar
      else if (one.origin == Other) { taken: sofar.taken + 1, isOver: true, outcome: NamedOther }
      else if (check == ExpectNoMessage) { taken: 1, isOver: true, outcome: NamedOwn }
      else if (sofar.taken + 1 == wanted(check)) { taken: sofar.taken + 1, isOver: true, outcome: Returned }
      else { ...sofar, taken: sofar.taken + 1 }
    )
  }

  // fraktor-added: the letters that `check` took are gone when it is over, whether it returned them or failed.
  pure def checked(s: State, check: Check): State = {
    val result = scan(s.queue, check)
    {
      ...s,
      queue: s.queue.slice(result.taken, s.queue.length()),
      outcome: result.outcome,
      dropped: s.dropped + result.taken,
    }
  }

  // fraktor-added: the numbers of `letters`.
  pure def ids(letters: List[Letter]): List[int] = letters.foldl(List(), (found, one) => found.append(one.id))

  // fraktor-added: the test has read `shown` of the unhandled letters.
  pure def readAs(s: State, shown: List[Letter]): State =
    { ...s, read: ids(shown), missed: s.unhandled.length() - shown.length() }

  // fraktor-added: nothing was sent yet. The walk is about one of the two contexts.
  action init: bool = {
    nondet owner = Set(Kit, Child).oneOf()
    state' = fresh(owner)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:54-66
  // fraktor-added: somebody tells the probe a message, and goes on.
  action tell: bool = {
    nondet origin = Set(Own, Other).oneOf()
    all {
      state.made < MAX_MADE,
      state' = { ...state, made: state.made + 1, queue: state.queue.append(letter(state, origin)) },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:200-208
  // fraktor-added: the test makes one check.
  action look: bool = {
    nondet check = CHECKS.oneOf()
    state' = checked(state, check)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:217-228
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:268-269
  // fraktor-added: the behavior leaves a message unhandled. The inner behavior leaves one of another type.
  action leaveUnhandled: bool = {
    nondet origin = Set(Own, Other).oneOf()
    all {
      state.made < MAX_MADE,
      state' = { ...state, made: state.made + 1, unhandled: state.unhandled.append(letter(state, origin)) },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:274
  // fraktor-added: the test reads the unhandled messages, which stay.
  action readUnhandled: bool = state' = readAs(state, state.unhandled)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:279
  action clearUnhandled: bool = all {
    state.unhandled.length() > 0,
    state' = { ...state, unhandled: List(), dropped: state.dropped + state.unhandled.length() },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { tell, look, leaveUnhandled, readUnhandled, clearUnhandled }

  // fraktor-added: negative control, the defect of #4073. The reference refuses a message of another type, so
  // the sender fails and the queue never sees it.
  action mutantSenderFails: bool = all {
    state.made < MAX_MADE,
    state' = {
      ...state,
      made: state.made + 1,
      senderFailures: state.senderFailures + 1,
      dropped: state.dropped + 1,
    },
  }

  // fraktor-added: negative control, a check that lets the drop of the message meet its own failure.
  action mutantDropMeetsFailure: bool = {
    nondet check = CHECKS.oneOf()
    all {
      scan(state.queue, check).outcome == NamedOther,
      state' = { ...checked(state, check), testsGoOn: false },
    }
  }

  // fraktor-added: negative control, a check that throws a message of another type away and waits on.
  action mutantOtherIsSkipped: bool = {
    nondet check = CHECKS.oneOf()
    all {
      scan(state.queue, check).outcome == NamedOther,
      state' = { ...checked(state, check), outcome: TimedOut, hidden: true },
    }
  }

  // fraktor-added: negative control, the defect of #4073. The test reads the messages of the own type alone.
  action mutantInnerIsMissed: bool = all {
    state.unhandled.select(one => one.origin == Other).length() > 0,
    state' = readAs(state, state.unhandled.select(one => one.origin == Own)),
  }

  // fraktor-added: negative control, a context with one list for each type, which shows one behind the other.
  action mutantInnerComesLast: bool = {
    val sorted = state.unhandled.select(one => one.origin == Own)
      .concat(state.unhandled.select(one => one.origin == Other))
    all {
      sorted != state.unhandled,
      state' = readAs(state, sorted),
    }
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepSenderFails: bool = any { step, mutantSenderFails }

  // fraktor-added: walks that may take the mutant.
  action mutantStepDropMeetsFailure: bool = any { step, mutantDropMeetsFailure }

  // fraktor-added: walks that may take the mutant.
  action mutantStepOtherIsSkipped: bool = any { step, mutantOtherIsSkipped }

  // fraktor-added: walks that may take the mutant.
  action mutantStepInnerIsMissed: bool = any { leaveUnhandled, readUnhandled, mutantInnerIsMissed }

  // fraktor-added: walks that may take the mutant.
  action mutantStepInnerComesLast: bool = any { leaveUnhandled, readUnhandled, mutantInnerComesLast }

  // fraktor-added: one `tell` of a scenario.
  action tellOf(origin: Origin): bool =
    state' = { ...state, made: state.made + 1, queue: state.queue.append(letter(state, origin)) }

  // fraktor-added: one unhandled message of a scenario.
  action leaveOf(origin: Origin): bool =
    state' = { ...state, made: state.made + 1, unhandled: state.unhandled.append(letter(state, origin)) }

  // fraktor-added: one check of a scenario.
  action lookWith(check: Check): bool = state' = checked(state, check)

  // fraktor-added: the contract of this boundary.
  val invariant: bool = contractHolds(view(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:172-183
  run expectMessageNamesOtherTest = init.then(tellOf(Other)).then(lookWith(ExpectMessage))
    .expect(state.outcome == NamedOther and state.dropped == 1 and state.senderFailures == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:219-225
  run expectNoMessageNamesOtherTest = init.then(tellOf(Other)).then(lookWith(ExpectNoMessage))
    .expect(state.outcome == NamedOther and invariant)
    .then(lookWith(ExpectNoMessage))
    .expect(state.outcome == Returned and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:300-332
  run fishingStopsAtOtherTest = init.then(tellOf(Own)).then(tellOf(Other)).then(tellOf(Own)).then(lookWith(FishForMessage))
    .expect(state.outcome == NamedOther and state.dropped == 2 and state.queue.length() == 1 and invariant)
    .then(lookWith(ReceiveMessage))
    .expect(state.outcome == Returned and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:149-157
  run receiveMessagesTimesOutTest = init.then(tellOf(Own)).then(lookWith(ReceiveMessages))
    .expect(state.outcome == TimedOut and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:268-279
  run unhandledKeepsItsOrderTest = init.then(leaveOf(Own)).then(leaveOf(Other)).then(leaveOf(Own)).then(readUnhandled)
    .expect(state.read == List(0, 1, 2) and state.missed == 0 and invariant)
    .then(clearUnhandled).then(readUnhandled)
    .expect(state.read == List() and state.dropped == 3 and invariant)

  // fraktor-added: each negative control breaks the contract.
  run mutantSenderFailsTest = init.then(mutantSenderFails).expect(not(invariant))

  // fraktor-added: each negative control breaks the contract.
  run mutantOtherIsSkippedTest = init.then(tellOf(Other)).then(mutantOtherIsSkipped).expect(not(invariant))

  // fraktor-added: each negative control breaks the contract.
  run mutantDropMeetsFailureTest = init.then(tellOf(Other)).then(mutantDropMeetsFailure).expect(not(invariant))

  // fraktor-added: each negative control breaks the contract.
  run mutantInnerIsMissedTest = init.then(leaveOf(Other)).then(mutantInnerIsMissed).expect(not(invariant))

  // fraktor-added: each negative control breaks the contract.
  run mutantInnerComesLastTest = init.then(leaveOf(Other)).then(leaveOf(Own)).then(mutantInnerComesLast)
    .expect(not(invariant))
}
