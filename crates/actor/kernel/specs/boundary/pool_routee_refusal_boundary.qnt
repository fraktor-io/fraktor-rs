// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the executor answers a pool head that asks for one more routee (#3040).
//
// - A head that runs gets its routee.
// - A head that waits for its routees to end, or has ended, is refused. It makes no difference
//   whether only the head was stopped or the whole system ends.
// - The refusal is the answer of the call. `makeChild` throws it to its caller, who handles it as
//   any other failure. Here the call returns it as an error. It never unwinds, because a host that
//   catches no panic could not handle it then.
//
// The model leaves out the other reasons for a refusal: the configuration of the routee and its
// dispatcher. It also leaves out a head of another system, which Pekko cannot be asked for.
//
// No public call returns this answer: a resize hands it on as the failure of the head, and no public
// call reaches a head whose system has ended. So this is what the executor promises to the head, and
// the replay runs inside the crate.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:309-350, actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:211-212, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:180-212
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:303-328
// Differences: none.
module pool_routee_refusal_rules {
  // What is told to end: the head alone, or the system with it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:180-188
  type Ending = HeadEnds | SystemEnds

  // `Terminating` has the `TerminatingChildrenContainer` of a stop, and `Terminated` the
  // `TerminatedChildrenContainer`. Both answer `isTerminating` with true.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ChildrenContainer.scala:105-188
  type Head = Running | Terminating | Terminated

  // What the last call for a routee gave since the head last changed. `Unwound` is fraktor's own:
  // the refusal left the call as a panic. Only the negative control has it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:313-350
  type Answer = NotAsked | Made | Refused | Unwound

  // fraktor-added: one record for the head, its routees, its system and the last answer.
  type Contract = { ending: Ending, head: Head, routees: int, systemEnded: bool, answer: Answer }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:313-314
  pure def refusalIsAnAnswer(c: Contract): bool =
    if (c.head == Running) c.answer.in(Set(NotAsked, Made))
    else c.answer.in(Set(NotAsked, Refused))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ChildrenContainer.scala:181-188
  pure def headWaitsForItsRoutees(c: Contract): bool = and {
    c.head == Terminated iff c.routees == 0,
    c.systemEnded implies c.head == Terminated,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:313-314
  pure def contractHolds(c: Contract): bool = and { refusalIsAnAnswer(c), headWaitsForItsRoutees(c) }
}

module pool_routee_refusal_boundary {
  import pool_routee_refusal_rules.*

  // fraktor-added: a bound on the routees of one walk.
  pure val MOST: int = 3

  // fraktor-added: the state of the contract, which the replay compares.
  type State = { ending: Ending, head: Head, routees: int, systemEnded: bool, answer: Answer }

  // fraktor-added: the one state variable.
  var state: State

  // A pool of one routee.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-121
  pure def started(ending: Ending): State =
    { ending: ending, head: Running, routees: 1, systemEnded: false, answer: NotAsked }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:313-350
  pure def asked(s: State): State =
    if (s.head == Running) { ...s, routees: s.routees + 1, answer: Made }
    else { ...s, answer: Refused }

  // fraktor-added: the start of a named run.
  action initWith(ending: Ending): bool = state' = started(ending)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-121
  action init: bool = {
    nondet ending = Set(HeadEnds, SystemEnds).oneOf()
    initWith(ending)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:211-212
  action askForRoutee: bool = all {
    state.head == Running implies state.routees < MOST,
    state' = asked(state),
  }

  // The head handles its `Terminate`, stops its routees and waits for them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:180-212
  action beginToEnd: bool = all {
    state.head == Running,
    state' = { ...state, head: Terminating, answer: NotAsked },
  }

  // The routees end, then the head, and then the system if it was told to.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ChildrenContainer.scala:181-188
  action end: bool = all {
    state.head == Terminating,
    state' = {
      ...state, head: Terminated, routees: 0, systemEnded: state.ending == SystemEnds, answer: NotAsked
    },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { askForRoutee, beginToEnd, end }

  // fraktor-added: negative control, the refusal unwinds as it did before #3040.
  action mutantRefusalUnwinds: bool = all {
    state.head != Running,
    state' = { ...state, answer: Unwound },
  }

  // fraktor-added: the walks that the negative control is in.
  action mutantStepRefusalUnwinds: bool = any { step, mutantRefusalUnwinds }

  // fraktor-added: every rule of the contract.
  val invariant: bool = contractHolds(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:313-350
  run stoppingHeadRefusesRouteeTest = initWith(HeadEnds)
    .then(askForRoutee).expect(state.answer == Made and state.routees == 2 and invariant)
    .then(beginToEnd)
    .then(askForRoutee).expect(state.answer == Refused and state.routees == 2 and invariant)
    .then(end)
    .then(askForRoutee).expect(state.answer == Refused and state.routees == 0 and invariant)

  // Once a creation is refused, every later one is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:303-328
  run endingSystemRefusesRouteeTest = initWith(SystemEnds)
    .then(beginToEnd)
    .then(askForRoutee).expect(state.answer == Refused and not(state.systemEnded) and invariant)
    .then(end)
    .then(askForRoutee).expect(state.answer == Refused and state.systemEnded and invariant)

  // fraktor-added: the negative control breaks the contract while the head waits for its routees.
  run mutantRefusalUnwindsTest = initWith(HeadEnds)
    .then(beginToEnd).then(mutantRefusalUnwinds).expect(not(refusalIsAnAnswer(state)))

  // fraktor-added: the negative control breaks the contract after the system has ended.
  run mutantRefusalUnwindsAfterTheEndTest = initWith(SystemEnds)
    .then(beginToEnd).then(end).then(mutantRefusalUnwinds).expect(not(refusalIsAnAnswer(state)))
}
