// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Which way an event takes to its island: through the buffer of the open turn, or through the mailbox.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:695-703, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:975-984, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1012-1054
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/AsyncCallbackSpec.scala:86-110, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/AsyncCallbackSpec.scala:204-223
// Differences: when nothing names the calling context, an event of the own turn goes through the mailbox and runs in a
// turn of its own (2027-01-01, #3966). Open until #2741
// (docs/pekko-differences/3966-no-std-own-interpreter-turn.yaml).
//
// An event is an input of an async callback, or the shell of a sub-fused graph.
//
// `currentInterpreterOrNull` is bound to the thread that calls. Here the execution host names the calling context, or
// else the boundary of the actor system does, and an event belongs to the own turn when the context that sends it is
// the one that runs the turn. When neither names it, the own turn looks the same as another context. Its event goes
// through the mailbox, as one that another context puts into the buffer may come after the last look into it.
module actor_graph_interpreter_own_turn_rules {
  // fraktor-added: events, counted by what they are.
  type Counts = { inputs: int, shells: int }

  // `own` are the events that the open turn has sent, `foreign` all others. Each runs in the turn that was open when
  // it was sent, or in the turn of its own message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:699-702
  type Contract = { own: Counts, foreign: Counts, inTurn: Counts, byMessage: Counts }

  // fraktor-added: no event.
  pure val NONE: Counts = { inputs: 0, shells: 0 }

  // fraktor-added: nothing has been sent.
  pure val initial: Contract = { own: NONE, foreign: NONE, inTurn: NONE, byMessage: NONE }

  // fraktor-added: the events of both.
  pure def add(a: Counts, b: Counts): Counts = { inputs: a.inputs + b.inputs, shells: a.shells + b.shells }

  // fraktor-added: how many events there are.
  pure def total(c: Counts): int = c.inputs + c.shells

  // No event is lost, and the open turn runs none that something else has sent.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:699-702
  pure def contractHolds(c: Contract, buffered: Counts, mailed: Counts): bool = {
    pure val inside = add(c.inTurn, buffered)
    and {
      add(inside, add(c.byMessage, mailed)) == add(c.own, c.foreign),
      inside.inputs <= c.own.inputs,
      inside.shells <= c.own.shells,
    }
  }
}

module actor_graph_interpreter_own_turn_boundary {
  import actor_graph_interpreter_own_turn_rules as contract
  import actor_graph_interpreter_own_turn_rules.contractHolds

  // fraktor-added: this many events wait at most.
  pure val MAX_WAITING = 3

  // fraktor-added: who names the contexts. The host comes first, so with `ByBoundary` the host names nobody.
  type Naming = ByHost | ByBoundary | ByNobody

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1047-1054
  type Turn = Between | Running

  // The context that runs the turns of the island, or one that never does.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:699-700
  type Caller = OwnContext | OtherContext

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1012-1025
  type Event = Input | Shell

  // `buffered` waits in the short-circuit buffer and `mailed` in the mailbox. `seen` is the state of the contract.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:970-984
  type State = {
    naming: Naming,
    turn: Turn,
    buffered: contract::Counts,
    mailed: contract::Counts,
    seen: contract::Contract,
  }

  // fraktor-added: the actions, each with what the replay has to know.
  type Action =
    | Init({ naming: Naming })
    | OpenTurn
    | Send({ caller: Caller, event: Event })
    | CloseTurn
    | RunMailed
    | MutantBoundaryNameIsIgnored({ caller: Caller, event: Event })
    | MutantUnnamedCallerCountsAsOwn({ caller: Caller, event: Event })
    | MutantOtherContextEntersTurn({ caller: Caller, event: Event })
    | MutantTurnStaysOpen({ caller: Caller, event: Event })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the action for the replay.
  var lastAction: Action

  // fraktor-added: an island that has started and has nothing to do.
  pure def initial(naming: Naming): State =
    { naming: naming, turn: Between, buffered: contract::NONE, mailed: contract::NONE, seen: contract::initial }

  // fraktor-added: one event.
  pure def one(event: Event): contract::Counts = match event {
    | Input => { inputs: 1, shells: 0 }
    | Shell => { inputs: 0, shells: 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:699-700
  pure def isSentByTurn(s: State, caller: Caller): bool = s.turn == Running and caller == OwnContext

  // fraktor-added: the event is noted as one of the open turn, or as another one.
  pure def noted(s: State, caller: Caller, event: Event): contract::Contract =
    if (isSentByTurn(s, caller)) { ...s.seen, own: contract::add(s.seen.own, one(event)) }
    else { ...s.seen, foreign: contract::add(s.seen.foreign, one(event)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:702
  pure def buffer(s: State, caller: Caller, event: Event): State =
    { ...s, buffered: contract::add(s.buffered, one(event)), seen: noted(s, caller, event) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:701
  pure def mail(s: State, caller: Caller, event: Event): State =
    { ...s, mailed: contract::add(s.mailed, one(event)), seen: noted(s, caller, event) }

  // Without a name for the calling context, no event is known to be one of the open turn.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:699-702
  pure def afterSend(s: State, caller: Caller, event: Event): State =
    if (isSentByTurn(s, caller) and s.naming != ByNobody) buffer(s, caller, event) else mail(s, caller, event)

  // fraktor-added: one more event may wait.
  pure def hasRoom(s: State): bool = contract::total(contract::add(s.buffered, s.mailed)) < MAX_WAITING

  // fraktor-added: an island in a system where `naming` names the contexts.
  action initNamed(naming: Naming): bool = all {
    state' = initial(naming),
    lastAction' = Init({ naming: naming }),
  }

  // fraktor-added: initial-state relation of the model.
  action init: bool = {
    nondet naming = Set(ByHost, ByBoundary, ByNobody).oneOf()
    initNamed(naming)
  }

  // The message that opens the turn is the next one, so no other waits before it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1047-1051
  action openTurn: bool = all {
    state.turn == Between,
    state.mailed == contract::NONE,
    state' = { ...state, turn: Running },
    lastAction' = OpenTurn,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:695-703
  action send(caller: Caller, event: Event): bool = all {
    hasRoom(state),
    state' = afterSend(state, caller, event),
    lastAction' = Send({ caller: caller, event: event }),
  }

  // The turn ends when its buffer is empty.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1012-1025
  action closeTurn: bool = all {
    state.turn == Running,
    state' = {
      ...state,
      turn: Between,
      buffered: contract::NONE,
      seen: { ...state.seen, inTurn: contract::add(state.seen.inTurn, state.buffered) },
    },
    lastAction' = CloseTurn,
  }

  // Every message that waits runs in a turn of its own.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1047-1054
  action runMailed: bool = all {
    state.turn == Between,
    state.mailed != contract::NONE,
    state' = {
      ...state,
      mailed: contract::NONE,
      seen: { ...state.seen, byMessage: contract::add(state.seen.byMessage, state.mailed) },
    },
    lastAction' = RunMailed,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet caller = Set(OwnContext, OtherContext).oneOf()
    nondet event = Set(Input, Shell).oneOf()
    any { openTurn, send(caller, event), closeTurn, runMailed }
  }

  // fraktor-added: negative control, the name that the boundary gives is not used, so an event of the own turn is
  // mailed.
  action mutantBoundaryNameIsIgnored(event: Event): bool = all {
    state.naming == ByBoundary,
    state.turn == Running,
    state' = mail(state, OwnContext, event),
    lastAction' = MutantBoundaryNameIsIgnored({ caller: OwnContext, event: event }),
  }

  // fraktor-added: negative control, a caller without a name counts as the own turn, so an event of another context
  // enters its buffer.
  action mutantUnnamedCallerCountsAsOwn(event: Event): bool = all {
    state.naming == ByNobody,
    state.turn == Running,
    state' = buffer(state, OtherContext, event),
    lastAction' = MutantUnnamedCallerCountsAsOwn({ caller: OtherContext, event: event }),
  }

  // fraktor-added: negative control, an open turn is enough, whichever context sends the event.
  action mutantOtherContextEntersTurn(event: Event): bool = all {
    state.naming == ByBoundary,
    state.turn == Running,
    state' = buffer(state, OtherContext, event),
    lastAction' = MutantOtherContextEntersTurn({ caller: OtherContext, event: event }),
  }

  // fraktor-added: negative control, the context still counts as the own turn after the turn has ended, so nobody looks
  // into the buffer any more.
  action mutantTurnStaysOpen(event: Event): bool = all {
    state.naming == ByBoundary,
    state.turn == Between,
    state' = buffer(state, OwnContext, event),
    lastAction' = MutantTurnStaysOpen({ caller: OwnContext, event: event }),
  }

  // fraktor-added: with a name for the context, the open turn runs all that it sends, as in Pekko. Without one it
  // runs none of them, which is the difference.
  val ownEventsStayInside: bool = {
    val inside = contract::add(state.seen.inTurn, state.buffered)
    if (state.naming == ByNobody) inside == contract::NONE else inside == state.seen.own
  }

  // Nothing waits in the buffer when no turn is open.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1012-1025
  val nothingIsStranded: bool = state.turn == Between implies state.buffered == contract::NONE

  // fraktor-added: all that holds in every state.
  val invariant: bool = and {
    contractHolds(state.seen, state.buffered, state.mailed),
    ownEventsStayInside,
    nothingIsStranded,
  }

  // fraktor-added: the name that the boundary gives is enough for both kinds of events, and the event of another
  // context still waits in the mailbox.
  run boundaryNamesTheOwnTurnTest = initNamed(ByBoundary)
    .then(openTurn).then(send(OtherContext, Input)).then(send(OwnContext, Input)).then(send(OwnContext, Shell))
    .expect(state.buffered == { inputs: 1, shells: 1 } and state.mailed == { inputs: 1, shells: 0 } and invariant)
    .then(closeTurn).expect(state.seen.inTurn == { inputs: 1, shells: 1 } and invariant)
    .then(runMailed).expect(state.seen.byMessage == { inputs: 1, shells: 0 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:695-703
  run hostNamesTheOwnTurnTest = initNamed(ByHost)
    .then(openTurn).then(send(OtherContext, Input)).then(send(OwnContext, Input)).then(send(OwnContext, Shell))
    .expect(state.buffered == { inputs: 1, shells: 1 } and state.mailed == { inputs: 1, shells: 0 } and invariant)
    .then(closeTurn).expect(state.seen.inTurn == { inputs: 1, shells: 1 } and invariant)
    .then(runMailed).expect(state.seen.byMessage == { inputs: 1, shells: 0 } and invariant)

  // fraktor-added: the difference. Without a name both events of the own turn wait in the mailbox, and none is lost.
  run nobodyNamesTheOwnTurnTest = initNamed(ByNobody)
    .then(openTurn).then(send(OtherContext, Input)).then(send(OwnContext, Input)).then(send(OwnContext, Shell))
    .expect(state.buffered == contract::NONE and state.mailed == { inputs: 2, shells: 1 } and invariant)
    .then(closeTurn).expect(state.seen.inTurn == contract::NONE and invariant)
    .then(runMailed).expect(state.seen.byMessage == { inputs: 2, shells: 1 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/AsyncCallbackSpec.scala:204-223
  run otherContextIsMailedTest = initNamed(ByBoundary)
    .then(openTurn).then(send(OtherContext, Input)).then(send(OtherContext, Shell))
    .expect(state.buffered == contract::NONE and state.mailed == { inputs: 1, shells: 1 } and invariant)
    .then(closeTurn).then(runMailed)
    .expect(state.seen.inTurn == contract::NONE and state.seen.byMessage == { inputs: 1, shells: 1 } and invariant)

  // The context that ran a turn is no part of it any more when it has ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:699-701
  run ownContextBetweenTurnsIsMailedTest = initNamed(ByBoundary)
    .then(openTurn).then(closeTurn).then(send(OwnContext, Input)).then(send(OwnContext, Shell))
    .expect(state.buffered == contract::NONE and state.mailed == { inputs: 1, shells: 1 } and invariant)
    .then(runMailed).expect(state.seen.byMessage == { inputs: 1, shells: 1 } and invariant)

  // fraktor-added: this negative control breaks the invariant.
  run mutantBoundaryNameIsIgnoredForInputTest = initNamed(ByBoundary)
    .then(openTurn).then(mutantBoundaryNameIsIgnored(Input)).expect(not(invariant))

  // fraktor-added: this negative control breaks the invariant.
  run mutantBoundaryNameIsIgnoredForShellTest = initNamed(ByBoundary)
    .then(openTurn).then(mutantBoundaryNameIsIgnored(Shell)).expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantUnnamedCallerCountsAsOwnTest = initNamed(ByNobody)
    .then(openTurn).then(mutantUnnamedCallerCountsAsOwn(Input)).expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantOtherContextEntersTurnTest = initNamed(ByBoundary)
    .then(openTurn).then(mutantOtherContextEntersTurn(Shell)).expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantTurnStaysOpenTest = initNamed(ByBoundary)
    .then(openTurn).then(closeTurn).then(mutantTurnStaysOpen(Input)).expect(not(invariant))
}
