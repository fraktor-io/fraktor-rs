// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What is left of a move when a transition handler fails (#3040). The handler starts a timer that
// the scheduler refuses.
//
// - The replies go out first, then the handlers hear of the move in their order, then the listeners.
// - A failure ends the move where it happens: no later handler and no listener hears of it, and the
//   machine keeps its state and its data.
// - The event that asked for the move has ended the state timeout. A failed move starts no other.
// - The failure is one of the actor. Its supervisor decides, and the machine goes on with a resume.
// - `initialize` enters the first state by the same path. A failure there fails the start.
//
// The machine has the states A and B, each with a state timeout, and three transition handlers. The
// second one starts the timer. The supervisor resumes a running machine and stops one that did not
// start. No time passes, so no timeout is due.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/FSM.scala:596-605, actor/src/main/scala/org/apache/pekko/actor/FSM.scala:700-702, actor/src/main/scala/org/apache/pekko/actor/FSM.scala:785-788, actor/src/main/scala/org/apache/pekko/actor/FSM.scala:834-914, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-700
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/FSMTransitionSpec.scala:81-204
// Differences: none.
module fsm_transition_handler_failure_contract {
  // fraktor-added: a bound on the messages of one walk.
  pure val MOST: int = 5

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:691-702
  type Phase = NotStarted | Running | Ended

  // The state that the machine tells a new listener. Nobody answers outside `Running`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:834-837
  type Place = Nowhere | A | B

  // What the supervisor hears of a step.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-700
  type Cause = NoCause | Refusal | FailedStart

  // One thing that a step does. `Handled` is the state function, with the state and the data that
  // it finds. `Told` is the state that a new listener is told.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:886-900
  type Effect =
    | Handled({ at: Place, data: int })
    | Replied
    | FirstHeard({ from: Place, to: Place })
    | Refused
    | LaterHeard({ from: Place, to: Place })
    | Notified({ from: Place, to: Place })
    | Told(Place)

  // `effects` and `cause` are those of the last step.
  // fraktor-added: one record for the machine and its last step.
  type State = {
    phase: Phase, at: Place, data: int, hasTimeout: bool, subscribed: bool,
    effects: List[Effect], cause: Cause, steps: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the actor does not exist yet.
  pure val initial: State = {
    phase: NotStarted, at: Nowhere, data: 0, hasTimeout: false, subscribed: false,
    effects: [], cause: NoCause, steps: 0,
  }

  // fraktor-added: the machine moves between two states.
  pure def other(place: Place): Place = if (place == A) B else A

  // The end of a step that enters `place` and succeeds.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:899-912
  pure def entered(s: State, place: Place, effects: List[Effect]): State = {
    ...s, phase: Running, at: place, hasTimeout: true, effects: effects, cause: NoCause, steps: s.steps + 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:700-702
  pure def started(s: State, refuses: bool): State = {
    pure val heard = [FirstHeard({ from: A, to: A })]
    if (refuses) { ...s, phase: Ended, effects: heard.append(Refused), cause: FailedStart, steps: s.steps + 1 }
    else entered(s, A, heard.append(LaterHeard({ from: A, to: A })))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:886-914
  pure def moved(s: State, refuses: bool): State = {
    pure val move = { from: s.at, to: other(s.at) }
    pure val heard = [Handled({ at: s.at, data: s.data }), Replied, FirstHeard(move)]
    if (refuses) { ...s, hasTimeout: false, effects: heard.append(Refused), cause: Refusal, steps: s.steps + 1 }
    else {
      pure val told = heard.append(LaterHeard(move))
      { ...entered(s, other(s.at), if (s.subscribed) told.append(Notified(move)) else told), data: s.data + 1 }
    }
  }

  // fraktor-added: the actor does not exist yet.
  action init: bool = state' = initial

  // fraktor-added: a named run picks what the scheduler does.
  action startThis(refuses: bool): bool = all {
    state.phase == NotStarted,
    state' = started(state, refuses),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:700-702
  action start: bool = {
    nondet refuses = Set(true, false).oneOf()
    startThis(refuses)
  }

  // fraktor-added: the machine takes a message.
  action take(after: State): bool = all {
    state.phase == Running,
    state.steps < MOST,
    state' = after,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:834-837
  action subscribe: bool = all {
    not(state.subscribed),
    take({ ...state, subscribed: true, effects: [Told(state.at)], cause: NoCause, steps: state.steps + 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:849-914
  action move: bool = {
    nondet refuses = Set(true, false).oneOf()
    take(moved(state, refuses))
  }

  // No handler hears of a `stay`, and the state timeout starts again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:849-914
  action stay: bool = take(entered(state, state.at, [Handled({ at: state.at, data: state.data })]))

  // fraktor-added: nothing is left to do, and nothing changes.
  action idle: bool = all {
    or { state.phase == Ended, state.steps >= MOST },
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { start, subscribe, move, stay, idle }

  // fraktor-added: negative control, the handler after the one that failed hears of the move.
  action mutantLaterHandlerHears: bool = {
    val right = moved(state, true)
    take({ ...right, effects: right.effects.append(LaterHeard({ from: state.at, to: other(state.at) })) })
  }

  // fraktor-added: negative control, the listener hears of a move that failed.
  action mutantListenerHears: bool = {
    val right = moved(state, true)
    all {
      state.subscribed,
      take({ ...right, effects: right.effects.append(Notified({ from: state.at, to: other(state.at) })) }),
    }
  }

  // fraktor-added: negative control, a move that failed is made all the same.
  action mutantMoveIsMade: bool = take({ ...moved(state, true), at: other(state.at), data: state.data + 1 })

  // fraktor-added: negative control, a move that failed starts the state timeout.
  action mutantTimeoutStarts: bool = take({ ...moved(state, true), hasTimeout: true })

  // fraktor-added: negative control, a move that failed keeps its reply back.
  action mutantReplyIsKept: bool = {
    val right = moved(state, true)
    take({ ...right, effects: right.effects.select(effect => effect != Replied) })
  }

  // fraktor-added: negative control, the supervisor hears nothing of the failure.
  action mutantFailureIsHidden: bool = take({ ...moved(state, true), cause: NoCause })

  // fraktor-added: negative control, `initialize` goes on after a handler that failed.
  action mutantInitializeGoesOn: bool = all {
    state.phase == NotStarted,
    state' = entered(state, A, started(state, true).effects.append(LaterHeard({ from: A, to: A }))),
  }

  // fraktor-added: the walks that `mutantLaterHandlerHears` is in.
  action mutantStepLaterHandlerHears: bool = any { step, mutantLaterHandlerHears }

  // fraktor-added: the walks that `mutantListenerHears` is in.
  action mutantStepListenerHears: bool = any { step, mutantListenerHears }

  // fraktor-added: the walks that `mutantMoveIsMade` is in.
  action mutantStepMoveIsMade: bool = any { step, mutantMoveIsMade }

  // fraktor-added: the walks that `mutantTimeoutStarts` is in.
  action mutantStepTimeoutStarts: bool = any { step, mutantTimeoutStarts }

  // fraktor-added: the walks that `mutantReplyIsKept` is in.
  action mutantStepReplyIsKept: bool = any { step, mutantReplyIsKept }

  // fraktor-added: the walks that `mutantFailureIsHidden` is in.
  action mutantStepFailureIsHidden: bool = any { step, mutantFailureIsHidden }

  // fraktor-added: the walks that `mutantInitializeGoesOn` is in.
  action mutantStepInitializeGoesOn: bool = any { step, mutantInitializeGoesOn }

  // The state function ran in the state and with the data that the machine still has.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:894-900
  val aFailedMoveIsNotMade: bool =
    state.cause == Refusal implies state.effects[0] == Handled({ at: state.at, data: state.data })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:785-788
  val nobodyHearsAfterAFailure: bool =
    state.cause != NoCause implies state.effects[state.effects.length() - 1] == Refused

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:890-895
  val theReplyComesBeforeTheHandlers: bool = state.cause == Refusal implies state.effects[1] == Replied

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:849-912
  val aFailureLeavesNoTimeout: bool = state.cause != NoCause implies not(state.hasTimeout)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-700
  val everyRefusalReachesTheSupervisor: bool =
    state.effects.indices().exists(i => state.effects[i] == Refused) iff state.cause != NoCause

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:700-702
  val aFailedStartEndsTheActor: bool = state.cause == FailedStart iff state.phase == Ended

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    aFailedMoveIsNotMade,
    nobodyHearsAfterAFailure,
    theReplyComesBeforeTheHandlers,
    aFailureLeavesNoTimeout,
    everyRefusalReachesTheSupervisor,
    aFailedStartEndsTheActor,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:886-914
  run theMachineGoesOnAfterAFailedMoveTest = init
    .then(startThis(false)).expect(state.at == A and state.hasTimeout and invariant)
    .then(subscribe).expect(state.effects == [Told(A)] and state.hasTimeout and invariant)
    .then(take(moved(state, true)))
    .expect(state.at == A and state.data == 0 and not(state.hasTimeout) and state.cause == Refusal and invariant)
    .then(stay).expect(state.effects == [Handled({ at: A, data: 0 })] and state.hasTimeout and invariant)
    .then(take(moved(state, false)))
    .expect(and {
      state.at == B,
      state.data == 1,
      state.effects[4] == Notified({ from: A, to: B }),
      invariant,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:700-702
  run aFailedStartEndsTheActorTest = init
    .then(startThis(true))
    .expect(and {
      state.phase == Ended,
      state.effects == [FirstHeard({ from: A, to: A }), Refused],
      not(state.hasTimeout),
      invariant,
    })

  // fraktor-added: `mutantLaterHandlerHears` breaks the contract.
  run mutantLaterHandlerHearsTest = init.then(startThis(false))
    .then(mutantLaterHandlerHears).expect(not(nobodyHearsAfterAFailure) and not(invariant))

  // fraktor-added: `mutantListenerHears` breaks the contract.
  run mutantListenerHearsTest = init.then(startThis(false)).then(subscribe)
    .then(mutantListenerHears).expect(not(nobodyHearsAfterAFailure) and not(invariant))

  // fraktor-added: `mutantMoveIsMade` breaks the contract.
  run mutantMoveIsMadeTest = init.then(startThis(false))
    .then(mutantMoveIsMade).expect(not(aFailedMoveIsNotMade) and not(invariant))

  // fraktor-added: `mutantTimeoutStarts` breaks the contract.
  run mutantTimeoutStartsTest = init.then(startThis(false))
    .then(mutantTimeoutStarts).expect(not(aFailureLeavesNoTimeout) and not(invariant))

  // fraktor-added: `mutantReplyIsKept` breaks the contract.
  run mutantReplyIsKeptTest = init.then(startThis(false))
    .then(mutantReplyIsKept).expect(not(theReplyComesBeforeTheHandlers) and not(invariant))

  // fraktor-added: `mutantFailureIsHidden` breaks the contract.
  run mutantFailureIsHiddenTest = init.then(startThis(false))
    .then(mutantFailureIsHidden).expect(not(everyRefusalReachesTheSupervisor) and not(invariant))

  // fraktor-added: `mutantInitializeGoesOn` breaks the contract.
  run mutantInitializeGoesOnTest = init
    .then(mutantInitializeGoesOn).expect(not(everyRefusalReachesTheSupervisor) and not(invariant))
}
