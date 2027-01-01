// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the kernel relies on when values of the user still wait in a mailbox, before the start of an
// actor, for an execution context, in a supervision decision or in the cell of an actor, and their
// owner lets go of them (#4089).
//
// Pekko keeps these values in plain references and leaves them to the garbage collector. Rust drops
// a value on the thread that lets go of it, and a `Drop` of the user may panic. Every value of this
// model does. An owner that dropped its values in one go would end the process with the second panic.
//
// - Every value that an owner lets go of is dropped, whatever the drop of another one does.
// - No value panics while another panic unwinds, unless there is a catch between the two.
// - No such panic reaches the caller, and none takes the place of a panic of the owner.
// - Whoever gets the first value of several may panic. Its own panic goes on, and the values behind
//   that one are only dropped, as Pekko leaves the loop.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:422-428, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250, actor/src/main/scala/org/apache/pekko/dispatch/BatchingExecutor.scala:70-95, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:741-745
// spec: no counterpart.
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module actor_mailbox_executor_drop_rules {
  // fraktor-added: where values wait. `Incoming`, `Front` and `Buffer` are the two lists and the buffer
  // of a mailbox, `Late` what a sender takes out of a queue whose mailbox has closed, `Start` what comes
  // while the start of an actor hands on what was kept, `Tasks` the tasks that wait for the outermost
  // call of their caller, and `Sends` the system messages of a supervision decision. The cell of an
  // actor has the other ones.
  type Place =
    | Incoming
    | Front
    | Buffer
    | Late
    | Start
    | Tasks
    | Sends
    | Stash
    | Failures
    | SystemStash
    | Discarded
    | Replies

  // fraktor-added: the values wait, or their owner was dropped, or it panicked itself, or whoever got
  // the first value did.
  type Phase = Waiting | Unused | Unwound | BrokenOff

  // fraktor-added: what the owner can see. `puts` counts how often something was put in, and `handed`
  // the values that somebody else has now. `alive` counts all values that are still there, `met` the
  // panics of values that met another panic with no catch between the two, `callerPanics` the drops
  // that failed the caller, and `lostPanics` the other panics that a drop took the place of.
  type Contract = {
    place: Place,
    phase: Phase,
    puts: int,
    handed: int,
    alive: int,
    met: int,
    callerPanics: int,
    lostPanics: int,
  }

  // fraktor-added: how many values come in at once. A batch that goes ahead of the others has two.
  pure def valuesPerPut(place: Place): int = if (place == Front) 2 else 1

  // fraktor-added: nothing stays behind, and nothing goes that the owner still holds.
  pure def everyValueGoes(c: Contract): bool = c.alive == c.puts * valuesPerPut(c.place) + c.handed

  // fraktor-added: two panics never meet, so the process goes on.
  pure def noTwoPanicsMeet(c: Contract): bool = c.met == 0

  // fraktor-added: the end of a value fails no caller.
  pure def dropsFailNobody(c: Contract): bool = c.callerPanics == 0

  // fraktor-added: the panic of an owner, or of whoever got the first value, goes on.
  pure def otherPanicGoesOn(c: Contract): bool = c.lostPanics == 0

  // fraktor-added: all four rules together.
  pure def contractHolds(c: Contract): bool = and {
    everyValueGoes(c),
    noTwoPanicsMeet(c),
    dropsFailNobody(c),
    otherPanicGoesOn(c),
  }
}

module actor_mailbox_executor_drop_boundary {
  import actor_mailbox_executor_drop_rules.*

  // fraktor-added: how often a walk puts something in. The second panic is the one that ends the process.
  pure val MAX_PUTS: int = 3

  // fraktor-added: every place.
  pure val PLACES: Set[Place] =
    Set(Incoming, Front, Buffer, Late, Start, Tasks, Sends, Stash, Failures, SystemStash, Discarded, Replies)

  // fraktor-added: both ends of an owner that nobody has asked for its values.
  pure val ENDS: Set[Phase] = Set(Unused, Unwound)

  // fraktor-added: the owners that hand on their values in a loop that a panic ends.
  pure val HANDS_ON: Set[Place] = Set(Late, Start, Sends)

  // fraktor-added: one owner, and what it has shown.
  type State = {
    place: Place,
    phase: Phase,
    puts: int,
    handed: int,
    alive: int,
    met: int,
    callerPanics: int,
    lostPanics: int,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: an owner that holds nothing.
  pure def emptyAt(place: Place): State =
    { place: place, phase: Waiting, puts: 0, handed: 0, alive: 0, met: 0, callerPanics: 0, lostPanics: 0 }

  // fraktor-added: the state shows every field of the contract as it is.
  pure def view(s: State): Contract = s

  // fraktor-added: the owner lets go of everything.
  pure def endedBy(s: State, end: Phase): State = { ...s, phase: end, puts: 0, alive: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-249
  // The first value stays with whoever got it. Nobody gets the ones behind it.
  pure def brokenOff(s: State): State = { ...endedBy(s, BrokenOff), handed: 1, alive: 1 }

  // fraktor-added: an owner ends while it holds several values.
  pure def holdsSeveral(s: State): bool = s.phase == Waiting and s.puts > 1

  // fraktor-added: an owner at any place, with nothing in it.
  action init: bool = {
    nondet place = PLACES.oneOf()
    state' = emptyAt(place)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-290
  // Something comes in.
  action comeIn: bool = all {
    state.phase == Waiting,
    state.puts < MAX_PUTS,
    state' = { ...state, puts: state.puts + 1, alive: state.alive + valuesPerPut(state.place) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:741-745
  // The owner comes to `end`.
  action endAt(end: Phase): bool = all {
    state.phase == Waiting,
    ENDS.contains(end),
    state' = endedBy(state, end),
  }

  // fraktor-added: the owner comes to any end.
  action finish: bool = {
    nondet end = ENDS.oneOf()
    endAt(end)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:422-428
  // The owner hands on its values, and whoever gets the first one panics.
  action breakOff: bool = all {
    state.phase == Waiting,
    HANDS_ON.contains(state.place),
    state.puts > 0,
    state' = brokenOff(state),
  }

  // fraktor-added: stutters once the owner is gone.
  action rest: bool = all {
    state.phase != Waiting,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { comeIn, finish, breakOff, rest }

  // fraktor-added: an owner ends with several values.
  action finishFull: bool = all {
    holdsSeveral(state),
    finish,
  }

  // fraktor-added: an owner with several values hands them on.
  action breakOffFull: bool = all {
    holdsSeveral(state),
    breakOff,
  }

  // fraktor-added: the walks of the replay. Each one ends with its owner.
  action walk: bool = any { comeIn, finishFull, breakOffFull }

  // fraktor-added: negative control, the first panic of an owner that ends keeps the rest.
  action mutantEndLeavesRest: bool = {
    nondet end = ENDS.oneOf()
    all {
      holdsSeveral(state),
      state' = { ...endedBy(state, end), alive: state.alive - 1 },
    }
  }

  // fraktor-added: negative control, an owner that ends drops its values in one go.
  action mutantEndPanicsMeet: bool = all {
    holdsSeveral(state),
    state' = { ...endedBy(state, Unused), met: 1 },
  }

  // fraktor-added: negative control, the end of a value fails the caller.
  action mutantEndPanicEscapes: bool = all {
    holdsSeveral(state),
    state' = { ...endedBy(state, Unused), callerPanics: 1 },
  }

  // fraktor-added: negative control, the caller gets the panic of a value in place of the one of the owner.
  action mutantEndHidesOwnPanic: bool = all {
    holdsSeveral(state),
    state' = { ...endedBy(state, Unwound), callerPanics: 1, lostPanics: 1 },
  }

  // fraktor-added: negative control, the values behind the first one stay.
  action mutantBreakLeavesRest: bool = all {
    holdsSeveral(state),
    HANDS_ON.contains(state.place),
    state' = { ...brokenOff(state), alive: state.alive },
  }

  // fraktor-added: negative control, the values behind the first one go in the unwind of the panic.
  action mutantBreakPanicsMeet: bool = all {
    holdsSeveral(state),
    HANDS_ON.contains(state.place),
    state' = { ...brokenOff(state), met: 1 },
  }

  // fraktor-added: walks of several values that take `mutantEndLeavesRest`.
  action mutantStepEndLeavesRest: bool = any { comeIn, mutantEndLeavesRest }

  // fraktor-added: walks of several values that take `mutantEndPanicsMeet`.
  action mutantStepEndPanicsMeet: bool = any { comeIn, mutantEndPanicsMeet }

  // fraktor-added: walks of several values that take `mutantEndPanicEscapes`.
  action mutantStepEndPanicEscapes: bool = any { comeIn, mutantEndPanicEscapes }

  // fraktor-added: walks of several values that take `mutantEndHidesOwnPanic`.
  action mutantStepEndHidesOwnPanic: bool = any { comeIn, mutantEndHidesOwnPanic }

  // fraktor-added: walks of several values that take `mutantBreakLeavesRest`.
  action mutantStepBreakLeavesRest: bool = any { comeIn, mutantBreakLeavesRest }

  // fraktor-added: walks of several values that take `mutantBreakPanicsMeet`.
  action mutantStepBreakPanicsMeet: bool = any { comeIn, mutantBreakPanicsMeet }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    state.phase != Waiting implies state.puts == 0,
    state.handed > 0 iff state.phase == BrokenOff,
  }

  // fraktor-added: both values of a batch go.
  run aBatchGoesWithItsOwnerTest = all { state' = emptyAt(Front) }
    .then(comeIn)
    .expect(state.alive == 2 and invariant)
    .then(endAt(Unused))
    .expect(state.alive == 0 and state.callerPanics == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-249
  // A send that fails ends the loop, and nobody gets what waits behind it.
  run aFailedSendEndsTheLoopTest = all { state' = emptyAt(Start) }
    .then(3.reps(_ => comeIn))
    .expect(state.alive == 3 and invariant)
    .then(breakOff)
    .expect(state.handed == 1 and state.alive == 1 and state.lostPanics == 0 and invariant)

  // fraktor-added: the owner gets its own panic back, and every value goes.
  run theOwnPanicComesThroughTest = all { state' = emptyAt(Replies) }
    .then(2.reps(_ => comeIn))
    .then(endAt(Unwound))
    .expect(state.alive == 0 and state.lostPanics == 0 and invariant)

  // fraktor-added: negative control breaks `everyValueGoes` at the end of an owner.
  run mutantEndLeavesRestTest = all { state' = emptyAt(Buffer) }
    .then(2.reps(_ => comeIn))
    .then(mutantEndLeavesRest)
    .expect(not(everyValueGoes(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noTwoPanicsMeet` at the end of an owner.
  run mutantEndPanicsMeetTest = all { state' = emptyAt(Buffer) }
    .then(2.reps(_ => comeIn))
    .then(mutantEndPanicsMeet)
    .expect(not(noTwoPanicsMeet(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `dropsFailNobody`.
  run mutantEndPanicEscapesTest = all { state' = emptyAt(Tasks) }
    .then(2.reps(_ => comeIn))
    .then(mutantEndPanicEscapes)
    .expect(not(dropsFailNobody(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `otherPanicGoesOn`.
  run mutantEndHidesOwnPanicTest = all { state' = emptyAt(Stash) }
    .then(2.reps(_ => comeIn))
    .then(mutantEndHidesOwnPanic)
    .expect(not(otherPanicGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyValueGoes` behind a value that was handed on.
  run mutantBreakLeavesRestTest = all { state' = emptyAt(Late) }
    .then(2.reps(_ => comeIn))
    .then(mutantBreakLeavesRest)
    .expect(not(everyValueGoes(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noTwoPanicsMeet` behind a value that was handed on.
  run mutantBreakPanicsMeetTest = all { state' = emptyAt(Sends) }
    .then(2.reps(_ => comeIn))
    .then(mutantBreakPanicsMeet)
    .expect(not(noTwoPanicsMeet(view(state))) and not(invariant))
}
