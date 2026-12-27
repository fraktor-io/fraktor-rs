// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How a watcher of a function reference unwinds out of the call that throws the owner of
// that reference away before its start (#2828). Two calls do so: the one for a router head
// whose start was refused, and the one for a child that its parent never starts. Each of
// them closes the mailbox first and stops the function references then.
//
// Without a failure catcher the notice runs the watcher on the thread of the call, so a
// panic of the watcher skips whatever the call does behind it. The model keeps two of the
// steps apart: the call is inside the watcher, and the call is over.
//
// | spec | Rust |
// |---|---|
// | `closed`, `told` | `Mailbox::close`, and `SharedTables::stop_function_ref` with `tell_non_cell_watchers` |
// | `abortTellsWatcher` of a `RefusedHead` | `SharedTables::abort_rejected_router_head`, up to the watcher |
// | the same of an `UnstartedChild` | `SharedTables::abort_unstarted_child`, up to the watcher |
// | `watcherReturns` | the rest of either call |
// | `watcherUnwinds` | the panic leaves either call |
// | `messageComesLate` | `ActorRef::tell` after the call |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the callback is in
// flight in the state between `abortTellsWatcher` and the end of the call, and the code
// behind it does not run when it unwinds. The model leaves out what else is skipped then, such
// as the name of the child, and a watcher that calls back into the system.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:313-350, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
// spec: no counterpart.
// Differences: none. The end of a started actor stops the references first, and a `finally` detaches its mailbox all the same. These two calls have no such end, so they close the mailbox before.
module unstarted_abort_unwind_impl {
  import unstarted_abort_unwind_rules as contract from "../boundary/unstarted_abort_unwind_boundary"

  // fraktor-added: which of the two calls throws the actor away.
  type Way = RefusedHead | UnstartedChild

  // fraktor-added: what the watcher does with the notice.
  type Watcher = Returns | Unwinds

  // fraktor-added: one record for the choice of a walk and the contract state.
  type State = { way: Way, watcher: Watcher, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the actor has its mailbox and a function reference that somebody watches.
  pure def initial(way: Way, watcher: Watcher): State =
    { way: way, watcher: watcher, seen: contract::initial }

  // fraktor-added: the call closes the mailbox.
  pure def closed(s: State): State = { ...s, seen: contract::closes(s.seen) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  pure def told(s: State): State = { ...s, seen: contract::tells(s.seen) }

  // fraktor-added: whether the call has ended in one way or the other.
  pure def isOver(s: State): bool = Set(contract::Returned, contract::Unwound).contains(s.seen.call)

  // fraktor-added: the start of a named run.
  action begins(way: Way, watcher: Watcher): bool = state' = initial(way, watcher)

  // fraktor-added: either call, with either watcher.
  action init: bool = {
    nondet way = oneOf(Set(RefusedHead, UnstartedChild))
    nondet watcher = oneOf(Set(Returns, Unwinds))
    begins(way, watcher)
  }

  // fraktor-added: the call closes the mailbox, stops the reference, and is inside the watcher.
  action abortTellsWatcher: bool = all {
    state.seen.call == contract::Pending,
    state' = told(closed(state)),
  }

  // fraktor-added: the watcher takes the notice, and the call does the rest.
  action watcherReturns: bool = all {
    state.seen.call == contract::InWatcher,
    state.watcher == Returns,
    state' = { ...closed(state), seen: contract::returns(closed(state).seen) },
  }

  // fraktor-added: the watcher panics, and nothing behind it runs.
  action watcherUnwinds: bool = all {
    state.seen.call == contract::InWatcher,
    state.watcher == Unwinds,
    state' = { ...state, seen: contract::unwinds(state.seen) },
  }

  // fraktor-added: somebody who still has the actor sends it a message.
  action messageComesLate: bool = all {
    isOver(state),
    state.seen.late == contract::NotSent,
    state' = { ...state, seen: contract::takesLate(state.seen) },
  }

  // fraktor-added: nothing is left to do.
  action rest: bool = all {
    state.seen.late != contract::NotSent,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    abortTellsWatcher,
    watcherReturns,
    watcherUnwinds,
    messageComesLate,
    rest,
  }

  // fraktor-added: the broken rule of the negative controls, the order before #2828. The call stops the references while the mailbox is open.
  action mutantTellsBeforeItCloses(way: Way): bool = all {
    state.way == way,
    state.seen.call == contract::Pending,
    state' = told(state),
  }

  // fraktor-added: negative control, `abort_rejected_router_head` stops the references first.
  action mutantRefusedHeadTellsFirst: bool = all { mutantTellsBeforeItCloses(RefusedHead) }

  // fraktor-added: negative control, `abort_unstarted_child` stops the references first.
  action mutantUnstartedChildTellsFirst: bool = all { mutantTellsBeforeItCloses(UnstartedChild) }

  // fraktor-added: the walks of `mutantRefusedHeadTellsFirst`.
  action mutantStepRefusedHeadTellsFirst: bool = any { step, mutantRefusedHeadTellsFirst }

  // fraktor-added: the walks of `mutantUnstartedChildTellsFirst`.
  action mutantStepUnstartedChildTellsFirst: bool = any { step, mutantUnstartedChildTellsFirst }

  // fraktor-added: only the watcher decides how the call ends.
  val endsAsTheWatcherDoes: bool = and {
    state.seen.call == contract::Unwound implies state.watcher == Unwinds,
    state.seen.call == contract::Returned implies state.watcher == Returns,
  }

  // fraktor-added: the promises, and how the call ends.
  val invariant: bool = and { contract::contractHolds(state.seen), endsAsTheWatcherDoes }

  // fraktor-added: the case of #2828, for a head whose start was refused.
  run aRefusedHeadIsClosedWhenItsWatcherUnwindsTest = begins(RefusedHead, Unwinds)
    .then(abortTellsWatcher).expect(state.seen.mailbox == contract::Closed and invariant)
    .then(watcherUnwinds).expect(state.seen.call == contract::Unwound and invariant)
    .then(messageComesLate).expect(state.seen.late == contract::DeadLetter and invariant)

  // fraktor-added: the same for a child that never starts.
  run anUnstartedChildIsClosedWhenItsWatcherUnwindsTest = begins(UnstartedChild, Unwinds)
    .then(abortTellsWatcher).expect(state.seen.mailbox == contract::Closed and invariant)
    .then(watcherUnwinds).expect(state.seen.call == contract::Unwound and invariant)
    .then(messageComesLate).expect(state.seen.late == contract::DeadLetter and invariant)

  // fraktor-added: a watcher that takes the notice changes nothing for the mailbox.
  run aCallWhoseWatcherReturnsEndsTest = begins(RefusedHead, Returns)
    .then(abortTellsWatcher).then(watcherReturns).expect(state.seen.call == contract::Returned and invariant)
    .then(messageComesLate).expect(state.seen.late == contract::DeadLetter and invariant)

  // fraktor-added: the old order leaves the mailbox of a refused head open, and a message waits for ever.
  run mutantRefusedHeadTellsFirstTest = begins(RefusedHead, Unwinds)
    .then(mutantRefusedHeadTellsFirst).expect(not(contract::isClosedBeforeTheWatcher(state.seen)))
    .then(watcherUnwinds).then(messageComesLate)
    .expect(not(contract::nothingWaits(state.seen)) and not(invariant))

  // fraktor-added: the old order does the same to a child that never starts.
  run mutantUnstartedChildTellsFirstTest = begins(UnstartedChild, Unwinds)
    .then(mutantUnstartedChildTellsFirst).expect(not(contract::isClosedBeforeTheWatcher(state.seen)))
    .then(watcherUnwinds).then(messageComesLate)
    .expect(not(contract::nothingWaits(state.seen)) and not(invariant))
}
