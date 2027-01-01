// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a set of setups and the drops of the setups that it lets go of (#4018).
//
// Pekko keeps the setups in an immutable `Map` and leaves them to the garbage collector. Rust drops
// a setup on the thread that lets go of it, and a `Drop` of the user may panic. Every setup of this
// model does. A set that dropped its setups in one go would end the process with the second panic.
//
// - A set drops its setups one by one, whoever is its last owner: the caller that never uses it, a
//   caller that panics itself, a system that does not start, or a system that is gone.
// - A new setup takes the place of the one of its type, and a new runtime that of any other one.
//   The caller gets the new set, whatever the drop of the replaced setup does.
// - A copy of a set shares its setups. A setup goes with the last set that holds it.
// - A setup may panic as the set that it joins asks it for a runtime. The caller gets that panic and
//   no set. The setups ahead of it and behind it go one by one, as it does itself.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:37-94
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/setup/ActorSystemSetupSpec.scala:31-78
// Differences: a setup may fail as it is dropped, which the garbage collector never does; a setup may bring a runtime, of which a set holds one, and may fail as it is asked for it.
module actor_system_setup_drop_rules {
  // fraktor-added: the types that bring a runtime.
  pure val RUNTIMES: Set[Kind] = Set(OneRuntime, OtherRuntime)

  // fraktor-added: the types of the setups. A set holds one setup of each type.
  type Kind = First | Second | OneRuntime | OtherRuntime

  // fraktor-added: a set is built, starts a system, and has one of four ends. Or a setup fails as it
  // joins, and the caller gets no set.
  type Phase = Building | Running | Unused | Unwound | Refused | SystemGone | Failed

  // fraktor-added: what the owner of a set and of its copy can see. The setups of `shared` are in
  // both. `added` and `dropped` count setups, `callerPanics` the drops that failed the caller, and
  // `ownPanics` the panics of the caller itself, or of a setup that joins, that came through.
  type Contract = {
    phase: Phase,
    held: Set[Kind],
    copy: Set[Kind],
    shared: Set[Kind],
    added: int,
    dropped: int,
    callerPanics: int,
    ownPanics: int,
    othersRun: bool,
  }

  // fraktor-added: a setup is held by a set or was dropped, and none goes twice.
  pure def everySetupGoesOnce(c: Contract): bool = and {
    c.shared.subseteq(c.held),
    c.shared.subseteq(c.copy),
    c.added == c.dropped + c.held.size() + c.copy.size() - c.shared.size(),
  }

  // fraktor-added: the runtime that was added last is the only one.
  pure def oneRuntimeStays(c: Contract): bool = c.held.intersect(RUNTIMES).size() <= 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:85-87
  // `withSetup` returns the new set. The end of the replaced setup fails nobody.
  pure def dropsFailNobody(c: Contract): bool = c.callerPanics == 0

  // fraktor-added: a caller that panics while it owns a set gets its own panic back. It gets the
  // panic of a setup that failed as it joined as well, and no drop takes its place.
  pure def ownPanicGoesOn(c: Contract): bool =
    c.ownPanics == (if (Set(Unwound, Failed).contains(c.phase)) 1 else 0)

  // fraktor-added: the end of a set never ends the process.
  pure def othersGoOn(c: Contract): bool = c.othersRun

  // fraktor-added: all five rules together.
  pure def contractHolds(c: Contract): bool = and {
    everySetupGoesOnce(c),
    oneRuntimeStays(c),
    dropsFailNobody(c),
    ownPanicGoesOn(c),
    othersGoOn(c),
  }
}

module actor_system_setup_drop_boundary {
  import actor_system_setup_drop_rules.*

  // fraktor-added: every type of a setup.
  pure val KINDS: Set[Kind] = Set(First, Second, OneRuntime, OtherRuntime)

  // fraktor-added: every end of a set.
  pure val ENDS: Set[Phase] = Set(Unused, Unwound, Refused, SystemGone)

  // fraktor-added: every phase in which the set is gone.
  pure val OVER: Set[Phase] = ENDS.union(Set(Failed))

  // fraktor-added: every place of a setup that fails as it joins.
  pure val JOINS: Set[Join] = Set(WithSetup, HeadOfThree, MiddleOfThree, TailOfThree, LeftOfAnd, RightOfAnd)

  // fraktor-added: how many setups one walk adds. It fills a set and replaces one setup.
  pure val MAX_ADDED: int = 4

  // fraktor-added: where the failing setup stands. It joins a set that is there, is one of three that
  // make a set, or is on one side of `Setup.and`.
  type Join = WithSetup | HeadOfThree | MiddleOfThree | TailOfThree | LeftOfAnd | RightOfAnd

  // fraktor-added: one set, its copy, and what they have shown.
  type State = {
    phase: Phase,
    held: Set[Kind],
    copy: Set[Kind],
    shared: Set[Kind],
    added: int,
    dropped: int,
    callerPanics: int,
    ownPanics: int,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:43
  pure val initial: State = {
    phase: Building,
    held: Set(),
    copy: Set(),
    shared: Set(),
    added: 0,
    dropped: 0,
    callerPanics: 0,
    ownPanics: 0,
    othersRun: true,
  }

  // fraktor-added: the state shows every field of the contract as it is.
  pure def view(s: State): Contract = s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:81-87
  // The setup of the same type goes. A runtime takes the place of every other one as well.
  pure def replacedBy(held: Set[Kind], kind: Kind): Set[Kind] =
    held.filter(k => k == kind or (RUNTIMES.contains(k) and RUNTIMES.contains(kind)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:85-87
  // The copy keeps a setup that the set replaces.
  pure def joined(s: State, kind: Kind): State = {
    val replaced = replacedBy(s.held, kind)
    {
      ...s,
      held: s.held.exclude(replaced).union(Set(kind)),
      shared: s.shared.exclude(replaced),
      added: s.added + 1,
      dropped: s.dropped + replaced.exclude(s.shared).size(),
    }
  }

  // fraktor-added: the set comes to `end`, and drops each setup that no copy holds.
  pure def ended(s: State, end: Phase): State = {
    ...s,
    phase: end,
    held: Set(),
    shared: Set(),
    dropped: s.dropped + s.held.exclude(s.shared).size(),
    ownPanics: s.ownPanics + (if (Set(Unwound, Failed).contains(end)) 1 else 0),
  }

  // fraktor-added: the setup that stands ahead of `kind` in a new set. `kind` joins it or replaces it.
  pure def partnerOf(kind: Kind): Kind = if (RUNTIMES.contains(kind)) OneRuntime else First

  // fraktor-added: the setups that come with the failing one and are in no set before.
  pure def givenWith(join: Join): Set[Kind] =
    if (join == WithSetup) Set()
    else if (Set(LeftOfAnd, RightOfAnd).contains(join)) Set(First)
    else Set(First, Second)

  // fraktor-added: a set that is there takes the failing setup. The other ways make a new set.
  pure def canFail(s: State, join: Join): bool = and {
    s.phase == Building,
    s.added < MAX_ADDED,
    join == WithSetup or s.added == 0,
  }

  // fraktor-added: a setup fails as it joins. It goes with every setup that no copy holds.
  pure def failed(s: State, join: Join): State = {
    val given = givenWith(join)
    ended(
      { ...s, held: s.held.union(given), added: s.added + given.size() + 1, dropped: s.dropped + 1 },
      Failed
    )
  }

  // fraktor-added: only the end of a system comes behind its start.
  pure def canEnd(s: State, end: Phase): bool =
    if (end == SystemGone) s.phase == Running else s.phase == Building

  // fraktor-added: no set holds a setup yet.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:85-87
  action addOf(kind: Kind): bool = all {
    state.phase == Building,
    state.added < MAX_ADDED,
    state' = joined(state, kind),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:94
  // A setup joins the set, and replaces none.
  action add: bool = {
    nondet kind = KINDS.oneOf()
    all {
      replacedBy(state.held, kind) == Set(),
      addOf(kind),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/setup/ActorSystemSetupSpec.scala:39-45
  // A setup joins the set in the place of another one.
  action replace: bool = {
    nondet kind = KINDS.oneOf()
    all {
      replacedBy(state.held, kind) != Set(),
      addOf(kind),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:48-49
  // A new set takes two setups, of which the later one may replace the other.
  action makeOf(kind: Kind): bool = all {
    state.phase == Building,
    state.added == 0,
    state' = joined(joined(state, partnerOf(kind)), kind),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:48-49
  // `ActorSystemSetup(settings*)` makes the set.
  action fromSetups: bool = {
    nondet kind = KINDS.oneOf()
    makeOf(kind)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:37
  // `Setup.and` makes the set.
  action setupAnd: bool = {
    nondet kind = KINDS.oneOf()
    makeOf(kind)
  }

  // fraktor-added: the setup at `join` panics as the set asks it for a runtime.
  action failAt(join: Join): bool = all {
    canFail(state, join),
    state' = failed(state, join),
  }

  // fraktor-added: a setup fails as it joins, at any place.
  action failToJoin: bool = {
    nondet join = JOINS.oneOf()
    failAt(join)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:64
  // The set is immutable, so its owner can keep it beside the next one. A system gives its set out too.
  action takeCopy: bool = all {
    state.held != Set(),
    state.copy == Set(),
    state' = { ...state, copy: state.held, shared: state.held },
  }

  // fraktor-added: the copy goes, before or behind the set.
  action dropCopy: bool = all {
    state.copy != Set(),
    state' = {
      ...state,
      copy: Set(),
      shared: Set(),
      dropped: state.dropped + state.copy.exclude(state.shared).size(),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/setup/ActorSystemSetupSpec.scala:67-74
  // The system holds the set it was created with.
  action start: bool = all {
    state.phase == Building,
    state.held != Set(),
    state' = { ...state, phase: Running },
  }

  // fraktor-added: the set comes to `end`.
  action endAt(end: Phase): bool = all {
    canEnd(state, end),
    state.held != Set(),
    state' = ended(state, end),
  }

  // fraktor-added: the set comes to any end that can follow.
  action finish: bool = {
    nondet end = ENDS.oneOf()
    endAt(end)
  }

  // fraktor-added: stutters once no setup is left.
  action rest: bool = all {
    OVER.contains(state.phase),
    state.copy == Set(),
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { add, replace, fromSetups, setupAnd, failToJoin, takeCopy, dropCopy, start, finish, rest }

  // fraktor-added: one of the first two setups joins.
  action addFresh: bool = all {
    state.added < 2,
    add,
  }

  // fraktor-added: the first setup joins.
  action addFirst: bool = all {
    state.added == 0,
    add,
  }

  // fraktor-added: a system starts with two setups.
  action startWithTwo: bool = all {
    state.added == 2,
    start,
  }

  // fraktor-added: negative control, the second panic of one set ends the process (#4018).
  action mutantSecondPanicAborts: bool = {
    nondet end = ENDS.oneOf()
    all {
      state.held.size() == 2,
      canEnd(state, end),
      state' = { ...ended(state, end), othersRun: false },
    }
  }

  // fraktor-added: negative control, the setup behind the first panic is never dropped.
  action mutantPanicLeavesRest: bool = {
    nondet end = ENDS.oneOf()
    all {
      state.held.size() == 2,
      canEnd(state, end),
      state' = { ...ended(state, end), dropped: 1 },
    }
  }

  // fraktor-added: negative control, the drop of the setup of the same type fails the caller, who
  // loses the new set (#4018).
  action mutantReplacedPanicEscapes: bool = {
    nondet kind = KINDS.oneOf()
    all {
      state.phase == Building,
      state.held == Set(kind),
      state' = { ...ended(joined(state, kind), Unused), callerPanics: 1 },
    }
  }

  // fraktor-added: negative control, the drop of the runtime of another type fails the caller, who
  // loses the new set (#4018).
  action mutantRuntimePanicEscapes: bool = {
    nondet kind = RUNTIMES.oneOf()
    all {
      state.phase == Building,
      state.held.size() == 1,
      state.held.subseteq(RUNTIMES),
      not(state.held.contains(kind)),
      state' = { ...ended(joined(state, kind), Unused), callerPanics: 1 },
    }
  }

  // fraktor-added: negative control, a replaced setup is dropped although the copy holds it.
  action mutantCopyLosesSetup: bool = {
    nondet kind = KINDS.oneOf()
    all {
      state.shared.contains(kind),
      state' = { ...joined(state, kind), dropped: state.dropped + 1 },
    }
  }

  // fraktor-added: negative control, the caller gets the panic of a drop in place of its own.
  action mutantDropHidesOwnPanic: bool = all {
    state.held.size() == 2,
    canEnd(state, Unwound),
    state' = { ...ended(state, Unwound), callerPanics: 1, ownPanics: 0 },
  }

  // fraktor-added: negative control, the panic of an input meets the one of the failing setup and
  // ends the process (#4018).
  action mutantInputPanicAborts: bool = {
    nondet join = JOINS.oneOf()
    all {
      canFail(state, join),
      state.held.union(givenWith(join)) != Set(),
      state' = { ...failed(state, join), othersRun: false },
    }
  }

  // fraktor-added: negative control, only the failing setup is dropped, and no other input.
  action mutantFailureLeavesInputs: bool = {
    nondet join = JOINS.oneOf()
    all {
      canFail(state, join),
      state.held.union(givenWith(join)) != Set(),
      state' = { ...failed(state, join), dropped: state.dropped + 1 },
    }
  }

  // fraktor-added: negative control, the caller gets the panic of a drop in place of the one of the
  // failing setup.
  action mutantDropHidesFailure: bool = {
    nondet join = JOINS.oneOf()
    all {
      canFail(state, join),
      state' = { ...failed(state, join), callerPanics: 1, ownPanics: 0 },
    }
  }

  // fraktor-added: walks of two setups that may take `mutantSecondPanicAborts`.
  action mutantStepSecondPanicAborts: bool = any { addFresh, startWithTwo, mutantSecondPanicAborts, rest }

  // fraktor-added: walks of two setups that may take `mutantPanicLeavesRest`.
  action mutantStepPanicLeavesRest: bool = any { addFresh, startWithTwo, mutantPanicLeavesRest, rest }

  // fraktor-added: walks of one setup that take `mutantReplacedPanicEscapes`.
  action mutantStepReplacedPanicEscapes: bool = any { addFirst, mutantReplacedPanicEscapes, rest }

  // fraktor-added: walks of one setup that take `mutantRuntimePanicEscapes` behind a runtime.
  action mutantStepRuntimePanicEscapes: bool = any { addFirst, mutantRuntimePanicEscapes, rest }

  // fraktor-added: walks of one setup and a copy that take `mutantCopyLosesSetup`.
  action mutantStepCopyLosesSetup: bool = any { addFirst, takeCopy, mutantCopyLosesSetup }

  // fraktor-added: walks of two setups that take `mutantDropHidesOwnPanic`.
  action mutantStepDropHidesOwnPanic: bool = any { addFresh, mutantDropHidesOwnPanic, rest }

  // fraktor-added: walks of up to two setups that take `mutantInputPanicAborts`.
  action mutantStepInputPanicAborts: bool = any { addFresh, mutantInputPanicAborts, rest }

  // fraktor-added: walks of up to two setups that take `mutantFailureLeavesInputs`.
  action mutantStepFailureLeavesInputs: bool = any { addFresh, mutantFailureLeavesInputs, rest }

  // fraktor-added: walks of up to two setups that take `mutantDropHidesFailure`.
  action mutantStepDropHidesFailure: bool = any { addFresh, mutantDropHidesFailure, rest }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    OVER.contains(state.phase) implies state.held == Set(),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/setup/ActorSystemSetupSpec.scala:39-45
  // The replaced setup goes at once, and the new one with the set.
  run laterSetupReplacesTest = init
    .then(addOf(First))
    .then(addOf(First))
    .expect(state.held == Set(First) and state.dropped == 1 and invariant)
    .then(endAt(Unused))
    .expect(state.dropped == 2 and state.callerPanics == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/setup/ActorSystemSetupSpec.scala:57-65
  run unusedSetDropsEverySetupTest = init
    .then(addOf(First))
    .then(addOf(Second))
    .expect(state.held == Set(First, Second) and state.dropped == 0)
    .then(endAt(Unused))
    .expect(state.dropped == 2 and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/setup/ActorSystemSetupSpec.scala:67-78
  // The system holds its setups until it is gone.
  run systemDropsItsSetupsTest = init
    .then(addOf(First))
    .then(addOf(Second))
    .then(start)
    .expect(state.held == Set(First, Second) and state.dropped == 0 and invariant)
    .then(endAt(SystemGone))
    .expect(state.held == Set() and state.dropped == 2 and state.othersRun and invariant)

  // fraktor-added: the later runtime replaces the one of another type, and no other setup.
  run laterRuntimeReplacesTest = init
    .then(addOf(First))
    .then(addOf(OneRuntime))
    .then(addOf(OtherRuntime))
    .expect(state.held == Set(First, OtherRuntime) and state.dropped == 1 and invariant)

  // fraktor-added: the caller gets its own panic, and both setups go.
  run ownPanicComesThroughTest = init
    .then(addOf(First))
    .then(addOf(Second))
    .then(endAt(Unwound))
    .expect(state.dropped == 2 and state.ownPanics == 1 and state.callerPanics == 0 and invariant)

  // fraktor-added: a refused system drops the set that it was given.
  run refusedStartDropsSetupsTest = init
    .then(addOf(First))
    .then(addOf(Second))
    .then(endAt(Refused))
    .expect(state.dropped == 2 and state.callerPanics == 0 and invariant)

  // fraktor-added: a setup goes with the last set that holds it.
  run copyKeepsReplacedSetupTest = init
    .then(addOf(First))
    .then(addOf(Second))
    .then(takeCopy)
    .then(addOf(First))
    .expect(state.dropped == 0 and state.shared == Set(Second) and invariant)
    .then(dropCopy)
    .expect(state.dropped == 1 and state.held == Set(First, Second) and invariant)
    .then(endAt(Unused))
    .expect(state.dropped == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:48-49
  // The later of two inputs replaces the other one.
  run newSetKeepsLaterSetupTest = init
    .then(makeOf(First))
    .expect(state.held == Set(First) and state.dropped == 1 and invariant)
    .then(endAt(Unused))
    .expect(state.added == 2 and state.dropped == 2 and invariant)

  // fraktor-added: both inputs behind the failing one go, and the caller gets its panic.
  run failureDropsInputsBehindTest = init
    .then(failAt(HeadOfThree))
    .expect(state.dropped == 3 and state.ownPanics == 1 and state.callerPanics == 0 and state.othersRun and invariant)

  // fraktor-added: the other side of `Setup.and` goes with the failing one.
  run failureDropsOtherSideTest = init
    .then(failAt(LeftOfAnd))
    .expect(state.dropped == 2 and state.ownPanics == 1 and state.callerPanics == 0 and invariant)

  // fraktor-added: the set goes with the setup that fails as it joins. A copy keeps its setups.
  run failureKeepsCopyTest = init
    .then(addOf(First))
    .then(takeCopy)
    .then(addOf(Second))
    .then(failAt(WithSetup))
    .expect(state.copy == Set(First) and state.dropped == 2 and state.ownPanics == 1 and invariant)
    .then(dropCopy)
    .expect(state.dropped == 3 and invariant)

  // fraktor-added: negative control breaks `othersGoOn`.
  run mutantSecondPanicAbortsTest = init
    .then(addOf(First))
    .then(addOf(Second))
    .then(mutantSecondPanicAborts)
    .expect(not(othersGoOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everySetupGoesOnce` at the end of a set.
  run mutantPanicLeavesRestTest = init
    .then(addOf(First))
    .then(addOf(Second))
    .then(mutantPanicLeavesRest)
    .expect(not(everySetupGoesOnce(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `dropsFailNobody` for a setup of the same type.
  run mutantReplacedPanicEscapesTest = init
    .then(addOf(First))
    .then(mutantReplacedPanicEscapes)
    .expect(not(dropsFailNobody(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `dropsFailNobody` for a runtime of another type.
  run mutantRuntimePanicEscapesTest = init
    .then(addOf(OneRuntime))
    .then(mutantRuntimePanicEscapes)
    .expect(not(dropsFailNobody(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everySetupGoesOnce` for a copy.
  run mutantCopyLosesSetupTest = init
    .then(addOf(First))
    .then(takeCopy)
    .then(mutantCopyLosesSetup)
    .expect(not(everySetupGoesOnce(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `ownPanicGoesOn`.
  run mutantDropHidesOwnPanicTest = init
    .then(addOf(First))
    .then(addOf(Second))
    .then(mutantDropHidesOwnPanic)
    .expect(not(ownPanicGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `othersGoOn` for a setup that fails as it joins.
  run mutantInputPanicAbortsTest = init
    .then(addOf(First))
    .then(mutantInputPanicAborts)
    .expect(not(othersGoOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everySetupGoesOnce` for a setup that fails as it joins.
  run mutantFailureLeavesInputsTest = init
    .then(addOf(First))
    .then(mutantFailureLeavesInputs)
    .expect(not(everySetupGoesOnce(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `ownPanicGoesOn` for a setup that fails as it joins.
  run mutantDropHidesFailureTest = init
    .then(mutantDropHidesFailure)
    .expect(not(ownPanicGoesOn(view(state))) and not(invariant))
}
