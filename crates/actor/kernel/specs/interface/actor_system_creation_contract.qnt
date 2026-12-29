// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a new actor system starts with, and what refuses it.
//
// A caller builds a set of setups and creates systems from it. Pekko says how the set is built, that
// the system holds it, and which names and guardians are refused. The JVM runs every system of Pekko,
// so Pekko has no place where a system could run elsewhere. Here a setup can bring the runtime, the
// caller can pass a boundary of its own, and a binary can link default runtimes. Every declaration
// about them is marked as added.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:277-284, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:837-840, actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:43-94, actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorSystem.scala:299-325
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/setup/ActorSystemSetupSpec.scala:31-78, actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:138-165
// Differences: none.
module actor_system_creation_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/setup/ActorSystemSetupSpec.scala:39-42
  pure val DUMMIES = Set(1, 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:163-165
  pure val PLAIN_CALL: Call = { guardian: Classic, passesBoundary: false, validName: true }

  // fraktor-added: the runtime of a setup. `BoundaryRuntime` starts one system, `OwnRuntime` any number.
  type Runtime = NoRuntime | BoundaryRuntime | OwnRuntime

  // fraktor-added: what the new system runs on.
  type Place = Nowhere | OnPassedBoundary | OnBoundaryRuntime | OnOwnRuntime | OnDefaultRuntime

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorSystem.scala:305-306
  type Guardian = Classic | TypedAlive | TypedStopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:837-840
  type Answer = NotAsked | Created | RefusedName | RefusedGuardian | RefusedNoRuntime | RefusedAmbiguousDefault | RefusedTwoRuntimes | RefusedUsedRuntime

  // fraktor-added: one call that creates a system.
  type Call = { guardian: Guardian, passesBoundary: bool, validName: bool }

  // fraktor-added: the linked defaults, the set of setups, and what the last call gave.
  type State = {
    defaults: int,
    dummy: int,
    runtime: Runtime,
    addedLast: Runtime,
    starts: int,
    call: Call,
    answer: Answer,
    place: Place,
    seen: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:43
  pure def initialWith(defaults: int): State = {
    defaults: defaults,
    dummy: 0,
    runtime: NoRuntime,
    addedLast: NoRuntime,
    starts: 0,
    call: PLAIN_CALL,
    answer: NotAsked,
    place: Nowhere,
    seen: 0,
  }

  // fraktor-added: the caller changes the set, and no longer looks at the last system.
  pure def unasked(s: State): State = { ...s, call: PLAIN_CALL, answer: NotAsked, place: Nowhere, seen: 0 }

  // fraktor-added: a choice of the caller goes ahead of every default, and only one runtime may be left.
  pure def choiceOf(s: State, passesBoundary: bool): Answer =
    if (passesBoundary) { if (s.runtime == NoRuntime) Created else RefusedTwoRuntimes }
    else if (s.runtime == BoundaryRuntime and s.starts > 0) RefusedUsedRuntime
    else if (s.runtime != NoRuntime or s.defaults == 1) Created
    else if (s.defaults == 0) RefusedNoRuntime
    else RefusedAmbiguousDefault

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorSystem.scala:305-321
  pure def answerOf(s: State, call: Call): Answer =
    if (call.guardian == TypedStopped) RefusedGuardian
    else if (not(call.validName)) RefusedName
    else choiceOf(s, call.passesBoundary)

  // fraktor-added: where a system runs that nothing refuses.
  pure def placeOf(s: State, passesBoundary: bool): Place =
    if (passesBoundary) OnPassedBoundary
    else match s.runtime {
      | BoundaryRuntime => OnBoundaryRuntime
      | OwnRuntime => OnOwnRuntime
      | NoRuntime => OnDefaultRuntime
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/setup/ActorSystemSetupSpec.scala:71-73
  pure def answered(s: State, call: Call, answer: Answer): State =
    if (answer != Created) { ...s, call: call, answer: answer, place: Nowhere, seen: 0 }
    else {
      ...s,
      call: call,
      answer: Created,
      place: placeOf(s, call.passesBoundary),
      seen: s.dummy,
      starts: if (s.runtime != NoRuntime and not(call.passesBoundary)) s.starts + 1 else s.starts,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:43
  action init: bool = state' = initialWith(0)

  // fraktor-added: a binary with one default runtime.
  action initOneDefault: bool = state' = initialWith(1)

  // fraktor-added: a binary with two default runtimes.
  action initTwoDefaults: bool = state' = initialWith(2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:85-87
  action addDummy(value: int): bool = state' = { ...unasked(state), dummy: value }

  // fraktor-added: the runtime of a setup takes the place of the one before, whatever class brought it.
  action addRuntime(runtime: Runtime): bool =
    state' = { ...unasked(state), runtime: runtime, addedLast: runtime, starts: 0 }

  // fraktor-added: at most two systems on one runtime are enough to tell the two kinds apart.
  action createBy(call: Call): bool = all {
    state.starts < 2,
    state' = answered(state, call, answerOf(state, call)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/setup/ActorSystemSetupSpec.scala:39-45
  action withDummy: bool = {
    nondet value = DUMMIES.oneOf()
    addDummy(value)
  }

  // fraktor-added: `withSetup` of a setup that brings a runtime.
  action withRuntime: bool = {
    nondet runtime = Set(BoundaryRuntime, OwnRuntime).oneOf()
    addRuntime(runtime)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:48-49
  action fromSetups: bool = {
    nondet value = DUMMIES.oneOf()
    nondet runtime = Set(BoundaryRuntime, OwnRuntime).oneOf()
    state' = { ...initialWith(state.defaults), dummy: value, runtime: runtime, addedLast: runtime }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:277-284
  action create: bool = {
    nondet guardian = Set(Classic, TypedAlive, TypedStopped).oneOf()
    nondet passesBoundary = Set(true, false).oneOf()
    nondet validName = Set(true, false).oneOf()
    createBy({ guardian: guardian, passesBoundary: passesBoundary, validName: validName })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:277-284
  action createFromSetup: bool = {
    nondet guardian = Set(Classic, TypedAlive).oneOf()
    createBy({ ...PLAIN_CALL, guardian: guardian })
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { withDummy, withRuntime, fromSetups, create, createFromSetup }

  // fraktor-added: negative control, the runtime that came first stays.
  action mutantFirstRuntimeStays: bool = {
    nondet runtime = Set(BoundaryRuntime, OwnRuntime).oneOf()
    all {
      state.runtime != NoRuntime,
      state.runtime != runtime,
      state' = { ...unasked(state), addedLast: runtime },
    }
  }

  // fraktor-added: negative control, a passed boundary silently goes ahead of the runtime of a setup.
  action mutantBothAccepted: bool = all {
    state.runtime != NoRuntime,
    state' = answered(state, { ...PLAIN_CALL, passesBoundary: true }, Created),
  }

  // fraktor-added: negative control, a boundary starts a second system.
  action mutantBoundaryUsedAgain: bool = all {
    state.runtime == BoundaryRuntime,
    state.starts == 1,
    state' = answered(state, PLAIN_CALL, Created),
  }

  // fraktor-added: negative control, one of several defaults is taken.
  action mutantAnyDefault: bool = all {
    state.runtime == NoRuntime,
    state.defaults == 2,
    state' = answered(state, PLAIN_CALL, Created),
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepFirstRuntimeStays: bool = any { step, mutantFirstRuntimeStays }

  // fraktor-added: walks that may take the mutant.
  action mutantStepBothAccepted: bool = any { step, mutantBothAccepted }

  // fraktor-added: walks that may take the mutant.
  action mutantStepBoundaryUsedAgain: bool = any { step, mutantBoundaryUsedAgain }

  // fraktor-added: walks that may take the mutant.
  action mutantStepAnyDefault: bool = any { step, mutantAnyDefault }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/setup/ActorSystemSetupSpec.scala:67-73
  val systemHoldsItsSetup: bool = state.answer == Created implies state.seen == state.dummy

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:138-161
  val invalidNameStartsNothing: bool = not(state.call.validName) implies state.answer != Created

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorSystem.scala:305-306
  val stoppedGuardianStartsNothing: bool = state.call.guardian == TypedStopped implies state.answer != Created

  // fraktor-added: a set holds the runtime that was added last.
  val lastRuntimeWins: bool = state.runtime == state.addedLast

  // fraktor-added: a system never has two runtimes to choose from.
  val neverTwoRuntimes: bool = state.answer == Created implies and {
    state.call.passesBoundary implies state.runtime == NoRuntime,
    state.place == OnDefaultRuntime implies state.defaults == 1 and state.runtime == NoRuntime,
  }

  // fraktor-added: a boundary belongs to one system.
  val boundaryStartsOneSystem: bool = state.runtime == BoundaryRuntime implies state.starts <= 1

  // fraktor-added: a refused system runs nowhere.
  val refusedRunsNowhere: bool = state.answer == Created iff state.place != Nowhere

  // fraktor-added: all rules together.
  val invariant: bool = and {
    systemHoldsItsSetup,
    invalidNameStartsNothing,
    stoppedGuardianStartsNothing,
    lastRuntimeWins,
    neverTwoRuntimes,
    boundaryStartsOneSystem,
    refusedRunsNowhere,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/setup/ActorSystemSetupSpec.scala:39-45
  run laterSetupReplacesTest = init
    .then(addRuntime(OwnRuntime)).then(addDummy(1)).then(addDummy(2)).then(createBy(PLAIN_CALL))
    .expect(state.answer == Created and state.seen == 2 and state.place == OnOwnRuntime and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:138-153
  run invalidNameLeavesTheRuntimeTest = init
    .then(addRuntime(BoundaryRuntime)).then(createBy({ ...PLAIN_CALL, validName: false }))
    .expect(state.answer == RefusedName and invariant)
    .then(createBy(PLAIN_CALL)).expect(state.answer == Created and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorSystem.scala:305-306
  run stoppedGuardianLeavesTheRuntimeTest = init
    .then(addRuntime(BoundaryRuntime)).then(createBy({ ...PLAIN_CALL, guardian: TypedStopped }))
    .expect(state.answer == RefusedGuardian and invariant)
    .then(createBy({ ...PLAIN_CALL, guardian: TypedAlive })).expect(state.answer == Created and invariant)

  // fraktor-added: the later runtime takes the place of the earlier one, in both orders.
  run laterRuntimeReplacesTest = init
    .then(addRuntime(BoundaryRuntime)).then(addRuntime(OwnRuntime)).then(createBy(PLAIN_CALL))
    .expect(state.place == OnOwnRuntime and invariant)
    .then(addRuntime(BoundaryRuntime)).then(createBy(PLAIN_CALL))
    .expect(state.place == OnBoundaryRuntime and invariant)

  // fraktor-added: a boundary starts one system, and another runtime starts more.
  run boundaryStartsOnceTest = init
    .then(addRuntime(BoundaryRuntime)).then(createBy(PLAIN_CALL)).then(createBy(PLAIN_CALL))
    .expect(state.answer == RefusedUsedRuntime and invariant)
    .then(addRuntime(OwnRuntime)).then(createBy(PLAIN_CALL)).then(createBy(PLAIN_CALL))
    .expect(state.answer == Created and invariant)

  // fraktor-added: a boundary that the caller passes goes with a set without a runtime only.
  run passedBoundaryTest = init
    .then(createBy({ ...PLAIN_CALL, passesBoundary: true }))
    .expect(state.place == OnPassedBoundary and invariant)
    .then(addRuntime(OwnRuntime)).then(createBy({ ...PLAIN_CALL, passesBoundary: true }))
    .expect(state.answer == RefusedTwoRuntimes and invariant)

  // fraktor-added: nothing chosen and nothing linked.
  run noRuntimeTest = init.then(createBy(PLAIN_CALL)).expect(state.answer == RefusedNoRuntime and invariant)

  // fraktor-added: the only default is taken, unless the caller chose.
  run oneDefaultTest = initOneDefault
    .then(createBy(PLAIN_CALL)).expect(state.place == OnDefaultRuntime and invariant)
    .then(addRuntime(OwnRuntime)).then(createBy(PLAIN_CALL)).expect(state.place == OnOwnRuntime and invariant)

  // fraktor-added: no default is taken where there are two.
  run twoDefaultsTest = initTwoDefaults
    .then(createBy(PLAIN_CALL)).expect(state.answer == RefusedAmbiguousDefault and invariant)
    .then(addRuntime(OwnRuntime)).then(createBy(PLAIN_CALL)).expect(state.place == OnOwnRuntime and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantFirstRuntimeStaysTest = init
    .then(addRuntime(OwnRuntime)).then(mutantFirstRuntimeStays).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantBothAcceptedTest = init.then(addRuntime(OwnRuntime)).then(mutantBothAccepted).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantBoundaryUsedAgainTest = init
    .then(addRuntime(BoundaryRuntime)).then(createBy(PLAIN_CALL)).then(mutantBoundaryUsedAgain)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantAnyDefaultTest = initTwoDefaults.then(mutantAnyDefault).expect(not(invariant))
}
