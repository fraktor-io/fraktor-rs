// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between one setup of the kernel and the drops of the values of the user inside it (#4028).
//
// Pekko keeps such values in the fields of an immutable setup and leaves them to the garbage
// collector. Rust drops a value on the thread that lets go of it, and a `Drop` of the user may panic.
// Every value of this model does. A setup that dropped its values in one go would end the process with
// the second panic.
//
// - A setup drops its values one by one, whoever is its last owner: the caller that never uses it, a
//   caller that panics itself, or a system that is gone.
// - A builder method may drop values: the one that a new value replaces, the factory of a provider that
//   is no longer selected, both values of a dispatcher that gets another executor, every logger of a
//   list that another one replaces, the named factory that a later setup overrides, and an interceptor
//   that no dispatcher takes. The caller gets the setup, whatever those drops do.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:160-177
// impl: actor/src/main/scala/org/apache/pekko/serialization/SerializationSetup.scala:45-46
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:131-213
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:435
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:53-75
// spec: actor-tests/src/test/scala/org/apache/pekko/serialization/SerializationSetupSpec.scala:98-121
// Differences: a value may fail as it is dropped, which the garbage collector never does; the table of the dispatchers, the names of the routers and the list of the loggers take their values from a builder, where Pekko reads class names from the configuration.
module kernel_setup_fields_drop_rules {
  // fraktor-added: the setups of the kernel that hold several values of the user.
  type Kind = Bootstrap | Prerequisites | Serialization | DispatcherTable | RouterNames | Loggers

  // fraktor-added: where a setup keeps a value of the user.
  type Place =
    | Context | Provider
    | Signals | Locks
    | FirstCreate | LaterCreate | NamedSerializer
    | PoolExecutor | PoolInterceptor | CallerInterceptor
    | OneRouter | OtherRouter
    | FirstLogger | SecondLogger

  // fraktor-added: a setup is made and built, starts a system, and has one of three ends.
  type Phase = Unmade | Building | Running | Unused | Unwound | SystemGone

  // fraktor-added: a value of the user. The numbers follow the order in which the values come.
  type Value = { place: Place, number: int }

  // fraktor-added: what the owner of a setup can see. `dropped` has the numbers of the values that are
  // gone. `callerPanics` counts the drops that failed the caller, and `ownPanics` the panics of the
  // caller itself that came through.
  type Contract = {
    phase: Phase,
    held: Set[Value],
    added: int,
    dropped: Set[int],
    callerPanics: int,
    ownPanics: int,
    othersRun: bool,
  }

  // fraktor-added: the numbers of `values`.
  pure def numbersOf(values: Set[Value]): Set[int] = values.map(v => v.number)

  // fraktor-added: each value that came is held or was dropped, and never both.
  pure def everyValueGoesOnce(c: Contract): bool = {
    val known = numbersOf(c.held).union(c.dropped)
    and {
      numbersOf(c.held).intersect(c.dropped) == Set(),
      known.forall(n => 1 <= n and n <= c.added),
      known.size() == c.added,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:160-165
  // A field has one value.
  pure def onePerPlace(c: Contract): bool = c.held.map(v => v.place).size() == c.held.size()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:173-177
  // A builder method returns the new setup. The end of a value fails nobody.
  pure def dropsFailNobody(c: Contract): bool = c.callerPanics == 0

  // fraktor-added: a caller that panics while it owns a setup gets its own panic back.
  pure def ownPanicGoesOn(c: Contract): bool =
    c.ownPanics == (if (c.phase == Unwound) 1 else 0)

  // fraktor-added: the end of a value never ends the process.
  pure def othersGoOn(c: Contract): bool = c.othersRun

  // fraktor-added: all five rules together.
  pure def contractHolds(c: Contract): bool = and {
    everyValueGoesOnce(c),
    onePerPlace(c),
    dropsFailNobody(c),
    ownPanicGoesOn(c),
    othersGoOn(c),
  }
}

module kernel_setup_fields_drop_boundary {
  import kernel_setup_fields_drop_rules.*

  // fraktor-added: every kind of a setup.
  pure val KINDS: Set[Kind] = Set(Bootstrap, Prerequisites, Serialization, DispatcherTable, RouterNames, Loggers)

  // fraktor-added: every end of a setup.
  pure val ENDS: Set[Phase] = Set(Unused, Unwound, SystemGone)

  // fraktor-added: how many values one walk brings at most. It fills a setup and replaces a value.
  pure val MAX_ADDED: int = 5

  // fraktor-added: the calls of the builder methods.
  pure val CALLS: Set[Call] = Set(
    GiveContext, GiveProvider, SelectOtherProvider,
    GiveLocks,
    NameSerializer, MergeLater,
    RegisterExecutor, InterceptPool, InterceptCaller, InterceptUnknown,
    NameOneRouter, NameOtherRouter,
    ListLoggers
  )

  // fraktor-added: a call of a builder method, with each way in which it treats a value.
  type Call =
    | GiveContext | GiveProvider | SelectOtherProvider
    | GiveLocks
    | NameSerializer | MergeLater
    | RegisterExecutor | InterceptPool | InterceptCaller | InterceptUnknown
    | NameOneRouter | NameOtherRouter
    | ListLoggers

  // fraktor-added: one setup, and what it has shown. `startable` is false for a table that names a
  // dispatcher that it does not have, because no system starts with it.
  type State = {
    phase: Phase,
    kind: Kind,
    startable: bool,
    held: Set[Value],
    added: int,
    dropped: Set[int],
    callerPanics: int,
    ownPanics: int,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: nobody has made a setup yet.
  pure val initial: State = {
    phase: Unmade,
    kind: Bootstrap,
    startable: true,
    held: Set(),
    added: 0,
    dropped: Set(),
    callerPanics: 0,
    ownPanics: 0,
    othersRun: true,
  }

  // fraktor-added: the state shows every field of the contract as it is.
  pure def view(s: State): Contract = {
    phase: s.phase,
    held: s.held,
    added: s.added,
    dropped: s.dropped,
    callerPanics: s.callerPanics,
    ownPanics: s.ownPanics,
    othersRun: s.othersRun,
  }

  // fraktor-added: the kind of the setup that has the builder method of `call`.
  pure def ownerOf(call: Call): Kind = match call {
    | GiveContext => Bootstrap
    | GiveProvider => Bootstrap
    | SelectOtherProvider => Bootstrap
    | GiveLocks => Prerequisites
    | NameSerializer => Serialization
    | MergeLater => Serialization
    | RegisterExecutor => DispatcherTable
    | InterceptPool => DispatcherTable
    | InterceptCaller => DispatcherTable
    | InterceptUnknown => DispatcherTable
    | NameOneRouter => RouterNames
    | NameOtherRouter => RouterNames
    | ListLoggers => Loggers
  }

  // fraktor-added: the values that `call` brings, numbered from 1.
  pure def broughtBy(call: Call): Set[Value] = match call {
    | GiveContext => Set({ place: Context, number: 1 })
    | GiveProvider => Set({ place: Provider, number: 1 })
    | SelectOtherProvider => Set()
    | GiveLocks => Set({ place: Locks, number: 1 })
    | NameSerializer => Set({ place: NamedSerializer, number: 1 })
    | MergeLater => Set({ place: LaterCreate, number: 1 }, { place: NamedSerializer, number: 2 })
    | RegisterExecutor => Set({ place: PoolExecutor, number: 1 })
    | InterceptPool => Set({ place: PoolInterceptor, number: 1 })
    | InterceptCaller => Set({ place: CallerInterceptor, number: 1 })
    | InterceptUnknown => Set()
    | NameOneRouter => Set({ place: OneRouter, number: 1 })
    | NameOtherRouter => Set({ place: OtherRouter, number: 1 })
    | ListLoggers => Set({ place: FirstLogger, number: 1 }, { place: SecondLogger, number: 2 })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:173-177
  // The places whose values go. Another selection takes the factory of the provider away, and another
  // executor takes the interceptor of the former one along. A list of loggers replaces the whole former one.
  pure def clearedBy(call: Call): Set[Place] = match call {
    | GiveContext => Set(Context)
    | GiveProvider => Set(Provider)
    | SelectOtherProvider => Set(Provider)
    | GiveLocks => Set(Locks)
    | NameSerializer => Set(NamedSerializer)
    | MergeLater => Set(NamedSerializer)
    | RegisterExecutor => Set(PoolExecutor, PoolInterceptor)
    | InterceptPool => Set(PoolInterceptor)
    | InterceptCaller => Set(CallerInterceptor)
    | InterceptUnknown => Set()
    | NameOneRouter => Set(OneRouter)
    | NameOtherRouter => Set(OtherRouter)
    | ListLoggers => Set(FirstLogger, SecondLogger)
  }

  // fraktor-added: whether the setup holds a value in `place`.
  pure def has(s: State, place: Place): bool = s.held.exists(v => v.place == place)

  // fraktor-added: the values that go as soon as `call` comes.
  pure def replacedBy(s: State, call: Call): Set[Value] =
    s.held.filter(v => clearedBy(call).contains(v.place))

  // fraktor-added: only a pool takes an interceptor of its own, only a selected factory can lose its
  // place, and one walk combines two setups at most.
  pure def canCall(s: State, call: Call): bool = and {
    s.phase == Building,
    s.kind == ownerOf(call),
    s.added < MAX_ADDED,
    call == InterceptPool implies has(s, PoolExecutor),
    call == SelectOtherProvider implies has(s, Provider),
    call == MergeLater implies not(has(s, LaterCreate)),
  }

  // fraktor-added: the `values`, numbered behind the first `added` ones.
  pure def numbered(values: Set[Value], added: int): Set[Value] =
    values.map(v => { ...v, number: added + v.number })

  // fraktor-added: the setup behind `call`. An interceptor of an unknown dispatcher goes at once.
  pure def called(s: State, call: Call): State = {
    val replaced = replacedBy(s, call)
    val refused = if (call == InterceptUnknown) Set(s.added + 1) else Set()
    {
      ...s,
      held: s.held.exclude(replaced).union(numbered(broughtBy(call), s.added)),
      added: s.added + broughtBy(call).size() + refused.size(),
      dropped: s.dropped.union(numbersOf(replaced)).union(refused),
      startable: s.startable and call != InterceptUnknown,
    }
  }

  // fraktor-added: how many values go as soon as `call` comes.
  pure def dropsOf(s: State, call: Call): int = called(s, call).dropped.size() - s.dropped.size()

  // fraktor-added: the calls that can come now, and that let go of one of `counts` values.
  pure def callsThatDrop(s: State, counts: Set[int]): Set[Call] =
    CALLS.filter(call => canCall(s, call) and counts.contains(dropsOf(s, call)))

  // fraktor-added: the setup comes to `end`, and drops every value.
  pure def ended(s: State, end: Phase): State = {
    ...s,
    phase: end,
    held: Set(),
    dropped: s.dropped.union(numbersOf(s.held)),
    ownPanics: s.ownPanics + (if (end == Unwound) 1 else 0),
  }

  // fraktor-added: only the end of a system comes behind its start.
  pure def canEnd(s: State, end: Phase): bool =
    if (end == SystemGone) s.phase == Running else s.phase == Building

  // fraktor-added: nobody has made a setup yet.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/SerializationSetup.scala:45-46
  // The prerequisites and the setup of the serialization come with a first value.
  action makeOf(kind: Kind): bool = {
    val first =
      if (kind == Prerequisites) Set({ place: Signals, number: 1 })
      else if (kind == Serialization) Set({ place: FirstCreate, number: 1 })
      else Set()
    all {
      state.phase == Unmade,
      state' = { ...state, phase: Building, kind: kind, held: first, added: first.size() },
    }
  }

  // fraktor-added: the caller makes a setup of any kind.
  action make: bool = {
    nondet kind = KINDS.oneOf()
    makeOf(kind)
  }

  // fraktor-added: the caller calls one builder method.
  action callOf(call: Call): bool = all {
    canCall(state, call),
    state' = called(state, call),
  }

  // fraktor-added: a builder method that drops nothing.
  action build: bool = {
    nondet call = callsThatDrop(state, Set(0)).oneOf()
    callOf(call)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:173-177
  // A builder method that lets go of a value.
  action replace: bool = {
    nondet call = callsThatDrop(state, Set(1, 2)).oneOf()
    callOf(call)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:53-75
  // The system holds the values of the setup it was created with. The names of the routers are no setup.
  action start: bool = all {
    state.phase == Building,
    state.kind != RouterNames,
    state.startable,
    state' = { ...state, phase: Running },
  }

  // fraktor-added: the setup comes to `end`.
  action endAt(end: Phase): bool = all {
    canEnd(state, end),
    state' = ended(state, end),
  }

  // fraktor-added: the setup comes to any end that can follow.
  action finish: bool = {
    nondet end = ENDS.oneOf()
    endAt(end)
  }

  // fraktor-added: stutters once the setup is gone.
  action rest: bool = all {
    ENDS.contains(state.phase),
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { make, build, replace, start, finish, rest }

  // fraktor-added: the caller makes a table of dispatchers.
  action makeTable: bool = makeOf(DispatcherTable)

  // fraktor-added: walks of a table of dispatchers, which has the most builder methods. They call every one.
  action stepOfTable: bool = any { makeTable, build, replace, start, finish, rest }

  // fraktor-added: a walk fills a setup with two values at most.
  action fill: bool = all {
    state.added < 2,
    build,
  }

  // fraktor-added: a system starts with two values.
  action startWithTwo: bool = all {
    state.held.size() == 2,
    start,
  }

  // fraktor-added: negative control, the second panic of one setup ends the process (#4028).
  action mutantSecondPanicAborts: bool = {
    nondet end = ENDS.oneOf()
    all {
      state.held.size() == 2,
      canEnd(state, end),
      state' = { ...ended(state, end), othersRun: false },
    }
  }

  // fraktor-added: negative control, the value behind the first panic is never dropped.
  action mutantPanicLeavesRest: bool = {
    nondet end = ENDS.oneOf()
    all {
      state.held.size() == 2,
      canEnd(state, end),
      state' = { ...ended(state, end), dropped: Set(1) },
    }
  }

  // fraktor-added: negative control, a value that a builder method lets go of fails the caller, who
  // loses the new setup (#4028).
  action mutantReplacedPanicEscapes: bool = {
    nondet call = callsThatDrop(state, Set(1)).oneOf()
    state' = { ...ended(called(state, call), Unused), callerPanics: 1 }
  }

  // fraktor-added: negative control, a builder method drops both values that it lets go of in one go, and
  // the second panic ends the process (#4028).
  action mutantReplacedPairAborts: bool = {
    nondet call = callsThatDrop(state, Set(2)).oneOf()
    state' = { ...called(state, call), othersRun: false }
  }

  // fraktor-added: negative control, the caller gets the panic of a drop in place of its own.
  action mutantDropHidesOwnPanic: bool = all {
    state.held.size() == 2,
    canEnd(state, Unwound),
    state' = { ...ended(state, Unwound), callerPanics: 1, ownPanics: 0 },
  }

  // fraktor-added: walks of two values that may take `mutantSecondPanicAborts`.
  action mutantStepSecondPanicAborts: bool = any { make, fill, startWithTwo, mutantSecondPanicAborts, rest }

  // fraktor-added: walks of two values that may take `mutantPanicLeavesRest`.
  action mutantStepPanicLeavesRest: bool = any { make, fill, startWithTwo, mutantPanicLeavesRest, rest }

  // fraktor-added: walks of two values that may take `mutantReplacedPanicEscapes`.
  action mutantStepReplacedPanicEscapes: bool = any { make, fill, mutantReplacedPanicEscapes, rest }

  // fraktor-added: walks of two values that may take `mutantReplacedPairAborts`.
  action mutantStepReplacedPairAborts: bool = any { make, fill, mutantReplacedPairAborts }

  // fraktor-added: walks of two values that may take `mutantDropHidesOwnPanic`.
  action mutantStepDropHidesOwnPanic: bool = any { make, fill, mutantDropHidesOwnPanic, rest }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    ENDS.contains(state.phase) implies state.held == Set(),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:53-75
  // The system holds the context and the provider until it is gone.
  run systemDropsBothValuesTest = init
    .then(makeOf(Bootstrap))
    .then(callOf(GiveContext))
    .then(callOf(GiveProvider))
    .then(start)
    .expect(state.held.size() == 2 and state.dropped == Set() and invariant)
    .then(endAt(SystemGone))
    .expect(state.held == Set() and state.dropped == Set(1, 2) and state.othersRun and invariant)

  // fraktor-added: nobody uses the setup, and both values go.
  run unusedSetupDropsBothValuesTest = init
    .then(makeOf(Prerequisites))
    .then(callOf(GiveLocks))
    .then(endAt(Unused))
    .expect(state.dropped == Set(1, 2) and state.othersRun and invariant)

  // fraktor-added: the caller gets its own panic, and both values go.
  run ownPanicComesThroughTest = init
    .then(makeOf(Serialization))
    .then(callOf(NameSerializer))
    .then(endAt(Unwound))
    .expect(state.dropped == Set(1, 2) and state.ownPanics == 1 and state.callerPanics == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:173-174
  // The former context goes at once, and the provider stays.
  run laterContextReplacesTest = init
    .then(makeOf(Bootstrap))
    .then(callOf(GiveContext))
    .then(callOf(GiveProvider))
    .then(callOf(GiveContext))
    .expect(state.dropped == Set(1) and state.held.size() == 2 and state.callerPanics == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:176-177
  // The factory goes with the selection that it belongs to.
  run otherSelectionDropsFactoryTest = init
    .then(makeOf(Bootstrap))
    .then(callOf(GiveProvider))
    .then(callOf(SelectOtherProvider))
    .expect(state.dropped == Set(1) and state.held == Set() and invariant)

  // fraktor-added: both functions stay, and the later named factory overrides the former one.
  run laterSetupOverridesNameTest = init
    .then(makeOf(Serialization))
    .then(callOf(NameSerializer))
    .then(callOf(MergeLater))
    .expect(state.dropped == Set(2) and numbersOf(state.held) == Set(1, 3, 4) and invariant)

  // fraktor-added: another executor takes the former one and its interceptor away.
  run laterExecutorReplacesPairTest = init
    .then(makeOf(DispatcherTable))
    .then(callOf(RegisterExecutor))
    .then(callOf(InterceptPool))
    .then(callOf(RegisterExecutor))
    .expect(state.dropped == Set(1, 2) and numbersOf(state.held) == Set(3) and invariant)

  // fraktor-added: an interceptor that no dispatcher takes goes at once, and no system starts.
  run unknownDispatcherDropsInterceptorTest = init
    .then(makeOf(DispatcherTable))
    .then(callOf(InterceptCaller))
    .then(callOf(InterceptUnknown))
    .expect(state.dropped == Set(2) and not(state.startable) and invariant)
    .then(start)
    .fail()

  // fraktor-added: each name has a factory of its own.
  run laterRouterReplacesNameTest = init
    .then(makeOf(RouterNames))
    .then(callOf(NameOneRouter))
    .then(callOf(NameOtherRouter))
    .then(callOf(NameOneRouter))
    .expect(state.dropped == Set(1) and numbersOf(state.held) == Set(2, 3) and invariant)

  // fraktor-added: another list takes both loggers of the former one away.
  run laterListReplacesLoggersTest = init
    .then(makeOf(Loggers))
    .then(callOf(ListLoggers))
    .then(callOf(ListLoggers))
    .expect(state.dropped == Set(1, 2) and numbersOf(state.held) == Set(3, 4) and invariant)
    .then(start)
    .then(endAt(SystemGone))
    .expect(state.dropped == Set(1, 2, 3, 4) and state.othersRun and invariant)

  // fraktor-added: negative control breaks `othersGoOn`.
  run mutantSecondPanicAbortsTest = init
    .then(makeOf(Prerequisites))
    .then(callOf(GiveLocks))
    .then(mutantSecondPanicAborts)
    .expect(not(othersGoOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyValueGoesOnce`.
  run mutantPanicLeavesRestTest = init
    .then(makeOf(Prerequisites))
    .then(callOf(GiveLocks))
    .then(mutantPanicLeavesRest)
    .expect(not(everyValueGoesOnce(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `dropsFailNobody`.
  run mutantReplacedPanicEscapesTest = init
    .then(makeOf(Prerequisites))
    .then(callOf(GiveLocks))
    .then(mutantReplacedPanicEscapes)
    .expect(not(dropsFailNobody(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `othersGoOn` in a builder method.
  run mutantReplacedPairAbortsTest = init
    .then(makeOf(DispatcherTable))
    .then(callOf(RegisterExecutor))
    .then(callOf(InterceptPool))
    .then(mutantReplacedPairAborts)
    .expect(not(othersGoOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `ownPanicGoesOn`.
  run mutantDropHidesOwnPanicTest = init
    .then(makeOf(Serialization))
    .then(callOf(NameSerializer))
    .then(mutantDropHidesOwnPanic)
    .expect(not(ownPanicGoesOn(view(state))) and not(invariant))
}
