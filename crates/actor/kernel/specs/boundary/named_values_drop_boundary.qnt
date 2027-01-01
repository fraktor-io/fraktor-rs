// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a table that keeps values of the user by name and the drops of those values (#4028).
//
// The crates on top of the kernel have such tables: the implementations of a lease, the factories of
// the durable state stores, the types of the Protobuf messages, the factories of remote actors, and the
// attributes of a stream. Pekko finds these values by reflection, or keeps them in immutable
// collections, and leaves them to the garbage collector. Rust drops a value on the thread that lets go
// of it, and a `Drop` of the user may panic. Every value of this model does.
//
// - The last owner of a table drops the values one by one, also when it panics itself.
// - A name that is taken is a matter of the table. The new values replace the former ones, or the table
//   refuses them, or both stay. The caller gets the table back, whatever the drops do.
//
// Each crate replays the walks of its own tables. A system that holds a table is one more owner, and
// `kernel_setup_fields_drop_boundary.qnt` has its end.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:104-117
// impl: persistence/src/main/scala/org/apache/pekko/persistence/PersistencePlugin.scala:79-114
// impl: remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:41-73
// impl: remote/src/main/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializer.scala:184-222
// impl: stream/src/main/scala/org/apache/pekko/stream/Attributes.scala:54-56
// spec: no counterpart.
// Differences: a value may fail as it is dropped, which the garbage collector never does; a program puts the values into the tables, where Pekko loads the classes that the configuration or a peer names.
module named_values_drop_rules {
  // fraktor-added: the tables, by what they keep under a name. `Singles` and `Pairs` replace one value
  // or two, `FirstComes` refuses a name that is taken, and `AllStay` keeps every value.
  type Table = Singles | Pairs | FirstComes | AllStay

  // fraktor-added: the names of one table.
  type Name = One | Other

  // fraktor-added: a table is made and filled. Then nobody uses it, or its owner panics.
  type Phase = Unmade | Filling | Unused | Unwound

  // fraktor-added: a value of the user. The numbers follow the order in which the values come.
  type Value = { name: Name, number: int }

  // fraktor-added: what the owner of a table can see. `dropped` has the numbers of the values that are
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Attributes.scala:54-56
  // The caller gets its collection. The end of a value fails nobody.
  pure def dropsFailNobody(c: Contract): bool = c.callerPanics == 0

  // fraktor-added: a caller that panics while it owns a table gets its own panic back.
  pure def ownPanicGoesOn(c: Contract): bool =
    c.ownPanics == (if (c.phase == Unwound) 1 else 0)

  // fraktor-added: the end of a value never ends the process.
  pure def othersGoOn(c: Contract): bool = c.othersRun

  // fraktor-added: all four rules together.
  pure def contractHolds(c: Contract): bool = and {
    everyValueGoesOnce(c),
    dropsFailNobody(c),
    ownPanicGoesOn(c),
    othersGoOn(c),
  }
}

module named_values_drop_boundary {
  import named_values_drop_rules.*

  // fraktor-added: every table.
  pure val TABLES: Set[Table] = Set(Singles, Pairs, FirstComes, AllStay)

  // fraktor-added: every name.
  pure val NAMES: Set[Name] = Set(One, Other)

  // fraktor-added: every end of a table.
  pure val ENDS: Set[Phase] = Set(Unused, Unwound)

  // fraktor-added: how many values one walk brings at most. Three pairs fill both names and replace one.
  pure val MAX_ADDED: int = 6

  // fraktor-added: one table, and what it has shown.
  type State = {
    phase: Phase,
    table: Table,
    held: Set[Value],
    added: int,
    dropped: Set[int],
    callerPanics: int,
    ownPanics: int,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: nobody has made a table yet.
  pure val initial: State = {
    phase: Unmade,
    table: Singles,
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:41-73
  // How many values come with one name. A Protobuf type has a function that writes and one that reads.
  pure def widthOf(table: Table): int = if (table == Pairs) 2 else 1

  // fraktor-added: the values that come next, under `name`.
  pure def nextOf(s: State, name: Name): Set[Value] =
    Set(1, 2).filter(n => n <= widthOf(s.table)).map(n => { name: name, number: s.added + n })

  // fraktor-added: the values that `name` has now.
  pure def under(s: State, name: Name): Set[Value] = s.held.filter(v => v.name == name)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Attributes.scala:54-56
  // The values that go as soon as `name` gets new ones. The list of the attributes keeps the former one.
  pure def droppedBy(s: State, name: Name): Set[Value] = match s.table {
    | Singles => under(s, name)
    | Pairs => under(s, name)
    | FirstComes => if (under(s, name) == Set()) Set() else nextOf(s, name)
    | AllStay => Set()
  }

  // fraktor-added: the table behind new values under `name`.
  pure def filled(s: State, name: Name): State = {
    val gone = droppedBy(s, name)
    {
      ...s,
      held: s.held.union(nextOf(s, name)).exclude(gone),
      added: s.added + widthOf(s.table),
      dropped: s.dropped.union(numbersOf(gone)),
    }
  }

  // fraktor-added: the table comes to `end`, and drops every value.
  pure def ended(s: State, end: Phase): State = {
    ...s,
    phase: end,
    held: Set(),
    dropped: s.dropped.union(numbersOf(s.held)),
    ownPanics: s.ownPanics + (if (end == Unwound) 1 else 0),
  }

  // fraktor-added: whether two values are there and none has gone. A negative control breaks their end.
  pure def hasFirstTwo(s: State): bool =
    s.phase == Filling and s.dropped == Set() and s.held.size() == 2

  // fraktor-added: nobody has made a table yet.
  action init: bool = state' = initial

  // fraktor-added: the caller makes an empty table.
  action makeOf(table: Table): bool = all {
    state.phase == Unmade,
    state' = { ...state, phase: Filling, table: table },
  }

  // fraktor-added: the caller makes any table.
  action make: bool = {
    nondet table = TABLES.oneOf()
    makeOf(table)
  }

  // fraktor-added: the caller makes a table that replaces one value.
  action makeSingles: bool = makeOf(Singles)

  // fraktor-added: the caller makes a table that replaces two values.
  action makePairs: bool = makeOf(Pairs)

  // fraktor-added: the caller makes a table that refuses a name that is taken.
  action makeFirstComes: bool = makeOf(FirstComes)

  // fraktor-added: the caller makes a table that keeps every value.
  action makeAllStay: bool = makeOf(AllStay)

  // fraktor-added: the caller gives new values to `name`.
  action giveUnder(name: Name): bool = all {
    state.phase == Filling,
    state.added + widthOf(state.table) <= MAX_ADDED,
    state' = filled(state, name),
  }

  // fraktor-added: the caller gives new values to any name.
  action give: bool = {
    nondet name = NAMES.oneOf()
    giveUnder(name)
  }

  // fraktor-added: the table comes to `end`.
  action endAt(end: Phase): bool = all {
    state.phase == Filling,
    state' = ended(state, end),
  }

  // fraktor-added: the table comes to any end.
  action finish: bool = {
    nondet end = ENDS.oneOf()
    endAt(end)
  }

  // fraktor-added: stutters once the table is gone.
  action rest: bool = all {
    ENDS.contains(state.phase),
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { make, give, finish, rest }

  // fraktor-added: walks of a table that replaces one value. A walk ends with its table.
  action stepOfSingles: bool = any { makeSingles, give, finish }

  // fraktor-added: walks of a table that replaces two values.
  action stepOfPairs: bool = any { makePairs, give, finish }

  // fraktor-added: walks of a table that refuses a name that is taken.
  action stepOfFirstComes: bool = any { makeFirstComes, give, finish }

  // fraktor-added: walks of a table that keeps every value.
  action stepOfAllStay: bool = any { makeAllStay, give, finish }

  // fraktor-added: negative control, the second panic of one table ends the process (#4028).
  action mutantSecondPanicAborts: bool = {
    nondet end = ENDS.oneOf()
    all {
      hasFirstTwo(state),
      state' = { ...ended(state, end), othersRun: false },
    }
  }

  // fraktor-added: negative control, the value behind the first panic is never dropped.
  action mutantPanicLeavesRest: bool = {
    nondet end = ENDS.oneOf()
    all {
      hasFirstTwo(state),
      state' = { ...ended(state, end), dropped: Set(1) },
    }
  }

  // fraktor-added: negative control, the caller gets the panic of a drop in place of its own.
  action mutantDropHidesOwnPanic: bool = all {
    hasFirstTwo(state),
    state' = { ...ended(state, Unwound), callerPanics: 1, ownPanics: 0 },
  }

  // fraktor-added: negative control, a value that goes because its name is taken fails the caller
  // (#4028).
  action mutantTakenNameFailsCaller: bool = {
    nondet name = NAMES.oneOf()
    all {
      state.phase == Filling,
      droppedBy(state, name) != Set(),
      state' = { ...filled(state, name), callerPanics: 1 },
    }
  }

  // fraktor-added: negative control, both values of a name go at once, and the second panic ends the
  // process (#4028).
  action mutantReplacedPairAborts: bool = {
    nondet name = NAMES.oneOf()
    all {
      state.phase == Filling,
      droppedBy(state, name).size() == 2,
      state' = { ...filled(state, name), othersRun: false },
    }
  }

  // fraktor-added: every negative control. A walk leaves the contract at the first one that it takes.
  action mutantAnyRule: bool = any {
    mutantSecondPanicAborts,
    mutantPanicLeavesRest,
    mutantDropHidesOwnPanic,
    mutantTakenNameFailsCaller,
    mutantReplacedPairAborts,
  }

  // fraktor-added: walks of a table that replaces one value, which may break a rule.
  action mutantStepOfSingles: bool = any { makeSingles, give, mutantAnyRule }

  // fraktor-added: walks of a table that replaces two values, which may break a rule.
  action mutantStepOfPairs: bool = any { makePairs, give, mutantAnyRule }

  // fraktor-added: walks of a table that refuses a name that is taken, which may break a rule.
  action mutantStepOfFirstComes: bool = any { makeFirstComes, give, mutantAnyRule }

  // fraktor-added: walks of a table that keeps every value, which may break a rule.
  action mutantStepOfAllStay: bool = any { makeAllStay, give, mutantAnyRule }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    ENDS.contains(state.phase) implies state.held == Set(),
    state.table != AllStay implies NAMES.forall(name => under(state, name).size() <= widthOf(state.table)),
  }

  // fraktor-added: nobody uses the table, and both values go.
  run unusedTableDropsBothValuesTest = init
    .then(makeOf(Singles))
    .then(giveUnder(One))
    .then(giveUnder(Other))
    .expect(state.held.size() == 2 and state.dropped == Set() and invariant)
    .then(endAt(Unused))
    .expect(state.held == Set() and state.dropped == Set(1, 2) and state.othersRun and invariant)

  // fraktor-added: the caller gets its own panic, and both values go.
  run ownPanicComesThroughTest = init
    .then(makeOf(Pairs))
    .then(giveUnder(One))
    .then(endAt(Unwound))
    .expect(state.dropped == Set(1, 2) and state.ownPanics == 1 and state.callerPanics == 0 and invariant)

  // fraktor-added: the later value takes the place of the former one.
  run laterValueReplacesTest = init
    .then(makeOf(Singles))
    .then(giveUnder(One))
    .then(giveUnder(Other))
    .then(giveUnder(One))
    .expect(state.dropped == Set(1) and numbersOf(state.held) == Set(2, 3) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:41-73
  // The later type takes the place of both functions of the former one.
  run laterPairReplacesTest = init
    .then(makeOf(Pairs))
    .then(giveUnder(One))
    .then(giveUnder(One))
    .expect(state.dropped == Set(1, 2) and numbersOf(state.held) == Set(3, 4) and invariant)

  // fraktor-added: the first value stays, and the table refuses the later one.
  run takenNameIsRefusedTest = init
    .then(makeOf(FirstComes))
    .then(giveUnder(One))
    .then(giveUnder(One))
    .expect(state.dropped == Set(2) and numbersOf(state.held) == Set(1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Attributes.scala:54-56
  // The list has both attributes until its end.
  run everyValueStaysTest = init
    .then(makeOf(AllStay))
    .then(giveUnder(Other))
    .then(giveUnder(Other))
    .expect(state.dropped == Set() and numbersOf(state.held) == Set(1, 2) and invariant)
    .then(endAt(Unused))
    .expect(state.dropped == Set(1, 2) and invariant)

  // fraktor-added: negative control breaks `othersGoOn`.
  run mutantSecondPanicAbortsTest = init
    .then(makeOf(AllStay))
    .then(giveUnder(One))
    .then(giveUnder(One))
    .then(mutantSecondPanicAborts)
    .expect(not(othersGoOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyValueGoesOnce`.
  run mutantPanicLeavesRestTest = init
    .then(makeOf(Pairs))
    .then(giveUnder(One))
    .then(mutantPanicLeavesRest)
    .expect(not(everyValueGoesOnce(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `ownPanicGoesOn`.
  run mutantDropHidesOwnPanicTest = init
    .then(makeOf(Pairs))
    .then(giveUnder(One))
    .then(mutantDropHidesOwnPanic)
    .expect(not(ownPanicGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `dropsFailNobody`.
  run mutantTakenNameFailsCallerTest = init
    .then(makeOf(FirstComes))
    .then(giveUnder(One))
    .then(giveUnder(Other))
    .then(mutantTakenNameFailsCaller)
    .expect(not(dropsFailNobody(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `othersGoOn` while the table is filled.
  run mutantReplacedPairAbortsTest = init
    .then(makeOf(Pairs))
    .then(giveUnder(One))
    .then(giveUnder(Other))
    .then(mutantReplacedPairAborts)
    .expect(not(othersGoOn(view(state))) and not(invariant))
}
