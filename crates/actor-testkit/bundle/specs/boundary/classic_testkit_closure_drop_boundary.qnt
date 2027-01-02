// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a call of the Classic test kit and the function that the test gives to it (#4178).
//
// A call of Pekko's `TestKit` fails with an `AssertionError`, goes on with what the function throws,
// or returns. In each case it forgets the function, and the garbage collector takes it with the
// values that it has captured.
//
// Here the call owns the function and drops it as it ends. The `Drop` of a captured value may panic.
// Two panics at once end the process, so a call that fails must keep the panic of that drop inside.
// A call that returns keeps it inside as well, because the collector fails nobody either.
//
// A step makes one call on a real test kit. A block that runs owns its values itself and drops them
// in its own body, so the calls that take a block are here only with the failure before it runs.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:297-315, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:329-358, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:414-437, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:485-491, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:515-526, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:535-546, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:786-815, testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:126-138
// spec: testkit/src/test/scala/org/apache/pekko/testkit/TestTimeSpec.scala:25-50
// Differences: a value may panic as it is dropped, which the garbage collector never does.
module classic_testkit_closure_drop_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:297-815
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:126-138
  // The call that gets the function. `Eventually` is the one of ScalaTest.
  type Call =
    | Within
    | AwaitAssert
    | Eventually
    | AwaitCond
    | ExpectMsgPf
    | FishForMessage
    | FishForSpecificMessage
    | ReceiveWhile
    | Intercept

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:297-358
  // How the call ends: it gives up at its deadline or before it runs the function, the function itself
  // panics, or the function gives the call what it waits for.
  type Ending = GivesUp | Panics | Holds

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:297-358
  // What the test hears: the assertion of the kit, the panic of the function, a value, or the panic of
  // the drop.
  type Told = Nothing | KitFailure | FunctionPanic | Value | DropPanic

  // fraktor-added: what a call shows outside. `isOver` holds once it has ended. `dropped` counts the
  // drops of the value that the function owns, and `goesOn` tells whether the test can go on.
  type Contract = {
    call: Call,
    ending: Ending,
    dropPanics: bool,
    isOver: bool,
    told: Told,
    dropped: int,
    goesOn: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:308
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:346
  // `awaitAssert` throws the last failure of the assertion, and the other calls one of their own.
  pure def outcomeOf(call: Call, ending: Ending): Told = match ending {
    | GivesUp => if (Set(AwaitAssert, Eventually).contains(call)) FunctionPanic else KitFailure
    | Panics => FunctionPanic
    | Holds => Value
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:297-358
  // The test hears how the call ended, whatever the drop of the function does.
  pure def testHearsOfTheEnding(c: Contract): bool =
    c.told == (if (c.isOver) outcomeOf(c.call, c.ending) else Nothing)

  // fraktor-added: the call owns the function, so the function goes once, with the end of the call.
  pure def functionGoesOnce(c: Contract): bool = c.dropped == (if (c.isOver) 1 else 0)

  // fraktor-added: a failed call fails its own test alone.
  pure def otherTestsRun(c: Contract): bool = c.isOver implies c.goesOn

  // fraktor-added: all three rules together.
  pure def contractHolds(c: Contract): bool = and {
    testHearsOfTheEnding(c),
    functionGoesOnce(c),
    otherTestsRun(c),
  }
}

module classic_testkit_closure_drop_boundary {
  import classic_testkit_closure_drop_rules.*

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:297-546
  // The calls that fail by themselves. `receiveWhile` returns at its deadline.
  pure val GIVING_UP: Set[Call] = Set(
    Within,
    AwaitAssert,
    Eventually,
    AwaitCond,
    ExpectMsgPf,
    FishForMessage,
    FishForSpecificMessage,
    Intercept
  )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:297-815
  // The calls that keep the function for the next message or attempt, and let its panic through.
  pure val PASSING_ON: Set[Call] = Set(AwaitCond, FishForMessage, FishForSpecificMessage, ReceiveWhile)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:297-815
  // The calls that still own the function as they return.
  pure val RETURNING: Set[Call] =
    Set(AwaitAssert, Eventually, AwaitCond, FishForMessage, FishForSpecificMessage, ReceiveWhile)

  // fraktor-added: one call and what it has shown.
  type State = {
    call: Call,
    ending: Ending,
    dropPanics: bool,
    isOver: bool,
    told: Told,
    dropped: int,
    goesOn: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no call has been made.
  pure val initial: State = {
    call: Within,
    ending: GivesUp,
    dropPanics: false,
    isOver: false,
    told: Nothing,
    dropped: 0,
    goesOn: false,
  }

  // fraktor-added: the state shows every field of the contract as it is.
  pure def view(s: State): Contract = s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:297-815
  // The call ends and lets go of the function. What the drop does changes nothing about it.
  pure def ended(call: Call, ending: Ending, dropPanics: bool): State = {
    call: call,
    ending: ending,
    dropPanics: dropPanics,
    isOver: true,
    told: outcomeOf(call, ending),
    dropped: 1,
    goesOn: true,
  }

  // fraktor-added: no call has been made.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:308
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:346
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:418
  // The time is up, or the call cannot run the function at all.
  action giveUp(call: Call, dropPanics: bool): bool = state' = ended(call, GivesUp, dropPanics)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:306-312
  // The function throws, and the call does not catch it.
  action passOn(call: Call, dropPanics: bool): bool = state' = ended(call, Panics, dropPanics)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:350
  // The call returns what it waited for.
  action hold(call: Call, dropPanics: bool): bool = state' = ended(call, Holds, dropPanics)

  // fraktor-added: next-state relation of the model. Every call ends in each way that it can.
  action step: bool = any {
    nondet call = GIVING_UP.oneOf()
    nondet dropPanics = Bool.oneOf()
    giveUp(call, dropPanics),
    nondet call = PASSING_ON.oneOf()
    nondet dropPanics = Bool.oneOf()
    passOn(call, dropPanics),
    stepHold,
  }

  // fraktor-added: walks of the calls that return, which need no catcher to show an unguarded drop.
  action stepHold: bool = {
    nondet call = RETURNING.oneOf()
    nondet dropPanics = Bool.oneOf()
    hold(call, dropPanics)
  }

  // fraktor-added: negative control, the defect of #4178. The drop of the function panics while the
  // failure of the call unwinds, which ends the process. Nobody hears of anything.
  action mutantPanicsMeet: bool = {
    nondet call = GIVING_UP.oneOf()
    state' = { ...ended(call, GivesUp, true), told: Nothing, goesOn: false }
  }

  // fraktor-added: negative control, the panic of the drop takes the place of the failure.
  action mutantDropHidesFailure: bool = {
    nondet call = GIVING_UP.oneOf()
    state' = { ...ended(call, GivesUp, true), told: DropPanic }
  }

  // fraktor-added: negative control, a call that returns fails with the panic of the drop.
  action mutantDropFailsReturn: bool = {
    nondet call = RETURNING.oneOf()
    state' = { ...ended(call, Holds, true), told: DropPanic }
  }

  // fraktor-added: negative control, the call leaks the function so that its drop cannot panic.
  action mutantFunctionStays: bool = {
    nondet call = GIVING_UP.oneOf()
    nondet dropPanics = Bool.oneOf()
    state' = { ...ended(call, GivesUp, dropPanics), dropped: 0 }
  }

  // fraktor-added: negative control, the call keeps the panic of the function to itself.
  action mutantPanicIsLost: bool = {
    nondet call = PASSING_ON.oneOf()
    nondet dropPanics = Bool.oneOf()
    state' = { ...ended(call, Panics, dropPanics), told: Value }
  }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = contractKept

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:414-418
  // A `within` whose outer block has too little time left says so.
  run blockThatCannotRunGoesTest = init
    .then(giveUp(Within, true))
    .expect(state.told == KitFailure and state.dropped == 1 and state.goesOn and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/test/scala/org/apache/pekko/testkit/TestTimeSpec.scala:36-43
  // `awaitAssert` fails with the last failure of the assertion.
  run assertionThatNeverHoldsGoesTest = init
    .then(giveUp(AwaitAssert, true))
    .expect(state.told == FunctionPanic and state.dropped == 1 and state.goesOn and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/test/scala/org/apache/pekko/testkit/TestTimeSpec.scala:25-34
  // `awaitCond` fails by itself at its deadline, and with what the condition throws.
  run conditionGoesTest = init
    .then(giveUp(AwaitCond, true))
    .expect(state.told == KitFailure and invariant)
    .then(passOn(AwaitCond, true))
    .expect(state.told == FunctionPanic and state.dropped == 1 and state.goesOn and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:786-815
  // A call that returns does not fail because of the function that it is done with.
  run returnedValueStaysTest = init
    .then(hold(ReceiveWhile, true))
    .expect(state.told == Value and state.dropped == 1 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantPanicsMeetTest = init.then(mutantPanicsMeet).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantDropHidesFailureTest = init.then(mutantDropHidesFailure).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantDropFailsReturnTest = init.then(mutantDropFailsReturn).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantFunctionStaysTest = init.then(mutantFunctionStays).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantPanicIsLostTest = init.then(mutantPanicIsLost).expect(not(invariant))
}
