// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a circuit breaker and the error that one of its callbacks returns (#4148).
//
// Pekko runs a listener as a task of the breaker's executor, and `TaskInvocation.run` logs what it
// throws with its `getMessage`. It judges the result of a call on `parasitic`, whose reporter writes
// what the judgment throws to the standard error. An exception may throw from its `getMessage` as
// well. That second exception then leaves the task, and the garbage collector takes the first one.
//
// Here the breaker reads the text through the `Display` of the error, and it is often the last owner
// of that error. Rust drops the error while the panic of its `Display` unwinds, and the `Drop` of the
// user may panic as well. Two panics at once end the process. So the breaker keeps the panic of the
// drop inside, and the context of the callback hears of the panic of the text.
//
// A step makes a new breaker, whose callback at one place returns one error. The next callback of
// the same event, or the listener that comes behind the judgment, shows whether the breaker goes on.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:674-723, actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:786-795, actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:828-853, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:58-64
// spec: actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerSpec.scala:437-463
// Differences: an error may panic as it is dropped, which the garbage collector never does.
module circuit_breaker_error_display_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:674-853
  // The callback that returns the error. The last two are `defineFailureFn` at the end of a body and
  // at the timeout of a call. The others are listeners.
  type Site =
    | OnOpen
    | OnHalfOpen
    | OnClose
    | OnCallBreakerOpen
    | OnCallSuccess
    | OnCallFailure
    | OnCallTimeout
    | JudgedResult
    | JudgedTimeout

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:58-64
  // What the context of the callback hears: nothing, the error with its text, or the panic of the
  // text or of the drop of the error.
  type Told = Nothing | Report | TextPanic | DropPanic

  // fraktor-added: what an error of a callback shows outside. `isOver` holds once the callback has
  // returned it. `dropped` counts its drops, and `callerPanics` the panics that reach the caller of
  // the breaker or its timer. The user may keep a copy of the error.
  type Contract = {
    site: Site,
    displayPanics: bool,
    dropPanics: bool,
    isKept: bool,
    isOver: bool,
    told: Told,
    dropped: int,
    goesOn: bool,
    callerPanics: int,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:58-64
  // `e.getMessage` is read for the report, so an exception of it takes the place of the report.
  pure def contextHearsOfTheText(c: Contract): bool =
    c.isOver implies c.told == (if (c.displayPanics) TextPanic else Report)

  // fraktor-added: the last owner drops the error, once.
  pure def errorGoesOnce(c: Contract): bool =
    c.dropped == (if (c.isOver and not(c.isKept)) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:786-795
  // Each listener is a task of its own, so the next one runs whatever this one throws. The listeners
  // behind a judgment do not wait for its answer (`:837-853`).
  pure def breakerGoesOn(c: Contract): bool = c.isOver implies c.goesOn

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:828-835
  // A callback fails its own context alone.
  pure def callerHearsNothing(c: Contract): bool = c.callerPanics == 0

  // fraktor-added: all four rules together.
  pure def contractHolds(c: Contract): bool = and {
    contextHearsOfTheText(c),
    errorGoesOnce(c),
    breakerGoesOn(c),
    callerHearsNothing(c),
  }
}

module circuit_breaker_error_display_boundary {
  import circuit_breaker_error_display_rules.*

  // fraktor-added: every callback of a breaker.
  pure val SITES: Set[Site] = Set(
    OnOpen,
    OnHalfOpen,
    OnClose,
    OnCallBreakerOpen,
    OnCallSuccess,
    OnCallFailure,
    OnCallTimeout,
    JudgedResult,
    JudgedTimeout
  )

  // fraktor-added: one error and what it has shown.
  type State = {
    site: Site,
    displayPanics: bool,
    dropPanics: bool,
    isKept: bool,
    isOver: bool,
    told: Told,
    dropped: int,
    goesOn: bool,
    callerPanics: int,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no callback has run.
  pure val initial: State = {
    site: OnOpen,
    displayPanics: false,
    dropPanics: false,
    isKept: false,
    isOver: false,
    told: Nothing,
    dropped: 0,
    goesOn: false,
    callerPanics: 0,
  }

  // fraktor-added: the state shows every field of the contract as it is.
  pure def view(s: State): Contract = s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:58-64
  // The report reads the text. What the drop does changes nothing about it.
  pure def reported(site: Site, displayPanics: bool, dropPanics: bool, isKept: bool): State = {
    site: site,
    displayPanics: displayPanics,
    dropPanics: dropPanics,
    isKept: isKept,
    isOver: true,
    told: if (displayPanics) TextPanic else Report,
    dropped: if (isKept) 0 else 1,
    goesOn: true,
    callerPanics: 0,
  }

  // fraktor-added: no callback has run.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:674-853
  action returnAt(site: Site, displayPanics: bool, dropPanics: bool, isKept: bool): bool =
    state' = reported(site, displayPanics, dropPanics, isKept)

  // fraktor-added: next-state relation of the model. The callback at any place returns an error of any
  // kind.
  action step: bool = {
    nondet site = SITES.oneOf()
    nondet displayPanics = Bool.oneOf()
    nondet dropPanics = Bool.oneOf()
    nondet isKept = Bool.oneOf()
    returnAt(site, displayPanics, dropPanics, isKept)
  }

  // fraktor-added: negative control, the drop of the error panics into the panic of its text and
  // ends the process (#4148). Nobody hears of anything, and nothing runs behind it.
  action mutantPanicsMeet: bool = {
    nondet site = SITES.oneOf()
    state' = { ...reported(site, true, true, false), told: Nothing, goesOn: false }
  }

  // fraktor-added: negative control, the panic of the drop takes the place of the one of the text.
  action mutantDropHidesText: bool = {
    nondet site = SITES.oneOf()
    state' = { ...reported(site, true, true, false), told: DropPanic }
  }

  // fraktor-added: negative control, the breaker keeps the panic of the text to itself.
  action mutantTextPanicIsLost: bool = {
    nondet site = SITES.oneOf()
    nondet dropPanics = Bool.oneOf()
    state' = { ...reported(site, true, dropPanics, false), told: Nothing }
  }

  // fraktor-added: negative control, the breaker leaks the error so that its drop cannot panic.
  action mutantErrorStays: bool = {
    nondet site = SITES.oneOf()
    nondet displayPanics = Bool.oneOf()
    state' = { ...reported(site, displayPanics, true, false), dropped: 0 }
  }

  // fraktor-added: negative control, the breaker drops an error that the user still keeps.
  action mutantKeptErrorGoes: bool = {
    nondet site = SITES.oneOf()
    nondet displayPanics = Bool.oneOf()
    state' = { ...reported(site, displayPanics, true, true), dropped: 1 }
  }

  // fraktor-added: negative control, the panic of the text reaches the caller of the breaker too.
  action mutantTextPanicFailsCaller: bool = {
    nondet site = SITES.oneOf()
    nondet dropPanics = Bool.oneOf()
    state' = { ...reported(site, true, dropPanics, false), callerPanics: 1 }
  }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = contractKept

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerSpec.scala:457-463
  // A listener whose error panics twice fails its own task with the panic of the text.
  run openListenerTellsPanicOfTextTest = init
    .then(returnAt(OnOpen, true, true, false))
    .expect(state.told == TextPanic and state.dropped == 1 and state.goesOn and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerSpec.scala:437-455
  // The timeout listeners run behind a judgment whose error panics twice.
  run judgmentOfTimeoutTellsPanicOfTextTest = init
    .then(returnAt(JudgedTimeout, true, true, false))
    .expect(state.told == TextPanic and state.callerPanics == 0 and state.goesOn and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:58-64
  // An error with a text is reported, and the panic of its drop comes to nobody.
  run quietTextIsReportedTest = init
    .then(returnAt(OnClose, false, true, false))
    .expect(state.told == Report and state.dropped == 1 and invariant)

  // fraktor-added: the user still has the error that the breaker is done with.
  run keptErrorStaysTest = init
    .then(returnAt(JudgedResult, true, true, true))
    .expect(state.told == TextPanic and state.dropped == 0 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantPanicsMeetTest = init.then(mutantPanicsMeet).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantDropHidesTextTest = init.then(mutantDropHidesText).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTextPanicIsLostTest = init.then(mutantTextPanicIsLost).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantErrorStaysTest = init.then(mutantErrorStays).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantKeptErrorGoesTest = init.then(mutantKeptErrorGoes).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTextPanicFailsCallerTest = init.then(mutantTextPanicFailsCaller).expect(not(invariant))
}
