// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which part of its cause an `Error` event prints: the stack trace, or only the class and the message.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/event/Logging.scala:1165-1174
// spec: actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala:330-343
// Differences: none.
module log_stack_trace_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:218-223
  pure val ORIGINS: Set[Origin] = Set(Initialization, Kill, UnhandledTerminated, Receive, Restart)

  // fraktor-added: every value.
  pure val VALUES: Set[Value] = Set(ActorKilled, AskTimeout, Unknown)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:39
  pure val NO_STACK_TRACE: Set[Cause] = Set(ActorKilledException, DeathPactException, AskTimeoutException)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1165-1174
  type Cause =
    | NoCause
    | ActorKilledException
    | DeathPactException
    | AskTimeoutException
    | ActorInitializationException
    | PostRestartException
    | OtherThrowable

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:218-223
  type Origin = Initialization | Kill | UnhandledTerminated | Receive | Restart

  // fraktor-added: what an actor raises itself. `DeathPactException` is not among them, only Pekko makes one.
  type Value = ActorKilled | AskTimeout | Unknown

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1165-1174
  type Printed = Nothing | ClassAndMessage | StackTrace

  // fraktor-added: one record for the last cause and what was printed for it.
  type State = { origin: Origin, value: Value, cause: Cause, printed: Printed }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:177-284
  pure def raisedByPekko(origin: Origin): Cause =
    match origin {
      | Initialization => ActorInitializationException
      | Kill => ActorKilledException
      | UnhandledTerminated => DeathPactException
      | Restart => PostRestartException
      | Receive => NoCause
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:177-284
  pure def classOfValue(value: Value): Cause =
    match value {
      | ActorKilled => ActorKilledException
      | AskTimeout => AskTimeoutException
      | Unknown => OtherThrowable
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:198-251
  pure def causeOf(origin: Origin, value: Value): Cause =
    if (raisedByPekko(origin) == NoCause) classOfValue(value) else raisedByPekko(origin)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1165-1174
  pure def stackTraceFor(cause: Cause): Printed =
    match cause {
      | NoCause => Nothing
      | ActorKilledException => ClassAndMessage
      | DeathPactException => ClassAndMessage
      | AskTimeoutException => ClassAndMessage
      | ActorInitializationException => StackTrace
      | PostRestartException => StackTrace
      | OtherThrowable => StackTrace
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:869
  pure val initial: State = { origin: Receive, value: Unknown, cause: NoCause, printed: Nothing }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:869
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1022-1042
  action log(origin: Origin, value: Value): bool = state' = {
    origin: origin,
    value: value,
    cause: causeOf(origin, value),
    printed: stackTraceFor(causeOf(origin, value)),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet origin = ORIGINS.oneOf()
    nondet value = VALUES.oneOf()
    log(origin, value)
  }

  // fraktor-added: negative control, a wrapper that is printed as the value it was raised around.
  action mutantValueBeforeWrapper: bool = state' = {
    origin: Initialization,
    value: AskTimeout,
    cause: ActorInitializationException,
    printed: stackTraceFor(classOfValue(AskTimeout)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1167
  val noTraceExactlyForNoStackTrace: bool =
    (state.printed == ClassAndMessage) == (state.cause.in(NO_STACK_TRACE))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:198-251
  val pekkoRaisedDecides: bool = and {
    state.origin.in(Set(Initialization, Restart)) implies state.printed == StackTrace,
    state.origin.in(Set(Kill, UnhandledTerminated)) implies state.printed == ClassAndMessage,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1165-1174
  val valueDecidesOtherwise: bool =
    (state.cause != NoCause and state.origin == Receive) implies
      (state.printed == StackTrace) == (state.value == Unknown)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1165-1174
  val invariant: bool = and {
    noTraceExactlyForNoStackTrace,
    pekkoRaisedDecides,
    valueDecidesOtherwise,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala:330-343
  run noStackTraceTest = init
    .then(log(Receive, AskTimeout)).expect(state.printed == ClassAndMessage and invariant)
    .then(log(Receive, Unknown)).expect(state.printed == StackTrace and invariant)
    .then(log(Kill, Unknown)).expect(state.printed == ClassAndMessage and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:198-251
  run wrapperTest = init
    .then(log(Initialization, AskTimeout)).expect(state.printed == StackTrace and invariant)
    .then(log(Restart, ActorKilled)).expect(state.printed == StackTrace and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantValueBeforeWrapperTest = init.then(mutantValueBeforeWrapper).expect(not(invariant))
}
