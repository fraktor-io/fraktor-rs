// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the builders of `ActorSource` and `ActorSink` and the values that they take from
// the user (#4178).
//
// A builder takes up to five values: matchers, functions, and messages. In Pekko the blueprint and
// its stages refer to them, and the garbage collector takes them at some time, which fails nobody.
//
// Here the last owner drops them, and the `Drop` of each may panic. Rust drops the fields of a struct
// and the captures of a closure in one go. A second panic that meets the first one ends the process,
// and so does one that meets the refusal of a builder or a panic of a function. So each value goes
// apart, and the panic of its drop stays inside.
//
// A step makes one blueprint and lets its values go on one way.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:753-772, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:619-620, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:643-657, stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:59-107, stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSink.scala:43-112
// spec: stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:39-176
// Differences: a value of the user may panic as it is dropped, which the garbage collector never does.
module actor_ref_stage_drop_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:59-107
  // `ActorSource.actorRef` and `actorRefWithBackpressure`, and the same two of `ActorSink`.
  type Builder = PlainSource | AckSource | PlainSink | AckSink

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSink.scala:66-79
  // What a builder takes. `Handled` is the message, the acknowledgement or the failure that a stage
  // handles while a function panics.
  type Capture =
    | CompletionMatcher
    | FailureMatcher
    | AckMessage
    | MessageAdapter
    | InitFunction
    | ExpectedAck
    | CompleteMessage
    | FailureFunction
    | Handled

  // fraktor-added: how the last owner lets the values go.
  type Way = Refused | Discarded | Unwound | Completed | FunctionFails

  // fraktor-added: what the one who waits for the blueprint or for the stream hears.
  type Told = Nothing | Refusal | OwnerPanic | FunctionPanic | DropPanic

  // fraktor-added: one blueprint after its values have gone. The drops of `armed` panic.
  type Contract = {
    builder: Builder,
    way: Way,
    armed: Set[Capture],
    isOver: bool,
    told: Told,
    dropped: Set[Capture],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:643-657
  pure def captures(builder: Builder, way: Way): Set[Capture] = {
    val taken = match builder {
      | PlainSource => Set(CompletionMatcher, FailureMatcher)
      | AckSource => Set(AckMessage, CompletionMatcher, FailureMatcher)
      | PlainSink => Set(CompleteMessage, FailureFunction)
      | AckSink => Set(MessageAdapter, InitFunction, ExpectedAck, CompleteMessage, FailureFunction)
    }
    if (way == FunctionFails) taken.union(Set(Handled)) else taken
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:753-761
  // The refusal is the `require` of `actorRef`. An error of a function fails the stage.
  pure def reason(way: Way): Told = match way {
    | Refused => Refusal
    | Discarded => Nothing
    | Unwound => OwnerPanic
    | Completed => Nothing
    | FunctionFails => FunctionPanic
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:758-759
  // The drops change nothing about what is heard.
  pure def dropsAreNotHeard(c: Contract): bool = c.isOver implies c.told == reason(c.way)

  // fraktor-added: each value goes, whichever drops panic.
  pure def everyValueGoes(c: Contract): bool =
    c.dropped == (if (c.isOver) captures(c.builder, c.way) else Set())

  // fraktor-added: both rules together.
  pure def contractHolds(c: Contract): bool = and {
    dropsAreNotHeard(c),
    everyValueGoes(c),
  }
}

module actor_ref_stage_drop_boundary {
  import actor_ref_stage_drop_rules.*

  // fraktor-added: every builder.
  pure val BUILDERS: Set[Builder] = Set(PlainSource, AckSource, PlainSink, AckSink)

  // fraktor-added: the ways that every builder has. Only a plain source refuses its arguments.
  pure val COMMON_WAYS: Set[Way] = Set(Discarded, Unwound, Completed, FunctionFails)

  // fraktor-added: one blueprint and what has come of its values.
  type State = {
    builder: Builder,
    way: Way,
    armed: Set[Capture],
    isOver: bool,
    told: Told,
    dropped: Set[Capture],
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: there is no blueprint yet.
  pure val initial: State = {
    builder: PlainSource,
    way: Discarded,
    armed: Set(),
    isOver: false,
    told: Nothing,
    dropped: Set(),
  }

  // fraktor-added: the state shows every field of the contract as it is.
  pure def view(s: State): Contract = s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:758-759
  pure def waysOf(builder: Builder): Set[Way] =
    if (builder == PlainSource) COMMON_WAYS.union(Set(Refused)) else COMMON_WAYS

  // fraktor-added: no drop panics, one of them does, or all do.
  pure def armings(builder: Builder, way: Way): Set[Set[Capture]] = {
    val each = captures(builder, way)
    each.map(c => Set(c)).union(Set(Set(), each))
  }

  // fraktor-added: every value goes apart, and nobody hears of its drop.
  pure def gone(builder: Builder, way: Way, armed: Set[Capture]): State = {
    builder: builder,
    way: way,
    armed: armed,
    isOver: true,
    told: reason(way),
    dropped: captures(builder, way),
  }

  // fraktor-added: there is no blueprint yet.
  action init: bool = state' = initial

  // fraktor-added: lets the values of a new blueprint go.
  action letGo(builder: Builder, way: Way, armed: Set[Capture]): bool =
    state' = gone(builder, way, armed)

  // fraktor-added: next-state relation of the model. Any blueprint goes on any way.
  action step: bool = {
    nondet builder = BUILDERS.oneOf()
    nondet way = waysOf(builder).oneOf()
    nondet armed = armings(builder, way).oneOf()
    letGo(builder, way, armed)
  }

  // fraktor-added: negative control, all drops panic at once and end the process (#4178). Nobody
  // hears of anything, and no value is seen to go.
  action mutantPanicsMeet: bool = {
    nondet builder = BUILDERS.oneOf()
    nondet way = waysOf(builder).oneOf()
    state' = { ...gone(builder, way, captures(builder, way)), told: Nothing, dropped: Set() }
  }

  // fraktor-added: negative control, the panic of a drop leaves the blueprint or the stage. It takes
  // the place of the refusal, of the panic of the owner, or of the one of the function.
  action mutantDropIsHeard: bool = {
    nondet builder = BUILDERS.oneOf()
    nondet way = waysOf(builder).oneOf()
    state' = { ...gone(builder, way, captures(builder, way)), told: DropPanic }
  }

  // fraktor-added: negative control, one value is leaked so that its drop cannot panic.
  action mutantValueStays: bool = {
    nondet builder = BUILDERS.oneOf()
    nondet way = waysOf(builder).oneOf()
    nondet leaked = captures(builder, way).oneOf()
    state' = {
      ...gone(builder, way, Set(leaked)),
      dropped: captures(builder, way).exclude(Set(leaked))
    }
  }

  // fraktor-added: negative control, a catcher around the drops keeps the refusal or the panic of the
  // owner or of the function as well.
  action mutantReasonIsLost: bool = {
    nondet builder = BUILDERS.oneOf()
    nondet way = waysOf(builder).filter(w => reason(w) != Nothing).oneOf()
    state' = { ...gone(builder, way, captures(builder, way)), told: Nothing }
  }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = contractKept

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:758-759
  // The caller gets the refusal, although both matchers panic as they go.
  run refusalIsHeardTest = init
    .then(letGo(PlainSource, Refused, Set(CompletionMatcher, FailureMatcher)))
    .expect(state.told == Refusal and state.dropped.size() == 2 and invariant)

  // fraktor-added: the values of an acknowledging source go with its blueprint.
  run discardedSourceIsQuietTest = init
    .then(letGo(AckSource, Discarded, Set(AckMessage, CompletionMatcher, FailureMatcher)))
    .expect(state.told == Nothing and state.dropped.size() == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:39-49
  // The stage of a plain sink is the last owner of the completion message and of the function.
  run completedSinkIsQuietTest = init
    .then(letGo(PlainSink, Completed, Set(CompleteMessage, FailureFunction)))
    .expect(state.told == Nothing and state.dropped.size() == 2 and invariant)

  // fraktor-added: the comparison of an acknowledgement panics, and so does the drop of what is
  // compared and of all five values of the sink.
  run failedComparisonIsHeardTest = init
    .then(letGo(AckSink, FunctionFails, captures(AckSink, FunctionFails)))
    .expect(state.told == FunctionPanic and state.dropped.size() == 6 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantPanicsMeetTest = init.then(mutantPanicsMeet).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantDropIsHeardTest = init.then(mutantDropIsHeard).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantValueStaysTest = init.then(mutantValueStays).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReasonIsLostTest = init.then(mutantReasonIsLost).expect(not(invariant))
}
