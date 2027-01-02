// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the builders of `ActorSource`, `ActorSink` and `ActorFlow` and the values that
// they take from the user (#4178, #4224).
//
// A builder takes up to six values: a target, matchers, functions, and messages. In Pekko the
// blueprint and its stages refer to them, and the garbage collector takes them at some time, which
// fails nobody.
//
// Here the last owner drops them, and the `Drop` of each may panic. Rust drops the fields of a struct
// and the captures of a closure in one go. A second panic that meets the first one ends the process,
// and so does one that meets the refusal of a builder or a panic of a function. So each value goes
// apart, and the panic of its drop stays inside.
//
// Every builder with a target converts it to a classic reference. That refuses a target without a
// classic actor, and it runs an implementation of the user, which may panic. At that time the builder
// already owns all its values, so each of them has to be apart before the conversion starts.
//
// A step makes one blueprint and lets its values go on one way.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:753-772, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:619-620, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:643-657, stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:59-107, stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSink.scala:43-112, stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorFlow.scala:35-55, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorRefAdapter.scala:60-68
// spec: stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:39-176
// Differences: a value of the user may panic as it is dropped, which the garbage collector never does.
module actor_ref_stage_drop_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:59-107
  // `ActorSource.actorRef` and `actorRefWithBackpressure`, the same two of `ActorSink`, and
  // `ActorFlow.ask`, whose blueprint is the only part of it that this model has.
  type Builder = PlainSource | AckSource | PlainSink | AckSink | AskFlow

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSink.scala:66-79
  // What a builder takes. `TargetReference` is the actor that the user names. `Handled` is the message, the acknowledgement or the failure that a stage
  // handles while a function panics.
  type Capture =
    | TargetReference
    | CompletionMatcher
    | FailureMatcher
    | AckMessage
    | MessageAdapter
    | InitFunction
    | ExpectedAck
    | CompleteMessage
    | FailureFunction
    | MakeMessage
    | Handled

  // fraktor-added: how the last owner lets the values go. `ConversionFails` is a panic in the
  // conversion of the target.
  type Way = Refused | ConversionFails | Discarded | Unwound | Completed | FunctionFails

  // fraktor-added: what the one who waits for the blueprint or for the stream hears.
  type Told = Nothing | Refusal | ConversionPanic | OwnerPanic | FunctionPanic | DropPanic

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
      | AckSource => Set(TargetReference, AckMessage, CompletionMatcher, FailureMatcher)
      | PlainSink => Set(TargetReference, CompleteMessage, FailureFunction)
      // The flow borrows its target, so the caller lets it go.
      | AskFlow => Set(MakeMessage)
      | AckSink => Set(TargetReference, MessageAdapter, InitFunction, ExpectedAck, CompleteMessage, FailureFunction)
    }
    if (way == FunctionFails) taken.union(Set(Handled)) else taken
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorRefAdapter.scala:60-68
  // The refusal is the one of `toClassic`, or the `require` of `Source.actorRef`. An error of a function fails the stage.
  pure def reason(way: Way): Told = match way {
    | Refused => Refusal
    | ConversionFails => ConversionPanic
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
  pure val BUILDERS: Set[Builder] = Set(PlainSource, AckSource, PlainSink, AckSink, AskFlow)

  // fraktor-added: every builder on each of its ways.
  pure val LANES: Set[Lane] =
    BUILDERS.map(b => waysOf(b).map(w => { builder: b, way: w })).flatten()

  // fraktor-added: every lane with each of its armings, so that a draw finds all of them alike.
  pure val BLUEPRINTS: Set[Blueprint] =
    LANES.map(l => armings(l.builder, l.way).map(a => { lane: l, armed: a })).flatten()

  // fraktor-added: a builder and one of its ways.
  type Lane = { builder: Builder, way: Way }

  // fraktor-added: a blueprint to let go, and the values whose drops panic.
  type Blueprint = { lane: Lane, armed: Set[Capture] }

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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorRefAdapter.scala:60-68
  // Only a plain source has no target to convert. It refuses an overflow strategy instead.
  pure def waysOf(builder: Builder): Set[Way] = match builder {
    | PlainSource => Set(Refused, Discarded, Unwound, Completed, FunctionFails)
    | AskFlow => Set(Refused, ConversionFails, Discarded, Unwound)
    | _ => Set(Refused, ConversionFails, Discarded, Unwound, Completed, FunctionFails)
  }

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

  // fraktor-added: every drop on `lane` panics.
  pure def allArmed(lane: Lane): State =
    gone(lane.builder, lane.way, captures(lane.builder, lane.way))

  // fraktor-added: there is no blueprint yet.
  action init: bool = state' = initial

  // fraktor-added: lets the values of a new blueprint go.
  action letGo(builder: Builder, way: Way, armed: Set[Capture]): bool =
    state' = gone(builder, way, armed)

  // fraktor-added: next-state relation of the model. Any blueprint goes on any way.
  action step: bool = {
    nondet blueprint = BLUEPRINTS.oneOf()
    letGo(blueprint.lane.builder, blueprint.lane.way, blueprint.armed)
  }

  // fraktor-added: negative control, all drops panic at once and end the process (#4178). Nobody
  // hears of anything, and no value is seen to go.
  action mutantPanicsMeet: bool = {
    nondet lane = LANES.oneOf()
    state' = { ...allArmed(lane), told: Nothing, dropped: Set() }
  }

  // fraktor-added: negative control, the panic of a drop leaves the blueprint or the stage. It takes
  // the place of the refusal, of the panic of the owner, or of the one of the function.
  action mutantDropIsHeard: bool = {
    nondet lane = LANES.oneOf()
    state' = { ...allArmed(lane), told: DropPanic }
  }

  // fraktor-added: negative control, one value is leaked so that its drop cannot panic.
  action mutantValueStays: bool = {
    nondet lane = LANES.oneOf()
    nondet leaked = captures(lane.builder, lane.way).oneOf()
    state' = {
      ...gone(lane.builder, lane.way, Set(leaked)),
      dropped: captures(lane.builder, lane.way).exclude(Set(leaked))
    }
  }

  // fraktor-added: negative control, a catcher around the drops keeps the refusal or the panic of the
  // owner or of the function as well.
  action mutantReasonIsLost: bool = {
    nondet lane = LANES.filter(l => reason(l.way) != Nothing).oneOf()
    state' = { ...allArmed(lane), told: Nothing }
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorRefAdapter.scala:60-68
  // No classic actor is behind the target of an acknowledging sink.
  run refusedTargetIsHeardTest = init
    .then(letGo(AckSink, Refused, captures(AckSink, Refused)))
    .expect(state.told == Refusal and state.dropped.size() == 6 and invariant)

  // fraktor-added: the conversion of the target panics while the builder owns all its values (#4224).
  run failedConversionIsHeardTest = init
    .then(letGo(AckSink, ConversionFails, captures(AckSink, ConversionFails)))
    .expect(state.told == ConversionPanic and state.dropped.size() == 6 and invariant)

  // fraktor-added: the same for the function of a flow (#4224).
  run failedConversionOfFlowIsHeardTest = init
    .then(letGo(AskFlow, ConversionFails, Set(MakeMessage)))
    .expect(state.told == ConversionPanic and state.dropped == Set(MakeMessage) and invariant)

  // fraktor-added: the values of an acknowledging source go with its blueprint.
  run discardedSourceIsQuietTest = init
    .then(letGo(AckSource, Discarded, captures(AckSource, Discarded)))
    .expect(state.told == Nothing and state.dropped.size() == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:39-49
  // The stage of a plain sink is the last owner of the completion message and of the function.
  run completedSinkIsQuietTest = init
    .then(letGo(PlainSink, Completed, captures(PlainSink, Completed)))
    .expect(state.told == Nothing and state.dropped.size() == 3 and invariant)

  // fraktor-added: the comparison of an acknowledgement panics, and so does the drop of what is
  // compared and of all six values of the sink.
  run failedComparisonIsHeardTest = init
    .then(letGo(AckSink, FunctionFails, captures(AckSink, FunctionFails)))
    .expect(state.told == FunctionPanic and state.dropped.size() == 7 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantPanicsMeetTest = init.then(mutantPanicsMeet).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantDropIsHeardTest = init.then(mutantDropIsHeard).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantValueStaysTest = init.then(mutantValueStays).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReasonIsLostTest = init.then(mutantReasonIsLost).expect(not(invariant))
}
