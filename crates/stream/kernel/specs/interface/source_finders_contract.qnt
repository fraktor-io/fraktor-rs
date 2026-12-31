// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the builder of a source tells about it while the user changes the source: whether it is `Source.empty`
// itself, whether it still is one stage that shows its elements, and the island in which that stage runs.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:359-443, stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:478-481, stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:853-869, stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:1181-1194, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:68-109, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:222-241
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:415-453, stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:495-648
// Differences: none.
//
// Pekko shows the elements of more stages than the four that have a name here. Each of them answers as
// `Iterable` does.
module source_finders_contract {
  // The stage of a source. `Other` does not show its elements, as the stage of `Source.maybe`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:396-405
  type Stage = Empty | Single | Iterable | Failed | Other

  // What the user made of the source: nothing yet, one with other attributes or an island, or one with
  // another materialized value or another stage behind it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:377-383
  type Form = Untouched | Decorated | Rebuilt

  // The tag of an island: none, the one of an asynchronous boundary, or one of the two of the spec.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:415-453
  type Tag = NoTag | GraphStage | First | Second

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:396-411
  type Found = Nothing | Shows(Stage)

  // fraktor-added: what a replay compares: the answers of `isEmptySource`, `getSingleSource` and
  // `getValuePresentedSource`, and the tag of the innermost island around the stage.
  type Seen = { empty: bool, single: bool, presented: Found, island: Tag }

  // `inner` is the island that the stage got before another stage was put behind it, and `tag` the one of the
  // builder. `first` is the first tag that the builder was asked for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:583-595
  type State = { stage: Stage, form: Form, isAsync: bool, tag: Tag, inner: Tag, first: Tag, seen: Seen }

  // fraktor-added: the step that a replay plays.
  type Action =
    | StartEmpty
    | StartSingle
    | StartIterable
    | StartFailed
    | StartOther
    | MakeFirstIsland
    | MakeSecondIsland
    | AddName
    | ReplaceAttributes
    | AddAsync
    | MapValue
    | AppendFlow

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:438-443
  pure def isEmptySource(s: State): bool = s.stage == Empty and s.form == Untouched

  // The builder holds one atomic module and nothing else, and its attributes ask for no island.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:371-385
  pure def isBare(s: State): bool = s.form != Rebuilt and not(s.isAsync)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:359-389
  pure def findsSingle(s: State): bool = s.stage == Single and isBare(s)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:396-433
  pure def presentedBy(s: State): Found = if (s.stage != Other and isBare(s)) Shows(s.stage) else Nothing

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:861-869
  pure def islandOf(s: State): Tag = if (s.inner == NoTag) s.tag else s.inner

  // fraktor-added: the state with the answers that belong to it.
  pure def answered(s: State): State =
    { ...s, seen: { empty: isEmptySource(s), single: findsSingle(s), presented: presentedBy(s), island: islandOf(s) } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:479-480
  pure def source(stage: Stage): State = answered({
    stage: stage, form: Untouched, isAsync: false, tag: NoTag, inner: NoTag, first: NoTag,
    seen: { empty: false, single: false, presented: Nothing, island: NoTag },
  })

  // fraktor-added: a decorated source stays a rebuilt one if it was one.
  pure def decorated(s: State): State = { ...s, form: if (s.form == Rebuilt) Rebuilt else Decorated }

  // Only the first tag counts.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:1189-1194
  pure def inIsland(s: State, tag: Tag): State =
    if (s.tag == NoTag) { ...s, tag: tag, first: if (s.first == NoTag) tag else s.first } else s

  // The attributes are replaced, and the tag stays.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:853-859
  pure def withAttributes(s: State, isAsync: bool): State = {
    val tagged = if (isAsync) inIsland(s, GraphStage) else s
    { ...decorated(tagged), isAsync: isAsync }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:1181-1183
  pure def mapped(s: State): State = { ...s, form: Rebuilt }

  // The attributes and the island stay with what is in front of the new stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:950-1178
  pure def appended(s: State): State =
    { ...s, form: Rebuilt, isAsync: false, tag: NoTag, inner: islandOf(s), first: NoTag }

  // fraktor-added: the step to `target` with its answers, named `name`.
  action moves(target: State, name: Action): bool = all { state' = answered(target), lastAction' = name }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:506-509
  action startEmpty: bool = moves(source(Empty), StartEmpty)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:511-520
  action startSingle: bool = moves(source(Single), StartSingle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:577-588
  action startIterable: bool = moves(source(Iterable), StartIterable)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:637-648
  action startFailed: bool = moves(source(Failed), StartFailed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:403
  action startOther: bool = moves(source(Other), StartOther)

  // fraktor-added: every source that a run may start with.
  action init: bool = any { startEmpty, startSingle, startIterable, startFailed, startOther }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:415-417
  action makeFirstIsland: bool = moves(decorated(inIsland(state, First)), MakeFirstIsland)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:435-437
  action makeSecondIsland: bool = moves(decorated(inIsland(state, Second)), MakeSecondIsland)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:231-236
  action addName: bool = moves(withAttributes(state, state.isAsync), AddName)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:222-223
  action replaceAttributes: bool = moves(withAttributes(state, false), ReplaceAttributes)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:518
  action addAsync: bool = moves(withAttributes(state, true), AddAsync)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:519
  action mapValue: bool = moves(mapped(state), MapValue)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:68-87
  action appendFlow: bool = moves(appended(state), AppendFlow)

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    makeFirstIsland,
    makeSecondIsland,
    addName,
    replaceAttributes,
    addAsync,
    mapValue,
    appendFlow,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:438-443
  val onlySourceEmptyIsEmpty: bool = state.seen.empty iff (state.stage == Empty and state.form == Untouched)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:518-519
  val aFoundStageStandsAlone: bool =
    (state.seen.single or state.seen.presented != Nothing) implies (state.form != Rebuilt and not(state.isAsync))

  // A name or another attribute hides nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:371-385
  val aBareStageIsFound: bool =
    (state.form != Rebuilt and not(state.isAsync) and state.stage != Other)
      implies state.seen.presented == Shows(state.stage)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:396-405
  val onlyAValueIsPresented: bool = state.stage == Other implies state.seen.presented == Nothing

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:359-405
  val aSingleIsPresentedToo: bool = state.seen.single iff state.seen.presented == Shows(Single)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:435-453
  val theFirstTagStays: bool = state.tag == state.first

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:478-481
  val anAsyncSourceHasAnIsland: bool = state.isAsync implies state.seen.island != NoTag

  // fraktor-added: conjunction checked at each step.
  val invariant: bool = and {
    onlySourceEmptyIsEmpty,
    aFoundStageStandsAlone,
    aBareStageIsFound,
    onlyAValueIsPresented,
    aSingleIsPresentedToo,
    theFirstTagStays,
    anAsyncSourceHasAnIsland,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:415-453
  run theFirstIslandStaysTest = startOther
    .then(makeFirstIsland).then(makeSecondIsland).then(addName)
    .expect(state.seen.island == First and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:853-859
  run anIslandOutlivesItsAttributesTest = startSingle
    .then(addAsync)
    .expect(state.seen.island == GraphStage and not(state.seen.single) and invariant)
    .then(replaceAttributes)
    .expect(state.seen.island == GraphStage and state.seen.single and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:478-481
  run anAsyncBoundaryKeepsTheTagTest = startIterable
    .then(makeSecondIsland).then(addAsync)
    .expect(state.seen.island == Second and state.seen.presented == Nothing and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:950-1178
  run anIslandStaysWithItsStageTest = startSingle
    .then(makeFirstIsland).then(appendFlow).then(makeSecondIsland)
    .expect(state.seen.island == First and invariant)

  // fraktor-added: the island of the whole stream is the one of a stage that has none.
  run anIslandHoldsEveryStageTest = startSingle
    .then(appendFlow).then(makeSecondIsland)
    .expect(state.seen.island == Second and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:1181-1194
  run anIslandOutlivesAnotherValueTest = startFailed
    .then(addAsync).then(mapValue).then(makeFirstIsland).then(addName)
    .expect(state.seen.island == GraphStage and state.seen.presented == Nothing and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:495-509
  run sourceEmptyIsFoundTest = startEmpty
    .expect(state.seen.empty and state.seen.presented == Shows(Empty) and invariant)
    .then(addName)
    .expect(not(state.seen.empty) and state.seen.presented == Shows(Empty) and invariant)
    .then(addAsync)
    .expect(state.seen.presented == Nothing and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:533-548
  run sourceEmptyWithAnotherValueIsNotFoundTest = startEmpty
    .then(mapValue)
    .expect(not(state.seen.empty) and state.seen.presented == Nothing and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:511-531
  run sourceSingleIsFoundTest = startSingle
    .expect(state.seen.single and state.seen.presented == Shows(Single) and invariant)
    .then(addName)
    .expect(state.seen.single and invariant)
    .then(mapValue)
    .expect(not(state.seen.single) and state.seen.presented == Nothing and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:564-588
  run anIterableIsFoundTest = startIterable
    .expect(not(state.seen.single) and state.seen.presented == Shows(Iterable) and invariant)
    .then(mapValue)
    .expect(state.seen.presented == Nothing and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:637-648
  run sourceFailedIsFoundTest = startFailed
    .expect(not(state.seen.single) and state.seen.presented == Shows(Failed) and invariant)
    .then(addAsync)
    .expect(state.seen.presented == Nothing and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:377-383
  run aStageBehindTheSourceHidesItTest = startSingle
    .then(appendFlow).then(addName)
    .expect(not(state.seen.single) and state.seen.presented == Nothing and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:403
  run anotherSourceIsNotFoundTest = startOther
    .expect(state.seen.presented == Nothing and not(state.seen.single) and not(state.seen.empty) and invariant)
}
