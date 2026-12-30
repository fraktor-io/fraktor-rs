// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// `price_desk` of the `stream_typed_actor_flow_ask` example behind `quote_flow`, a flow of `ActorFlow::ask`: the
// batch of questions that waits at the desk, the items that wait because two questions are in flight, and the
// prices that wait for an earlier one. The replay runs a real stream against the real actor.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorFlow.scala:35-63
// spec: stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala:163-175
// Differences: none in the flow. Pekko has no such desk: the actor of its example answers each question at once.
//
// Actions and what the replay does. Each step lasts until no actor has work left:
// - `open` -> runs `every_reading(8)` through `quote_flow(2, desk)` into a consumer that wants every price
// - `offerItem` -> the source emits the next item
// - `askFromOutside`, `fillFromOutside` -> a test probe asks the desk about item 0
// - `completeSource`, `completeWhileAsked` -> the source completes
//
// Left out: the timeout of the ask and a desk that stops, which end the stream without the desk, and a full buffer
// of the source, which takes 8 items.
module stream_typed_price_desk_example_impl {
  import stream_typed_price_desk_example_rules as contract from "../boundary/stream_typed_price_desk_example_rules"

  // fraktor-added: `waiting` counts the questions that wait at the desk. `first` and `second` are their items in the
  // order of the questions. The third question fills the batch, so it never waits.
  type State = { waiting: int, first: int, second: int, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a new desk without a stream.
  pure val initial: State =
    { waiting: 0, first: contract::OUTSIDE, second: contract::OUTSIDE, seen: contract::initial }

  // fraktor-added: the stream runs and its source has not ended.
  pure def flowing(s: State): bool = s.seen.opened and not(s.seen.sourceEnded)

  // fraktor-added: 1 for a question of the flow, and 0 for one from outside.
  pure def ofFlow(name: int): int = if (name == contract::OUTSIDE) 0 else 1

  // fraktor-added: the questions of the flow that wait for an answer.
  pure def inFlight(s: State): int = ofFlow(s.first) + ofFlow(s.second)

  // fraktor-added: the source has emitted `offered` items, the flow has asked about the first two, and nobody else
  // has asked. The negative controls start here, so that each of them shows the same values in every walk.
  pure def flowWaits(s: State, offered: int): bool =
    flowing(s) and inFlight(s) == 2 and s.seen.offered == offered and s.seen.outside == 0

  // fraktor-added: a question about `name` arrives, which `seen` has counted. The one that fills the batch releases
  // the answers, newest question first. The flow holds a price back until the earlier ones are there, so it emits
  // them in the order of its questions.
  pure def arrives(s: State, name: int, seen: contract::Contract): State =
    if (s.waiting == 0) { ...s, waiting: 1, first: name, seen: seen }
    else if (s.waiting == 1) { ...s, waiting: 2, second: name, seen: seen }
    else {
      val count = inFlight(s) + ofFlow(name)
      val answers = contract::answersBatch(seen, name, s.second, s.first)
      { ...initial, seen: contract::emits(answers, count, seen.prices + count) }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorFlow.scala:43-50
  // The flow asks about the next item while fewer than two questions are in flight.
  pure def asksNext(s: State): State = {
    val name = s.seen.prices + inFlight(s) + 1
    if (inFlight(s) < contract::PARALLELISM and name <= s.seen.offered) arrives(s, name, contract::asks(s.seen))
    else s
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1490-1492
  // A question from outside fills the batch. With its answers, the flow asks about up to two of the items that have
  // waited, or completes when its source has and no item is left.
  pure def answersAndAsks(s: State): State = {
    val prices = s.seen.prices + inFlight(s)
    val rest = s.seen.offered - prices
    val count = if (rest < contract::PARALLELISM) rest else contract::PARALLELISM
    {
      waiting: count,
      first: if (count > 0) prices + 1 else contract::OUTSIDE,
      second: if (count > 1) prices + 2 else contract::OUTSIDE,
      seen: {
        ...s.seen,
        outside: s.seen.outside + 1,
        asked: s.seen.asked + 1 + count,
        answered: s.seen.answered + 3,
        firstAnswer: contract::OUTSIDE,
        secondAnswer: s.second,
        thirdAnswer: s.first,
        prices: prices,
        lastPrice: prices,
        completed: s.seen.completed or (s.seen.sourceEnded and rest == 0),
      },
    }
  }

  // fraktor-added: start of every walk.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala:163-175
  action open: bool = all {
    not(state.seen.opened),
    state' = { ...state, seen: contract::opens(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala:163-175
  action offerItem: bool = all {
    flowing(state),
    state.seen.offered < contract::MAX_ITEMS,
    state' = asksNext({ ...state, seen: contract::offers(state.seen) }),
  }

  // fraktor-added: a question that leaves room in the batch.
  action askFromOutside: bool = all {
    state.seen.outside < contract::MAX_OUTSIDE,
    state.waiting < contract::BATCH_SIZE - 1,
    state' = arrives(state, contract::OUTSIDE, contract::asksOutside(state.seen)),
  }

  // fraktor-added: a question that fills the batch.
  action fillFromOutside: bool = all {
    state.seen.outside < contract::MAX_OUTSIDE,
    state.waiting == contract::BATCH_SIZE - 1,
    state' = answersAndAsks(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1455
  action completeSource: bool = all {
    flowing(state),
    inFlight(state) == 0,
    state' = { ...state, seen: contract::completes(contract::sourceEnds(state.seen)) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1455
  action completeWhileAsked: bool = all {
    flowing(state),
    inFlight(state) > 0,
    state' = { ...state, seen: contract::sourceEnds(state.seen) },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    open,
    offerItem,
    askFromOutside,
    fillFromOutside,
    completeSource,
    completeWhileAsked,
  }

  // fraktor-added: negative control, a desk that answers a batch that is not full.
  action mutantAnswersEarly: bool = all {
    flowWaits(state, 2),
    state' = {
      ...initial,
      seen: contract::emits({ ...state.seen, answered: 2, firstAnswer: 2, secondAnswer: 1 }, 2, 2),
    },
  }

  // fraktor-added: next-state relation with `mutantAnswersEarly`.
  action mutantAnswersEarlyStep: bool = any { open, offerItem, mutantAnswersEarly }

  // fraktor-added: negative control, a flow that asks about a third item before the desk has answered.
  action mutantAsksTooMuch: bool = all {
    flowWaits(state, 2),
    state' = { ...state, seen: contract::asks(contract::offers(state.seen)) },
  }

  // fraktor-added: next-state relation with `mutantAsksTooMuch`.
  action mutantAsksTooMuchStep: bool = any { open, offerItem, mutantAsksTooMuch }

  // fraktor-added: negative control, a desk that answers in the order of the questions.
  action mutantAnswersOldestFirst: bool = all {
    flowWaits(state, 2),
    state' = {
      ...initial,
      seen: contract::emits(contract::answersBatch(contract::asksOutside(state.seen), 1, 2, 0), 2, 2),
    },
  }

  // fraktor-added: next-state relation with `mutantAnswersOldestFirst`.
  action mutantAnswersOldestFirstStep: bool = any { open, offerItem, mutantAnswersOldestFirst }

  // fraktor-added: negative control, a flow that emits the prices in the order of the answers.
  action mutantEmitsInAnswerOrder: bool = all {
    flowWaits(state, 2),
    state' = {
      ...initial,
      seen: contract::emits(contract::answersBatch(contract::asksOutside(state.seen), 0, 2, 1), 2, 1),
    },
  }

  // fraktor-added: next-state relation with `mutantEmitsInAnswerOrder`.
  action mutantEmitsInAnswerOrderStep: bool = any { open, offerItem, mutantEmitsInAnswerOrder }

  // fraktor-added: negative control, a desk that does not answer a full batch.
  action mutantNeverAnswers: bool = all {
    flowWaits(state, 2),
    state' = { ...state, seen: contract::asksOutside(state.seen) },
  }

  // fraktor-added: next-state relation with `mutantNeverAnswers`.
  action mutantNeverAnswersStep: bool = any { open, offerItem, mutantNeverAnswers }

  // fraktor-added: negative control, a flow that does not ask about the next item after the answers.
  action mutantForgetsNextItem: bool = all {
    flowWaits(state, 3),
    state' = {
      ...initial,
      seen: contract::emits(contract::answersBatch(contract::asksOutside(state.seen), 0, 2, 1), 2, 2),
    },
  }

  // fraktor-added: next-state relation with `mutantForgetsNextItem`.
  action mutantForgetsNextItemStep: bool = any { open, offerItem, mutantForgetsNextItem }

  // fraktor-added: negative control, a desk that answers the first question after a full batch at once.
  action mutantKeepsBatchFull: bool = all {
    state.waiting == 0,
    state.seen.outside == 3,
    state.seen.offered == 0,
    state' = { ...state, seen: { ...contract::asksOutside(state.seen), answered: 4 } },
  }

  // fraktor-added: next-state relation with `mutantKeepsBatchFull`.
  action mutantKeepsBatchFullStep: bool = any { askFromOutside, fillFromOutside, mutantKeepsBatchFull }

  // fraktor-added: negative control, a flow that completes before the desk has answered.
  action mutantCompletesEarly: bool = all {
    flowWaits(state, 2),
    state' = { ...state, seen: contract::completes(contract::sourceEnds(state.seen)) },
  }

  // fraktor-added: next-state relation with `mutantCompletesEarly`.
  action mutantCompletesEarlyStep: bool = any { open, offerItem, mutantCompletesEarly }

  // fraktor-added: negative control, a flow that does not complete after the last price.
  action mutantForgetsTheEnd: bool = all {
    state.seen.sourceEnded,
    state.seen.offered == 2,
    state' = {
      ...initial,
      seen: contract::emits(contract::answersBatch(contract::asksOutside(state.seen), 0, 2, 1), 2, 2),
    },
  }

  // fraktor-added: next-state relation with `mutantForgetsTheEnd`.
  action mutantForgetsTheEndStep: bool = any { open, offerItem, completeWhileAsked, mutantForgetsTheEnd }

  // fraktor-added: every question that the desk has reported is answered or waits, and the ones of the flow are
  // about the items after the last price.
  val nothingIsForgotten: bool = and {
    state.waiting == state.seen.asked - state.seen.answered,
    state.waiting < 1 implies state.first == contract::OUTSIDE,
    state.waiting < 2 implies state.second == contract::OUTSIDE,
    state.first != contract::OUTSIDE implies state.first == state.seen.prices + 1,
    state.second != contract::OUTSIDE implies state.second == state.seen.prices + inFlight(state),
    inFlight(state) == contract::askedByFlow(state.seen) - state.seen.prices,
  }

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    nothingIsForgotten,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala:163-175
  run pricesKeepTheOrderOfTheItemsTest = init
    .then(open).then(4.reps(_ => offerItem))
    .expect(state.seen.asked == 2 and state.seen.answered == 0 and invariant)
    .then(fillFromOutside)
    .expect(state.seen.secondAnswer == 2 and state.seen.thirdAnswer == 1 and state.seen.lastPrice == 2 and invariant)
    .expect(state.first == 3 and state.second == 4)

  // fraktor-added: a question of the flow fills the batch too.
  run flowFillsTheBatchTest = init
    .then(2.reps(_ => askFromOutside)).then(open).then(offerItem)
    .expect(state.seen.firstAnswer == 1 and state.seen.prices == 1 and state.waiting == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1490-1492
  run completionWaitsForTheAnswersTest = init
    .then(open).then(2.reps(_ => offerItem)).then(completeWhileAsked)
    .expect(not(state.seen.completed) and invariant)
    .then(fillFromOutside).expect(state.seen.completed and state.seen.prices == 2 and invariant)
    .then(init).then(open).then(completeSource).expect(state.seen.completed and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(open).then(2.reps(_ => offerItem)).then(mutantAnswersEarly).expect(not(invariant))
    .then(init).then(open).then(2.reps(_ => offerItem)).then(mutantAsksTooMuch).expect(not(invariant))
    .then(init).then(open).then(2.reps(_ => offerItem)).then(mutantAnswersOldestFirst).expect(not(invariant))
    .then(init).then(open).then(2.reps(_ => offerItem)).then(mutantEmitsInAnswerOrder).expect(not(invariant))
    .then(init).then(open).then(2.reps(_ => offerItem)).then(mutantNeverAnswers).expect(not(invariant))
    .then(init).then(open).then(3.reps(_ => offerItem)).then(mutantForgetsNextItem).expect(not(invariant))
    .then(init).then(2.reps(_ => askFromOutside)).then(fillFromOutside).then(mutantKeepsBatchFull).expect(not(invariant))
    .then(init).then(open).then(2.reps(_ => offerItem)).then(mutantCompletesEarly).expect(not(invariant))
    .then(init).then(open).then(2.reps(_ => offerItem)).then(completeWhileAsked).then(mutantForgetsTheEnd)
    .expect(not(invariant))
}
