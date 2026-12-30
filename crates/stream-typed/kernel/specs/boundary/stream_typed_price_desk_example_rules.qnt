// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the price desk of the `stream_typed_actor_flow_ask` example and the flow that asks it promise to the reader
// of the output and to the consumer: the desk answers a full batch, newest question first, and the flow asks about
// at most two items at once and still emits the prices in the order of its items.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorFlow.scala:35-63
// spec: stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala:163-175
// Differences: none in the flow. Pekko has no such desk: the actor of its example answers each question at once.
module stream_typed_price_desk_example_rules {
  // fraktor-added: the questions of a full batch.
  pure val BATCH_SIZE = 3

  // fraktor-added: the questions that the flow has in flight at most. They alone never fill a batch.
  pure val PARALLELISM = 2

  // fraktor-added: bound of the items that one stream offers.
  pure val MAX_ITEMS = 5

  // fraktor-added: bound of the questions that do not come from the flow.
  pure val MAX_OUTSIDE = 4

  // fraktor-added: the item that a question from outside of the flow is about. The flow asks about 1, 2, 3, ...
  pure val OUTSIDE = 0

  // fraktor-added: `offered` counts the items that the source has emitted, `outside` the questions that do not come
  // from the flow, `asked` all questions that the desk has reported, and `answered` all its answers. The items of
  // the last batch are `firstAnswer`, `secondAnswer` and `thirdAnswer`. The consumer has `prices` prices, and
  // `lastPrice` is the item of the last one.
  type Contract = {
    opened: bool,
    offered: int,
    sourceEnded: bool,
    outside: int,
    asked: int,
    answered: int,
    firstAnswer: int,
    secondAnswer: int,
    thirdAnswer: int,
    prices: int,
    lastPrice: int,
    completed: bool,
  }

  // fraktor-added: a new desk without a stream.
  pure val initial: Contract = {
    opened: false,
    offered: 0,
    sourceEnded: false,
    outside: 0,
    asked: 0,
    answered: 0,
    firstAnswer: OUTSIDE,
    secondAnswer: OUTSIDE,
    thirdAnswer: OUTSIDE,
    prices: 0,
    lastPrice: 0,
    completed: false,
  }

  // fraktor-added: the stream runs.
  pure def opens(c: Contract): Contract = { ...c, opened: true }

  // fraktor-added: the source emits an item.
  pure def offers(c: Contract): Contract = { ...c, offered: c.offered + 1 }

  // fraktor-added: the source completes.
  pure def sourceEnds(c: Contract): Contract = { ...c, sourceEnded: true }

  // fraktor-added: the desk reports a question of the flow.
  pure def asks(c: Contract): Contract = { ...c, asked: c.asked + 1 }

  // fraktor-added: the desk reports a question from outside of the flow.
  pure def asksOutside(c: Contract): Contract = { ...c, asked: c.asked + 1, outside: c.outside + 1 }

  // fraktor-added: the desk answers a batch in this order.
  pure def answersBatch(c: Contract, first: int, second: int, third: int): Contract =
    { ...c, answered: c.answered + 3, firstAnswer: first, secondAnswer: second, thirdAnswer: third }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1458-1465
  // The consumer gets `count` prices, the last one for the item `last`.
  pure def emits(c: Contract, count: int, last: int): Contract = { ...c, prices: c.prices + count, lastPrice: last }

  // fraktor-added: the consumer sees the end of the stream.
  pure def completes(c: Contract): Contract = { ...c, completed: true }

  // fraktor-added: how many of the questions of the flow the desk has reported.
  pure def askedByFlow(c: Contract): int =
    if (c.offered < c.prices + PARALLELISM) c.offered else c.prices + PARALLELISM

  // fraktor-added: `later` is answered after `earlier`, so its question is older.
  pure def newestFirst(earlier: int, later: int): bool = earlier == OUTSIDE or later == OUTSIDE or later < earlier

  // fraktor-added: the last batch has no item that the consumer still waits for.
  pure def isEmitted(c: Contract, name: int): bool = name <= c.prices

  // fraktor-added: the promises to the reader of the output and to the consumer.
  pure def contractHolds(c: Contract): bool = and {
    not(c.opened) implies c.offered == 0,
    c.prices <= c.offered,
    c.lastPrice == c.prices,
    c.asked == c.outside + askedByFlow(c),
    c.answered <= c.asked,
    c.asked - c.answered < BATCH_SIZE,
    c.answered % BATCH_SIZE == 0,
    c.prices <= c.answered,
    c.answered - c.prices <= c.outside,
    newestFirst(c.firstAnswer, c.secondAnswer),
    newestFirst(c.secondAnswer, c.thirdAnswer),
    newestFirst(c.firstAnswer, c.thirdAnswer),
    isEmitted(c, c.firstAnswer) and isEmitted(c, c.secondAnswer) and isEmitted(c, c.thirdAnswer),
    c.completed == (c.sourceEnded and c.prices == c.offered),
  }
}
