// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Reliable Delivery with `only-flow-control`: a lost message is not sent again, a gap is accepted, and a
// repeated request opens a new window after everything that was sent (#433).
//
// Pekko v2.0.0 source (commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
// - actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ConsumerControllerSpec.scala:673-705
//   ("accept lost message") and ProducerControllerSpec.scala:311-347 ("not resend last lost
//   SequencedMessage when receiving Request")
// and in actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal:
// - ConsumerControllerImpl.scala:310-345 (a gap is delivered), :373-391 (any message of a new producer
//   connects), :564-592 (confirmation), :607-629 (stash), :722-735 (`retryRequest`)
// - ProducerControllerImpl.scala:417-433 (`onMsg`), :463-523 (`receiveRequest` with
//   `supportResend = false`), :696-712 (`receiveRegisterConsumer`)
//
// Added by fraktor: a window of four messages. The very first message is not lost, because the producer
// controller sends it again until the first request tells it not to
// (`typed_delivery_retry_contract.qnt`).
module typed_delivery_only_flow_control {
  pure val WINDOW: int = 4

  type Asked = { confirmed: int, through: int, viaTimeout: bool }
  // Producer controller: last sequence sent, highest one allowed, and whether the producer was asked.
  type Demand = { sent: int, limit: int, open: bool }

  // ProducerControllerImpl.scala:486-512
  pure def receiveRequest(d: Demand, asked: Asked): Demand = {
    val following = d.sent + 1
    val through =
      if (asked.through <= following) following + (asked.through - asked.confirmed) else asked.through
    if (through > d.limit) { ...d, limit: through, open: d.open or through > following } else d
  }

  pure def afterRequests(d: Demand, requests: List[Asked]): Demand =
    if (requests.length() > 0) receiveRequest(d, requests[0]) else d

  // ProducerControllerImpl.scala:426-433
  pure def afterMessage(d: Demand): Demand =
    { ...d, sent: d.sent + 1, open: d.sent + 1 < d.limit }

  var demand: Demand
  // The sequence that the producer controller marks as the first one of the consumer controller.
  var first: int
  // Whether the message in flight carries that mark.
  var marked: bool
  // Last sequence that was handed to the consumer; 0 for a new consumer controller.
  var received: int
  // Sequence that waits for its confirmation; 0 when there is none.
  var delivered: int
  var confirmed: int
  // Highest sequence that the consumer controller requested.
  var window: int
  var stash: List[int]
  // The request that the last step sent.
  var asked: List[Asked]

  action init = all {
    demand' = { sent: 0, limit: 1, open: true },
    first' = 1, marked' = false, received' = 0, delivered' = 0, confirmed' = 0, window' = 0,
    stash' = [], asked' = [],
  }

  action send = all {
    demand.open,
    val seq = demand.sent + 1
    val connects = received == 0
    val opened = seq - 1 + WINDOW
    val requests = if (connects) [{ confirmed: 0, through: opened, viaTimeout: false }] else []
    val waits = delivered > 0
    all {
      demand' = afterRequests(afterMessage(demand), requests),
      asked' = requests,
      window' = if (connects) opened else window,
      marked' = if (waits) marked else seq == first,
      received' = if (waits) received else seq,
      delivered' = if (waits) delivered else seq,
      stash' = if (waits and stash.length() < WINDOW) stash.append(seq) else stash,
      first' = first, confirmed' = confirmed,
    },
  }

  action lose = all {
    demand.open,
    demand.sent > 0,
    demand' = afterMessage(demand),
    asked' = [],
    first' = first, marked' = marked, received' = received, delivered' = delivered,
    confirmed' = confirmed, window' = window, stash' = stash,
  }

  action confirm = all {
    delivered > 0,
    val seq = delivered
    val extends = not(marked) and window - seq == WINDOW / 2
    val requested = if (extends) window + WINDOW / 2 else window
    val requests =
      if (marked or extends) [{ confirmed: seq, through: requested, viaTimeout: false }] else []
    val following = if (stash.length() > 0) stash[0] else 0
    all {
      demand' = afterRequests(demand, requests),
      asked' = requests,
      window' = requested,
      confirmed' = seq,
      marked' = following == first,
      delivered' = following,
      received' = if (following > 0) following else received,
      stash' = if (stash.length() > 0) stash.tail() else stash,
      first' = first,
    },
  }

  // ConsumerControllerImpl.scala:722-735: before any message arrived there is nobody to ask.
  action retry = all {
    delivered == 0,
    val requested = if (received > 0) received + WINDOW / 2 else window
    val requests =
      if (received > 0) [{ confirmed: confirmed, through: requested, viaTimeout: true }] else []
    all {
      demand' = afterRequests(demand, requests),
      asked' = requests,
      window' = requested,
      first' = first, marked' = marked, received' = received, delivered' = delivered,
      confirmed' = confirmed, stash' = stash,
    },
  }

  // The consumer controller stops, and a new one with the same settings registers.
  action replace = all {
    received > 0,
    demand.open,
    demand' = demand,
    first' = demand.sent + 1,
    marked' = false, received' = 0, delivered' = 0, confirmed' = 0, window' = 0,
    stash' = [], asked' = [],
  }

  action step = any { send, lose, confirm, retry, replace }

  val invariant = and {
    demand.open iff demand.sent < demand.limit,
    demand.limit <= demand.sent + 1 + WINDOW,
    received <= demand.sent,
    delivered == 0 or delivered == received,
    confirmed <= received,
    first <= demand.sent + 1,
    stash.length() <= WINDOW,
    delivered == 0 implies stash == [],
    // A connected consumer controller that asks again always gets another message.
    asked.length() > 0 and asked[0].viaTimeout implies demand.open,
  }

  // ConsumerControllerSpec.scala:673-705
  run acceptLostMessageTest = init
    .then(send).expect(asked == [{ confirmed: 0, through: 4, viaTimeout: false }])
    .then(confirm).expect(asked == [{ confirmed: 1, through: 4, viaTimeout: false }])
    .then(lose)
    .then(send).expect(delivered == 3)
    .then(confirm).expect(confirmed == 3 and asked == [])
    .then(lose).expect(not(demand.open))
    .then(retry).expect(demand == { sent: 4, limit: 7, open: true } and invariant)

  // ProducerControllerSpec.scala:311-347
  run doesNotResendTest = init
    .then(send).then(confirm).then(send).then(confirm)
    .then(lose).then(lose)
    .then(retry).expect(delivered == 0 and asked == [{ confirmed: 2, through: 4, viaTimeout: true }])
    .then(send).expect(delivered == 5 and invariant)

  // ConsumerControllerImpl.scala:376, 565-575
  run lostFirstOfReplacementTest = init
    .then(send).then(confirm)
    .then(replace).then(lose)
    .then(send).expect(delivered == 3 and not(marked) and window == 6)
    .then(confirm).expect(asked == [] and invariant)
}
