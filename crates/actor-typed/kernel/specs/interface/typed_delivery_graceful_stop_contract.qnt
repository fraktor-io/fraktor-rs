// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Graceful stop of a Reliable Delivery consumer controller with `DeliverThenStop`: it delivers what
// it holds, waits for each confirmation, stops, and acknowledges its last confirmation (#433).
//
// Pekko v2.0.0 source (commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
// - actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ConsumerControllerSpec.scala:517-560
//   ("support graceful stopping")
// - actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/ConsumerController.scala:137
// and in actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal:
// - ConsumerControllerImpl.scala:173-178 (before `Start`), :211-226 (`Start` keeps the wish to stop),
//   :564-605 (the last confirmation), :700-709 (`receiveDeliverThenStop`), :737-741 (`postStop`)
// - ProducerControllerImpl.scala:426-433, :499-512 (when the producer is asked for a message)
//
// Added by fraktor: a window of four messages. No message is lost, and no timer fires
// (`typed_delivery_retry_contract.qnt` covers both).
module typed_delivery_graceful_stop {
  pure val WINDOW: int = 4

  pure def max(a: int, b: int): int = if (a > b) a else b

  var started: bool
  var stopping: bool
  var stopped: bool
  // Last sequence that the producer sent.
  var sent: int
  // Highest sequence that the producer may send.
  var limit: int
  // Highest sequence that the consumer controller requested.
  var window: int
  // Sequence that waits for its confirmation; 0 when there is none.
  var delivered: int
  var confirmed: int
  // Sequences of the `Ack` messages that reached the producer controller.
  var acks: List[int]

  action init = all {
    started' = false, stopping' = false, stopped' = false,
    sent' = 0, limit' = 1, window' = 0, delivered' = 0, confirmed' = 0, acks' = [],
  }

  // ConsumerControllerImpl.scala:158-171, 379-391, 607-629: a message is stashed before `Start` and
  // while another one is in flight. The first one opens the window when it is delivered.
  action send = all {
    not(stopped),
    sent < limit,
    val seq = sent + 1
    val opens = started and seq == 1
    all {
      sent' = seq,
      window' = if (opens) WINDOW else window,
      limit' = if (opens) max(limit, WINDOW) else limit,
      delivered' = if (started and delivered == 0) seq else delivered,
      started' = started, stopping' = stopping, stopped' = stopped, confirmed' = confirmed, acks' = acks,
    },
  }

  action start = all {
    not(started),
    not(stopped),
    started' = true,
    window' = if (sent > 0) WINDOW else window,
    limit' = if (sent > 0) max(limit, WINDOW) else limit,
    delivered' = sent,
    stopping' = stopping, stopped' = stopped, sent' = sent, confirmed' = confirmed, acks' = acks,
  }

  // ConsumerControllerImpl.scala:173-178, 700-709. `postStop` acknowledges the last confirmation when
  // a producer controller is known.
  action deliverThenStop = all {
    not(stopping),
    not(stopped),
    val drained = sent == confirmed
    all {
      stopping' = not(drained),
      stopped' = drained,
      acks' = if (drained and sent > 0) [confirmed] else acks,
      started' = started, sent' = sent, limit' = limit, window' = window,
      delivered' = delivered, confirmed' = confirmed,
    },
  }

  // ConsumerControllerImpl.scala:564-605. When this was the last message, `postStop` still acknowledges
  // the confirmation before it, and the callback of `Behaviors.stopped` this one.
  action confirm = all {
    delivered > 0,
    val seq = delivered
    val extended = if (seq != 1 and window - seq == WINDOW / 2) window + WINDOW / 2 else window
    val ends = stopping and seq == sent
    all {
      confirmed' = seq,
      window' = extended,
      limit' = max(limit, extended),
      stopped' = ends,
      stopping' = (stopping and not(ends)),
      delivered' = if (seq < sent) seq + 1 else 0,
      acks' = if (ends) [confirmed, seq] else acks,
      started' = started, sent' = sent,
    },
  }

  action staysStopped = all {
    stopped,
    started' = started, stopping' = stopping, stopped' = stopped, sent' = sent, limit' = limit,
    window' = window, delivered' = delivered, confirmed' = confirmed, acks' = acks,
  }

  action step = any { send, start, deliverThenStop, confirm, staysStopped }

  // Without the wish to stop until a second message is held, a walk reaches a stash that is delivered first.
  action laterStopStep = any {
    send,
    start,
    all { sent >= confirmed + 2, deliverThenStop },
    confirm,
    staysStopped,
  }

  val invariant = and {
    confirmed <= sent,
    sent <= limit,
    limit <= confirmed + WINDOW,
    delivered == 0 or delivered == confirmed + 1,
    started implies (delivered == 0 iff confirmed == sent),
    not(started) implies (delivered == 0 and confirmed == 0 and sent <= 1),
    not(stopping and stopped),
    // Nothing that arrived is left behind, and the last confirmation is acknowledged.
    stopped implies (confirmed == sent and delivered == 0),
    stopped and sent > 0 implies (acks.length() > 0 and acks[acks.length() - 1] == sent),
    not(stopped) implies acks == [],
    stopping implies confirmed < sent,
  }

  // ConsumerControllerSpec.scala:517-560
  run gracefulStopTest = init
    .then(start).then(send).then(confirm)
    .then(send).expect(delivered == 2)
    .then(send).then(send)
    .then(deliverThenStop).expect(stopping and not(stopped) and delivered == 2)
    .then(confirm).expect(delivered == 3)
    .then(send)
    .then(confirm).then(confirm).expect(delivered == 5 and acks == [])
    .then(confirm).expect(stopped and acks == [4, 5] and invariant)

  run stopBeforeStartTest = init
    .then(send).then(deliverThenStop).expect(stopping)
    .then(start).expect(delivered == 1)
    .then(confirm).expect(stopped and acks == [0, 1] and invariant)

  run stopWithNothingHeldTest = init
    .then(deliverThenStop).expect(stopped and acks == [] and invariant)

  run stopWhenAllConfirmedTest = init
    .then(start).then(send).then(confirm)
    .then(deliverThenStop).expect(stopped and acks == [1] and invariant)
}
