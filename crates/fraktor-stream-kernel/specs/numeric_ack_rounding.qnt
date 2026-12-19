// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Classic `Sink.actorRefWithBackpressure` acknowledged by a numeric value (#1898). The stage
// compares the configured Long with a Float reply by Scala's `==`, which rounds the Long to Float
// once (`BoxesRunTime.equalsNumNum`); rounding it through Double first picks the other neighbour.
// Values are exact integers in [2^62, 2^63), where Float and Double have fixed spacings.
module numeric_ack_rounding {
  // 2^62 + 2^38 + 1: directly rounded to Float it is UPPER_FLOAT, through Double LOWER_FLOAT
  pure val CONFIGURED_LONG = 4611686293305294849
  pure val LOWER_FLOAT = 4611686018427387904
  pure val UPPER_FLOAT = 4611686568183201792
  pure val FLOAT_SPACING = 549755813888
  pure val DOUBLE_SPACING = 1024
  pure val NO_REPLY = 0

  // the multiple of `spacing` nearest to `n`, the even multiple on a tie
  pure def roundToGrid(n: int, spacing: int): int = {
    val low = n / spacing
    val offset = n % spacing
    if (2 * offset > spacing or (2 * offset == spacing and low % 2 == 1)) (low + 1) * spacing
    else low * spacing
  }

  // ActorRefBackpressureSinkStage.scala:56 — `ackMessage == msg` with a Long ack and a Float reply
  pure def acknowledges(reply: int): bool = reply == roundToGrid(CONFIGURED_LONG, FLOAT_SPACING)

  var sentElements: int
  var completeSent: int
  var lastReply: int
  // the last reply that advanced the sink, NO_REPLY before any
  var acceptedReply: int

  // the init message is acked; one element and the completion are pending
  action init = all { sentElements' = 0, completeSent' = 0, lastReply' = NO_REPLY, acceptedReply' = NO_REPLY }

  action targetReplies(value: int): bool = all {
    completeSent == 0,
    lastReply' = value,
    if (acknowledges(value))
      all { sentElements' = 1, completeSent' = sentElements, acceptedReply' = value }
    else
      all { sentElements' = sentElements, completeSent' = completeSent, acceptedReply' = acceptedReply },
  }

  // Only exact binary32 values are replies: the replay sends `lastReply` as an `f32`.
  action step = nondet value = Set(LOWER_FLOAT, UPPER_FLOAT).oneOf()
    targetReplies(value)

  val onlyTheDirectlyRoundedReplyAdvances =
    acceptedReply == NO_REPLY or acceptedReply == roundToGrid(CONFIGURED_LONG, FLOAT_SPACING)
  val completesAfterTheElement = completeSent <= sentElements and sentElements <= 1
  val invariant = and { onlyTheDirectlyRoundedReplyAdvances, completesAfterTheElement }

  run directlyRoundedFloatAcknowledgesTest =
    init
      .expect(roundToGrid(roundToGrid(CONFIGURED_LONG, DOUBLE_SPACING), FLOAT_SPACING) == LOWER_FLOAT)
      .then(targetReplies(LOWER_FLOAT))
      .expect(and { invariant, sentElements == 0, completeSent == 0 })
      .then(targetReplies(UPPER_FLOAT))
      .expect(and { invariant, sentElements == 1, completeSent == 0 })
      .then(targetReplies(LOWER_FLOAT))
      .expect(and { invariant, sentElements == 1, completeSent == 0 })
      .then(targetReplies(UPPER_FLOAT))
      .expect(and { invariant, sentElements == 1, completeSent == 1 })
}
