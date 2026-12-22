// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The value rule of a numeric acknowledgement of Classic `Sink.actorRefWithBackpressure` (#1898).
// `ackMessage == msg` (`ActorRefBackpressureSinkStage.scala:56`) compares two boxed numbers with
// `BoxesRunTime.equalsNumNum`, in the wider of their types. A value is a class that every kind
// can hold exactly: NaN equals nothing, the two zeros are equal across every precision, and a
// finite value is equal to the same value of any kind. An integer has one zero and no NaN.
// Rounding a Long to a float is `numeric_ack_rounding.qnt`; the reply that carries the very box
// the stage holds is outside the value rule.
module numeric_ack_values {
  type Kind = Integer | Float | Double
  type Value = Nan | PositiveZero | NegativeZero | Finite(int)
  type Ack = { kind: Kind, value: Value }

  pure val ONE = Finite(1)
  pure val MINUS_THREE = Finite(-3)
  pure val NO_REPLY: Ack = { kind: Integer, value: Finite(0) }

  pure def isZero(value: Value): bool = match value {
    | PositiveZero => true
    | NegativeZero => true
    | _ => false
  }

  // ActorRefBackpressureSinkStage.scala:56 with `BoxesRunTime.equalsNumNum`
  pure def matchesValue(configured: Ack, reply: Ack): bool = match configured.value {
    | Nan => false
    | Finite(c) => match reply.value {
      | Finite(r) => c == r
      | _ => false
    }
    | _ => isZero(reply.value)
  }

  pure def holds(ack: Ack): bool = match ack.kind {
    | Integer => match ack.value {
      | Nan => false
      | NegativeZero => false
      | _ => true
    }
    | _ => true
  }

  pure val VALUES = Set(Nan, PositiveZero, NegativeZero, ONE, MINUS_THREE)
  pure val ACKS = tuples(Set(Integer, Float, Double), VALUES).map(p => { kind: p._1, value: p._2 }).filter(holds)

  var configured: Ack
  var sentElements: int
  var completeSent: int
  var lastReply: Ack
  // every reply that advanced the sink
  var acceptedReplies: Set[Ack]

  // the init message is acked; one element and the completion are pending
  action initWith(ack: Ack): bool = all {
    configured' = ack,
    sentElements' = 0,
    completeSent' = 0,
    lastReply' = NO_REPLY,
    acceptedReplies' = Set(),
  }

  action init = nondet ack = ACKS.oneOf() initWith(ack)

  action targetReplies(reply: Ack): bool = all {
    completeSent == 0,
    configured' = configured,
    lastReply' = reply,
    if (matchesValue(configured, reply))
      all { sentElements' = 1, completeSent' = sentElements, acceptedReplies' = acceptedReplies.union(Set(reply)) }
    else
      all { sentElements' = sentElements, completeSent' = completeSent, acceptedReplies' = acceptedReplies },
  }

  action step = nondet reply = ACKS.oneOf() targetReplies(reply)

  val nanNeverAdvances = acceptedReplies.forall(reply => configured.value != Nan and reply.value != Nan)
  val zeroOnlyMatchesZero = acceptedReplies.forall(reply => isZero(reply.value) == isZero(configured.value))
  val finiteMatchesTheSameValue = acceptedReplies.forall(reply => match reply.value {
    | Finite(r) => configured.value == Finite(r)
    | _ => true
  })
  val completesAfterTheElement = completeSent <= sentElements and sentElements <= 1
  val invariant = and { nanNeverAdvances, zeroOnlyMatchesZero, finiteMatchesTheSameValue, completesAfterTheElement }

  // Float -0.0 against every kind: NaN and a different finite value are ignored, the zeros of
  // Double and Long are equal.
  run floatZeroAcrossKindsTest =
    initWith({ kind: Float, value: NegativeZero })
      .then(targetReplies({ kind: Double, value: Nan }))
      .expect(and { invariant, sentElements == 0, completeSent == 0 })
      .then(targetReplies({ kind: Float, value: Nan }))
      .expect(and { invariant, sentElements == 0, completeSent == 0 })
      .then(targetReplies({ kind: Integer, value: ONE }))
      .expect(and { invariant, sentElements == 0, completeSent == 0 })
      .then(targetReplies({ kind: Double, value: PositiveZero }))
      .expect(and { invariant, sentElements == 1, completeSent == 0 })
      .then(targetReplies({ kind: Integer, value: PositiveZero }))
      .expect(and { invariant, sentElements == 1, completeSent == 1 })

  // Double -3.0 against every kind.
  run doubleFiniteAcrossKindsTest =
    initWith({ kind: Double, value: MINUS_THREE })
      .then(targetReplies({ kind: Float, value: Nan }))
      .expect(and { invariant, sentElements == 0, completeSent == 0 })
      .then(targetReplies({ kind: Double, value: ONE }))
      .expect(and { invariant, sentElements == 0, completeSent == 0 })
      .then(targetReplies({ kind: Integer, value: PositiveZero }))
      .expect(and { invariant, sentElements == 0, completeSent == 0 })
      .then(targetReplies({ kind: Float, value: MINUS_THREE }))
      .expect(and { invariant, sentElements == 1, completeSent == 0 })
      .then(targetReplies({ kind: Integer, value: MINUS_THREE }))
      .expect(and { invariant, sentElements == 1, completeSent == 1 })

  // Long 0 against every kind: both zeros of both floats are equal to it.
  run integerZeroAcrossKindsTest =
    initWith({ kind: Integer, value: PositiveZero })
      .then(targetReplies({ kind: Float, value: Nan }))
      .expect(and { invariant, sentElements == 0, completeSent == 0 })
      .then(targetReplies({ kind: Integer, value: ONE }))
      .expect(and { invariant, sentElements == 0, completeSent == 0 })
      .then(targetReplies({ kind: Double, value: NegativeZero }))
      .expect(and { invariant, sentElements == 1, completeSent == 0 })
      .then(targetReplies({ kind: Float, value: NegativeZero }))
      .expect(and { invariant, sentElements == 1, completeSent == 1 })

  // A NaN acknowledgement never advances, whatever the reply's kind.
  run nanNeverAdvancesTest =
    initWith({ kind: Double, value: Nan })
      .then(targetReplies({ kind: Double, value: Nan }))
      .expect(and { invariant, sentElements == 0, completeSent == 0 })
      .then(targetReplies({ kind: Float, value: Nan }))
      .expect(and { invariant, sentElements == 0, completeSent == 0 })
      .then(targetReplies({ kind: Double, value: PositiveZero }))
      .expect(and { invariant, sentElements == 0, completeSent == 0 })
}
