// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Pekko v2.0.0 actor-typed/src/main/resources/reference.conf:30-31,
// Props.scala:213, PropsAdapter.scala:34-41, and Mailbox.scala:412.
// Typed actors without an explicit mailbox resolve pekko.actor.typed.default-mailbox
// to SingleConsumerOnlyUnboundedMailbox (unbounded FIFO, no MultipleConsumerSemantics),
// while explicit selection, config overrides, and classic default stay shareable.
module typed_default_mailbox {
  type Command =
    | Init
    | TypedDefaultNormal
    | TypedDefaultBalancing
    | TypedExplicitUnboundedBalancing
    | TypedExplicitBoundedBalancing
    | TypedOverrideUnboundedBalancing
    | ClassicDefaultBalancing
    | Deliver

  var lastAction: Command
  var accepted: bool
  var bounded: bool
  var received: List[int]
  var overflow: List[int]

  action init = all {
    lastAction' = Init,
    accepted' = false,
    bounded' = false,
    received' = [],
    overflow' = [],
  }

  action selectCase(cmd: Command, allow: bool, limit: bool): bool = all {
    lastAction == Init,
    lastAction' = cmd,
    accepted' = allow,
    bounded' = limit,
    received' = [],
    overflow' = [],
  }

  action deliver = all {
    lastAction != Init and lastAction != Deliver,
    lastAction' = Deliver,
    accepted' = accepted,
    bounded' = bounded,
    received' = if (not(accepted)) [] else if (bounded) [1] else [1, 2],
    overflow' = if (not(accepted)) [] else if (bounded) [2] else [],
  }

  action step = any {
    selectCase(TypedDefaultNormal, true, false),
    selectCase(TypedDefaultBalancing, false, false),
    selectCase(TypedExplicitUnboundedBalancing, true, false),
    selectCase(TypedExplicitBoundedBalancing, true, true),
    selectCase(TypedOverrideUnboundedBalancing, true, false),
    selectCase(ClassicDefaultBalancing, true, false),
    deliver,
  }

  val invariant = all {
    (lastAction == TypedDefaultNormal) implies (accepted and not(bounded)),
    (lastAction == TypedDefaultBalancing) implies (not(accepted) and not(bounded)),
    (lastAction == TypedExplicitUnboundedBalancing) implies (accepted and not(bounded)),
    (lastAction == TypedExplicitBoundedBalancing) implies (accepted and bounded),
    (lastAction == TypedOverrideUnboundedBalancing) implies (accepted and not(bounded)),
    (lastAction == ClassicDefaultBalancing) implies (accepted and not(bounded)),
    (lastAction == Deliver and not(accepted)) implies (received == [] and overflow == []),
    (lastAction == Deliver and accepted and not(bounded)) implies (received == [1, 2] and overflow == []),
    (lastAction == Deliver and accepted and bounded) implies (received == [1] and overflow == [2]),
  }

  run typedDefaultNormalTest =
    init
      .then(selectCase(TypedDefaultNormal, true, false))
      .then(deliver)
      .expect(accepted and received == [1, 2] and overflow == [])

  run typedDefaultBalancingTest =
    init
      .then(selectCase(TypedDefaultBalancing, false, false))
      .then(deliver)
      .expect(not(accepted) and received == [] and overflow == [])

  run typedExplicitUnboundedBalancingTest =
    init
      .then(selectCase(TypedExplicitUnboundedBalancing, true, false))
      .then(deliver)
      .expect(accepted and received == [1, 2] and overflow == [])

  run typedExplicitBoundedBalancingTest =
    init
      .then(selectCase(TypedExplicitBoundedBalancing, true, true))
      .then(deliver)
      .expect(accepted and received == [1] and overflow == [2])

  run typedOverrideUnboundedBalancingTest =
    init
      .then(selectCase(TypedOverrideUnboundedBalancing, true, false))
      .then(deliver)
      .expect(accepted and received == [1, 2] and overflow == [])

  run classicDefaultBalancingTest =
    init
      .then(selectCase(ClassicDefaultBalancing, true, false))
      .then(deliver)
      .expect(accepted and received == [1, 2] and overflow == [])
}
