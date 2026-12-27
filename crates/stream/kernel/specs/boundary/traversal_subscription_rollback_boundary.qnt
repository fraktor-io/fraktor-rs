// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Contract of direct traversal subscription tracking (`PendingSubscriptions` and `RetainedPublisher`):
// committing a traversal keeps its direct subscriptions active and allows late virtual-publisher subscribers;
// aborting on a later attachment or island startup failure cancels every direct subscription of this traversal,
// releases its retention, rejects late virtual-publisher subscribers, and leaves unrelated running streams intact.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:486-596, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:829-875, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:899-921, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:931-963, stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:473-536
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/ActorMaterializerSpec.scala:114-134
// Differences: fraktor adds PendingSubscriptions and RetainedPublisher to roll back direct traversal subscriptions on failure without disturbing unrelated streams.
module traversal_subscription_rollback_rules {
  // fraktor-added: flags recording whether any rollback, retention, late-subscriber, commit, or isolation promise was broken.
  type Contract = {
    leakedAborted: bool,
    acceptedLateAfterAbort: bool,
    harmedUnrelated: bool,
    harmedCommitted: bool,
  }

  // fraktor-added: initial clean contract state before any traversal completes.
  pure val initial: Contract = {
    leakedAborted: false,
    acceptedLateAfterAbort: false,
    harmedUnrelated: false,
    harmedCommitted: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:583-594
  pure def recordCommit(
    c: Contract,
    hasDirect: bool,
    directActive: bool,
    retentionExact: bool,
    unrelatedIntact: bool,
  ): Contract = {
    leakedAborted: c.leakedAborted,
    acceptedLateAfterAbort: c.acceptedLateAfterAbort,
    harmedUnrelated: c.harmedUnrelated or not(unrelatedIntact),
    harmedCommitted: c.harmedCommitted or (hasDirect and not(directActive)) or not(retentionExact),
  }

  // fraktor-added: rollback must cancel every direct subscription of this traversal, release its retention, and spare unrelated streams.
  pure def recordAbort(
    c: Contract,
    hasDirect: bool,
    directCancelled: bool,
    retentionReleased: bool,
    unrelatedIntact: bool,
  ): Contract = {
    leakedAborted: c.leakedAborted or (hasDirect and not(directCancelled)) or not(retentionReleased),
    acceptedLateAfterAbort: c.acceptedLateAfterAbort,
    harmedUnrelated: c.harmedUnrelated or not(unrelatedIntact),
    harmedCommitted: c.harmedCommitted,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:499-516
  pure def recordLateSubscribe(
    c: Contract,
    mustReject: bool,
    accepted: bool,
    retentionExact: bool,
    unrelatedIntact: bool,
  ): Contract = {
    leakedAborted: c.leakedAborted or (mustReject and not(retentionExact)),
    acceptedLateAfterAbort: c.acceptedLateAfterAbort or (mustReject and accepted),
    harmedUnrelated: c.harmedUnrelated or not(unrelatedIntact),
    harmedCommitted: c.harmedCommitted or (not(mustReject) and (not(accepted) or not(retentionExact))),
  }

  // fraktor-added: all rollback, retention, late-subscriber, commit, and isolation promises hold.
  pure def contractHolds(c: Contract): bool = and {
    not(c.leakedAborted),
    not(c.acceptedLateAfterAbort),
    not(c.harmedUnrelated),
    not(c.harmedCommitted),
  }
}
