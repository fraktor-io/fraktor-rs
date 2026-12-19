// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of VirtualPublisher (Sink.asPublisher(fanout = false))
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:473-536
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:88-109
module virtual_publisher {
  // AtomicReference state: "Empty" | "HasSubscriber" | "HasPublisher" | "Inert"
  var vpState: str
  var publisherRegistered: bool
  var realSubscriberCount: int
  var cancellingSubscribed: bool
  var rejectedSubscribers: int
  var timedOut: bool
  var warnLogged: bool

  var duplicateSubscribeViolation: bool
  var postTimeoutAcceptedViolation: bool

  action init: bool = all {
    vpState' = "Empty",
    publisherRegistered' = false,
    realSubscriberCount' = 0,
    cancellingSubscribed' = false,
    rejectedSubscribers' = 0,
    timedOut' = false,
    warnLogged' = false,
    duplicateSubscribeViolation' = false,
    postTimeoutAcceptedViolation' = false,
  }

  // StreamLayout.scala:482-483 — subscriber arrives before registerPublisher.
  action userSubscribeFirst: bool = all {
    vpState == "Empty",
    vpState' = "HasSubscriber",
    publisherRegistered' = publisherRegistered,
    realSubscriberCount' = realSubscriberCount,
    cancellingSubscribed' = cancellingSubscribed,
    rejectedSubscribers' = rejectedSubscribers,
    timedOut' = timedOut,
    warnLogged' = warnLogged,
    duplicateSubscribeViolation' = duplicateSubscribeViolation,
    postTimeoutAcceptedViolation' = postTimeoutAcceptedViolation,
  }

  // StreamLayout.scala:485-488 — subscriber arrives after registerPublisher; attaches once and transitions to Inert.
  action userSubscribeAfterRegister: bool = all {
    vpState == "HasPublisher",
    vpState' = "Inert",
    publisherRegistered' = publisherRegistered,
    realSubscriberCount' = realSubscriberCount + 1,
    cancellingSubscribed' = cancellingSubscribed,
    rejectedSubscribers' = rejectedSubscribers,
    timedOut' = timedOut,
    warnLogged' = warnLogged,
    duplicateSubscribeViolation' = duplicateSubscribeViolation,
    postTimeoutAcceptedViolation' = postTimeoutAcceptedViolation,
  }

  // StreamLayout.scala:490-491 — second subscriber (or subscriber after CancelTermination) is rejected.
  action userSubscribeRejected: bool = all {
    vpState == "HasSubscriber" or vpState == "Inert",
    vpState' = vpState,
    publisherRegistered' = publisherRegistered,
    realSubscriberCount' = realSubscriberCount,
    cancellingSubscribed' = cancellingSubscribed,
    rejectedSubscribers' = rejectedSubscribers + 1,
    timedOut' = timedOut,
    warnLogged' = warnLogged,
    duplicateSubscribeViolation' = duplicateSubscribeViolation,
    postTimeoutAcceptedViolation' = postTimeoutAcceptedViolation,
  }

  // StreamLayout.scala:502-503 — registerPublisher arrives before any subscriber.
  action registerPublisherFirst: bool = all {
    not(publisherRegistered),
    vpState == "Empty",
    vpState' = "HasPublisher",
    publisherRegistered' = true,
    realSubscriberCount' = realSubscriberCount,
    cancellingSubscribed' = cancellingSubscribed,
    rejectedSubscribers' = rejectedSubscribers,
    timedOut' = timedOut,
    warnLogged' = warnLogged,
    duplicateSubscribeViolation' = duplicateSubscribeViolation,
    postTimeoutAcceptedViolation' = postTimeoutAcceptedViolation,
  }

  // StreamLayout.scala:505-507 — registerPublisher arrives after subscriber (user or CancellingSubscriber).
  action registerPublisherAfterSubscribe: bool = all {
    not(publisherRegistered),
    vpState == "HasSubscriber",
    vpState' = "Inert",
    publisherRegistered' = true,
    realSubscriberCount' = if (not(cancellingSubscribed)) realSubscriberCount + 1 else realSubscriberCount,
    cancellingSubscribed' = cancellingSubscribed,
    rejectedSubscribers' = rejectedSubscribers,
    timedOut' = timedOut,
    warnLogged' = warnLogged,
    duplicateSubscribeViolation' = duplicateSubscribeViolation,
    postTimeoutAcceptedViolation' = postTimeoutAcceptedViolation,
  }

  // StreamLayout.scala:520-525 — CancelTermination timeout hits while Empty; attaches CancellingSubscriber.
  action timeoutCancelEmpty: bool = all {
    not(timedOut),
    vpState == "Empty",
    vpState' = "HasSubscriber",
    publisherRegistered' = publisherRegistered,
    realSubscriberCount' = realSubscriberCount,
    cancellingSubscribed' = true,
    rejectedSubscribers' = rejectedSubscribers,
    timedOut' = true,
    warnLogged' = warnLogged,
    duplicateSubscribeViolation' = duplicateSubscribeViolation,
    postTimeoutAcceptedViolation' = postTimeoutAcceptedViolation,
  }

  // StreamLayout.scala:520-525 — CancelTermination timeout hits while HasPublisher; attaches CancellingSubscriber.
  action timeoutCancelWithPublisher: bool = all {
    not(timedOut),
    vpState == "HasPublisher",
    vpState' = "Inert",
    publisherRegistered' = publisherRegistered,
    realSubscriberCount' = realSubscriberCount,
    cancellingSubscribed' = true,
    rejectedSubscribers' = rejectedSubscribers,
    timedOut' = true,
    warnLogged' = warnLogged,
    duplicateSubscribeViolation' = duplicateSubscribeViolation,
    postTimeoutAcceptedViolation' = postTimeoutAcceptedViolation,
  }

  // StreamLayout.scala:526-527 — WarnTermination logs warning without closing subscription slot.
  action timeoutWarn: bool = all {
    not(timedOut),
    vpState == "Empty" or vpState == "HasPublisher",
    vpState' = vpState,
    publisherRegistered' = publisherRegistered,
    realSubscriberCount' = realSubscriberCount,
    cancellingSubscribed' = cancellingSubscribed,
    rejectedSubscribers' = rejectedSubscribers,
    timedOut' = true,
    warnLogged' = true,
    duplicateSubscribeViolation' = duplicateSubscribeViolation,
    postTimeoutAcceptedViolation' = postTimeoutAcceptedViolation,
  }

  // SubscriptionTimeoutMode::Noop leaves the slot and the timeout available.
  action timeoutNoop: bool = all {
    not(timedOut),
    vpState == "Empty" or vpState == "HasPublisher",
    vpState' = vpState,
    publisherRegistered' = publisherRegistered,
    realSubscriberCount' = realSubscriberCount,
    cancellingSubscribed' = false,
    rejectedSubscribers' = rejectedSubscribers,
    timedOut' = false,
    warnLogged' = false,
    duplicateSubscribeViolation' = duplicateSubscribeViolation,
    postTimeoutAcceptedViolation' = postTimeoutAcceptedViolation,
  }

  action idle: bool = all {
    vpState == "Inert",
    publisherRegistered,
    vpState' = vpState,
    publisherRegistered' = publisherRegistered,
    realSubscriberCount' = realSubscriberCount,
    cancellingSubscribed' = cancellingSubscribed,
    rejectedSubscribers' = rejectedSubscribers,
    timedOut' = timedOut,
    warnLogged' = warnLogged,
    duplicateSubscribeViolation' = duplicateSubscribeViolation,
    postTimeoutAcceptedViolation' = postTimeoutAcceptedViolation,
  }

  action step = any {
    userSubscribeFirst,
    userSubscribeAfterRegister,
    userSubscribeRejected,
    registerPublisherFirst,
    registerPublisherAfterSubscribe,
    timeoutCancelEmpty,
    timeoutCancelWithPublisher,
    timeoutWarn,
    timeoutNoop,
    idle,
  }

  // --- Leaf invariants ---

  val atMostOneRealSubscriber: bool = not(duplicateSubscribeViolation) and realSubscriberCount <= 1

  val noRealSubscriberAfterCancelTimeout: bool =
    not(postTimeoutAcceptedViolation) and (cancellingSubscribed implies realSubscriberCount == 0)

  val realSubscriberRequiresPublisher: bool = realSubscriberCount > 0 implies publisherRegistered

  val inertAfterRealSubscription: bool = realSubscriberCount == 1 implies vpState == "Inert"

  val timeoutRecorded = timedOut == (cancellingSubscribed or warnLogged)

  val invariant = and {
    timeoutRecorded,
    atMostOneRealSubscriber,
    noRealSubscriberAfterCancelTimeout,
    realSubscriberRequiresPublisher,
    inertAfterRealSubscription,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugAcceptSecondSubscriber: bool = all {
    vpState == "Inert",
    realSubscriberCount == 1,
    vpState' = "Inert",
    publisherRegistered' = publisherRegistered,
    realSubscriberCount' = realSubscriberCount + 1,
    cancellingSubscribed' = cancellingSubscribed,
    rejectedSubscribers' = rejectedSubscribers,
    timedOut' = timedOut,
    warnLogged' = warnLogged,
    duplicateSubscribeViolation' = true,
    postTimeoutAcceptedViolation' = postTimeoutAcceptedViolation,
  }

  action bugSubscribeAfterCancelTimeout: bool = all {
    cancellingSubscribed,
    vpState' = "Inert",
    publisherRegistered' = true,
    realSubscriberCount' = 1,
    cancellingSubscribed' = cancellingSubscribed,
    rejectedSubscribers' = rejectedSubscribers,
    timedOut' = timedOut,
    warnLogged' = warnLogged,
    duplicateSubscribeViolation' = duplicateSubscribeViolation,
    postTimeoutAcceptedViolation' = true,
  }

  action bugDeliverOnSubscribeWithoutPublisher: bool = all {
    not(publisherRegistered),
    vpState == "Empty",
    vpState' = "Inert",
    publisherRegistered' = false,
    realSubscriberCount' = 1,
    cancellingSubscribed' = cancellingSubscribed,
    rejectedSubscribers' = rejectedSubscribers,
    timedOut' = timedOut,
    warnLogged' = warnLogged,
    duplicateSubscribeViolation' = duplicateSubscribeViolation,
    postTimeoutAcceptedViolation' = postTimeoutAcceptedViolation,
  }

  action bugKeepPublisherStateAfterSubscribe: bool = all {
    vpState == "HasPublisher",
    vpState' = "HasPublisher",
    publisherRegistered' = publisherRegistered,
    realSubscriberCount' = realSubscriberCount + 1,
    cancellingSubscribed' = cancellingSubscribed,
    rejectedSubscribers' = rejectedSubscribers,
    timedOut' = timedOut,
    warnLogged' = warnLogged,
    duplicateSubscribeViolation' = duplicateSubscribeViolation,
    postTimeoutAcceptedViolation' = postTimeoutAcceptedViolation,
  }

  // Mutant step for Apalache negative-control verification
  action mutantStep: bool = any { step, bugAcceptSecondSubscriber }

  // --- Positive witness runs ---

  run subscribeBeforeRegisterAttachesOnceTest =
    init
      .then(userSubscribeFirst)
      .then(registerPublisherAfterSubscribe)
      .then(userSubscribeRejected)
      .then(idle)
      .expect(and {
        invariant,
        realSubscriberCount == 1,
        rejectedSubscribers == 1,
        vpState == "Inert",
      })

  run registerBeforeSubscribeAttachesOnceTest =
    init
      .then(registerPublisherFirst)
      .then(userSubscribeAfterRegister)
      .then(userSubscribeRejected)
      .expect(and {
        invariant,
        realSubscriberCount == 1,
        rejectedSubscribers == 1,
        vpState == "Inert",
      })

  run cancelTimeoutBeforeRegisterRejectsLaterUserTest =
    init
      .then(timeoutCancelEmpty)
      .then(registerPublisherAfterSubscribe)
      .then(userSubscribeRejected)
      .expect(and {
        invariant,
        cancellingSubscribed,
        realSubscriberCount == 0,
        rejectedSubscribers == 1,
      })

  run cancelTimeoutAfterRegisterRejectsLaterUserTest =
    init
      .then(registerPublisherFirst)
      .then(timeoutCancelWithPublisher)
      .then(userSubscribeRejected)
      .expect(and {
        invariant,
        cancellingSubscribed,
        realSubscriberCount == 0,
        rejectedSubscribers == 1,
      })

  run warnTimeoutAllowsSubsequentSubscriptionTest =
    init
      .then(registerPublisherFirst)
      .then(timeoutWarn)
      .then(userSubscribeAfterRegister)
      .expect(and {
        invariant,
        warnLogged,
        realSubscriberCount == 1,
      })

  run noopBeforeRegisterTest =
    init
      .then(timeoutNoop)
      .then(registerPublisherFirst)
      .then(userSubscribeAfterRegister)
      .expect(invariant and not(timedOut) and realSubscriberCount == 1)

  run noopBeforeCancelTest =
    init
      .then(timeoutNoop)
      .then(timeoutCancelEmpty)
      .then(registerPublisherAfterSubscribe)
      .expect(invariant and cancellingSubscribed and vpState == "Inert")

  run noopBeforeWarnTest =
    init
      .then(registerPublisherFirst)
      .then(timeoutNoop)
      .then(timeoutWarn)
      .expect(invariant and warnLogged)

  // --- Negative-control runs ---

  run bugAcceptSecondSubscriberTest =
    init
      .then(registerPublisherFirst)
      .then(userSubscribeAfterRegister)
      .then(bugAcceptSecondSubscriber)
      .expect(not(atMostOneRealSubscriber) and not(invariant))

  run bugSubscribeAfterCancelTimeoutTest =
    init
      .then(registerPublisherFirst)
      .then(timeoutCancelWithPublisher)
      .then(bugSubscribeAfterCancelTimeout)
      .expect(not(noRealSubscriberAfterCancelTimeout) and not(invariant))

  run bugDeliverOnSubscribeWithoutPublisherTest =
    init
      .then(bugDeliverOnSubscribeWithoutPublisher)
      .expect(not(realSubscriberRequiresPublisher) and not(invariant))

  run bugKeepPublisherStateAfterSubscribeTest =
    init
      .then(registerPublisherFirst)
      .then(bugKeepPublisherStateAfterSubscribe)
      .expect(not(inertAfterRealSubscription) and not(invariant))
}
