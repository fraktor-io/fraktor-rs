// spec-kind: interface
// FraktorSpec's TestEventListener subscription (Pekko v2.0.0,
// TestEventListener.scala:564-580) and EventFilter matching
// (TestEventListenerSpec.scala:23-71). Actions observe the system at idle.
// The driver's stop checks that the unsubscriber removes the DeadLetter channel.
module dead_letter_warning_subscription {
  type Phase = BeforeStart | Listening | Stopped
  type FilterKind = NoFilter | ClassicError | TypedAnError | NoCauseError | ClassicWarning
  type EventKind = NoEvent | ErrorNoCause | ErrorAnError | ErrorAnotherError | WarningNoCause | WarningAnError

  type Subscription = {
    phase: Phase,
    directSent: int,
    routedSent: int,
    directWarnings: int,
    routedWarnings: int,
    removed: bool,
    activeFilter: FilterKind,
    lastEvent: EventKind,
    lastMatched: bool,
    filterMatched: int,
    filterPassed: int,
  }

  var subscription: Subscription

  pure def filterMatches(f: FilterKind, e: EventKind): bool = match f {
    | NoFilter => false
    | ClassicError => match e {
      | ErrorNoCause => true
      | ErrorAnError => true
      | ErrorAnotherError => true
      | WarningNoCause => false
      | WarningAnError => false
      | NoEvent => false
    }
    | TypedAnError => match e {
      | ErrorAnError => true
      | _ => false
    }
    | NoCauseError => match e {
      | ErrorNoCause => true
      | ErrorAnError => true
      | ErrorAnotherError => true
      | WarningNoCause => false
      | WarningAnError => false
      | NoEvent => false
    }
    | ClassicWarning => match e {
      | WarningNoCause => true
      | WarningAnError => true
      | _ => false
    }
  }

  action init = subscription' = {
    phase: BeforeStart, directSent: 0, routedSent: 0,
    directWarnings: 0, routedWarnings: 0, removed: false,
    activeFilter: NoFilter, lastEvent: NoEvent, lastMatched: false,
    filterMatched: 0, filterPassed: 0,
  }

  action start = all {
    subscription.phase == BeforeStart,
    subscription' = { ...subscription, phase: Listening },
  }

  action publishDirect = all {
    subscription.phase == Listening,
    subscription.directSent < 3,
    subscription' = { ...subscription,
      directSent: subscription.directSent + 1,
      directWarnings: subscription.directWarnings + 1,
    },
  }

  action publishRouted = all {
    subscription.phase == Listening,
    subscription.routedSent < 3,
    subscription' = { ...subscription,
      routedSent: subscription.routedSent + 1,
      routedWarnings: subscription.routedWarnings + 1,
    },
  }

  action armFilterKind(f: FilterKind): bool = all {
    subscription.phase == Listening,
    f != NoFilter,
    subscription' = { ...subscription,
      activeFilter: f,
      lastEvent: NoEvent,
      lastMatched: false,
    },
  }

  action armFilter = {
    nondet filterKind = oneOf(Set(ClassicError, TypedAnError, NoCauseError, ClassicWarning))
    armFilterKind(filterKind)
  }

  action disarmFilter = all {
    subscription.phase == Listening,
    subscription.activeFilter != NoFilter,
    subscription' = { ...subscription,
      activeFilter: NoFilter,
      lastEvent: NoEvent,
      lastMatched: false,
    },
  }

  action publishLogEventKind(e: EventKind): bool = all {
    subscription.phase == Listening,
    e != NoEvent,
    subscription.filterMatched + subscription.filterPassed < 3,
    val matched = filterMatches(subscription.activeFilter, e)
    subscription' = { ...subscription,
      lastEvent: e,
      lastMatched: matched,
      filterMatched: if (matched) subscription.filterMatched + 1 else subscription.filterMatched,
      filterPassed: if (matched) subscription.filterPassed else subscription.filterPassed + 1,
    },
  }

  action publishLogEvent = {
    nondet eventKind = oneOf(Set(ErrorNoCause, ErrorAnError, ErrorAnotherError, WarningNoCause, WarningAnError))
    publishLogEventKind(eventKind)
  }

  action stop = all {
    subscription.phase == Listening,
    subscription' = { ...subscription, phase: Stopped, removed: true },
  }

  action publishAfterStop = all {
    subscription.phase == Stopped,
    subscription' = subscription,
  }

  // Negative-control bug actions (not connected to `step`, #1867).
  action publishDirectBugDropsWarning = all {
    subscription.phase == Listening,
    subscription' = { ...subscription,
      directSent: subscription.directSent + 1,
    },
  }

  action stopBugLeavesSubscribed = all {
    subscription.phase == Listening,
    subscription' = { ...subscription, phase: Stopped, removed: false },
  }

  action publishAfterStopBugEmitsWarning = all {
    subscription.phase == Stopped,
    subscription' = { ...subscription, directWarnings: subscription.directWarnings + 1 },
  }

  action publishLogEventBugTypedMatchesNoCause = all {
    subscription.phase == Listening,
    subscription.activeFilter == TypedAnError,
    subscription' = { ...subscription,
      lastEvent: ErrorNoCause,
      lastMatched: true,
      filterMatched: subscription.filterMatched + 1,
    },
  }

  action publishLogEventBugTypedMatchesUnrelatedCause = all {
    subscription.phase == Listening,
    subscription.activeFilter == TypedAnError,
    subscription' = { ...subscription,
      lastEvent: ErrorAnotherError,
      lastMatched: true,
      filterMatched: subscription.filterMatched + 1,
    },
  }

  action publishLogEventBugNoCauseRejectsCause = all {
    subscription.phase == Listening,
    subscription.activeFilter == NoCauseError,
    subscription' = { ...subscription,
      lastEvent: ErrorAnError,
      lastMatched: false,
      filterPassed: subscription.filterPassed + 1,
    },
  }

  action publishLogEventBugWarningMatchesError = all {
    subscription.phase == Listening,
    subscription.activeFilter == ClassicWarning,
    subscription' = { ...subscription,
      lastEvent: ErrorNoCause,
      lastMatched: true,
      filterMatched: subscription.filterMatched + 1,
    },
  }

  action step = any {
    start, publishDirect, publishRouted, armFilter, disarmFilter, publishLogEvent, stop, publishAfterStop
  }

  val directWarningsMatch = subscription.directWarnings == subscription.directSent
  val routedWarningsMatch = subscription.routedWarnings == subscription.routedSent
  val removedOnStop = subscription.removed iff subscription.phase == Stopped
  val filterDecisionMatchesSpec =
    (subscription.lastEvent != NoEvent) implies
      (subscription.lastMatched == filterMatches(subscription.activeFilter, subscription.lastEvent))
  val filterCountsConsistent = and {
    subscription.filterMatched >= 0,
    subscription.filterPassed >= 0,
    subscription.lastMatched implies subscription.filterMatched > 0,
    (subscription.lastEvent != NoEvent and not(subscription.lastMatched)) implies subscription.filterPassed > 0,
  }

  val subscriptionInvariant = and {
    directWarningsMatch,
    routedWarningsMatch,
    removedOnStop,
    filterDecisionMatchesSpec,
    filterCountsConsistent,
  }

  val invariant = subscriptionInvariant

  val listening = subscription.phase == Listening
  val directObserved = subscription.directWarnings > 0
  val routedObserved = subscription.routedWarnings > 0
  val removed = subscription.removed

  run directAndRoutedBeforeStopTest = init.then(start).then(publishDirect).then(publishRouted)
    .then(stop).expect(invariant and removed and subscription.directWarnings == 1 and subscription.routedWarnings == 1)

  run noWarningAfterStopTest = init.then(start).then(stop).then(publishAfterStop)
    .expect(invariant and removed and subscription.directWarnings == 0 and subscription.routedWarnings == 0)

  run classicErrorFilterTest = init.then(start)
    .then(armFilterKind(ClassicError))
    .then(publishLogEventKind(ErrorNoCause))
    .expect(invariant and subscription.lastMatched)
    .then(publishLogEventKind(ErrorAnError))
    .expect(invariant and subscription.lastMatched)
    .then(publishLogEventKind(WarningNoCause))
    .expect(invariant and not(subscription.lastMatched) and subscription.filterMatched == 2 and subscription.filterPassed == 1)

  run typedErrorFilterTest = init.then(start)
    .then(armFilterKind(TypedAnError))
    .then(publishLogEventKind(ErrorNoCause))
    .expect(invariant and not(subscription.lastMatched))
    .then(publishLogEventKind(ErrorAnotherError))
    .expect(invariant and not(subscription.lastMatched))
    .then(publishLogEventKind(ErrorAnError))
    .expect(invariant and subscription.lastMatched and subscription.filterMatched == 1 and subscription.filterPassed == 2)

  run noCauseErrorFilterTest = init.then(start)
    .then(armFilterKind(NoCauseError))
    .then(publishLogEventKind(ErrorNoCause))
    .expect(invariant and subscription.lastMatched)
    .then(publishLogEventKind(ErrorAnError))
    .expect(invariant and subscription.lastMatched and subscription.filterMatched == 2 and subscription.filterPassed == 0)

  run classicWarningFilterTest = init.then(start)
    .then(armFilterKind(ClassicWarning))
    .then(publishLogEventKind(WarningNoCause))
    .expect(invariant and subscription.lastMatched)
    .then(publishLogEventKind(WarningAnError))
    .expect(invariant and subscription.lastMatched)
    .then(publishLogEventKind(ErrorNoCause))
    .expect(invariant and not(subscription.lastMatched) and subscription.filterMatched == 2 and subscription.filterPassed == 1)

  run bugDropDirectWarningTest = init.then(start).then(publishDirectBugDropsWarning)
    .expect(not(directWarningsMatch) and not(invariant))

  run bugStopLeavesSubscribedTest = init.then(start).then(stopBugLeavesSubscribed)
    .expect(not(removedOnStop) and not(invariant))

  run bugWarningAfterStopTest = init.then(start).then(stop).then(publishAfterStopBugEmitsWarning)
    .expect(not(directWarningsMatch) and not(invariant))

  run bugTypedFilterMatchesNoCauseTest = init.then(start)
    .then(armFilterKind(TypedAnError))
    .then(publishLogEventBugTypedMatchesNoCause)
    .expect(not(filterDecisionMatchesSpec) and not(invariant))

  run bugTypedFilterMatchesUnrelatedCauseTest = init.then(start)
    .then(armFilterKind(TypedAnError))
    .then(publishLogEventBugTypedMatchesUnrelatedCause)
    .expect(not(filterDecisionMatchesSpec) and not(invariant))

  run bugNoCauseFilterRejectsCauseTest = init.then(start)
    .then(armFilterKind(NoCauseError))
    .then(publishLogEventBugNoCauseRejectsCause)
    .expect(not(filterDecisionMatchesSpec) and not(invariant))

  run bugWarningFilterMatchesErrorTest = init.then(start)
    .then(armFilterKind(ClassicWarning))
    .then(publishLogEventBugWarningMatchesError)
    .expect(not(filterDecisionMatchesSpec) and not(invariant))
}
