// SPDX-License-Identifier: Apache-2.0
// DeathWatch.scala checkWatchingSame keeps the first equal message.
// A deferred signal sent to a terminated recipient goes to dead letters
// ("deadRestart", "deadReset"). Both signals have DeadLetterSuppression
// (Supervision.scala:202-207), so each is a SuppressedDeadLetter
// (ActorRef.scala:688-690) and never a DeadLetter, which the log would show.
module erased_context_effects {
  var events: List[str]

  action init = events' = []
  action startingChild = all {
    events == [],
    events' = events.append("fallback")
  }
  action watchEqual = all {
    events == ["fallback"],
    events' = events.append("equal")
  }
  action watchDifferent = all {
    events.length() == 2,
    events' = events.append("rejected")
  }
  action stopTarget = all {
    events.length() == 3,
    events' = events.append("first")
  }
  action sendToDeadLetters = all {
    events.length() == 4,
    events' = events.append("lost").append("last")
  }
  action scheduleSupervisorSignal = all {
    events.length() == 6,
    events' = events.append("armed")
  }
  action stopWatcher = all {
    events.length() == 7,
    events' = events.append("stopped")
  }
  action advanceToDeadline = all {
    events.length() == 8,
    events' = events.append("deadRestart")
  }
  action advanceToReset = all {
    events.length() == 9,
    events' = events.append("deadReset")
  }
  action step = any {
    startingChild, watchEqual, watchDifferent, stopTarget, sendToDeadLetters,
    scheduleSupervisorSignal, stopWatcher, advanceToDeadline, advanceToReset,
    all { events.length() == 10, events' = events }
  }

  pure val expected = ["fallback", "equal", "rejected", "first", "lost", "last",
    "armed", "stopped", "deadRestart", "deadReset"]
  val invariant = events == expected.slice(0, events.length())

  run deferredRestartTest = init.then(startingChild).then(watchEqual).then(watchDifferent)
    .then(stopTarget).then(sendToDeadLetters).then(scheduleSupervisorSignal)
    .then(stopWatcher).then(advanceToDeadline).then(advanceToReset).expect(events == expected)
}
