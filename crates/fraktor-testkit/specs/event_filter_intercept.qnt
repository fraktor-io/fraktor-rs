// spec-kind: interface
// Pekko v2.0.0 TestEventListener.scala:100-109,126-138,567-569,593-608.
// A publication contributes once to the newest matching mute scope.
// Observe each publication at delivery. The Rust listener is a synchronous
// FunctionRef. For executor publications the replay drives the actor to idle.
module event_filter_intercept {
  type Capture = { armed: bool, before: int, matched: int, last: str }
  var capture: Capture

  action init = capture' = { armed: false, before: 0, matched: 0, last: "init" }

  action mute = all {
    not(capture.armed),
    capture' = { armed: true, before: 0, matched: 0, last: "mute" },
  }

  action unmute = all {
    capture.armed,
    capture' = { armed: false, before: 0, matched: 0, last: "unmute" },
  }

  action observe(origin: str, matches: int): bool = capture' = {
    ...capture,
    before: capture.matched,
    matched: capture.matched + (if (capture.armed) matches else 0),
    last: origin,
  }

  action publishPublisher = observe("publisher", 1)
  action publishDirect = observe("direct", 1)
  action publishExecutor = observe("executor", 1)
  action publishUnmatched = observe("unmatched", 0)

  // LoggerMailbox.scala:52-70 drains directly to StandardOutLogger.
  action flushLoggerMailbox = observe("flushed", 0)

  // The inner scope uses a replacement registry for its publication.
  // Leaving it restores the outer registry even when the body unwinds.
  action returnInner = all { capture.armed, observe("return", 1) }
  action abortInner = all { capture.armed, observe("abort", 1) }

  // Rust: dropping a log's payload can publish again on the same stream.
  action publishOnDrop = observe("drop", 1)

  action step = any {
    mute, unmute, publishPublisher, publishDirect, publishExecutor,
    publishUnmatched, flushLoggerMailbox, returnInner, abortInner, publishOnDrop,
  }

  val invariant = {
    val matchingLog = Set("publisher", "direct", "executor", "return", "abort", "drop").contains(capture.last)
    capture.matched == capture.before + (if (capture.armed and matchingLog) 1 else 0)
  }

  val armed = capture.last == "mute"
  val released = capture.last == "unmute"
  val publisherObserved = capture.last == "publisher" and capture.armed
  val directObserved = capture.last == "direct" and capture.armed
  val executorObserved = capture.last == "executor" and capture.armed
  val unmatchedObserved = capture.last == "unmatched" and capture.armed
  val mailboxFlushed = capture.last == "flushed" and capture.armed
  val returned = capture.last == "return"
  val unwound = capture.last == "abort"
  val reentered = capture.last == "drop" and capture.armed

  run publisherCountsOnlyWhileMutedTest = init.then(publishPublisher).expect(capture.matched == 0)
    .then(mute).then(publishPublisher).expect(capture.matched == 1)
    .then(unmute).then(publishPublisher).expect(capture.matched == 0)

  run eachMatchingPublicationCountsOnceTest = init.then(mute).then(publishDirect).then(publishExecutor)
    .then(publishUnmatched).then(flushLoggerMailbox).then(returnInner).then(abortInner).then(publishOnDrop)
    .expect(invariant and capture.matched == 5)
}
