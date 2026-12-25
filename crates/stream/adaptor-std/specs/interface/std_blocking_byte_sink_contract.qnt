// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The writer accepts one byte per call and can fail on the second byte or on flush.
// Calls are synchronous with exclusive access. No deferred or reentrant call can
// advance the sink. Close must release the writer even if its final flush fails.
module std_blocking_byte_sink {
  var events: List[str]
  var closed: bool
  var outcome: str

  action init = all {
    events' = [],
    closed' = false,
    outcome' = "Ok",
  }

  action refused = all {
    closed,
    events' = events,
    closed' = true,
    outcome' = "Closed: Stream closed",
  }

  action writePair = any {
    refused,
    all {
      not(closed),
      events' = events.append("a").append("b"),
      closed' = false,
      outcome' = "Ok",
    },
  }

  action writeFailure = any {
    refused,
    all {
      not(closed),
      events' = events.append("a").append("writeError"),
      closed' = false,
      outcome' = "PermissionDenied: write denied",
    },
  }

  action finish(closing: bool, fails: bool): bool = all {
    not(closed),
    val calls = events.append(if (fails) "flushError" else "flush")
    events' = if (closing) calls.append("drop") else calls,
    closed' = closing,
    outcome' = if (fails) "Other: flush failed" else "Ok",
  }

  action flush = any { refused, finish(false, false) }
  action flushFailure = any { refused, finish(false, true) }
  action close = any {
    finish(true, false),
    all { closed, closed' = true, events' = events, outcome' = "Ok" },
  }
  action closeFailure = finish(true, true)
  action step = any { writePair, writeFailure, flush, flushFailure, close, closeFailure }

  val invariant = all {
    closed == events.indices().exists(i => events[i] == "drop"),
    closed implies all {
      events.length() >= 2,
      events[events.length() - 1] == "drop",
      Set("flush", "flushError").contains(events[events.length() - 2]),
    },
    outcome == "Closed: Stream closed" implies closed,
    outcome == "Other: flush failed" implies events.indices().exists(i => events[i] == "flushError"),
    outcome == "PermissionDenied: write denied" implies events.indices().exists(i => events[i] == "writeError"),
  }

  run completeWriteTest = init.then(writePair).then(flush).then(close)
    .then(close).then(writePair).then(flush)
    .expect(events == ["a", "b", "flush", "flush", "drop"] and invariant)

  run retryFlushTest = init.then(writePair).then(flushFailure).then(flush).then(close)
    .expect(events == ["a", "b", "flushError", "flush", "flush", "drop"] and invariant)

  run failedCloseTest = init.then(writeFailure).then(writePair).then(closeFailure)
    .then(flush).then(close)
    .expect(events == ["a", "writeError", "a", "b", "flushError", "drop"] and invariant)
}
