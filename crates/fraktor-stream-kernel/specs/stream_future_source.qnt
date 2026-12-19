// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0, Source.scala:610-615 and GraphStages.scala:406-433.
// FlowFromFutureSpec.scala:30-78. A result can arrive on either side of demand.
// Resolution queues a wake. Cancellation can win before the interpreter delivers it.
module stream_future_source {
  var event: str
  var result: str
  var requested: bool
  var cancelled: bool
  var delivered: bool
  var signals: str

  action init = all {
    event' = "subscribe", result' = "pending", requested' = false,
    cancelled' = false, delivered' = false, signals' = ""
  }

  action resolve(outcome: str): bool = all {
    result == "pending",
    event' = outcome, result' = outcome, requested' = requested,
    cancelled' = cancelled, delivered' = delivered, signals' = signals
  }

  action dispatch = all {
    result != "pending", not(delivered),
    event' = "dispatch", result' = result, requested' = requested,
    cancelled' = cancelled, delivered' = not(cancelled),
    signals' = if (cancelled) ""
      else if (result == "failure") "error"
      else if (result == "empty") "complete"
      else if (requested) "7,complete"
      else ""
  }

  action request = all {
    not(requested), not(cancelled), signals == "", result == "pending" or delivered,
    event' = "request", result' = result, requested' = true,
    cancelled' = cancelled, delivered' = delivered,
    signals' = if (delivered) "7,complete" else ""
  }

  action cancel = all {
    signals == "", not(cancelled),
    event' = "cancel", result' = result, requested' = requested,
    cancelled' = true, delivered' = delivered, signals' = signals
  }

  action idle = all {
    event' = "idle", result' = result, requested' = requested,
    cancelled' = cancelled, delivered' = delivered, signals' = signals
  }

  action step = any { resolve("value"), resolve("empty"), resolve("failure"), dispatch, request, cancel, idle }

  val invariant = and {
    (signals == "7,complete") == (requested and delivered and result == "value" and not(cancelled)),
    (signals == "error") == (delivered and result == "failure" and not(cancelled)),
    (signals == "complete") == (delivered and result == "empty" and not(cancelled)),
    (cancelled or not(delivered)) implies signals == ""
  }

  run demandFirstTest = init.then(request).then(resolve("value")).then(dispatch).expect(signals == "7,complete")
  run valueFirstTest = init.then(resolve("value")).then(dispatch).expect(signals == "").then(request).expect(signals == "7,complete")
  run failureTest = init.then(resolve("failure")).then(dispatch).expect(signals == "error")
  run emptyTest = init.then(resolve("empty")).then(dispatch).expect(signals == "complete")
  run lateTest = init.then(request).then(cancel).then(resolve("value")).then(dispatch).expect(signals == "")
  run queuedTest = init.then(resolve("failure")).then(cancel).then(dispatch).expect(signals == "")
  run bufferedTest = init.then(resolve("value")).then(dispatch).then(cancel).expect(signals == "")

  // Negative controls use the same dispatch event with a wrong observation.
  action wrongDispatch(output: str): bool = all {
    result != "pending", not(delivered),
    event' = "dispatch", result' = result, requested' = requested,
    cancelled' = cancelled, delivered' = not(cancelled), signals' = output
  }

  run bugEarlyValueTest = init.then(resolve("value")).then(wrongDispatch("7,complete")).expect(not(invariant))
  run bugSilentFailureTest = init.then(resolve("failure")).then(wrongDispatch("")).expect(not(invariant))
  run bugAfterCancelTest = init.then(resolve("failure")).then(cancel).then(wrongDispatch("error")).expect(not(invariant))
}
