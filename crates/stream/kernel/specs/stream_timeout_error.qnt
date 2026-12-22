// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0 Timers.scala, timeout exception subclasses and FiniteDuration text.
module stream_timeout_error {
  var nanos: int
  var kind: str
  var message: str

  action initial = all {
    nanos' = 1000000000,
    kind' = "Initial",
    message' = "The first element has not yet passed through in 1 second.",
  }

  action completion = all {
    nanos' = 120000000000,
    kind' = "Completion",
    message' = "The stream has not been completed in 2 minutes.",
  }

  action idle = all {
    nanos' = 1500000000,
    kind' = "Idle",
    message' = "No elements passed in the last 1500 milliseconds.",
  }

  action backpressure = all {
    nanos' = 0,
    kind' = "Backpressure",
    message' = "No demand signalled in the last 0 days.",
  }

  action init = initial
  action step = any {
    all { nanos == 1000000000, completion },
    all { nanos == 120000000000, idle },
    all { nanos == 1500000000, backpressure },
    all { nanos == 0, initial },
  }

  val idleText = nanos != 1500000000 or message == "No elements passed in the last 1500 milliseconds."
  val demandKind = nanos != 0 or kind == "Backpressure"

  val invariant = idleText and demandKind and any {
    nanos == 1000000000 and kind == "Initial" and message == "The first element has not yet passed through in 1 second.",
    nanos == 120000000000 and kind == "Completion" and message == "The stream has not been completed in 2 minutes.",
    nanos == 1500000000 and kind == "Idle",
    nanos == 0 and message == "No demand signalled in the last 0 days.",
  }

  run timeoutErrorsTest = initial.then(completion).then(idle).then(backpressure).expect(invariant)
}
