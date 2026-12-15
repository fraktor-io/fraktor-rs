// SPDX-License-Identifier: Apache-2.0
// Pekko v2.0.0 InteractionPatternsSpec.scala:594-646, PipeToSupport.scala:31-35.
// Given ten pending updates, the next update must fail without reaching storage.
// When a piped result reaches the mailbox, reply to its requester and free one slot.
// Until delivery, even a completed ask occupies its slot. Stopping the repository
// discards pending callbacks with the actor. Callbacks only enqueue messages.
module classic_pipe_to_example {
  var pending: int
  var event: str

  action init = all { pending' = 0, event' = "idle" }

  action update = {
    val full = pending == 10
    all {
      pending' = if (full) pending else pending + 1,
      event' = if (full) "rejected" else "started",
    }
  }

  action complete(success: bool): bool = all {
    pending > 0,
    pending' = pending - 1,
    event' = if (success) "saved" else "failed",
  }

  action step = any { update, complete(true), complete(false) }
  val bounded = pending >= 0 and pending <= 10
  val rejectedOnlyAtCapacity = event != "rejected" or pending == 10
  val invariant = bounded and rejectedOnlyAtCapacity

  run repliesTest = init.then(update).then(update).then(complete(false)).then(complete(true))
    .expect(pending == 0 and event == "saved")
  run capacityTest = init.then(update).then(update).then(update).then(update).then(update)
    .then(update).then(update).then(update).then(update).then(update).then(update)
    .expect(event == "rejected").then(complete(false)).then(update)
    .expect(pending == 10 and event == "started")
}
