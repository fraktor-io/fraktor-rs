// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Pekko v2.0.0 InteractionPatternsSpec.scala:594-646, PipeToSupport.scala:31-35.
// The default supervisor stops on Kill (FaultHandling.scala:220). For the restart
// trace a one-for-one parent restarts the repository with one outstanding ask.
// A callback only enqueues a message. Removing the old adapter cannot retract
// a queued completion, so ownership must be checked again in the mailbox.
module classic_pipe_to_example {
  var pending: int
  var event: str
  var generation: int
  var old: int

  action init = all { pending' = 0, event' = "idle", generation' = 0, old' = -1 }

  action update = {
    val full = pending == 10
    all {
      pending' = if (full) pending else pending + 1,
      event' = if (full) "rejected" else "started",
      generation' = generation, old' = old,
    }
  }

  pure def classify(hasCause: bool, isUnit: bool): str =
    if (hasCause) "failed" else if (isUnit) "saved" else "unexpected"

  action complete(kind: str): bool = all {
    pending > 0,
    pending' = pending - 1,
    event' = classify(kind == "failure", kind == "unit"),
    generation' = generation, old' = old,
  }

  action restart = all {
    pending == 1, old == -1,
    pending' = 0, event' = "restarted", generation' = generation + 1, old' = generation,
  }

  action completeOld = all {
    old >= 0, pending > 0,
    val ownsSlot = old == generation
    all {
      pending' = if (ownsSlot) pending - 1 else pending,
      event' = if (ownsSlot) "old-reply" else "ignored",
      generation' = generation, old' = -1,
    }
  }

  action step = any {
    update, restart, completeOld,
    nondet kind = Set("failure", "unit", "other").oneOf()
    complete(kind),
  }
  val bounded = pending >= 0 and pending <= 10
  val rejectedOnlyAtCapacity = event != "rejected" or pending == 10
  val staleIsolated = event != "old-reply" and (event != "ignored" or pending > 0)
  val invariant = bounded and rejectedOnlyAtCapacity and staleIsolated

  run repliesTest = init.then(update).then(update).then(complete("failure")).then(complete("unit"))
    .then(update).then(complete("other")).expect(pending == 0 and event == "unexpected")
  run capacityTest = init.then(update).then(update).then(update).then(update).then(update)
    .then(update).then(update).then(update).then(update).then(update).then(update)
    .expect(event == "rejected").then(complete("failure")).then(update)
    .expect(pending == 10 and event == "started")
  run refillTest = init.then(update).then(update).then(update).then(update).then(update)
    .then(update).then(update).then(update).then(update).then(update)
    .then(complete("unit")).expect(event == "saved" and pending == 9)
    .then(update).expect(event == "started" and pending == 10)
    .then(update).expect(event == "rejected" and pending == 10)
    .then(complete("other")).expect(event == "unexpected" and pending == 9)
    .then(update).expect(event == "started" and pending == 10)
    .then(update).expect(event == "rejected" and pending == 10)
  run restartTest = init.then(update).then(restart).then(update).then(completeOld)
    .expect(pending == 1 and event == "ignored").then(complete("unit"))
    .expect(pending == 0 and event == "saved")
}
