// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of awaiting the materialized Future of a sink
// or IO stage (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:195 (head: Future[T])
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:343 (foreach: Future[Done])
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/FileIO.scala:113 (toPath: Future[IOResult])
//
// One write-once outcome shared by two handles. Task A polls the original
// handle and later the clone, task B polls the clone. Every observer of a Pekko
// Future sees the same outcome once it is completed; in Rust a pending poll
// stores the task's waker in the shared slot, and the completion must wake each
// stored waker once.
//
// Rust-specific abnormal transitions (#2254):
//   (1) deferred: the wake runs after the outcome is stored and the slot lock is
//       released, so a woken task that reads the handle sees the outcome.
//   (2) Drop: a handle dropped while pending leaves its task's waker in the
//       slot until completion wakes it once; a stage that stops without
//       completing the slot leaves waiters pending (each stage's own spec
//       covers its abrupt-stop outcome).
//   (3) re-entry: a woken task polls the handle again from inside the wake.
module materialized_future_wake {
  // outcome, polled and seen: "pending", "ok" or "failed". polled is "none"
  // until a poll runs after the last transition; seen is "none" until woken.
  var outcome: str
  var registeredA: bool
  var registeredB: bool
  var wakesA: int
  var wakesB: int
  var seenA: str
  var seenB: str
  var polled: str

  action init = all {
    outcome' = "pending", registeredA' = false, registeredB' = false,
    wakesA' = 0, wakesB' = 0, seenA' = "none", seenB' = "none", polled' = "none",
  }

  // A pending poll keeps one entry per task, whichever handle it polls.
  action pollAs(task: str): bool = all {
    registeredA' = (registeredA or (task == "A" and outcome == "pending")),
    registeredB' = (registeredB or (task == "B" and outcome == "pending")),
    outcome' = outcome, wakesA' = wakesA, wakesB' = wakesB, seenA' = seenA, seenB' = seenB,
    polled' = outcome,
  }
  action pollA = pollAs("A")
  action pollB = pollAs("B")
  action repollA = pollAs("A")

  action completeWith(result: str): bool = all {
    outcome == "pending",
    outcome' = result,
    registeredA' = false,
    registeredB' = false,
    wakesA' = wakesA + (if (registeredA) 1 else 0),
    wakesB' = wakesB + (if (registeredB) 1 else 0),
    seenA' = if (registeredA) result else seenA,
    seenB' = if (registeredB) result else seenB,
    polled' = "none",
  }
  action finish = completeWith("ok")
  action failure = completeWith("failed")

  // A terminal signal after completion (the stage's postStop abort) changes nothing.
  action lateAbort = all {
    outcome != "pending",
    outcome' = outcome, registeredA' = registeredA, registeredB' = registeredB,
    wakesA' = wakesA, wakesB' = wakesB, seenA' = seenA, seenB' = seenB, polled' = "none",
  }

  action step = any { pollA, pollB, repollA, finish, failure, lateAbort }

  // --- Invariants ---
  val noLostWake = outcome != "pending" implies not(registeredA or registeredB)
  val wokenOnce = wakesA <= 1 and wakesB <= 1
  val wokenWithOutcome = and {
    wakesA > 0 implies seenA == outcome,
    wakesB > 0 implies seenB == outcome,
  }
  val readyAfterCompletion = outcome != "pending" implies polled != "pending"

  val invariant = and { noLostWake, wokenOnce, wokenWithOutcome, readyAfterCompletion }

  // --- Positive witness runs ---
  run twoClonesFinishTest =
    init.then(pollA).then(pollB).then(repollA).then(finish)
      .expect(and { invariant, wakesA == 1, wakesB == 1, seenA == "ok", seenB == "ok" })
      .then(pollA).then(pollB).then(lateAbort).then(repollA)
      .expect(and { invariant, polled == "ok", wakesA == 1, wakesB == 1 })

  run cloneFailTest =
    init.then(pollB).then(failure)
      .expect(and { invariant, wakesA == 0, wakesB == 1, seenB == "failed" })
      .then(pollA).then(pollB)
      .expect(and { invariant, polled == "failed" })

  run pollAfterFinishTest =
    init.then(finish).then(pollA).then(pollB)
      .expect(and { invariant, polled == "ok", wakesA == 0, wakesB == 0 })
}
