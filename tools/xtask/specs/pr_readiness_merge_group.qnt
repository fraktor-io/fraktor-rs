// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// One `pr-readiness merge-group` run and subsequent `pr-readiness reconcile` refreshes on the
// group head (#1811). The initial `merge-group` run reads a merge group event and, when the event
// names the queued PR on main, reads that PR's review evidence. An invalid event publishes nothing.
// Valid event with unreadable evidence publishes `error` and fails. Readable evidence is read again
// while its verdict is pending, at most READS times, so the initial run never leaves `pending` on
// the group head. A success or failure verdict is published and the run succeeds; an error verdict,
// or a verdict still pending on the last read, publishes `error` and fails. Later `reconcile` runs
// read active `main` merge queue entries and refresh the group head whenever the queued PR's review
// or mergeability state changes, so a newly opened review thread or conflict turns the group head
// away from `success`.
module pr_readiness_merge_group {
  // Mirrors tools/xtask/pr-readiness-domain/src/merge_group.rs.
  pure val READS = 4

  pure def decide(eventValid: bool, evidenceRead: bool): str =
    if (not(eventValid)) "refuse"
    else if (not(evidenceRead)) "publishError"
    else "publish"

  pure def afterRead(verdict: str, read: int): str =
    if (verdict == "pending") (if (read < READS) "readAgain" else "fail")
    else if (verdict == "error") "fail"
    else "publish"

  // The binary's read loop: the first `pendingReads` reads see `pending`, later reads see
  // `settled`. Returns the reads that returned a verdict, the last verdict, and the step taken.
  pure def settle(pendingReads: int, settled: str): (int, str, str) =
    range(1, READS + 1).foldl((0, "none", "none"), (acc, r) =>
      if (acc._3 != "none") acc
      else {
        val verdict = if (r <= pendingReads) "pending" else settled
        val readStep = afterRead(verdict, r)
        if (readStep == "readAgain") (r, verdict, "none") else (r, verdict, readStep)
      })

  pure val ALL = Set(false, true)
  pure val VERDICTS = Set("success", "failure", "pending", "error")

  var outcome: str
  var status: str
  var exitOk: bool
  var posted: bool
  var eventValid: bool
  var evidenceRead: bool
  // The last verdict read, how many reads returned a verdict, and the step `afterRead` settled on.
  var verdict: str
  var reads: int
  var readStep: str

  action init = all {
    outcome' = "none",
    status' = "none",
    exitOk' = true,
    posted' = false,
    eventValid' = false,
    evidenceRead' = false,
    verdict' = "none",
    reads' = 0,
    readStep' = "none",
  }

  action observe(eventIsValid: bool, evidenceIsRead: bool, pendingReads: int, settled: str): bool = {
    val nextOutcome = decide(eventIsValid, evidenceIsRead)
    val read = if (nextOutcome == "publish") settle(pendingReads, settled) else (0, "none", "none")
    val nextStatus =
      if (nextOutcome == "publishError") "error"
      else if (nextOutcome == "publish") (if (read._3 == "fail" and read._2 == "pending") "error" else read._2)
      else "none"
    all {
      outcome' = nextOutcome,
      status' = nextStatus,
      exitOk' = (nextOutcome == "publish" and read._3 == "publish"),
      posted' = nextOutcome != "refuse",
      eventValid' = eventIsValid,
      evidenceRead' = evidenceIsRead,
      verdict' = read._2,
      reads' = read._1,
      readStep' = read._3,
    }
  }

  action refresh(nextVerdict: str): bool = all {
    outcome' = "refresh",
    status' = nextVerdict,
    exitOk' = true,
    posted' = true,
    eventValid' = true,
    evidenceRead' = true,
    verdict' = nextVerdict,
    reads' = 0,
    readStep' = "none",
  }

  action invalidEvent = observe(false, false, 0, "success")
  action unreadableEvidence = observe(true, false, 0, "success")
  action clearQueued = observe(true, true, 0, "success")
  // The first read sees mergeability recalculating; the second read settles on a clear verdict.
  action settledQueued = observe(true, true, 1, "success")
  action blockedQueued = observe(true, true, 0, "failure")
  action pendingQueued = observe(true, true, READS, "success")
  action errorQueued = observe(true, true, 0, "error")
  // Later reconcile refreshes after the group head was published as `success` (#1811).
  action reviewOpenedAfterPublish = all {
    status == "success",
    refresh("failure"),
  }
  action conflictAfterPublish = all {
    status == "success",
    refresh("failure"),
  }
  action recalculatingAfterPublish = all {
    status == "success",
    refresh("pending"),
  }
  action clearedAfterRefresh = all {
    outcome == "refresh" and (status == "failure" or status == "pending"),
    refresh("success"),
  }
  action refreshCycle = any {
    reviewOpenedAfterPublish,
    conflictAfterPublish,
    recalculatingAfterPublish,
    clearedAfterRefresh,
  }
  action step = any {
    invalidEvent,
    unreadableEvidence,
    clearQueued,
    settledQueued,
    blockedQueued,
    pendingQueued,
    errorQueued,
    reviewOpenedAfterPublish,
    conflictAfterPublish,
    recalculatingAfterPublish,
    clearedAfterRefresh,
  }

  // Decision laws, over every event validity and evidence readability combination.
  val invalidEventRefuses = ALL.forall(r => decide(false, r) == "refuse")
  val unreadableEvidenceErrors = decide(true, false) == "publishError"
  val publishIff = ALL.forall(e => ALL.forall(r => (decide(e, r) == "publish") == (e and r)))
  // Re-read laws, over every verdict and read number.
  val pendingReadsAgainWhileReadsRemain =
    1.to(READS + 1).forall(r => afterRead("pending", r) == (if (r < READS) "readAgain" else "fail"))
  val settledVerdictsNeverReadAgain = VERDICTS.exclude(Set("pending")).forall(v =>
    1.to(READS + 1).forall(r => afterRead(v, r) == (if (v == "error") "fail" else "publish")))

  // Run outcomes.
  val decisionMatches = outcome == "none" or outcome == "refresh" or outcome == decide(eventValid, evidenceRead)
  val nextMatches = outcome == "publish" implies (readStep == afterRead(verdict, reads) and readStep != "readAgain")
  val readsBounded = reads <= READS and (outcome != "publish" implies reads == 0)
  val refuseNeverPublishes = outcome == "refuse" implies (not(posted) and status == "none" and not(exitOk))
  val errorPublishesFailure = outcome == "publishError" implies (posted and status == "error" and not(exitOk))
  val publishReportsVerdict = (outcome == "publish" and readStep == "publish") implies
    (posted and exitOk and status == verdict and Set("success", "failure").contains(verdict))
  // The initial merge-group run never leaves `pending` on the group head.
  val neverPublishesPending = outcome != "refresh" implies status != "pending"
  // Once a queued PR is no longer clear, a reconcile refresh updates the group head so it stops
  // being `success` (#1811).
  val refreshTracksVerdict = outcome == "refresh" implies
    (posted and exitOk and status == verdict and (verdict != "success" implies status != "success"))
  val pendingFails = (outcome == "publish" and verdict == "pending") implies
    (reads == READS and posted and status == "error" and not(exitOk))
  val errorNeverExitsOk = status == "error" implies not(exitOk)
  val initIdle = outcome != "none" or (status == "none" and not(posted) and exitOk)

  val safe = and {
    invalidEventRefuses,
    unreadableEvidenceErrors,
    publishIff,
    pendingReadsAgainWhileReadsRemain,
    settledVerdictsNeverReadAgain,
    decisionMatches,
    nextMatches,
    readsBounded,
    refuseNeverPublishes,
    errorPublishesFailure,
    publishReportsVerdict,
    neverPublishesPending,
    refreshTracksVerdict,
    pendingFails,
    errorNeverExitsOk,
    initIdle,
  }

  run decisionsTest = init
    .then(all { assert(safe and outcome == "none"), invalidEvent })
    .then(all { assert(safe and outcome == "refuse" and not(posted) and not(exitOk)), unreadableEvidence })
    .then(all { assert(safe and outcome == "publishError" and status == "error" and posted and not(exitOk)), clearQueued })
    .then(all { assert(safe and outcome == "publish" and status == "success" and reads == 1 and exitOk), reviewOpenedAfterPublish })
    .then(all { assert(safe and outcome == "refresh" and status == "failure" and posted and exitOk), clearedAfterRefresh })
    .then(all { assert(safe and outcome == "refresh" and status == "success" and posted and exitOk), conflictAfterPublish })
    .then(all { assert(safe and outcome == "refresh" and status == "failure" and posted and exitOk), clearedAfterRefresh })
    .then(all { assert(safe and outcome == "refresh" and status == "success" and posted and exitOk), recalculatingAfterPublish })
    .then(all { assert(safe and outcome == "refresh" and status == "pending" and posted and exitOk), clearedAfterRefresh })
    .then(all { assert(safe and outcome == "refresh" and status == "success" and posted and exitOk), blockedQueued })
    .then(all { assert(safe and outcome == "publish" and status == "failure" and posted and exitOk), pendingQueued })
    .then(all { assert(safe and status == "error" and verdict == "pending" and reads == READS and not(exitOk)), settledQueued })
    .then(all { assert(safe and status == "success" and reads == 2 and exitOk), errorQueued })
    .then(all { assert(safe and status == "error" and verdict == "error" and reads == 1 and not(exitOk)), init })
}
