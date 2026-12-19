// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// One `pr-readiness merge-group` run. It reads a merge group event and, when the event names the
// queued PR on main, reads that PR's review evidence. An invalid event publishes nothing. Valid
// event with unreadable evidence, or evidence still pending after the bounded re-reads (no later
// run writes the group head), publishes `error` and fails. Readable evidence publishes the
// review verdict on the merge group head.
module pr_readiness_merge_group {
  // Mirrors tools/xtask/pr-readiness-domain/src/merge_group.rs.
  pure def decide(eventValid: bool, evidenceRead: bool): str =
    if (not(eventValid)) "refuse"
    else if (not(evidenceRead)) "publishError"
    else "publish"

  pure val ALL = Set(false, true)

  var outcome: str
  var status: str
  var exitOk: bool
  var posted: bool
  var eventValid: bool
  var evidenceRead: bool
  var blocked: bool
  // Every bounded re-read still saw a pending verdict (GitHub kept recalculating mergeability).
  var stillPending: bool

  action init = all {
    outcome' = "none",
    status' = "none",
    exitOk' = true,
    posted' = false,
    eventValid' = false,
    evidenceRead' = false,
    blocked' = false,
    stillPending' = false,
  }

  action record(eventIsValid: bool, evidenceIsRead: bool, hasBlocker: bool, pendingThroughout: bool): bool = {
    val read = evidenceIsRead and not(pendingThroughout)
    val nextOutcome = decide(eventIsValid, read)
    val nextStatus =
      if (nextOutcome == "publishError") "error"
      else if (nextOutcome == "publish") (if (hasBlocker) "failure" else "success")
      else "none"
    all {
      outcome' = nextOutcome,
      status' = nextStatus,
      exitOk' = nextOutcome == "publish",
      posted' = nextOutcome != "refuse",
      eventValid' = eventIsValid,
      evidenceRead' = read,
      blocked' = hasBlocker,
      stillPending' = pendingThroughout,
    }
  }

  action invalidEvent = record(false, false, false, false)
  action unreadableEvidence = record(true, false, false, false)
  action clearQueued = record(true, true, false, false)
  // The first read sees mergeability recalculating; a later read settles on a clear verdict.
  action settledQueued = record(true, true, false, false)
  action blockedQueued = record(true, true, true, false)
  action pendingQueued = record(true, true, false, true)
  action step = any { invalidEvent, unreadableEvidence, clearQueued, settledQueued, blockedQueued, pendingQueued }

  // Decision laws, over every event validity, evidence readability and blocker combination.
  val invalidEventRefuses = ALL.forall(r => ALL.forall(b => decide(false, r) == "refuse"))
  val unreadableEvidenceErrors = ALL.forall(b => decide(true, false) == "publishError")
  val publishIff = ALL.forall(e => ALL.forall(r => (decide(e, r) == "publish") == (e and r)))

  // Run outcomes.
  val decisionMatches = outcome == "none" or outcome == decide(eventValid, evidenceRead)
  val refuseNeverPublishes = outcome == "refuse" implies (not(posted) and status == "none" and not(exitOk))
  val errorPublishesFailure = outcome == "publishError" implies (posted and status == "error" and not(exitOk))
  val publishReportsVerdict = outcome == "publish" implies
    (posted and exitOk and status == (if (blocked) "failure" else "success"))
  val initIdle = outcome != "none" or (status == "none" and not(posted) and exitOk)
  // No later run writes the group head, so a run never leaves `pending` there.
  val neverPublishesPending = status != "pending"
  val pendingFails = stillPending implies
    (outcome == "publishError" and posted and status == "error" and not(exitOk))

  val safe = and {
    invalidEventRefuses,
    unreadableEvidenceErrors,
    publishIff,
    decisionMatches,
    refuseNeverPublishes,
    errorPublishesFailure,
    publishReportsVerdict,
    initIdle,
    neverPublishesPending,
    pendingFails,
  }

  run decisionsTest = init
    .then(all { assert(safe and outcome == "none"), invalidEvent })
    .then(all { assert(safe and outcome == "refuse" and not(posted) and not(exitOk)), unreadableEvidence })
    .then(all { assert(safe and outcome == "publishError" and status == "error" and posted and not(exitOk)), clearQueued })
    .then(all { assert(safe and outcome == "publish" and status == "success" and posted and exitOk), blockedQueued })
    .then(all { assert(safe and outcome == "publish" and status == "failure" and posted and exitOk), pendingQueued })
    .then(all { assert(safe and outcome == "publishError" and status == "error" and stillPending and not(exitOk)), settledQueued })
    .then(all { assert(safe and outcome == "publish" and status == "success" and not(stillPending) and exitOk), init })
}
