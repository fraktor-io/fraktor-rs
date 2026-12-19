// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// PR readiness writes on one head SHA across runs. GitHub keeps the status it accepted last, and a
// write whose response was lost may land after a later acknowledged write. Each action is one
// `pr-readiness reconcile` run. A pending late write lands at the first read of the next run.
module pr_readiness_delivery {
  pure val STATES = Set("Idle", "Settled", "InFlight", "Overtakable", "Blocked")

  // Mirrors tools/xtask/pr-readiness-domain/src/delivery.rs.
  pure def posted(state: str, acked: bool, correcting: bool): str =
    if (state == "Blocked") "Blocked"
    else if (acked) (if (state.in(Set("InFlight", "Overtakable"))) "Overtakable" else "Settled")
    else if (correcting) "Blocked"
    else "InFlight"
  pure def observed(state: str): str = if (state == "InFlight") "Settled" else state
  pure def maySend(state: str): bool = state.in(Set("Idle", "Settled", "InFlight"))
  pure def mustRepair(state: str): bool = state.in(Set("InFlight", "Overtakable", "Blocked"))

  pure def latest(log: List[str]): str = if (log.length() == 0) "none" else log[log.length() - 1]

  // Statuses GitHub accepted for the SHA, in acceptance order.
  var accepted: List[str]
  // A write whose response was lost and which has not landed yet, or "none".
  var late: str
  // Status writes the run attempted.
  var posts: int
  // The run's final delivery state, from its summary.
  var delivery: str
  // Whether the run exited successfully.
  var runOk: bool
  var warning: bool
  // The status the last run's evidence called for, or "none" before the first run.
  var desired: str

  action init = all {
    accepted' = List(), late' = "none", posts' = 0, delivery' = "Idle", runOk' = true, warning' = false, desired' = "none"
  }

  val landed = if (late == "none") accepted else accepted.append(late)

  action finish(log: List[str], pending: str, sent: int, state: str, target: str): bool = all {
    accepted' = log,
    late' = pending,
    posts' = sent,
    delivery' = state,
    runOk' = true,
    warning' = mustRepair(state),
    desired' = target,
  }

  // Clear evidence, then a blocker. The success times out and lands later. The acknowledged
  // failure can be overtaken, so the run warns and leaves the repair to the next run.
  action lateSuccess = all {
    latest(landed) != "success",
    finish(landed.append("failure"), "success", 2, posted(posted("Idle", false, false), true, true), "failure"),
  }

  // Clear evidence, then a blocker. The success is acknowledged and the correction rejected.
  // Nothing more is sent for the SHA in this run.
  action rejectedCorrection = all {
    latest(landed) != "success",
    finish(landed.append("success"), "none", 2, posted(posted("Idle", true, false), false, true), "failure"),
  }

  // The success response is lost, and the reread shows the write. Only that observation settles it.
  action confirmedLoss = all {
    latest(landed) != "success",
    finish(landed.append("success"), "none", 1, observed(posted("Idle", false, false)), "success"),
  }

  // A fresh run writes when GitHub's latest status differs from the evidence, whatever an earlier
  // run had acknowledged.
  action repairTo(target: str): bool = {
    val write = latest(landed) != target
    finish(
      if (write) landed.append(target) else landed,
      "none",
      if (write) 1 else 0,
      if (write) posted("Idle", true, false) else "Idle",
      target,
    )
  }
  action repair = {
    nondet target = Set("success", "failure").oneOf()
    repairTo(target)
  }

  action step = any { lateSuccess, rejectedCorrection, confirmedLoss, repair }

  // Transition laws, checked over every state and outcome.
  val ackNeverSettlesLoss = Set("InFlight", "Overtakable").forall(s =>
    Set(true, false).forall(c => posted(s, true, c) == "Overtakable"))
  val blockedSendsNothing = Set(true, false).forall(a =>
    Set(true, false).forall(c => posted("Blocked", a, c) == "Blocked")) and not(maySend("Blocked"))
  val failedCorrectionBlocks = STATES.forall(s => posted(s, false, true) == "Blocked")
  val repairPersists = STATES.forall(s =>
    Set(true, false).forall(a => Set(true, false).forall(c => mustRepair(s) implies mustRepair(posted(s, a, c)))))
  val onlyObservationSettles = observed("InFlight") == "Settled" and observed("Overtakable") == "Overtakable"
  val nextRunMayRepair = maySend("Idle") and not(mustRepair("Idle"))

  // Run outcomes.
  val exitMatchesDelivery = runOk and (warning == mustRepair(delivery))
  val lateSuccessNeverLast = (late == "none" and desired != "none" and not(warning)) implies latest(accepted) == desired
  val lostWriteWarns = late != "none" implies (warning and delivery == "Overtakable")
  val atMostOneCorrection = posts <= 2

  val safe = and {
    ackNeverSettlesLoss,
    blockedSendsNothing,
    failedCorrectionBlocks,
    repairPersists,
    onlyObservationSettles,
    nextRunMayRepair,
    exitMatchesDelivery,
    lateSuccessNeverLast,
    lostWriteWarns,
    atMostOneCorrection,
  }

  run lateThenRepairTest = init
    .then(lateSuccess)
    .then(all { assert(accepted == ["failure"] and late == "success" and runOk and warning), repairTo("failure") })
    .then(all { assert(safe), rejectedCorrection })
    .then(all { assert(delivery == "Blocked" and posts == 2), repairTo("failure") })
    .then(all { assert(accepted == ["failure", "success", "failure", "success", "failure"]), confirmedLoss })
    .then(all { assert(safe and runOk and delivery == "Settled"), init })
}
