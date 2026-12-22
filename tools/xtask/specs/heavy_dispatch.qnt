// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Whether heavy-dispatch.yml starts each hourly workflow of main (#1349, #1558).
// tools/xtask/workflows-domain/src/heavy.rs is the Rust decision; `xtask heavy-due decide`
// and `xtask heavy-due decide-all` replay it 1:1.
module heavy_dispatch {
  type Case = { last: str, head: str, minutes: int }
  type StartCase = { ex: str, gate: str, queue: str, last: str, nextEx: str }
  type Counts = { ci: int, lean: int, quint: int }
  type Flags = { ci: bool, lean: bool, quint: bool }

  pure val interval = 175
  // The first run, then every last outcome and head at one minute before and at the interval.
  pure def caseAt(i: int): Case =
    if (i == 0) { last: "none", head: "same", minutes: 0 }
    else if (i == 1) { last: "running", head: "same", minutes: 174 }
    else if (i == 2) { last: "running", head: "same", minutes: 175 }
    else if (i == 3) { last: "running", head: "changed", minutes: 174 }
    else if (i == 4) { last: "running", head: "changed", minutes: 175 }
    else if (i == 5) { last: "succeeded", head: "same", minutes: 174 }
    else if (i == 6) { last: "succeeded", head: "same", minutes: 175 }
    else if (i == 7) { last: "succeeded", head: "changed", minutes: 174 }
    else if (i == 8) { last: "succeeded", head: "changed", minutes: 175 }
    else if (i == 9) { last: "failed", head: "same", minutes: 174 }
    else if (i == 10) { last: "failed", head: "same", minutes: 175 }
    else if (i == 11) { last: "failed", head: "changed", minutes: 174 }
    else { last: "failed", head: "changed", minutes: 175 }
  pure val caseCount = 13

  // Unified start-decision boundary cases (#2189): exceptions, gate failure, queue states,
  // previous-start states (174/175m, running, unreadable), and next-exception window (174/175m).
  pure def startCaseAt(i: int): StartCase =
    if (i == 0) { ex: "ci_daily", gate: "failed", queue: "unreadable", last: "running", nextEx: "min:0" }
    else if (i == 1) { ex: "quint_full", gate: "failed", queue: "1:1:3", last: "unreadable", nextEx: "min:5" }
    else if (i == 2) { ex: "none", gate: "failed", queue: "0:0:0", last: "never", nextEx: "none" }
    else if (i == 3) { ex: "none", gate: "ok", queue: "unreadable", last: "never", nextEx: "none" }
    else if (i == 4) { ex: "none", gate: "ok", queue: "1:0:0", last: "never", nextEx: "none" }
    else if (i == 5) { ex: "none", gate: "ok", queue: "0:1:0", last: "never", nextEx: "none" }
    else if (i == 6) { ex: "none", gate: "ok", queue: "0:0:3", last: "never", nextEx: "none" }
    else if (i == 7) { ex: "none", gate: "ok", queue: "0:0:2", last: "running", nextEx: "none" }
    else if (i == 8) { ex: "none", gate: "ok", queue: "0:0:2", last: "unreadable", nextEx: "none" }
    else if (i == 9) { ex: "none", gate: "ok", queue: "0:0:2", last: "min:174", nextEx: "none" }
    else if (i == 10) { ex: "none", gate: "ok", queue: "0:0:2", last: "min:175", nextEx: "min:174" }
    else if (i == 11) { ex: "none", gate: "ok", queue: "0:0:0", last: "never", nextEx: "min:174" }
    else if (i == 12) { ex: "none", gate: "ok", queue: "0:0:2", last: "min:175", nextEx: "min:175" }
    else if (i == 13) { ex: "none", gate: "ok", queue: "0:0:0", last: "never", nextEx: "none" }
    else { ex: "none", gate: "ok", queue: "0:0:0", last: "never", nextEx: "min:175" }
  pure val startCaseCount = 15

  pure def startDecision(sc: StartCase): str =
    if (sc.ex == "ci_daily" or sc.ex == "quint_full") "start"
    else if (sc.gate != "ok") "defer:gate_failed"
    else if (sc.queue == "unreadable") "defer:queue_unreadable"
    else if (sc.queue == "1:0:0" or sc.queue == "1:1:3") "defer:pr_queued"
    else if (sc.queue == "0:1:0") "defer:mq_queued"
    else if (sc.queue == "0:0:3") "defer:pr_in_progress_busy"
    else if (sc.last == "running") "defer:last_start_running"
    else if (sc.last == "unreadable") "defer:last_start_unreadable"
    else if (sc.last == "min:174") "defer:too_soon_since_last_start"
    else if (sc.nextEx == "min:174" or sc.nextEx == "min:5" or sc.nextEx == "min:0") "defer:too_close_to_next_exception"
    else "start"

  pure def startSound(sc: StartCase, d: str): bool = and {
    (sc.ex != "none") implies (d == "start"),
    (sc.ex == "none" and sc.gate != "ok") implies (d == "defer:gate_failed"),
    (sc.ex == "none" and sc.gate == "ok" and sc.queue == "unreadable") implies (d == "defer:queue_unreadable"),
    (sc.ex == "none" and sc.gate == "ok" and (sc.queue == "0:0:0" or sc.queue == "0:0:2")
      and (sc.last == "never" or sc.last == "min:175")
      and (sc.nextEx == "none" or sc.nextEx == "min:175")) implies (d == "start"),
    (d == "start" and sc.ex == "none") implies and {
      sc.gate == "ok",
      sc.queue == "0:0:0" or sc.queue == "0:0:2",
      sc.last == "never" or sc.last == "min:175",
      sc.nextEx == "none" or sc.nextEx == "min:175",
    },
  }
  pure val zeroCounts: Counts = { ci: 0, lean: 0, quint: 0 }
  pure val noFlags: Flags = { ci: false, lean: false, quint: false }
  pure val allFlags: Flags = { ci: true, lean: true, quint: true }

  pure def due(c: Case): bool =
    if (c.last == "none") true
    else if (c.minutes < interval) false
    else if (c.last == "running") false
    else if (c.last == "failed") true
    else c.head == "changed"

  // The properties, stated without the decision order of `due`.
  pure def sound(c: Case, d: bool): bool = and {
    c.last == "none" implies d,
    (c.last != "none" and c.minutes < interval) implies not(d),
    c.last == "running" implies not(d),
    (c.last == "succeeded" and c.head == "same") implies not(d),
    (c.last == "succeeded" and c.head == "changed" and c.minutes >= interval) implies d,
    (c.last == "failed" and c.minutes >= interval) implies d,
  }

  // One round of heavy-dispatch.yml is decide, dispatch and settle. Two rounds start within one
  // interval, as two pushes a few seconds apart do. GitHub accepts a dispatch before it lists the
  // run, so `unlisted` counts runs started per workflow that no reader of the listing can see yet.
  // "serial" is the workflow. The other three are broken copies for the negative controls:
  // - "per-run-group" gives every round a concurrency group of its own,
  // - "no-settle" ends a round as soon as its dispatch finishes without waiting for listing,
  // - "shared-verdict" reads only ci's listing and applies ci's verdict to all three workflows.
  var mode: str
  var holder: str
  var phaseA: str
  var phaseB: str
  var plannedA: Flags
  var plannedB: Flags
  var startedA: Flags
  var startedB: Flags
  var listed: Counts
  var unlisted: Counts
  // Counted give-ups per workflow when settle stops waiting on an unlisted run.
  var giveUps: Counts

  var index: int
  var current: Case
  var verdict: bool
  var startIndex: int
  var startCase: StartCase
  var startVerdict: str
  var workflowVerdicts: Flags
  var act: str

  pure def seenCount(n: int): Case = { last: if (n > 0) "running" else "none", head: "same", minutes: 0 }
  pure def seenDue(n: int): bool = n == 0
  def seenCi: Case = seenCount(listed.ci)

  def roundVerdicts: Flags =
    if (mode == "shared-verdict") {
      val d = seenDue(listed.ci)
      { ci: d, lean: d, quint: d }
    } else {
      { ci: seenDue(listed.ci), lean: seenDue(listed.lean), quint: seenDue(listed.quint) }
    }

  // At most one run starts per workflow in this interval, listed or not, plus one for each
  // give-up on that workflow (`xtask heavy-due settle` reads 36 times over three minutes and
  // cannot tell a late run from a lost one).
  val single = and {
    listed.ci + unlisted.ci <= 1 + giveUps.ci,
    listed.lean + unlisted.lean <= 1 + giveUps.lean,
    listed.quint + unlisted.quint <= 1 + giveUps.quint,
  }

  action visit(i: int): bool = {
    val c = caseAt(i)
    all {
      index' = i,
      current' = c,
      verdict' = due(c),
      startIndex' = startIndex, startCase' = startCase, startVerdict' = startVerdict,
      act' = "visit",
      mode' = mode, holder' = holder,
      phaseA' = phaseA, phaseB' = phaseB,
      plannedA' = plannedA, plannedB' = plannedB,
      startedA' = startedA, startedB' = startedB,
      listed' = listed, unlisted' = unlisted, giveUps' = giveUps,
      workflowVerdicts' = workflowVerdicts,
    }
  }

  // GitHub delivers a scheduled cron run for one workflow before the rounds start.
  action cron(w: str): bool = all {
    holder == "none",
    phaseA == "waiting",
    phaseB == "waiting",
    (w == "ci" and listed.ci + unlisted.ci == 0)
      or (w == "lean" and listed.lean + unlisted.lean == 0)
      or (w == "quint" and listed.quint + unlisted.quint == 0),
    listed' = {
      ci: if (w == "ci") listed.ci + 1 else listed.ci,
      lean: if (w == "lean") listed.lean + 1 else listed.lean,
      quint: if (w == "quint") listed.quint + 1 else listed.quint,
    },
    act' = "cron",
    index' = index, current' = current, verdict' = verdict, mode' = mode, holder' = holder,
    startIndex' = startIndex, startCase' = startCase, startVerdict' = startVerdict,
    phaseA' = phaseA, phaseB' = phaseB,
    plannedA' = plannedA, plannedB' = plannedB,
    startedA' = startedA, startedB' = startedB,
    unlisted' = unlisted, giveUps' = giveUps, workflowVerdicts' = workflowVerdicts,
  }

  action cronAny: bool = {
    nondet cCi = Bool.oneOf()
    nondet cLean = Bool.oneOf()
    nondet cQuint = Bool.oneOf()
    all {
      act == "visit",
      holder == "none",
      phaseA == "waiting",
      phaseB == "waiting",
      cCi or cLean or cQuint,
      cCi implies (listed.ci + unlisted.ci == 0),
      cLean implies (listed.lean + unlisted.lean == 0),
      cQuint implies (listed.quint + unlisted.quint == 0),
      listed' = {
        ci: listed.ci + (if (cCi) 1 else 0),
        lean: listed.lean + (if (cLean) 1 else 0),
        quint: listed.quint + (if (cQuint) 1 else 0),
      },
      act' = "cron",
      index' = index, current' = current, verdict' = verdict, mode' = mode, holder' = holder,
      startIndex' = startIndex, startCase' = startCase, startVerdict' = startVerdict,
      phaseA' = phaseA, phaseB' = phaseB,
      plannedA' = plannedA, plannedB' = plannedB,
      startedA' = startedA, startedB' = startedB,
      unlisted' = unlisted, giveUps' = giveUps, workflowVerdicts' = workflowVerdicts,
    }
  }

  action decide(r: str): bool = {
    val v = roundVerdicts
    val anyDue = v.ci or v.lean or v.quint
    val isA = r == "a"
    val curPhase = if (isA) phaseA else phaseB
    val nextPhase = if (anyDue) "due" else "done"
    all {
      curPhase == "waiting",
      isA or phaseA != "waiting",
      mode == "per-run-group" or holder == "none",
      workflowVerdicts' = v,
      current' = seenCi,
      verdict' = seenDue(listed.ci),
      act' = "decide",
      phaseA' = if (isA) nextPhase else phaseA,
      phaseB' = if (isA) phaseB else nextPhase,
      holder' = if (anyDue and mode != "per-run-group") r else holder,
      plannedA' = if (isA) v else plannedA,
      plannedB' = if (isA) plannedB else v,
      startedA' = if (isA) noFlags else startedA,
      startedB' = if (isA) startedB else noFlags,
      index' = index, mode' = mode, listed' = listed, unlisted' = unlisted, giveUps' = giveUps,
      startIndex' = startIndex, startCase' = startCase, startVerdict' = startVerdict,
    }
  }

  // Dispatch every due workflow in round `r`, where `ok` selects which dispatches succeed and
  // which fail.
  action dispatchWith(r: str, ok: Flags, label: str): bool = {
    val isA = r == "a"
    val p = if (isA) plannedA else plannedB
    val s: Flags = { ci: p.ci and ok.ci, lean: p.lean and ok.lean, quint: p.quint and ok.quint }
    all {
      (if (isA) phaseA else phaseB) == "due",
      phaseA' = if (isA) "sent" else phaseA,
      phaseB' = if (isA) phaseB else "sent",
      startedA' = if (isA) s else startedA,
      startedB' = if (isA) startedB else s,
      unlisted' = {
        ci: unlisted.ci + (if (s.ci) 1 else 0),
        lean: unlisted.lean + (if (s.lean) 1 else 0),
        quint: unlisted.quint + (if (s.quint) 1 else 0),
      },
      act' = label,
      index' = index, current' = current, verdict' = verdict, mode' = mode, holder' = holder,
      startIndex' = startIndex, startCase' = startCase, startVerdict' = startVerdict,
      plannedA' = plannedA, plannedB' = plannedB, listed' = listed, giveUps' = giveUps,
      workflowVerdicts' = workflowVerdicts,
    }
  }

  action dispatch(r: str): bool = dispatchWith(r, allFlags, "dispatch")

  action dispatchFail(r: str, ok: Flags): bool = all {
    not(ok.ci and ok.lean and ok.quint),
    dispatchWith(r, ok, "dispatch_fail"),
  }

  action list(w: str): bool = all {
    (w == "ci" and unlisted.ci > 0)
      or (w == "lean" and unlisted.lean > 0)
      or (w == "quint" and unlisted.quint > 0),
    unlisted' = {
      ci: if (w == "ci") unlisted.ci - 1 else unlisted.ci,
      lean: if (w == "lean") unlisted.lean - 1 else unlisted.lean,
      quint: if (w == "quint") unlisted.quint - 1 else unlisted.quint,
    },
    listed' = {
      ci: if (w == "ci") listed.ci + 1 else listed.ci,
      lean: if (w == "lean") listed.lean + 1 else listed.lean,
      quint: if (w == "quint") listed.quint + 1 else listed.quint,
    },
    act' = "list",
    index' = index, current' = current, verdict' = verdict, mode' = mode, holder' = holder,
    startIndex' = startIndex, startCase' = startCase, startVerdict' = startVerdict,
    phaseA' = phaseA, phaseB' = phaseB,
    plannedA' = plannedA, plannedB' = plannedB,
    startedA' = startedA, startedB' = startedB,
    giveUps' = giveUps, workflowVerdicts' = workflowVerdicts,
  }

  action listAny: bool = {
    nondet lCi = Bool.oneOf()
    nondet lLean = Bool.oneOf()
    nondet lQuint = Bool.oneOf()
    all {
      lCi or lLean or lQuint,
      lCi implies unlisted.ci > 0,
      lLean implies unlisted.lean > 0,
      lQuint implies unlisted.quint > 0,
      unlisted' = {
        ci: unlisted.ci - (if (lCi) 1 else 0),
        lean: unlisted.lean - (if (lLean) 1 else 0),
        quint: unlisted.quint - (if (lQuint) 1 else 0),
      },
      listed' = {
        ci: listed.ci + (if (lCi) 1 else 0),
        lean: listed.lean + (if (lLean) 1 else 0),
        quint: listed.quint + (if (lQuint) 1 else 0),
      },
      act' = "list",
      index' = index, current' = current, verdict' = verdict, mode' = mode, holder' = holder,
      startIndex' = startIndex, startCase' = startCase, startVerdict' = startVerdict,
      phaseA' = phaseA, phaseB' = phaseB,
      plannedA' = plannedA, plannedB' = plannedB,
      startedA' = startedA, startedB' = startedB,
      giveUps' = giveUps, workflowVerdicts' = workflowVerdicts,
    }
  }

  // The round ends once every workflow this round dispatched is listed, also after another
  // workflow's dispatch failed.
  action settle(r: str): bool = {
    val isA = r == "a"
    val s = if (isA) startedA else startedB
    all {
      (if (isA) phaseA else phaseB) == "sent",
      mode == "no-settle" or and {
        s.ci implies not(seenDue(listed.ci)),
        s.lean implies not(seenDue(listed.lean)),
        s.quint implies not(seenDue(listed.quint)),
      },
      workflowVerdicts' = { ci: seenDue(listed.ci), lean: seenDue(listed.lean), quint: seenDue(listed.quint) },
      current' = seenCi,
      verdict' = seenDue(listed.ci),
      act' = "settle",
      phaseA' = if (isA) "done" else phaseA,
      phaseB' = if (isA) phaseB else "done",
      holder' = if (holder == r) "none" else holder,
      index' = index, mode' = mode,
      startIndex' = startIndex, startCase' = startCase, startVerdict' = startVerdict,
      plannedA' = plannedA, plannedB' = plannedB,
      startedA' = startedA, startedB' = startedB,
      listed' = listed, unlisted' = unlisted, giveUps' = giveUps,
    }
  }

  // settle gives up on the dispatched workflows that are still not listed: each unsettled
  // workflow gets one counted give-up so the next round may retry only those.
  action lose(r: str): bool = {
    val isA = r == "a"
    val s = if (isA) startedA else startedB
    val ciUnsettled = s.ci and seenDue(listed.ci)
    val leanUnsettled = s.lean and seenDue(listed.lean)
    val quintUnsettled = s.quint and seenDue(listed.quint)
    all {
      (if (isA) phaseA else phaseB) == "sent",
      ciUnsettled or leanUnsettled or quintUnsettled,
      giveUps' = {
        ci: giveUps.ci + (if (ciUnsettled) 1 else 0),
        lean: giveUps.lean + (if (leanUnsettled) 1 else 0),
        quint: giveUps.quint + (if (quintUnsettled) 1 else 0),
      },
      act' = "lose",
      phaseA' = if (isA) "done" else phaseA,
      phaseB' = if (isA) phaseB else "done",
      holder' = if (holder == r) "none" else holder,
      index' = index, current' = current, verdict' = verdict, mode' = mode,
      startIndex' = startIndex, startCase' = startCase, startVerdict' = startVerdict,
      plannedA' = plannedA, plannedB' = plannedB,
      startedA' = startedA, startedB' = startedB,
      listed' = listed, unlisted' = unlisted, workflowVerdicts' = workflowVerdicts,
    }
  }

  action visitStart(i: int): bool = {
    val sc = startCaseAt(i)
    all {
      startIndex' = i,
      startCase' = sc,
      startVerdict' = startDecision(sc),
      act' = "visit_start",
      index' = index, current' = current, verdict' = verdict, mode' = mode, holder' = holder,
      phaseA' = phaseA, phaseB' = phaseB,
      plannedA' = plannedA, plannedB' = plannedB,
      startedA' = startedA, startedB' = startedB,
      listed' = listed, unlisted' = unlisted, giveUps' = giveUps,
      workflowVerdicts' = workflowVerdicts,
    }
  }

  action initWith(m: str): bool = all {
    index' = 0,
    current' = caseAt(0),
    verdict' = due(caseAt(0)),
    startIndex' = 0,
    startCase' = startCaseAt(0),
    startVerdict' = startDecision(startCaseAt(0)),
    workflowVerdicts' = allFlags,
    act' = "visit",
    mode' = m,
    holder' = "none",
    phaseA' = "waiting",
    phaseB' = "waiting",
    plannedA' = noFlags,
    plannedB' = noFlags,
    startedA' = noFlags,
    startedB' = noFlags,
    listed' = zeroCounts,
    unlisted' = zeroCounts,
    giveUps' = zeroCounts,
  }
  action init = initWith("serial")
  // The walk over the decision table, which `xtask heavy-due decide` replays.
  action walk = visit(if (index + 1 < caseCount) index + 1 else 0)
  // The walk over the unified start-decision table, which `xtask heavy-due start-decision` replays.
  action startWalk = visitStart(if (startIndex + 1 < startCaseCount) startIndex + 1 else 0)
  action decideStep = decide(if (phaseA == "waiting") "a" else "b")
  action dispatchStep = {
    nondet okCi = Bool.oneOf()
    nondet okLean = Bool.oneOf()
    nondet okQuint = Bool.oneOf()
    dispatchWith(
      if (phaseA == "due") "a" else "b",
      { ci: okCi, lean: okLean, quint: okQuint },
      if (okCi and okLean and okQuint) "dispatch" else "dispatch_fail",
    )
  }
  action settleStep = settle(if (phaseA == "sent") "a" else "b")
  action loseStep = lose(if (phaseA == "sent") "a" else "b")
  action walkAfterRounds = all {
    phaseA == "done",
    phaseB == "done",
    unlisted.ci == 0,
    unlisted.lean == 0,
    unlisted.quint == 0,
    walk,
  }
  // Keep `step` focused on the round protocol until both rounds finish and settle/list, then walk
  // the decision table without deadlock or 2^N interleaving blowup (`table` also checks all 13 cases).
  action round = any {
    decideStep,
    dispatchStep,
    settleStep,
    loseStep,
    listAny,
    cronAny,
  }
  action step = any { round, walkAfterRounds }

  val table = 0.to(caseCount - 1).forall(i => sound(caseAt(i), due(caseAt(i))))
  val startTable = 0.to(startCaseCount - 1).forall(i => startSound(startCaseAt(i), startDecision(startCaseAt(i))))
  val safe = and { table, startTable, sound(current, verdict), startSound(startCase, startVerdict), single }

  run startDecisionTableTest = init
    .then(all { assert(startVerdict == "start"), startWalk })
    .then(all { assert(startVerdict == "start"), startWalk })
    .then(all { assert(startVerdict == "defer:gate_failed"), startWalk })
    .then(all { assert(startVerdict == "defer:queue_unreadable"), startWalk })
    .then(all { assert(startVerdict == "defer:pr_queued"), startWalk })
    .then(all { assert(startVerdict == "defer:mq_queued"), startWalk })
    .then(all { assert(startVerdict == "defer:pr_in_progress_busy"), startWalk })
    .then(all { assert(startVerdict == "defer:last_start_running"), startWalk })
    .then(all { assert(startVerdict == "defer:last_start_unreadable"), startWalk })
    .then(all { assert(startVerdict == "defer:too_soon_since_last_start"), startWalk })
    .then(all { assert(startVerdict == "defer:too_close_to_next_exception"), startWalk })
    .then(all { assert(startVerdict == "defer:too_close_to_next_exception"), startWalk })
    .then(all { assert(startVerdict == "start"), startWalk })
    .then(all { assert(startVerdict == "start"), startWalk })
    .expect(startVerdict == "start" and safe)

  run seenDueEquivalenceTest =
    init.expect(0.to(2).forall(n => seenDue(n) == due(seenCount(n))))

  run firstRunTest = init.then(all { assert(verdict), walk }).then(all { assert(not(verdict)), walk }).expect(safe)

  // The second round reads the runs the first one started as running and skips all three.
  run serialRoundTest = init
    .then(decide("a"))
    .then(dispatch("a"))
    .then(list("lean"))
    .then(list("quint"))
    .then(list("ci"))
    .then(settle("a"))
    .then(decide("b"))
    .expect(phaseB == "done" and workflowVerdicts == noFlags and safe)

  // When ci.yml's dispatch fails in consecutive rounds, Lean Verify and Quint Verify still settle
  // in round a and are skipped in round b.
  run ciFailureDoesNotRedispatchLeanOrQuintTest = init
    .then(decide("a"))
    .then(dispatchFail("a", { ci: false, lean: true, quint: true }))
    .then(list("lean"))
    .then(list("quint"))
    .then(settle("a"))
    .then(decide("b"))
    .then(dispatchFail("b", { ci: false, lean: true, quint: true }))
    .then(settle("b"))
    .expect(
      listed.lean == 1 and listed.quint == 1 and listed.ci == 0
        and workflowVerdicts == { ci: true, lean: false, quint: false }
        and safe
    )

  // A cron run delivered by GitHub within the interval suppresses dispatching that workflow.
  run cronRunSkipsDispatchTest = init
    .then(cron("lean"))
    .then(decide("a"))
    .expect(
      workflowVerdicts == { ci: true, lean: false, quint: true }
        and plannedA == { ci: true, lean: false, quint: true }
        and safe
    )

  // Counted give-up: giving up on ci allows one extra ci run, while lean and quint stay bounded by 1.
  run lateListingAfterGivingUpStartsTwoRunsTest = init
    .then(decide("a"))
    .then(dispatch("a"))
    .then(list("lean"))
    .then(list("quint"))
    .then(lose("a"))
    .then(decide("b"))
    .then(dispatch("b"))
    .then(list("ci"))
    .then(list("ci"))
    .then(settle("b"))
    .expect(
      giveUps == { ci: 1, lean: 0, quint: 0 }
        and listed == { ci: 2, lean: 1, quint: 1 }
        and safe
    )

  // Negative controls: each broken copy starts two runs of a workflow in one interval with 0 give-ups.
  run sharedVerdictStartsLeanTwiceTest = initWith("shared-verdict")
    .then(decide("a"))
    .then(dispatchFail("a", { ci: false, lean: true, quint: true }))
    .then(list("lean"))
    .then(list("quint"))
    .then(settle("a"))
    .then(decide("b"))
    .then(dispatchFail("b", { ci: false, lean: true, quint: true }))
    .expect(listed.lean + unlisted.lean == 2 and giveUps.lean == 0 and not(single))

  run perRunGroupStartsTwoRunsTest = initWith("per-run-group")
    .then(decide("a")).then(decide("b"))
    .then(dispatch("a")).then(dispatch("b"))
    .expect(not(single))

  run roundEndsBeforeTheRunIsListedTest = initWith("no-settle")
    .then(decide("a"))
    .then(dispatch("a"))
    .then(settle("a"))
    .then(decide("b"))
    .then(dispatch("b"))
    .expect(not(single))
}
