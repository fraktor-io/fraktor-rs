// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Whether heavy-dispatch.yml starts each hourly workflow of main (#1349, #1558).
// tools/xtask/workflows-domain/src/heavy.rs is the Rust decision; `xtask heavy-due decide`
// and `xtask heavy-due decide-all` replay it 1:1.
module heavy_dispatch {
  type Case = { last: str, head: str, minutes: int }
  type Counts = { ci: int, lean: int, quint: int }
  type Flags = { ci: bool, lean: bool, quint: bool }

  pure val interval = 55
  // The first run, then every last outcome and head at one minute before and at the interval.
  pure val cases: List[Case] = [
    { last: "none", head: "same", minutes: 0 },
    { last: "running", head: "same", minutes: 54 }, { last: "running", head: "same", minutes: 55 },
    { last: "running", head: "changed", minutes: 54 }, { last: "running", head: "changed", minutes: 55 },
    { last: "succeeded", head: "same", minutes: 54 }, { last: "succeeded", head: "same", minutes: 55 },
    { last: "succeeded", head: "changed", minutes: 54 }, { last: "succeeded", head: "changed", minutes: 55 },
    { last: "failed", head: "same", minutes: 54 }, { last: "failed", head: "same", minutes: 55 },
    { last: "failed", head: "changed", minutes: 54 }, { last: "failed", head: "changed", minutes: 55 },
  ]
  pure val caseCount = 13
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
  pure val rounds = Set("a", "b")
  // "serial" is the workflow. The other three are broken copies for the negative controls:
  // - "per-run-group" gives every round a concurrency group of its own,
  // - "no-settle" ends a round as soon as its dispatch finishes without waiting for listing,
  // - "shared-verdict" reads only ci's listing and applies ci's verdict to all three workflows.
  var mode: str
  var holder: str
  var phase: str -> str
  var planned: str -> Flags
  var started: str -> Flags
  var listed: Counts
  var unlisted: Counts
  // Counted give-ups per workflow when settle stops waiting on an unlisted run.
  var giveUps: Counts

  var index: int
  var current: Case
  var verdict: bool
  var workflowVerdicts: Flags
  var act: str

  pure def seenCount(n: int): Case = { last: if (n > 0) "running" else "none", head: "same", minutes: 0 }
  def seenCi: Case = seenCount(listed.ci)
  def seenLean: Case = seenCount(listed.lean)
  def seenQuint: Case = seenCount(listed.quint)

  def roundVerdicts: Flags =
    if (mode == "shared-verdict") {
      val d = due(seenCi)
      { ci: d, lean: d, quint: d }
    } else {
      { ci: due(seenCi), lean: due(seenLean), quint: due(seenQuint) }
    }

  // At most one run starts per workflow in this interval, listed or not, plus one for each
  // give-up on that workflow (`xtask heavy-due settle` reads 36 times over three minutes and
  // cannot tell a late run from a lost one).
  val single = and {
    listed.ci + unlisted.ci <= 1 + giveUps.ci,
    listed.lean + unlisted.lean <= 1 + giveUps.lean,
    listed.quint + unlisted.quint <= 1 + giveUps.quint,
  }

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    verdict' = due(cases[i]),
    act' = "visit",
    mode' = mode, holder' = holder, phase' = phase, planned' = planned, started' = started,
    listed' = listed, unlisted' = unlisted, giveUps' = giveUps,
    workflowVerdicts' = workflowVerdicts,
  }

  // GitHub delivers a scheduled cron run for one workflow before the rounds start.
  action cron(w: str): bool = all {
    holder == "none",
    phase.get("a") == "waiting",
    phase.get("b") == "waiting",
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
    phase' = phase, planned' = planned, started' = started, unlisted' = unlisted,
    giveUps' = giveUps, workflowVerdicts' = workflowVerdicts,
  }

  action decide(r: str): bool = {
    val v = roundVerdicts
    val anyDue = v.ci or v.lean or v.quint
    all {
      phase.get(r) == "waiting",
      r == "a" or phase.get("a") != "waiting",
      mode == "per-run-group" or holder == "none",
      workflowVerdicts' = v,
      current' = seenCi,
      verdict' = due(seenCi),
      act' = "decide",
      phase' = phase.set(r, if (anyDue) "due" else "done"),
      holder' = if (anyDue and mode != "per-run-group") r else holder,
      planned' = planned.set(r, v),
      started' = started.set(r, noFlags),
      index' = index, mode' = mode, listed' = listed, unlisted' = unlisted, giveUps' = giveUps,
    }
  }

  // Dispatch every due workflow in round `r`, where `ok` selects which dispatches succeed and
  // which fail.
  action dispatchWith(r: str, ok: Flags, label: str): bool = {
    val p = planned.get(r)
    val s: Flags = { ci: p.ci and ok.ci, lean: p.lean and ok.lean, quint: p.quint and ok.quint }
    all {
      phase.get(r) == "due",
      phase' = phase.set(r, "sent"),
      started' = started.set(r, s),
      unlisted' = {
        ci: unlisted.ci + (if (s.ci) 1 else 0),
        lean: unlisted.lean + (if (s.lean) 1 else 0),
        quint: unlisted.quint + (if (s.quint) 1 else 0),
      },
      act' = label,
      index' = index, current' = current, verdict' = verdict, mode' = mode, holder' = holder,
      planned' = planned, listed' = listed, giveUps' = giveUps, workflowVerdicts' = workflowVerdicts,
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
    phase' = phase, planned' = planned, started' = started, giveUps' = giveUps,
    workflowVerdicts' = workflowVerdicts,
  }

  // The round ends once every workflow this round dispatched is listed, also after another
  // workflow's dispatch failed.
  action settle(r: str): bool = {
    val s = started.get(r)
    all {
      phase.get(r) == "sent",
      mode == "no-settle" or and {
        s.ci implies not(due(seenCi)),
        s.lean implies not(due(seenLean)),
        s.quint implies not(due(seenQuint)),
      },
      workflowVerdicts' = { ci: due(seenCi), lean: due(seenLean), quint: due(seenQuint) },
      current' = seenCi,
      verdict' = due(seenCi),
      act' = "settle",
      phase' = phase.set(r, "done"),
      holder' = if (holder == r) "none" else holder,
      index' = index, mode' = mode, planned' = planned, started' = started,
      listed' = listed, unlisted' = unlisted, giveUps' = giveUps,
    }
  }

  // settle gives up on the dispatched workflows that are still not listed: each unsettled
  // workflow gets one counted give-up so the next round may retry only those.
  action lose(r: str): bool = {
    val s = started.get(r)
    val ciUnsettled = s.ci and due(seenCi)
    val leanUnsettled = s.lean and due(seenLean)
    val quintUnsettled = s.quint and due(seenQuint)
    all {
      phase.get(r) == "sent",
      ciUnsettled or leanUnsettled or quintUnsettled,
      giveUps' = {
        ci: giveUps.ci + (if (ciUnsettled) 1 else 0),
        lean: giveUps.lean + (if (leanUnsettled) 1 else 0),
        quint: giveUps.quint + (if (quintUnsettled) 1 else 0),
      },
      act' = "lose",
      phase' = phase.set(r, "done"),
      holder' = if (holder == r) "none" else holder,
      index' = index, current' = current, verdict' = verdict, mode' = mode,
      planned' = planned, started' = started, listed' = listed, unlisted' = unlisted,
      workflowVerdicts' = workflowVerdicts,
    }
  }

  action initWith(m: str): bool = all {
    index' = 0,
    current' = cases[0],
    verdict' = due(cases[0]),
    workflowVerdicts' = allFlags,
    act' = "visit",
    mode' = m,
    holder' = "none",
    phase' = Map("a" -> "waiting", "b" -> "waiting"),
    planned' = Map("a" -> noFlags, "b" -> noFlags),
    started' = Map("a" -> noFlags, "b" -> noFlags),
    listed' = zeroCounts,
    unlisted' = zeroCounts,
    giveUps' = zeroCounts,
  }
  action init = initWith("serial")
  // The walk over the decision table, which `xtask heavy-due decide` replays.
  action walk = visit((index + 1) % caseCount)
  action round = any {
    nondet r = rounds.oneOf()
    any {
      decide(r),
      nondet okCi = Bool.oneOf()
      nondet okLean = Bool.oneOf()
      nondet okQuint = Bool.oneOf()
      dispatchWith(
        r,
        { ci: okCi, lean: okLean, quint: okQuint },
        if (okCi and okLean and okQuint) "dispatch" else "dispatch_fail",
      ),
      settle(r),
      lose(r),
    },
    nondet w = Set("ci", "lean", "quint").oneOf()
    any { list(w), cron(w) },
  }
  action step = any { walk, round }

  val table = 0.to(caseCount - 1).forall(i => sound(cases[i], due(cases[i])))
  val safe = and { table, sound(current, verdict), single }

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
    .expect(phase.get("b") == "done" and workflowVerdicts == noFlags and safe)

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
        and planned.get("a") == { ci: true, lean: false, quint: true }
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
