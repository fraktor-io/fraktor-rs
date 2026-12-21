// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module draft_ready {
  type View = { open: bool, draft: bool, main: bool, local: bool, held: bool,
    returned: bool, fraktor: bool, quint: bool, lean: bool, light: bool,
    docs: bool, bug: bool, merge: str, optional: str, external: str,
    readyOnly: str, veil: str, veilLean: int, veilOther: int,
    ciTagKind: str, ciTagLean: int, ciTagReadiness: int, ciTagOther: int,
    prior: bool, latest: bool, tied: bool,
    complete: bool, current: bool, unchanged: bool, act: bool, readable: bool, fatal: bool, ambiguous: bool }
  pure val clean = { open: true, draft: true, main: true, local: true, held: false,
    returned: false, fraktor: true, quint: true, lean: true, light: true,
    docs: true, bug: true, merge: "MERGEABLE", optional: "ABSENT", external: "ABSENT",
    readyOnly: "ABSENT", veil: "ABSENT", veilLean: 0, veilOther: 0,
    ciTagKind: "ABSENT", ciTagLean: 0, ciTagReadiness: 0, ciTagOther: 0,
    prior: true, latest: true, tied: false,
    complete: true, current: true, unchanged: true, act: true, readable: true, fatal: false, ambiguous: false }

  pure def allowVeilSpecSkip(leanCount: int, otherCount: int): bool =
    leanCount > 0 and otherCount == 0

  pure def allowCiSuccessTagSkip(kind: str, ready: bool, leanCount: int, readinessCount: int, otherCount: int): bool =
    if (otherCount != 0) false
    else if (kind == "UNEXPANDED")
      (leanCount > 0 or readinessCount > 0) and leanCount <= 1 and readinessCount <= 1
    else if (kind == "EXPANDED")
      not(ready) and (
        (leanCount > 0 and readinessCount == 0) or (readinessCount > 0 and leanCount == 0)
      )
    else false

  pure def veilOk(v: View): bool =
    if (Set("ABSENT", "SUCCESS", "NEUTRAL").contains(v.veil)) true
    else if (v.veil == "SKIPPED") allowVeilSpecSkip(v.veilLean, v.veilOther)
    else false

  pure def ciTagOk(v: View): bool =
    if (v.ciTagKind == "ABSENT") true
    else allowCiSuccessTagSkip(v.ciTagKind, not(v.draft), v.ciTagLean, v.ciTagReadiness, v.ciTagOther)

  pure def permit(v: View): bool = and {
    v.open, v.draft, v.main, v.local, not(v.held), not(v.returned),
    // v.quint (Quint Verify Gate) is not required: Quint Verify runs hourly on main, not on a pull request.
    v.fraktor, v.lean, v.light, v.complete, v.current,
    v.docs, v.bug, v.merge == "MERGEABLE",
    Set("ABSENT", "SKIPPED", "SUCCESS", "NEUTRAL").contains(v.optional),
    Set("ABSENT", "SUCCESS").contains(v.external),
    Set("ABSENT", "SKIPPED_MAIN").contains(v.readyOnly),
    veilOk(v),
    ciTagOk(v),
    v.latest, not(v.tied) or v.prior,
    v.unchanged, v.act, v.readable, not(v.fatal)
  }
  pure val cases = [
    clean.with("open", false), clean.with("draft", false), clean.with("main", false),
    clean.with("local", false), clean.with("held", true), clean,
    clean.with("returned", true), clean.with("fraktor", false),
    clean.with("quint", false), clean.with("lean", false), clean.with("light", false),
    clean.with("complete", false), clean.with("current", false),
    clean.with("unchanged", false), clean.with("act", false),
    clean.with("readable", false), clean, clean.with("draft", false),
    clean.with("optional", "SKIPPED"), clean.with("optional", "FAILURE"),
    clean.with("prior", false), clean.with("latest", false),
    clean.with("prior", false).with("tied", true),
    clean.with("external", "SUCCESS"), clean.with("external", "FAILURE"),
    clean.with("merge", "CONFLICTING"), clean.with("merge", "UNKNOWN"),
    clean.with("merge", "MISSING"), clean.with("docs", false), clean.with("bug", false),
    clean.with("readyOnly", "SKIPPED_MAIN"), clean.with("readyOnly", "SKIPPED_OTHER"),
    clean.with("readyOnly", "FAILED"),
    // 33..38: unexpanded CI Success tag origin and cardinality rules
    clean.with("ciTagKind", "UNEXPANDED").with("ciTagLean", 1).with("ciTagReadiness", 1),
    clean.with("ciTagKind", "UNEXPANDED").with("ciTagLean", 1),
    clean.with("ciTagKind", "UNEXPANDED").with("ciTagReadiness", 1),
    clean.with("ciTagKind", "UNEXPANDED").with("ciTagLean", 2),
    clean.with("ciTagKind", "UNEXPANDED").with("ciTagReadiness", 2),
    clean.with("ciTagKind", "UNEXPANDED").with("ciTagLean", 1).with("ciTagReadiness", 1).with("ciTagOther", 1),
    // 39..42: expanded canonical CI Success tag homogeneous-origin rules
    clean.with("ciTagKind", "EXPANDED").with("ciTagLean", 1),
    clean.with("ciTagKind", "EXPANDED").with("ciTagReadiness", 1),
    clean.with("ciTagKind", "EXPANDED").with("ciTagLean", 1).with("ciTagReadiness", 1),
    clean.with("ciTagKind", "EXPANDED").with("ciTagLean", 1).with("ciTagOther", 1),
    // 43..46: Veil spec checks skip origin and conclusion rules
    clean.with("veil", "SKIPPED").with("veilLean", 1),
    clean.with("veil", "SKIPPED").with("veilOther", 1),
    clean.with("veil", "SKIPPED").with("veilLean", 1).with("veilOther", 1),
    clean.with("veil", "FAILURE").with("veilLean", 1),
    // 47..50: terminal ambiguous and fatal error handling
    clean.with("ambiguous", true), clean, clean.with("fatal", true), clean
  ]
  // Each bounded scan has one Ready PR and four eligible Drafts in priority order.
  // The two regular Drafts are oldest first. Raw strings represent parser classes.
  type Input = {
    raw: str, boostRaw: str, targetRaw: str, mqDepth: int, ready: str,
    bpRaw: str, queued: int, queuedOk: bool,
    minFreeRaw: str, freeRunners: int, runnersOk: bool
  }
  pure def baseInput(raw: str, ready: str, bpRaw: str, queued: int, queuedOk: bool): Input = {
    raw: raw, boostRaw: "", targetRaw: "", mqDepth: 0, ready: ready,
    bpRaw: bpRaw, queued: queued, queuedOk: queuedOk,
    minFreeRaw: "", freeRunners: 0, runnersOk: true
  }
  pure val scans = [
    baseInput("1", "pending", "", 0, true),
    baseInput("0", "clean", "", 0, true),
    baseInput("bad", "clean", "", 0, true),
    baseInput("1", "queue", "", 0, true),
    baseInput("1", "bug", "", 0, true),
    baseInput("1", "security", "", 0, true),
    baseInput("2", "pending", "", 0, true),
    baseInput("", "clean", "", 0, true),
    baseInput("2", "clean", "", 0, true),
    baseInput("2", "clean", "2", 1, true),
    baseInput("2", "clean", "2", 2, true),
    baseInput("2", "clean", "2", 3, true),
    baseInput("2", "clean", "0", 0, true),
    baseInput("2", "clean", "0", 1, true),
    baseInput("2", "clean", "bad", 0, true),
    baseInput("2", "clean", "2", 0, false),
    // Pull-boost when MQ is empty expands base cap 1 to 3 (1 busy Ready -> 2 regular slots).
    {raw:"1", boostRaw:"3", targetRaw:"2", mqDepth:0, ready:"pending", bpRaw:"", queued:0, queuedOk:true, minFreeRaw:"", freeRunners:0, runnersOk:true},
    // Steady-state cruise when mqDepth >= target holds at base cap 1 (1 busy Ready -> 0 slots).
    {raw:"1", boostRaw:"3", targetRaw:"2", mqDepth:2, ready:"pending", bpRaw:"", queued:0, queuedOk:true, minFreeRaw:"", freeRunners:0, runnersOk:true},
    // Partial pull-boost: mqDepth=1 < target=2 expands base cap 1 to 2 (1 busy Ready -> 1 slot).
    {raw:"1", boostRaw:"3", targetRaw:"2", mqDepth:1, ready:"pending", bpRaw:"", queued:0, queuedOk:true, minFreeRaw:"", freeRunners:0, runnersOk:true},
    // Resource-first runner headroom brake overrides empty MQ pull-boost; exempt still promotes.
    {raw:"1", boostRaw:"3", targetRaw:"4", mqDepth:0, ready:"clean", bpRaw:"", queued:0, queuedOk:true, minFreeRaw:"2", freeRunners:1, runnersOk:true},
    // Runner reserve protected at threshold: free=2 == minFree=2 is congested; exempt still promotes.
    {raw:"1", boostRaw:"3", targetRaw:"4", mqDepth:0, ready:"clean", bpRaw:"", queued:0, queuedOk:true, minFreeRaw:"2", freeRunners:2, runnersOk:true},
    // Above threshold: free=3 > minFree=2 admits 1st regular and exhausts headroom to 0 so 2nd defers.
    {raw:"1", boostRaw:"3", targetRaw:"4", mqDepth:0, ready:"clean", bpRaw:"", queued:0, queuedOk:true, minFreeRaw:"2", freeRunners:3, runnersOk:true},
    // Unavailable runner headroom fails closed to backpressure for regular drafts, allows exempt.
    {raw:"1", boostRaw:"3", targetRaw:"4", mqDepth:0, ready:"clean", bpRaw:"", queued:0, queuedOk:true, minFreeRaw:"2", freeRunners:0, runnersOk:false},
    // Invalid boostMaxReady syntax fails closed; exempt still promotes.
    {raw:"1", boostRaw:"bad", targetRaw:"2", mqDepth:0, ready:"clean", bpRaw:"", queued:0, queuedOk:true, minFreeRaw:"", freeRunners:0, runnersOk:true},
    // Inverted boostMaxReady < baseCap fails closed; exempt still promotes.
    {raw:"2", boostRaw:"1", targetRaw:"4", mqDepth:0, ready:"clean", bpRaw:"", queued:0, queuedOk:true, minFreeRaw:"", freeRunners:0, runnersOk:true},
    // Invalid targetMqDepth syntax fails closed; exempt still promotes.
    {raw:"1", boostRaw:"3", targetRaw:"bad", mqDepth:0, ready:"clean", bpRaw:"", queued:0, queuedOk:true, minFreeRaw:"", freeRunners:0, runnersOk:true},
    // Invalid minFreePrRunners syntax fails closed; exempt still promotes.
    {raw:"2", boostRaw:"", targetRaw:"", mqDepth:0, ready:"clean", bpRaw:"", queued:0, queuedOk:true, minFreeRaw:"bad", freeRunners:4, runnersOk:true},
    // Zero base cap kill-switch blocks regular drafts even when pull-boost vars are configured.
    {raw:"0", boostRaw:"3", targetRaw:"4", mqDepth:0, ready:"clean", bpRaw:"", queued:0, queuedOk:true, minFreeRaw:"", freeRunners:0, runnersOk:true},
    // MinFree(0) with 0 free runners is congested; exempt still promotes.
    {raw:"2", boostRaw:"", targetRaw:"", mqDepth:0, ready:"clean", bpRaw:"", queued:0, queuedOk:true, minFreeRaw:"0", freeRunners:0, runnersOk:true},
    // MinFree(0) with 1 free runner admits 1st regular draft and paces 2nd.
    {raw:"2", boostRaw:"", targetRaw:"", mqDepth:0, ready:"clean", bpRaw:"", queued:0, queuedOk:true, minFreeRaw:"0", freeRunners:1, runnersOk:true},
    // Ready PR skip provenance rules: paired unexpanded CI tag + Veil skip releases WIP slot;
    // expanded tag, wrong-workflow Veil skip, and duplicate unexpanded CI tag keep slot occupied.
    baseInput("1", "ready-veil-paired", "", 0, true),
    baseInput("1", "ready-expanded-tag", "", 0, true),
    baseInput("1", "ready-veil-wrong-wf", "", 0, true),
    baseInput("1", "ready-unexpanded-dup", "", 0, true)
  ]

  pure def readyGreen(ready: str): bool =
    if (ready == "clean") true
    else if (ready == "ready-veil-paired")
      allowVeilSpecSkip(1, 0) and allowCiSuccessTagSkip("UNEXPANDED", true, 1, 1, 0)
    else if (ready == "ready-expanded-tag")
      allowCiSuccessTagSkip("EXPANDED", true, 1, 0, 0)
    else if (ready == "ready-veil-wrong-wf")
      allowVeilSpecSkip(0, 1)
    else if (ready == "ready-unexpanded-dup")
      allowCiSuccessTagSkip("UNEXPANDED", true, 2, 0, 0)
    else false

  pure def reserve(
    left: int, bpMax: int, queued: int, queuedOk: bool,
    minFree: int, freeRunners: int, runnersOk: bool, invalid: bool, label: str
  ): {grant: bool, left: int, queued: int, freeRunners: int} =
    if (Set("bug", "security").contains(label)) {grant:true, left:left, queued:queued, freeRunners:freeRunners}
    else if (invalid) {grant:false, left:left, queued:queued, freeRunners:freeRunners}
    else if ((bpMax >= 0 and (not(queuedOk) or queued > bpMax)) or
      (minFree >= 0 and (not(runnersOk) or freeRunners <= minFree)))
      {grant:false, left:left, queued:queued, freeRunners:freeRunners}
    else if (left > 0)
      {grant:true, left:left - 1,
        queued:if (bpMax >= 0) queued + 1 else queued,
        freeRunners:if (minFree >= 0) 0 else freeRunners}
    else {grant:false, left:0, queued:queued, freeRunners:freeRunners}

  type ScanOutcome = {
    raw: str, boostRaw: str, targetRaw: str, mqDepth: int, ready: str,
    bpRaw: str, queued: int, queuedOk: bool,
    minFreeRaw: str, freeRunners: int, runnersOk: bool,
    baseCap: int, boostCap: int, effectiveCap: int,
    invalid: bool, backpressured: bool,
    bug: bool, security: bool, first: bool, second: bool, balanced: bool
  }

  pure def scan(v: Input): ScanOutcome = {
    val wipValid = Set("", "0", "1", "2").contains(v.raw)
    val boostValid = Set("", "1", "2", "3").contains(v.boostRaw)
    val targetValid = Set("", "0", "2", "4").contains(v.targetRaw)
    val bpValid = Set("", "0", "2").contains(v.bpRaw)
    val headroomValid = Set("", "0", "2").contains(v.minFreeRaw)
    val baseCap = if (v.raw == "") 10 else if (v.raw == "2") 2 else if (v.raw == "1") 1 else 0
    val boostCap =
      if (v.boostRaw == "") baseCap
      else if (v.boostRaw == "3") 3
      else if (v.boostRaw == "2") 2
      else if (v.boostRaw == "1") 1
      else 0
    val target = if (v.targetRaw == "4") 4 else if (v.targetRaw == "2") 2 else 0
    val boostOrdered = (v.boostRaw == "") or (boostCap >= baseCap)
    val invalid = not(wipValid) or not(boostValid) or not(targetValid) or not(boostOrdered)
      or not(bpValid) or not(headroomValid)
    val bpMax = if (v.bpRaw == "0") 0 else if (v.bpRaw == "2") 2 else -1
    val minFree = if (v.minFreeRaw == "0") 0 else if (v.minFreeRaw == "2") 2 else -1
    val queuedCongested = bpMax >= 0 and (not(v.queuedOk) or v.queued > bpMax)
    val runnerCongested = minFree >= 0 and (not(v.runnersOk) or v.freeRunners <= minFree)
    val backpressured = queuedCongested or runnerCongested
    val rawBoosted = baseCap + (if (target > v.mqDepth) target - v.mqDepth else 0)
    val effectiveCap =
      if (invalid) 0
      else if (baseCap == 0 or v.mqDepth >= target) baseCap
      else if (rawBoosted < boostCap) rawBoosted else boostCap
    val busy = if (Set("queue", "bug", "security").contains(v.ready) or readyGreen(v.ready)) 0 else 1
    val slots = if (not(invalid) and effectiveCap > busy) effectiveCap - busy else 0
    val b = reserve(slots, bpMax, v.queued, v.queuedOk, minFree, v.freeRunners, v.runnersOk, invalid, "bug")
    val s = reserve(b.left, bpMax, b.queued, v.queuedOk, minFree, b.freeRunners, v.runnersOk, invalid, "security")
    val a = reserve(s.left, bpMax, s.queued, v.queuedOk, minFree, s.freeRunners, v.runnersOk, invalid, "regular")
    val z = reserve(a.left, bpMax, a.queued, v.queuedOk, minFree, a.freeRunners, v.runnersOk, invalid, "regular")
    val spent = (if (a.grant) 1 else 0) + (if (z.grant) 1 else 0)
    val queueOk = (bpMax < 0) or (not(v.queuedOk) and spent == 0)
      or (v.queuedOk and z.queued == v.queued + spent and (spent == 0 or v.queued + spent - 1 <= bpMax))
    val runnersBudgetOk = (minFree < 0) or (not(v.runnersOk) and spent == 0)
      or (v.runnersOk and ((spent == 0 and z.freeRunners == v.freeRunners)
        or (spent == 1 and v.freeRunners > minFree and z.freeRunners == 0)))
    {raw:v.raw, boostRaw:v.boostRaw, targetRaw:v.targetRaw, mqDepth:v.mqDepth, ready:v.ready,
      bpRaw:v.bpRaw, queued:v.queued, queuedOk:v.queuedOk,
      minFreeRaw:v.minFreeRaw, freeRunners:v.freeRunners, runnersOk:v.runnersOk,
      baseCap:baseCap, boostCap:boostCap, effectiveCap:effectiveCap,
      invalid:invalid, backpressured:backpressured,
      bug:b.grant, security:s.grant, first:a.grant, second:z.grant,
      balanced: spent + z.left == slots and z.left >= 0 and queueOk and runnersBudgetOk}
  }
  var admission: ScanOutcome
  val capacitySafe = and {
    admission.bug, admission.security, admission.balanced,
    admission.invalid implies (not(admission.first) and not(admission.second) and admission.effectiveCap == 0),
    not(admission.invalid) implies
      (admission.effectiveCap >= admission.baseCap and admission.effectiveCap <= admission.boostCap),
    admission.backpressured implies (not(admission.first) and not(admission.second)),
    (not(admission.queuedOk) and Set("0", "2").contains(admission.bpRaw)) implies
      (admission.backpressured and not(admission.first) and not(admission.second)),
    (not(admission.runnersOk) and Set("0", "2").contains(admission.minFreeRaw)) implies
      (admission.backpressured and not(admission.first) and not(admission.second)),
    admission.first == (not(admission.invalid) and not(admission.backpressured) and
      (admission.effectiveCap > (if (Set("queue", "bug", "security", "clean", "ready-veil-paired").contains(admission.ready)) 0 else 1))),
    admission.second == (not(admission.invalid) and not(admission.backpressured) and
      (admission.effectiveCap - (if (Set("queue", "bug", "security", "clean", "ready-veil-paired").contains(admission.ready)) 0 else 1) >= 2) and
      (admission.bpRaw == "" or (admission.bpRaw == "2" and admission.queuedOk and admission.queued + 1 <= 2)) and
      admission.minFreeRaw == "")
  }
  // Two regular drafts. Only the first response can fail, or queued-runs / pr-runners polling can abort before reads.
  pure val faults = [
    "zero", "partial", "path", "global", "clean", "backpressure", "bad-bp", "bad-queued",
    "runner-headroom", "bad-min-free", "bad-runners"
  ]
  pure def details(fault: str): {fault:str, reads:int, promoted:int, aborted:bool} = {
    val pollBad = Set("bad-queued", "bad-runners").contains(fault)
    val inspect = not(pollBad) and not(Set("zero", "backpressure", "bad-bp", "runner-headroom", "bad-min-free").contains(fault))
    val isolated = fault == "partial" or fault == "path"
    val fatal = pollBad or (inspect and not(isolated) and fault != "clean")
    val first = inspect and fault == "clean"
    val second = inspect and not(fatal) and not(first)
    {fault:fault, reads:(if (first) 2 else if (inspect) 1 else 0) + (if (second) 2 else 0),
      promoted:if (first) 1 else if (second) 2 else 0, aborted:fatal}
  }
  var detail: {fault:str, reads:int, promoted:int, aborted:bool}
  val detailSafe = and {
    Set("zero", "backpressure", "bad-bp", "runner-headroom", "bad-min-free").contains(detail.fault) implies
      (detail.reads == 0 and detail.promoted == 0 and not(detail.aborted)),
    Set("bad-queued", "bad-runners").contains(detail.fault) implies
      (detail.aborted and detail.promoted == 0 and detail.reads == 0),
    Set("partial","path").contains(detail.fault) implies
      (detail.reads == 3 and detail.promoted == 2 and not(detail.aborted)),
    (detail.fault == "global") implies (detail.aborted and detail.promoted == 0 and detail.reads == 1),
    (detail.fault == "clean") implies (detail.promoted == 1 and detail.reads == 2 and not(detail.aborted))
  }
  var index: int
  var view: View
  var write: bool
  var stopped: bool
  action init = all { detail' = details(faults[0]), admission' = scan(scans[0]), index' = 0, view' = cases[0], write' = false, stopped' = false }
  action visit(i: int): bool = {
    val c = cases[i]
    all {
      detail' = details(faults[i % faults.length()]),
      admission' = scan(scans[i % scans.length()]), index' = i, view' = c,
      write' = (not(stopped) and permit(c)),
      stopped' = (stopped or c.fatal or c.ambiguous)
    }
  }
  action replay = visit((index + 1) % cases.length())
  action step = {
    nondet i = 0.to(cases.length() - 1).oneOf()
    visit(i)
  }
  val safe = and {
    capacitySafe, detailSafe,
    // Case 8 has no Quint Verify Gate check; Quint Verify runs hourly on main, not on a pull request (#1352).
    write implies Set(5, 8, 16, 18, 20, 23, 30, 33, 34, 35, 39, 40, 43, 47, 48, 50).contains(index),
    write implies (view.merge == "MERGEABLE" and view.latest and (not(view.tied) or view.prior)),
    write implies (veilOk(view) and ciTagOk(view)),
    (stopped and not(view.ambiguous)) implies not(write),
    (not(stopped) and Set(5, 8, 16, 18, 20, 23, 30, 33, 34, 35, 39, 40, 43, 48, 50).contains(index)) implies write
  }
  action checkWrite(i: int, result: bool): bool = visit(i).then(all { assert(write == result), visit(0) })
  run denialTest = init.then(visit(1)).then(all {assert(detailSafe), visit(3)})
    .then(all {assert(detail.aborted), visit(7)})
    .then(all {assert(detail.aborted and detail.reads == 0), visit(8)})
    .then(all {assert(not(detail.aborted) and detail.reads == 0), visit(10)})
    .then(all {assert(detail.aborted and detail.reads == 0), visit(0)})
  run quotaTest = init.then(visit(2)).then(all {assert(not(admission.first) and admission.security),visit(6)})
    .then(all {assert(admission.first and not(admission.second)),visit(8)})
    .then(all {assert(admission.second),visit(9)})
    .then(all {assert(admission.first and admission.second),visit(10)})
    .then(all {assert(admission.first and not(admission.second)),visit(11)})
    .then(all {assert(admission.backpressured and not(admission.first) and admission.bug),visit(12)})
    .then(all {assert(admission.first and not(admission.second)),visit(14)})
    .then(all {assert(admission.invalid and not(admission.first) and admission.security),visit(15)})
    .then(all {assert(not(admission.queuedOk) and admission.backpressured and not(admission.first) and admission.bug and admission.security),visit(16)})
    .then(all {assert(admission.effectiveCap == 3 and admission.first and admission.second),visit(17)})
    .then(all {assert(admission.effectiveCap == 1 and not(admission.first)),visit(18)})
    .then(all {assert(admission.effectiveCap == 2 and admission.first and not(admission.second)),visit(19)})
    .then(all {assert(admission.effectiveCap == 3 and admission.backpressured and not(admission.first) and admission.bug),visit(20)})
    .then(all {assert(admission.backpressured and not(admission.first) and not(admission.second) and admission.bug),visit(21)})
    .then(all {assert(admission.first and not(admission.second)),visit(22)})
    .then(all {assert(not(admission.runnersOk) and admission.backpressured and not(admission.first) and admission.bug),visit(24)})
    .then(all {assert(admission.invalid and not(admission.first) and admission.security),visit(27)})
    .then(all {assert(admission.effectiveCap == 0 and not(admission.first) and admission.bug),visit(28)})
    .then(all {assert(admission.backpressured and not(admission.first) and admission.bug),visit(29)})
    .then(all {assert(admission.first and not(admission.second)),visit(30)})
    .then(all {assert(admission.first and not(admission.second)),visit(31)})
    .then(all {assert(not(admission.first)),visit(32)})
    .then(all {assert(not(admission.first)),visit(33)})
    .then(all {assert(not(admission.first)),visit(0)})
  run releaseTest = init.then(checkWrite(4, false)).then(checkWrite(5, true))
  run recoveryTest = init.then(checkWrite(15, false)).then(checkWrite(16, true))
  run optionalTest = init.then(checkWrite(18, true)).then(checkWrite(19, false))
  run readyOnlySkipTest = init.then(checkWrite(30, true)).then(checkWrite(31, false)).then(checkWrite(32, false))
  run ciTagTest = init
    .then(checkWrite(33, true))
    .then(checkWrite(34, true))
    .then(checkWrite(35, true))
    .then(checkWrite(36, false))
    .then(checkWrite(37, false))
    .then(checkWrite(38, false))
    .then(checkWrite(39, true))
    .then(checkWrite(40, true))
    .then(checkWrite(41, false))
    .then(checkWrite(42, false))
  run veilSkipTest = init
    .then(checkWrite(43, true))
    .then(checkWrite(44, false))
    .then(checkWrite(45, false))
    .then(checkWrite(46, false))
  run rerunTest = init.then(checkWrite(20, true)).then(checkWrite(21, false)).then(checkWrite(22, false))
  run externalTest = init.then(checkWrite(23, true)).then(checkWrite(24, false))
  run conflictTest = init.then(checkWrite(25, false)).then(checkWrite(26, false)).then(checkWrite(27, false))
  run fatalTest = init.then(visit(49)).then(checkWrite(50, false))
  run ambiguousTest = init.then(visit(47)).then(checkWrite(48, false))
}
