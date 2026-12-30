// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module draft_ready {
  type View = { open: bool, draft: bool, main: bool, local: bool, held: bool,
    returned: bool, fraktor: bool, quint: bool, lean: bool, light: bool,
    docs: bool, bug: bool, merge: str, optional: str, external: str,
    readyOnly: str, veil: str, veilLean: int, veilOther: int,
    ciTagKind: str, ciTagLean: int, ciTagReadiness: int, ciTagOther: int,
    reviewerState: str, reviewerConfigValid: bool, threadsComplete: bool, unresolvedThreads: int,
    prior: bool, latest: bool, tied: bool,
    complete: bool, current: bool, unchanged: bool, act: bool, readable: bool, fatal: bool, ambiguous: bool }

  pure val CASE_COUNT: int = 59
  pure val SCAN_COUNT: int = 47
  pure val FAULT_COUNT: int = 11

  pure def reviewerTerminalOk(state: str): bool =
    state == "SUCCESS" or state == "NEUTRAL" or state == "SKIPPED"

  pure def reviewGateOk(v: View): bool = and {
    v.reviewerConfigValid,
    v.threadsComplete,
    v.unresolvedThreads == 0,
    reviewerTerminalOk(v.reviewerState)
  }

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

  // A code job (`CODE_JOB`), the aislop half of the fast gates (`FAST_GATES_AISLOP`) and the docs check
  // (`DOCS_CHECK`) run on one route alone. Each may be skipped only when the other route passed.
  pure def allowRouteSkip(kind: str, docsPassed: bool, codePassed: bool): bool =
    if (kind == "CODE_JOB" or kind == "FAST_GATES_AISLOP") docsPassed
    else if (kind == "DOCS_CHECK") codePassed
    else false

  pure def veilOk(v: View): bool =
    if (v.veil == "ABSENT" or v.veil == "SUCCESS" or v.veil == "NEUTRAL") true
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
    v.optional == "ABSENT" or v.optional == "SKIPPED" or v.optional == "SUCCESS" or v.optional == "NEUTRAL",
    v.external == "ABSENT" or v.external == "SUCCESS",
    v.readyOnly == "ABSENT" or v.readyOnly == "SKIPPED_MAIN",
    veilOk(v),
    ciTagOk(v),
    reviewGateOk(v),
    v.latest, not(v.tied) or v.prior,
    v.unchanged, v.act, v.readable, not(v.fatal)
  }

  // Construct each of the 59 case views directly by index so Apalache encodes one record
  // per step instead of a 59-element list of records built via chained .with(...) updates (#2123).
  // 0..17: basic eligibility, gate, freshness, and retry checks (5, 8, 16 clean/eligible)
  // 18..24: optional checks, prior/latest rerun tie-breaking, and external status contexts
  // 25..32: mergeability, docs/bug gates, and ready-only skip conclusions
  // 33..38: unexpanded CI Success tag origin and cardinality rules
  // 39..42: expanded canonical CI Success tag homogeneous-origin rules
  // 43..46: Veil spec checks skip origin and conclusion rules
  // 47..54: automated reviewer completion (NEUTRAL/SKIPPED/ABSENT/PENDING/FAILED), unresolved threads, and config fail-closed (#2174)
  // 55..58: terminal ambiguous and fatal error handling
  pure def caseAt(i: int): View = {
    open: i != 0,
    draft: i != 1 and i != 17,
    main: i != 2,
    local: i != 3,
    held: i == 4,
    returned: i == 6,
    fraktor: i != 7,
    quint: i != 8,
    lean: i != 9,
    light: i != 10,
    docs: i != 28,
    bug: i != 29,
    merge:
      if (i == 25) "CONFLICTING"
      else if (i == 26) "UNKNOWN"
      else if (i == 27) "MISSING"
      else "MERGEABLE",
    optional:
      if (i == 18) "SKIPPED"
      else if (i == 19) "FAILURE"
      else "ABSENT",
    external:
      if (i == 23) "SUCCESS"
      else if (i == 24) "FAILURE"
      else "ABSENT",
    readyOnly:
      if (i == 30) "SKIPPED_MAIN"
      else if (i == 31) "SKIPPED_OTHER"
      else if (i == 32) "FAILED"
      else "ABSENT",
    veil:
      if (i >= 43 and i <= 45) "SKIPPED"
      else if (i == 46) "FAILURE"
      else "ABSENT",
    veilLean: if (i == 43 or i == 45 or i == 46) 1 else 0,
    veilOther: if (i == 44 or i == 45) 1 else 0,
    ciTagKind:
      if (i >= 33 and i <= 38) "UNEXPANDED"
      else if (i >= 39 and i <= 42) "EXPANDED"
      else "ABSENT",
    ciTagLean:
      if (i == 36) 2
      else if (i == 33 or i == 34 or i == 38 or i == 39 or i == 41 or i == 42) 1
      else 0,
    ciTagReadiness:
      if (i == 37) 2
      else if (i == 33 or i == 35 or i == 38 or i == 40 or i == 41) 1
      else 0,
    ciTagOther: if (i == 38 or i == 42) 1 else 0,
    reviewerState:
      if (i == 47) "NEUTRAL"
      else if (i == 48) "SKIPPED"
      else if (i == 49) "ABSENT"
      else if (i == 50) "PENDING"
      else if (i == 51) "FAILED"
      else "SUCCESS",
    reviewerConfigValid: i != 54,
    threadsComplete: i != 53,
    unresolvedThreads: if (i == 52) 1 else 0,
    prior: i != 20 and i != 22,
    latest: i != 21,
    tied: i == 22,
    complete: i != 11,
    current: i != 12,
    unchanged: i != 13,
    act: i != 14,
    readable: i != 15,
    fatal: i == 57,
    ambiguous: i == 55
  }

  // Each bounded scan has one primary Ready PR, optional extra blocked Ready PRs, and four eligible Drafts.
  // The two regular Drafts are oldest first unless overlapMode == "first" prioritizes the disjoint newer Draft.
  type Input = {
    raw: str, boostRaw: str, targetRaw: str, hardRaw: str, mqDepth: int, ready: str,
    extraBlocked: int, overlapMode: str,
    bpRaw: str, queued: int, queuedOk: bool,
    minFreeRaw: str, freeRunners: int, runnersOk: bool
  }

  // Construct each of the 47 scan inputs directly by index (0..46) to keep Apalache encoding flat (#2123).
  // 0..15: base WIP cap, ready-PR status, and queued-run backpressure parser/threshold classes
  // 16..18: pull-boost expansion (empty MQ, steady-state cruise, partial pull-boost)
  // 19..22: resource-first runner headroom brake, threshold, single-slot admission, unavailable headroom
  // 23..27: invalid boost/target/headroom syntax, inverted boost < baseCap, zero base cap kill-switch
  // 28..29: MinFree(0) congested and single-slot admission
  // 30..33: Ready PR skip provenance rules (paired unexpanded, expanded tag, wrong-wf Veil, duplicate unexpanded)
  // 34..39: blocked Ready PR separation (conflicting/unresolved/failed) and hard_max_ready ceiling (#2168)
  // 40..42: blocked Ready PR under runner headroom brake, invalid/inverted hard_max_ready fail-closed (#2168)
  // 43..46: overlap-aware Draft prioritization, 2-slot tier order, all-overlapping & truncated fail-closed fallback (#2168)
  pure def scanAt(j: int): Input = {
    raw:
      if (j == 1 or j == 27) "0"
      else if (j == 2) "bad"
      else if (j == 7) ""
      else if (j == 6 or (j >= 8 and j <= 15) or j == 24 or j == 26 or j == 28 or j == 29
        or j == 37 or j == 38 or j == 44) "2"
      else "1",
    boostRaw:
      if ((j >= 16 and j <= 22) or j == 25 or j == 27 or j == 40 or j == 42) "3"
      else if (j == 23) "bad"
      else if (j == 24) "1"
      else "",
    targetRaw:
      if ((j >= 16 and j <= 18) or j == 23) "2"
      else if ((j >= 19 and j <= 22) or j == 24 or j == 27 or j == 40 or j == 42) "4"
      else if (j == 25) "bad"
      else "",
    hardRaw:
      if (j == 34 or j == 35 or j == 36 or j == 42) "2"
      else if (j == 37 or j == 38 or j == 43 or j == 45 or j == 46) "3"
      else if (j == 40 or j == 44) "4"
      else if (j == 41) "bad"
      else "",
    mqDepth: if (j == 17) 2 else if (j == 18) 1 else 0,
    ready:
      if (j == 0 or j == 6 or (j >= 16 and j <= 18)) "pending"
      else if (j == 3) "queue"
      else if (j == 4) "bug"
      else if (j == 5) "security"
      else if (j == 30) "ready-veil-paired"
      else if (j == 31) "ready-expanded-tag"
      else if (j == 32) "ready-veil-wrong-wf"
      else if (j == 33) "ready-unexpanded-dup"
      else if (j == 34 or j == 37 or j == 38 or j == 40 or (j >= 43 and j <= 46)) "conflicting"
      else if (j == 35) "unresolved"
      else if (j == 36 or j == 39) "failed"
      else "clean",
    extraBlocked:
      if (j == 37) 2
      else if (j == 38) 1
      else if (j == 39) 3
      else 0,
    overlapMode:
      if (j == 43 or j == 44) "first"
      else if (j == 45) "both"
      else if (j == 46) "truncated"
      else "none",
    bpRaw:
      if (j == 9 or j == 10 or j == 11 or j == 15) "2"
      else if (j == 12 or j == 13) "0"
      else if (j == 14) "bad"
      else "",
    queued:
      if (j == 9 or j == 13) 1
      else if (j == 10) 2
      else if (j == 11) 3
      else 0,
    queuedOk: j != 15,
    minFreeRaw:
      if ((j >= 19 and j <= 22) or j == 40) "2"
      else if (j == 26) "bad"
      else if (j == 28 or j == 29) "0"
      else "",
    freeRunners:
      if (j == 19 or j == 29) 1
      else if (j == 20 or j == 40) 2
      else if (j == 21) 3
      else if (j == 26) 4
      else 0,
    runnersOk: j != 22
  }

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

  pure def readyBlocked(ready: str): bool =
    ready == "conflicting" or ready == "unresolved" or ready == "failed"

  pure def reserve(
    left: int, bpMax: int, queued: int, queuedOk: bool,
    minFree: int, freeRunners: int, runnersOk: bool, invalid: bool, label: str
  ): {grant: bool, left: int, queued: int, freeRunners: int} =
    if (label == "bug" or label == "security") {grant:true, left:left, queued:queued, freeRunners:freeRunners}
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
    raw: str, boostRaw: str, targetRaw: str, hardRaw: str, mqDepth: int, ready: str,
    extraBlocked: int, overlapMode: str,
    bpRaw: str, queued: int, queuedOk: bool,
    minFreeRaw: str, freeRunners: int, runnersOk: bool,
    baseCap: int, boostCap: int, hardCap: int, effectiveCap: int,
    healthyReady: int, blockedReady: int, spent: int,
    invalid: bool, backpressured: bool,
    bug: bool, security: bool, first: bool, second: bool, balanced: bool
  }

  pure def scan(v: Input): ScanOutcome = {
    val wipValid = v.raw == "" or v.raw == "0" or v.raw == "1" or v.raw == "2"
    val boostValid = v.boostRaw == "" or v.boostRaw == "1" or v.boostRaw == "2" or v.boostRaw == "3"
    val targetValid = v.targetRaw == "" or v.targetRaw == "0" or v.targetRaw == "2" or v.targetRaw == "4"
    val hardValid = v.hardRaw == "" or v.hardRaw == "0" or v.hardRaw == "1"
      or v.hardRaw == "2" or v.hardRaw == "3" or v.hardRaw == "4"
    val bpValid = v.bpRaw == "" or v.bpRaw == "0" or v.bpRaw == "2"
    val headroomValid = v.minFreeRaw == "" or v.minFreeRaw == "0" or v.minFreeRaw == "2"
    val baseCap = if (v.raw == "") 10 else if (v.raw == "2") 2 else if (v.raw == "1") 1 else 0
    val boostCap =
      if (v.boostRaw == "") baseCap
      else if (v.boostRaw == "3") 3
      else if (v.boostRaw == "2") 2
      else if (v.boostRaw == "1") 1
      else 0
    val rawHardCap =
      if (v.hardRaw == "") boostCap + 3
      else if (v.hardRaw == "4") 4
      else if (v.hardRaw == "3") 3
      else if (v.hardRaw == "2") 2
      else if (v.hardRaw == "1") 1
      else 0
    val target = if (v.targetRaw == "4") 4 else if (v.targetRaw == "2") 2 else 0
    val boostOrdered = (v.boostRaw == "") or (boostCap >= baseCap)
    val hardOrdered = (v.hardRaw == "") or (rawHardCap >= boostCap)
    val invalid = not(wipValid) or not(boostValid) or not(targetValid) or not(hardValid)
      or not(boostOrdered) or not(hardOrdered) or not(bpValid) or not(headroomValid)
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
    val hardCap = if (invalid) 0 else rawHardCap
    val isBlocked = readyBlocked(v.ready)
    val healthyReady =
      if (v.ready == "queue" or v.ready == "bug" or v.ready == "security" or readyGreen(v.ready) or isBlocked) 0
      else 1
    val blockedReady = (if (isBlocked) 1 else 0) + v.extraBlocked
    val healthyRoom = if (effectiveCap > healthyReady) effectiveCap - healthyReady else 0
    val totalReady = healthyReady + blockedReady
    val totalRoom = if (hardCap > totalReady) hardCap - totalReady else 0
    val slots = if (invalid) 0 else if (healthyRoom < totalRoom) healthyRoom else totalRoom
    val b = reserve(slots, bpMax, v.queued, v.queuedOk, minFree, v.freeRunners, v.runnersOk, invalid, "bug")
    val s = reserve(b.left, bpMax, b.queued, v.queuedOk, minFree, b.freeRunners, v.runnersOk, invalid, "security")
    val r1 = reserve(s.left, bpMax, s.queued, v.queuedOk, minFree, s.freeRunners, v.runnersOk, invalid, "regular")
    val r2 = reserve(r1.left, bpMax, r1.queued, v.queuedOk, minFree, r1.freeRunners, v.runnersOk, invalid, "regular")
    val pickSecondFirst = v.overlapMode == "first"
    val firstGrant = if (pickSecondFirst) r2.grant else r1.grant
    val secondGrant = if (pickSecondFirst) r1.grant else r2.grant
    val spent = (if (r1.grant) 1 else 0) + (if (r2.grant) 1 else 0)
    val queueOk = (bpMax < 0) or (not(v.queuedOk) and spent == 0)
      or (v.queuedOk and r2.queued == v.queued + spent and (spent == 0 or v.queued + spent - 1 <= bpMax))
    val runnersBudgetOk = (minFree < 0) or (not(v.runnersOk) and spent == 0)
      or (v.runnersOk and ((spent == 0 and r2.freeRunners == v.freeRunners)
        or (spent == 1 and v.freeRunners > minFree and r2.freeRunners == 0)))
    {raw:v.raw, boostRaw:v.boostRaw, targetRaw:v.targetRaw, hardRaw:v.hardRaw, mqDepth:v.mqDepth, ready:v.ready,
      extraBlocked:v.extraBlocked, overlapMode:v.overlapMode,
      bpRaw:v.bpRaw, queued:v.queued, queuedOk:v.queuedOk,
      minFreeRaw:v.minFreeRaw, freeRunners:v.freeRunners, runnersOk:v.runnersOk,
      baseCap:baseCap, boostCap:boostCap, hardCap:hardCap, effectiveCap:effectiveCap,
      healthyReady:healthyReady, blockedReady:blockedReady, spent:spent,
      invalid:invalid, backpressured:backpressured,
      bug:b.grant, security:s.grant, first:firstGrant, second:secondGrant,
      balanced: spent + r2.left == slots and r2.left >= 0 and queueOk and runnersBudgetOk}
  }

  pure def readyExempt(r: str): bool =
    r == "queue" or r == "bug" or r == "security" or r == "clean" or r == "ready-veil-paired"

  var admission: ScanOutcome
  val capacitySafe = and {
    admission.bug, admission.security, admission.balanced,
    admission.invalid implies (
      not(admission.first) and not(admission.second) and admission.spent == 0
        and admission.effectiveCap == 0 and admission.hardCap == 0
    ),
    not(admission.invalid) implies (
      admission.effectiveCap >= admission.baseCap and admission.effectiveCap <= admission.boostCap
        and admission.hardCap >= admission.boostCap
    ),
    (not(admission.invalid) and admission.spent > 0) implies (
      admission.healthyReady + admission.spent <= admission.effectiveCap
        and admission.healthyReady + admission.blockedReady + admission.spent <= admission.hardCap
    ),
    (admission.healthyReady + admission.blockedReady >= admission.hardCap) implies (
      admission.spent == 0 and not(admission.first) and not(admission.second)
    ),
    admission.backpressured implies (not(admission.first) and not(admission.second) and admission.spent == 0),
    (not(admission.queuedOk) and (admission.bpRaw == "0" or admission.bpRaw == "2")) implies
      (admission.backpressured and not(admission.first) and not(admission.second)),
    (not(admission.runnersOk) and (admission.minFreeRaw == "0" or admission.minFreeRaw == "2")) implies
      (admission.backpressured and not(admission.first) and not(admission.second)),
    (not(admission.invalid) and not(admission.backpressured)
      and admission.healthyReady < admission.effectiveCap
      and admission.healthyReady + admission.blockedReady < admission.hardCap) implies
      (admission.spent >= 1),
    (admission.spent == 1 and admission.overlapMode == "first") implies (admission.second and not(admission.first)),
    (admission.spent == 1 and admission.overlapMode != "first") implies (admission.first and not(admission.second)),
    (admission.spent == 2) implies (admission.first and admission.second),
    (admission.spent == 0) implies (not(admission.first) and not(admission.second))
  }

  // Two regular drafts. Only the first response can fail, or queued-runs / pr-runners polling can abort before reads.
  pure def faultAt(k: int): str =
    if (k == 0) "zero"
    else if (k == 1) "partial"
    else if (k == 2) "path"
    else if (k == 3) "global"
    else if (k == 4) "clean"
    else if (k == 5) "backpressure"
    else if (k == 6) "bad-bp"
    else if (k == 7) "bad-queued"
    else if (k == 8) "runner-headroom"
    else if (k == 9) "bad-min-free"
    else "bad-runners"

  type DetailOutcome = {fault: str, reads: int, promoted: int, aborted: bool}
  pure def details(fault: str): DetailOutcome = {
    val pollBad = fault == "bad-queued" or fault == "bad-runners"
    val inspect = not(pollBad) and not(
      fault == "zero" or fault == "backpressure" or fault == "bad-bp"
        or fault == "runner-headroom" or fault == "bad-min-free"
    )
    val isolated = fault == "partial" or fault == "path"
    val fatal = pollBad or (inspect and not(isolated) and fault != "clean")
    val first = inspect and fault == "clean"
    val second = inspect and not(fatal) and not(first)
    {fault:fault, reads:(if (first) 2 else if (inspect) 1 else 0) + (if (second) 2 else 0),
      promoted:if (first) 1 else if (second) 2 else 0, aborted:fatal}
  }
  var detail: DetailOutcome
  val detailSafe = and {
    (detail.fault == "zero" or detail.fault == "backpressure" or detail.fault == "bad-bp"
      or detail.fault == "runner-headroom" or detail.fault == "bad-min-free") implies
      (detail.reads == 0 and detail.promoted == 0 and not(detail.aborted)),
    (detail.fault == "bad-queued" or detail.fault == "bad-runners") implies
      (detail.aborted and detail.promoted == 0 and detail.reads == 0),
    (detail.fault == "partial" or detail.fault == "path") implies
      (detail.reads == 3 and detail.promoted == 2 and not(detail.aborted)),
    (detail.fault == "global") implies (detail.aborted and detail.promoted == 0 and detail.reads == 1),
    (detail.fault == "clean") implies (detail.promoted == 1 and detail.reads == 2 and not(detail.aborted))
  }

  // Linear wrap-around for 0 <= i < CASE_COUNT to avoid symbolic modulo (%) in Apalache (#2123).
  pure def scanIndex(i: int): int = if (i < SCAN_COUNT) i else i - SCAN_COUNT
  pure def faultIndex(i: int): int =
    if (i < FAULT_COUNT) i
    else if (i < 2 * FAULT_COUNT) i - FAULT_COUNT
    else if (i < 3 * FAULT_COUNT) i - 2 * FAULT_COUNT
    else if (i < 4 * FAULT_COUNT) i - 3 * FAULT_COUNT
    else if (i < 5 * FAULT_COUNT) i - 4 * FAULT_COUNT
    else i - 5 * FAULT_COUNT

  // Case 8 has no Quint Verify Gate check; Quint Verify runs hourly on main, not on a pull request (#1352).
  pure def isPermittedCase(idx: int): bool =
    idx == 5 or idx == 8 or idx == 16 or idx == 18 or idx == 20 or idx == 23 or idx == 30
      or idx == 33 or idx == 34 or idx == 35 or idx == 39 or idx == 40 or idx == 43
      or idx == 47 or idx == 48 or idx == 56 or idx == 58

  pure def nextWrite(isStopped: bool, c: View): bool = not(isStopped) and permit(c)
  pure def nextStopped(isStopped: bool, c: View): bool = isStopped or c.fatal or c.ambiguous

  var index: int
  var view: View
  var write: bool
  var stopped: bool
  action init = all {
    detail' = details(faultAt(0)),
    admission' = scan(scanAt(0)),
    index' = 0,
    view' = caseAt(0),
    write' = false,
    stopped' = false
  }
  action visit(i: int): bool = {
    val c = caseAt(i)
    all {
      detail' = details(faultAt(faultIndex(i))),
      admission' = scan(scanAt(scanIndex(i))),
      index' = i,
      view' = c,
      write' = nextWrite(stopped, c),
      stopped' = nextStopped(stopped, c)
    }
  }
  action replay = visit(if (index + 1 < CASE_COUNT) index + 1 else 0)
  // Decouple the three independent state slices (view/stopped, admission, detail) into separate
  // Apalache transitions so each symbolic step updates one slice and checks its own invariants (#2123).
  action stepView = {
    nondet i = 0.to(CASE_COUNT - 1).oneOf()
    val c = caseAt(i)
    all {
      detail' = detail,
      admission' = admission,
      index' = i,
      view' = c,
      write' = nextWrite(stopped, c),
      stopped' = nextStopped(stopped, c)
    }
  }
  action stepAdmission = {
    nondet j = 0.to(SCAN_COUNT - 1).oneOf()
    all {
      detail' = detail,
      admission' = scan(scanAt(j)),
      index' = index,
      view' = view,
      write' = write,
      stopped' = stopped
    }
  }
  action stepDetail = {
    nondet k = 0.to(FAULT_COUNT - 1).oneOf()
    all {
      detail' = details(faultAt(k)),
      admission' = admission,
      index' = index,
      view' = view,
      write' = write,
      stopped' = stopped
    }
  }
  action step = any { stepView, stepAdmission, stepDetail }
  val safe = and {
    capacitySafe, detailSafe,
    write implies (isPermittedCase(index) or index == 55),
    write implies (view.merge == "MERGEABLE" and view.latest and (not(view.tied) or view.prior)),
    write implies (veilOk(view) and ciTagOk(view) and reviewGateOk(view)),
    (stopped and not(view.ambiguous)) implies not(write),
    (not(stopped) and isPermittedCase(index)) implies write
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
    .then(all {assert(not(admission.first)),visit(34)})
    .then(all {assert(admission.blockedReady == 1 and admission.healthyReady == 0 and admission.first and not(admission.second)),visit(35)})
    .then(all {assert(admission.blockedReady == 1 and admission.first and not(admission.second)),visit(36)})
    .then(all {assert(admission.blockedReady == 1 and admission.first and not(admission.second)),visit(37)})
    .then(all {assert(admission.blockedReady == 3 and admission.hardCap == 3 and not(admission.first) and not(admission.second) and admission.bug),visit(38)})
    .then(all {assert(admission.blockedReady == 2 and admission.hardCap == 3 and admission.first and not(admission.second)),visit(39)})
    .then(all {assert(admission.blockedReady == 4 and admission.hardCap == 4 and not(admission.first) and not(admission.second)),visit(40)})
    .then(all {assert(admission.blockedReady == 1 and admission.backpressured and not(admission.first) and admission.bug),visit(41)})
    .then(all {assert(admission.invalid and not(admission.first) and admission.security),visit(42)})
    .then(all {assert(admission.invalid and not(admission.first) and admission.security),visit(43)})
    .then(all {assert(not(admission.first) and admission.second),visit(44)})
    .then(all {assert(admission.first and admission.second),visit(45)})
    .then(all {assert(admission.first and not(admission.second)),visit(46)})
    .then(all {assert(admission.first and not(admission.second)),visit(0)})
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
  run routeSkipTest = all {
    assert(Set("CODE_JOB", "FAST_GATES_AISLOP").forall(kind => and {
      not(allowRouteSkip(kind, false, false)),
      not(allowRouteSkip(kind, false, true)),
      allowRouteSkip(kind, true, false),
      allowRouteSkip(kind, true, true),
    })),
    assert(not(allowRouteSkip("DOCS_CHECK", false, false))),
    assert(allowRouteSkip("DOCS_CHECK", false, true)),
    assert(not(allowRouteSkip("DOCS_CHECK", true, false))),
    assert(allowRouteSkip("DOCS_CHECK", true, true)),
    init,
  }
  run veilSkipTest = init
    .then(checkWrite(43, true))
    .then(checkWrite(44, false))
    .then(checkWrite(45, false))
    .then(checkWrite(46, false))
  run rerunTest = init.then(checkWrite(20, true)).then(checkWrite(21, false)).then(checkWrite(22, false))
  run externalTest = init.then(checkWrite(23, true)).then(checkWrite(24, false))
  run conflictTest = init.then(checkWrite(25, false)).then(checkWrite(26, false)).then(checkWrite(27, false))
  run reviewGateTest = init
    .then(checkWrite(47, true))
    .then(checkWrite(48, true))
    .then(checkWrite(49, false))
    .then(checkWrite(50, false))
    .then(checkWrite(51, false))
    .then(checkWrite(52, false))
    .then(checkWrite(53, false))
    .then(checkWrite(54, false))
  run fatalTest = init.then(visit(57)).then(checkWrite(58, false))
  run ambiguousTest = init.then(visit(55)).then(checkWrite(56, false))
}
