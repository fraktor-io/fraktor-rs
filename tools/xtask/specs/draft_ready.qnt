// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module draft_ready {
  type View = { open: bool, draft: bool, main: bool, local: bool, held: bool,
    returned: bool, fraktor: bool, quint: bool, lean: bool, light: bool,
    docs: bool, bug: bool, merge: str, optional: str, external: str,
    readyOnly: str, ciTag: str,
    prior: bool, latest: bool, tied: bool,
    complete: bool, current: bool, unchanged: bool, act: bool, readable: bool, fatal: bool, ambiguous: bool }
  pure val clean = { open: true, draft: true, main: true, local: true, held: false,
    returned: false, fraktor: true, quint: true, lean: true, light: true,
    docs: true, bug: true, merge: "MERGEABLE", optional: "ABSENT", external: "ABSENT",
    readyOnly: "ABSENT", ciTag: "ABSENT",
    prior: true, latest: true, tied: false,
    complete: true, current: true, unchanged: true, act: true, readable: true, fatal: false, ambiguous: false }
  pure def permit(v: View): bool = and {
    v.open, v.draft, v.main, v.local, not(v.held), not(v.returned),
    // v.quint (Quint Verify Gate) is not required: Quint Verify runs hourly on main, not on a pull request.
    v.fraktor, v.lean, v.light, v.complete, v.current,
    v.docs, v.bug, v.merge == "MERGEABLE",
    Set("ABSENT", "SKIPPED", "SUCCESS", "NEUTRAL").contains(v.optional),
    Set("ABSENT", "SUCCESS").contains(v.external),
    Set("ABSENT", "SKIPPED_MAIN").contains(v.readyOnly),
    Set("ABSENT", "NUMBER", "UNEXPANDED").contains(v.ciTag),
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
    clean.with("readyOnly", "FAILED"), clean.with("ciTag", "UNEXPANDED"),
    clean.with("ciTag", "WRONG_WORKFLOW"),
    clean.with("ambiguous", true), clean, clean.with("fatal", true), clean
  ]
  // Each bounded scan has one Ready PR and four eligible Drafts in priority order.
  // The two regular Drafts are oldest first. Raw strings represent parser classes.
  type Input = {raw: str, ready: str, bpRaw: str, queued: int, queuedOk: bool}
  pure val scans = [
    {raw:"1", ready:"pending", bpRaw:"", queued:0, queuedOk:true},
    {raw:"0", ready:"clean", bpRaw:"", queued:0, queuedOk:true},
    {raw:"bad", ready:"clean", bpRaw:"", queued:0, queuedOk:true},
    {raw:"1", ready:"queue", bpRaw:"", queued:0, queuedOk:true},
    {raw:"1", ready:"bug", bpRaw:"", queued:0, queuedOk:true},
    {raw:"1", ready:"security", bpRaw:"", queued:0, queuedOk:true},
    {raw:"2", ready:"pending", bpRaw:"", queued:0, queuedOk:true},
    {raw:"", ready:"clean", bpRaw:"", queued:0, queuedOk:true},
    {raw:"2", ready:"clean", bpRaw:"", queued:0, queuedOk:true},
    {raw:"2", ready:"clean", bpRaw:"2", queued:1, queuedOk:true},
    {raw:"2", ready:"clean", bpRaw:"2", queued:2, queuedOk:true},
    {raw:"2", ready:"clean", bpRaw:"2", queued:3, queuedOk:true},
    {raw:"2", ready:"clean", bpRaw:"0", queued:0, queuedOk:true},
    {raw:"2", ready:"clean", bpRaw:"0", queued:1, queuedOk:true},
    {raw:"2", ready:"clean", bpRaw:"bad", queued:0, queuedOk:true},
    {raw:"2", ready:"clean", bpRaw:"2", queued:0, queuedOk:false}
  ]
  pure def reserve(left: int, bpMax: int, queued: int, queuedOk: bool, invalid: bool, label: str):
      {grant: bool, left: int, queued: int} =
    if (Set("bug", "security").contains(label)) {grant:true, left:left, queued:queued}
    else if (invalid) {grant:false, left:left, queued:queued}
    else if (bpMax >= 0 and (not(queuedOk) or queued > bpMax)) {grant:false, left:left, queued:queued}
    else if (left > 0) {grant:true, left:left - 1, queued:if (bpMax >= 0) queued + 1 else queued}
    else {grant:false, left:0, queued:queued}

  pure def scan(v: Input): {raw:str, ready:str, bpRaw:str, queued:int, queuedOk:bool, invalid:bool, backpressured:bool, bug:bool, security:bool, first:bool, second:bool, balanced:bool} = {
    val wipValid = Set("", "0", "1", "2").contains(v.raw)
    val bpValid = Set("", "0", "2").contains(v.bpRaw)
    val invalid = not(wipValid) or not(bpValid)
    val bpMax = if (v.bpRaw == "0") 0 else if (v.bpRaw == "2") 2 else -1
    val backpressured = bpMax >= 0 and (not(v.queuedOk) or v.queued > bpMax)
    val cap = if (v.raw == "") 10 else if (v.raw == "2") 2 else if (v.raw == "1") 1 else 0
    val busy = if (Set("queue","bug","security","clean").contains(v.ready)) 0 else 1
    val slots = if (not(invalid) and cap > busy) cap - busy else 0
    val b = reserve(slots, bpMax, v.queued, v.queuedOk, invalid, "bug")
    val s = reserve(b.left, bpMax, b.queued, v.queuedOk, invalid, "security")
    val a = reserve(s.left, bpMax, s.queued, v.queuedOk, invalid, "regular")
    val z = reserve(a.left, bpMax, a.queued, v.queuedOk, invalid, "regular")
    val spent = (if (a.grant) 1 else 0) + (if (z.grant) 1 else 0)
    val queueOk = (bpMax < 0) or (not(v.queuedOk) and spent == 0)
      or (v.queuedOk and z.queued == v.queued + spent and (spent == 0 or v.queued + spent - 1 <= bpMax))
    {raw:v.raw, ready:v.ready, bpRaw:v.bpRaw, queued:v.queued, queuedOk:v.queuedOk, invalid:invalid,
      backpressured:backpressured, bug:b.grant, security:s.grant, first:a.grant, second:z.grant,
      balanced: spent + z.left == slots and z.left >= 0 and queueOk}
  }
  var admission: {raw:str, ready:str, bpRaw:str, queued:int, queuedOk:bool, invalid:bool, backpressured:bool, bug:bool, security:bool, first:bool, second:bool, balanced:bool}
  val capacitySafe = and {
    admission.bug, admission.security, admission.balanced,
    admission.invalid implies (not(admission.first) and not(admission.second)),
    admission.backpressured implies (not(admission.first) and not(admission.second)),
    (not(admission.queuedOk) and Set("0", "2").contains(admission.bpRaw)) implies
      (admission.backpressured and not(admission.first) and not(admission.second)),
    admission.first == (not(admission.invalid) and not(admission.backpressured) and
      (Set("", "2").contains(admission.raw) or
        (admission.raw == "1" and admission.ready != "pending"))),
    admission.second == (not(admission.invalid) and not(admission.backpressured) and
      Set("", "2").contains(admission.raw) and admission.ready == "clean" and
      (admission.bpRaw == "" or (admission.bpRaw == "2" and admission.queuedOk and admission.queued + 1 <= 2)))
  }
  // Two regular drafts. Only the first response can fail, or queued-runs polling can abort before reads.
  pure val faults = ["zero", "partial", "path", "global", "clean", "backpressure", "bad-bp", "bad-queued"]
  pure def details(fault: str): {fault:str, reads:int, promoted:int, aborted:bool} = {
    val queuedBad = fault == "bad-queued"
    val inspect = not(queuedBad) and not(Set("zero", "backpressure", "bad-bp").contains(fault))
    val isolated = fault == "partial" or fault == "path"
    val fatal = queuedBad or (inspect and not(isolated) and fault != "clean")
    val first = inspect and fault == "clean"
    val second = inspect and not(fatal) and not(first)
    {fault:fault, reads:(if (first) 2 else if (inspect) 1 else 0) + (if (second) 2 else 0),
      promoted:if (first) 1 else if (second) 2 else 0, aborted:fatal}
  }
  var detail: {fault:str, reads:int, promoted:int, aborted:bool}
  val detailSafe = and {
    Set("zero", "backpressure", "bad-bp").contains(detail.fault) implies
      (detail.reads == 0 and detail.promoted == 0 and not(detail.aborted)),
    (detail.fault == "bad-queued") implies (detail.aborted and detail.promoted == 0 and detail.reads == 0),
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
  action visit(i: int): bool = all {
    detail' = details(faults[i % faults.length()]),
    admission' = scan(scans[i % scans.length()]), index' = i, view' = cases[i],
    write' = (not(stopped) and permit(cases[i])),
    stopped' = (stopped or cases[i].fatal or cases[i].ambiguous)
  }
  action replay = visit((index + 1) % cases.length())
  action step = {
    nondet i = 0.to(cases.length() - 1).oneOf()
    visit(i)
  }
  val safe = and {
    capacitySafe, detailSafe,
    // Case 8 has no Quint Verify Gate check; Quint Verify runs hourly on main, not on a pull request (#1352).
    write implies Set(5, 8, 16, 18, 20, 23, 30, 33, 35, 36, 38).contains(index),
    write implies (view.merge == "MERGEABLE" and view.latest and (not(view.tied) or view.prior)),
    (stopped and not(view.ambiguous)) implies not(write),
    (not(stopped) and Set(5, 8, 16, 18, 20, 23, 30, 33, 36, 38).contains(index)) implies write
  }
  action checkWrite(i: int, result: bool): bool = visit(i).then(all { assert(write == result), visit(0) })
  run denialTest = init.then(visit(1)).then(all {assert(detailSafe), visit(3)}).then(all {assert(detail.aborted), visit(7)}).then(all {assert(detail.aborted and detail.reads == 0), visit(0)})
  run quotaTest = init.then(visit(2)).then(all {assert(not(admission.first) and admission.security),visit(6)})
    .then(all {assert(admission.first and not(admission.second)),visit(8)})
    .then(all {assert(admission.second),visit(9)})
    .then(all {assert(admission.first and admission.second),visit(10)})
    .then(all {assert(admission.first and not(admission.second)),visit(11)})
    .then(all {assert(admission.backpressured and not(admission.first) and admission.bug),visit(12)})
    .then(all {assert(admission.first and not(admission.second)),visit(14)})
    .then(all {assert(admission.invalid and not(admission.first) and admission.security),visit(15)})
    .then(all {assert(not(admission.queuedOk) and admission.backpressured and not(admission.first) and admission.bug and admission.security),visit(0)})
  run releaseTest = init.then(checkWrite(4, false)).then(checkWrite(5, true))
  run recoveryTest = init.then(checkWrite(15, false)).then(checkWrite(16, true))
  run optionalTest = init.then(checkWrite(18, true)).then(checkWrite(19, false))
  run readyOnlySkipTest = init.then(checkWrite(30, true)).then(checkWrite(31, false)).then(checkWrite(32, false))
  run ciTagTest = init.then(checkWrite(33, true)).then(checkWrite(34, false))
  run rerunTest = init.then(checkWrite(20, true)).then(checkWrite(21, false)).then(checkWrite(22, false))
  run externalTest = init.then(checkWrite(23, true)).then(checkWrite(24, false))
  run conflictTest = init.then(checkWrite(25, false)).then(checkWrite(26, false)).then(checkWrite(27, false))
  run fatalTest = init.then(visit(37)).then(checkWrite(38, false))
  run ambiguousTest = init.then(visit(35)).then(checkWrite(36, false))
}
