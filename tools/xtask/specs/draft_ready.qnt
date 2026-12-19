// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module draft_ready {
  type View = { open: bool, draft: bool, main: bool, local: bool, held: bool,
    returned: bool, fraktor: bool, quint: bool, lean: bool, light: bool,
    docs: bool, bug: bool, merge: str, optional: str, external: str,
    prior: bool, latest: bool, tied: bool,
    complete: bool, current: bool, unchanged: bool, act: bool, readable: bool, fatal: bool, ambiguous: bool }
  pure val clean = { open: true, draft: true, main: true, local: true, held: false,
    returned: false, fraktor: true, quint: true, lean: true, light: true,
    docs: true, bug: true, merge: "MERGEABLE", optional: "ABSENT", external: "ABSENT",
    prior: true, latest: true, tied: false,
    complete: true, current: true, unchanged: true, act: true, readable: true, fatal: false, ambiguous: false }
  pure def permit(v: View): bool = and {
    v.open, v.draft, v.main, v.local, not(v.held), not(v.returned),
    // v.quint (Quint Verify Gate) is not required: Quint Verify runs hourly on main, not on a pull request.
    v.fraktor, v.lean, v.light, v.complete, v.current,
    v.docs, v.bug, v.merge == "MERGEABLE",
    Set("ABSENT", "SKIPPED", "SUCCESS", "NEUTRAL").contains(v.optional),
    Set("ABSENT", "SUCCESS").contains(v.external),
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
    clean.with("ambiguous", true), clean, clean.with("fatal", true), clean
  ]
  // Each bounded scan has one Ready PR and four eligible Drafts in priority order.
  // The two regular Drafts are oldest first. Raw strings represent parser classes.
  type Input = {raw: str, ready: str}
  pure val scans = [
    {raw:"1", ready:"pending"}, {raw:"0", ready:"clean"}, {raw:"bad", ready:"clean"},
    {raw:"1", ready:"queue"}, {raw:"1", ready:"bug"}, {raw:"1", ready:"security"},
    {raw:"2", ready:"pending"}, {raw:"", ready:"clean"}, {raw:"2", ready:"clean"}
  ]
  pure def reserve(left: int, label: str): {grant: bool, left: int} =
    if (Set("bug", "security").contains(label)) {grant:true, left:left}
    else if (left > 0) {grant:true, left:left - 1}
    else {grant:false, left:0}

  pure def scan(v: Input): {raw:str, ready:str, bug:bool, security:bool, first:bool, second:bool, balanced:bool} = {
    val cap = if (v.raw == "") 10 else if (v.raw == "2") 2 else if (v.raw == "1") 1 else 0
    val busy = if (Set("queue","bug","security","clean").contains(v.ready)) 0 else 1
    val slots = if (cap > busy) cap - busy else 0
    val b = reserve(slots,"bug")
    val s = reserve(b.left,"security")
    val a = reserve(s.left,"regular")
    val z = reserve(a.left,"regular")
    val spent = (if (a.grant) 1 else 0) + (if (z.grant) 1 else 0)
    {raw:v.raw,ready:v.ready,bug:b.grant,security:s.grant,first:a.grant,second:z.grant,
      balanced: spent + z.left == slots and z.left >= 0}
  }
  var admission: {raw:str, ready:str, bug:bool, security:bool, first:bool, second:bool, balanced:bool}
  val capacitySafe = and {
    admission.bug, admission.security, admission.balanced,
    admission.first == (Set("", "2").contains(admission.raw) or
      (admission.raw == "1" and admission.ready != "pending")),
    admission.second == (Set("", "2").contains(admission.raw) and admission.ready == "clean")
  }
  // Two regular drafts. Only the first response can fail.
  pure val faults = ["zero", "partial", "path", "global", "clean"]
  pure def details(fault: str): {fault:str, reads:int, promoted:int, aborted:bool} = {
    val inspect = fault != "zero"
    val isolated = fault == "partial" or fault == "path"
    val fatal = inspect and not(isolated) and fault != "clean"
    val first = inspect and fault == "clean"
    val second = inspect and not(fatal) and not(first)
    {fault:fault, reads:(if (first) 2 else if (inspect) 1 else 0) + (if (second) 2 else 0),
      promoted:if (first) 1 else if (second) 2 else 0, aborted:fatal}
  }
  var detail: {fault:str, reads:int, promoted:int, aborted:bool}
  val detailSafe = and {
    (detail.fault == "zero") implies (detail.reads == 0 and detail.promoted == 0 and not(detail.aborted)),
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
    write implies Set(5, 8, 16, 18, 20, 23, 30, 31, 33).contains(index),
    write implies (view.merge == "MERGEABLE" and view.latest and (not(view.tied) or view.prior)),
    (stopped and not(view.ambiguous)) implies not(write),
    (not(stopped) and Set(5, 8, 16, 18, 20, 23, 31, 33).contains(index)) implies write
  }
  action checkWrite(i: int, result: bool): bool = visit(i).then(all { assert(write == result), visit(0) })
  run denialTest = init.then(visit(1)).then(all {assert(detailSafe), visit(3)}).then(all {assert(detail.aborted), visit(0)})
  run quotaTest = init.then(visit(2)).then(all {assert(not(admission.first) and admission.security),visit(6)})
    .then(all {assert(admission.first and not(admission.second)),visit(8)})
    .then(all {assert(admission.second),visit(0)})
  run releaseTest = init.then(checkWrite(4, false)).then(checkWrite(5, true))
  run recoveryTest = init.then(checkWrite(15, false)).then(checkWrite(16, true))
  run optionalTest = init.then(checkWrite(18, true)).then(checkWrite(19, false))
  run rerunTest = init.then(checkWrite(20, true)).then(checkWrite(21, false)).then(checkWrite(22, false))
  run externalTest = init.then(checkWrite(23, true)).then(checkWrite(24, false))
  run conflictTest = init.then(checkWrite(25, false)).then(checkWrite(26, false)).then(checkWrite(27, false))
  run fatalTest = init.then(visit(32)).then(checkWrite(33, false))
  run ambiguousTest = init.then(visit(30)).then(checkWrite(31, false))
}
