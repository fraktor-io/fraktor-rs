// SPDX-License-Identifier: Apache-2.0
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
    v.fraktor, v.quint, v.lean, v.light, v.complete, v.current,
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
  var index: int
  var view: View
  var write: bool
  var stopped: bool
  action init = all { index' = 0, view' = cases[0], write' = false, stopped' = false }
  action visit(i: int): bool = all {
    index' = i, view' = cases[i],
    write' = (not(stopped) and permit(cases[i])),
    stopped' = (stopped or cases[i].fatal or cases[i].ambiguous)
  }
  action replay = visit((index + 1) % cases.length())
  action step = {
    nondet i = 0.to(cases.length() - 1).oneOf()
    visit(i)
  }
  val safe = and {
    write implies Set(5, 16, 18, 20, 23, 30, 31, 33).contains(index),
    write implies (view.merge == "MERGEABLE" and view.latest and (not(view.tied) or view.prior)),
    (stopped and not(view.ambiguous)) implies not(write),
    (not(stopped) and Set(5, 16, 18, 20, 23, 31, 33).contains(index)) implies write
  }
  action checkWrite(i: int, result: bool): bool = visit(i).then(all { assert(write == result), visit(0) })
  run releaseTest = init.then(checkWrite(4, false)).then(checkWrite(5, true))
  run recoveryTest = init.then(checkWrite(15, false)).then(checkWrite(16, true))
  run optionalTest = init.then(checkWrite(18, true)).then(checkWrite(19, false))
  run rerunTest = init.then(checkWrite(20, true)).then(checkWrite(21, false)).then(checkWrite(22, false))
  run externalTest = init.then(checkWrite(23, true)).then(checkWrite(24, false))
  run conflictTest = init.then(checkWrite(25, false)).then(checkWrite(26, false)).then(checkWrite(27, false))
  run fatalTest = init.then(visit(32)).then(checkWrite(33, false))
  run ambiguousTest = init.then(visit(30)).then(checkWrite(31, false))
}
