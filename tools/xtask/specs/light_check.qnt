// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// What the default local check runs and what it leaves to CI (#2363).
module light_check {
  // `kind` is "place" for a check and "reach" for a changed file; the other fields of a kind
  // that does not read them stay at their blank value.
  // `inCi` is whether a job runs the check for a code change. For a documentation-only change CI
  // starts none of those jobs.
  type Case = {
    kind: str, touched: bool, light: bool, inCi: bool, docsOnly: bool, role: str, lib: bool, bins: bool,
  }

  pure val roles = ["test-target", "source", "test-support", "other"]
  pure val placeCases = 16
  pure val caseCount = placeCases + 16

  pure def caseAt(i: int): Case =
    if (i < placeCases) {
      kind: "place", touched: i % 2 == 1, light: i / 2 % 2 == 1, inCi: i / 4 % 2 == 1,
      docsOnly: i / 8 == 1, role: "", lib: false, bins: false,
    } else {
      val f = i - placeCases
      {
        kind: "reach", touched: false, light: false, inCi: false, docsOnly: false,
        role: roles[f / 4], lib: f % 2 == 1, bins: f / 2 % 2 == 1,
      }
    }

  pure def ciRuns(c: Case): bool = c.inCi and not(c.docsOnly)

  pure def placement(c: Case): str =
    if (not(c.touched)) "unaffected"
    else if (c.light or not(ciRuns(c))) "run"
    else "leave-to-ci"

  pure def reach(c: Case): str =
    if (c.role == "test-target") "target"
    else if (c.role == "test-support") "unresolved"
    else if (c.role == "other" or not(c.lib or c.bins)) "nothing"
    else if (c.lib and c.bins) "lib+bins"
    else if (c.lib) "lib"
    else "bins"

  pure def verdict(c: Case): str = if (c.kind == "place") placement(c) else reach(c)

  var index: int
  var input: Case
  var result: str

  action visit(i: int): bool = {
    val c = caseAt(i)
    all { index' = i, input' = c, result' = verdict(c) }
  }

  action init = {
    nondet i = 0.to(caseCount - 1).oneOf()
    visit(i)
  }
  action first = visit(0)
  action step = visit((index + 1) % caseCount)

  // A CI job runs every skipped check for this change, and a check that none runs always runs here
  // when touched.
  val nothingIsLost = input.kind == "place" implies and {
    (result == "leave-to-ci") implies ciRuns(input),
    (input.touched and not(ciRuns(input))) implies result == "run",
  }
  // Only a check the change does not touch goes without a run or an entry in the list.
  val skipsAreListed = input.kind == "place" implies ((result == "unaffected") iff not(input.touched))
  // A changed test file is never dropped silently, nor is a source whose package has unit tests.
  val changedTestsAreSeen = input.kind == "reach" implies and {
    input.role.in(Set("test-target", "test-support")) implies result != "nothing",
    (input.role == "source" and (input.lib or input.bins)) implies result.in(Set("lib", "bins", "lib+bins")),
  }

  val safe = nothingIsLost and skipsAreListed and changedTestsAreSeen

  run placeTest = visit(0)
    .then(all { assert(result == "unaffected"), visit(1) })
    .then(all { assert(result == "run"), visit(5) })
    .then(all { assert(result == "leave-to-ci"), visit(7) })
    .then(all { assert(result == "run"), visit(13) })
    .then(all { assert(result == "run"), visit(0) })

  run reachTest = visit(placeCases)
    .then(all { assert(result == "target"), visit(placeCases + 4) })
    .then(all { assert(result == "nothing"), visit(placeCases + 5) })
    .then(all { assert(result == "lib"), visit(placeCases + 6) })
    .then(all { assert(result == "bins"), visit(placeCases + 7) })
    .then(all { assert(result == "lib+bins"), visit(placeCases + 8) })
    .then(all { assert(result == "unresolved"), visit(placeCases + 12) })
    .then(all { assert(result == "nothing"), visit(0) })
}
