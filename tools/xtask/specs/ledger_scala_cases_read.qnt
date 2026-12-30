// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module ledger_scala_cases_read {
  // A Scala original the replay writes: `class S {`, the binding `val kind = "K"`, then a heading
  // line of the given kind (none for no heading) holding the given case, read with or without
  // `--require-heading`. Every case is named `x`. A file with a `scenario` is instead one the
  // replay writes for that scenario (below).
  type File = { heading: str, case: str, requireHeading: bool, scenario: str }
  // What `xtask ledger-scala-cases read` reports: the heading of the one case and its name, or a
  // code for why the file cannot be read. The replay turns each code into the CLI's reason for
  // the lines it wrote (Quint strings cannot hold the quotes of a Scala line).
  type Verdict = { heading: str, name: str, unreadable: str }

  // The heading text a case gets: a string literal, a concatenation resolved against the binding
  // in scope (#153), one kept as written (`unresolved`) when nothing binds its name, and `should`
  // beside `must` (#141). `when` is not a heading the reader reads.
  pure val HEADINGS = Map(
    "must" -> "A must",
    "should" -> "A should",
    "concat-bound" -> "A K must",
    "concat-free" -> "unresolved",
  )
  pure val HEADING_KINDS = Set("none", "must", "should", "concat-bound", "concat-free", "when")
  // The case lines the reader reads, and the ones it does not. A body is `in {`, `in within(...) {`
  // or `in assertAllStagesStopped {`, tagged or not. Pekko's `StreamTestKit.assertAllStagesStopped`
  // (Pekko v2.0.0 stream-testkit/.../scaladsl/StreamTestKit.scala:56) takes one block and runs it
  // once, so the line declares one case. Every other body is refused: `in pending`,
  // `in new Setup {`, a wrapper of another name. So is an interpolated name, which may stand for
  // several cases (#1846), whatever its body.
  pure val READ_CASES = Set("plain", "tagged", "within", "stages-stopped", "tagged-stages-stopped")
  pure val UNREAD_CASES =
    Set("pending", "interpolated", "new-setup", "other-wrapper", "interpolated-stages-stopped")

  pure def reason(code: str): Verdict = { heading: "", name: "", unreadable: code }
  pure def found(heading: str): Verdict = { heading: heading, name: "x", unreadable: "" }

  // One file per rule of the fold the shapes above do not reach, with what the reader reports
  // for it. Codes: `nested-line-N`, a heading inside a heading; `unread-line-N` as above; and the
  // heading `unresolved-kind`, `"A " + kind must` kept as written. A heading block closes with its
  // brace, a binding leaves scope with its block, and a triple-quoted binding binds no literal.
  pure val SCENARIOS = Map(
    "nested-heading" -> reason("nested-line-3"),
    "closed-heading" -> found("none"),
    "binding-out-of-scope" -> found("unresolved-kind"),
    "triple-binding" -> found("unresolved-kind"),
    // One heading of 20,000 characters over 200 cases (`many`): every case is read under it.
    "long-heading-many-cases" -> { heading: "long", name: "many", unreadable: "" },
    // Two blocks with the same heading text that declare the same case: the case is declared
    // twice, as the Python scanner, which compared heading texts, found it.
    "same-heading-twice" -> reason("declared-twice"),
    // Under `--require-heading`, a case outside a heading on line 3 and a line the reader does not
    // read on line 4: the fold reports the first line it cannot account for, not the stop after it.
    "outside-before-unread" -> reason("outside-heading"),
  )

  // `unread-line-N`: line N declares something the reader does not read. The heading, when there
  // is one, is line 3 and the case line 4; otherwise the case is line 3.
  pure def verdict(f: File): Verdict =
    if (f.scenario != "") SCENARIOS.get(f.scenario)
    else if (f.heading == "when") reason("unread-line-3")
    else if (UNREAD_CASES.contains(f.case)) reason(if (f.heading == "none") "unread-line-3" else "unread-line-4")
    else if (f.case == "none") reason("no-case")
    else if (f.case == "twice") reason("declared-twice")
    else if (f.heading == "none" and f.requireHeading) reason("outside-heading")
    else if (f.heading == "none") { heading: "none", name: "x", unreadable: "" }
    else { heading: HEADINGS.get(f.heading), name: "x", unreadable: "" }

  pure def file(heading: str, case: str, requireHeading: bool): File =
    { heading: heading, case: case, requireHeading: requireHeading, scenario: "" }
  pure def scenario(name: str): File = { heading: "none", case: "none", requireHeading: false, scenario: name }

  pure val cases = [
    file("must", "plain", false),
    file("should", "tagged", false),
    file("concat-bound", "within", false),
    file("must", "stages-stopped", false),
    file("should", "tagged-stages-stopped", true),
    file("concat-free", "plain", true),
    file("none", "plain", false),
    file("none", "plain", true),
    file("when", "plain", false),
    file("must", "pending", false),
    file("must", "interpolated", false),
    file("must", "new-setup", false),
    file("must", "other-wrapper", false),
    file("must", "interpolated-stages-stopped", false),
    file("must", "twice", false),
    file("must", "none", false),
    scenario("nested-heading"),
    scenario("closed-heading"),
    scenario("binding-out-of-scope"),
    scenario("triple-binding"),
    scenario("long-heading-many-cases"),
    scenario("same-heading-twice"),
    { ...scenario("outside-before-unread"), requireHeading: true },
  ]

  var index: int
  var current: File
  var result: Verdict

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = verdict(cases[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rule, stated without the decision order of `verdict`.
  val readable = and {
    current.scenario == "",
    current.heading != "when",
    READ_CASES.contains(current.case),
    not(current.heading == "none" and current.requireHeading),
  }
  // A file the replay can write: an unread case sits under a heading, on line 4.
  pure def realizable(f: File): bool = UNREAD_CASES.contains(f.case) implies f.heading != "none"
  val covered = and {
    HEADING_KINDS.forall(h => cases.indices().exists(i => cases[i].heading == h)),
    READ_CASES.union(UNREAD_CASES).union(Set("twice", "none"))
      .forall(c => cases.indices().exists(i => cases[i].case == c)),
    cases.indices().exists(i => cases[i].requireHeading and cases[i].heading == "none"),
    SCENARIOS.keys().forall(n => cases.indices().exists(i => cases[i].scenario == n)),
  }
  val safe = and {
    covered,
    realizable(current),
    current.scenario != "" implies result == SCENARIOS.get(current.scenario),
    current.scenario == "" implies and {
      readable == (result.unreadable == ""),
      readable implies result.name == "x",
      (readable and current.heading != "none") implies result.heading == HEADINGS.get(current.heading),
      not(readable) implies (result.heading == "" and result.name == ""),
    },
  }

  run readTest = init
    .then(all { assert(result == { heading: "A must", name: "x", unreadable: "" }), step })
    .then(all { assert(result == { heading: "A should", name: "x", unreadable: "" }), step })
    .then(all { assert(result == { heading: "A K must", name: "x", unreadable: "" }), step })
    .then(all { assert(result == { heading: "A must", name: "x", unreadable: "" }), step })
}
