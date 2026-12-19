// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module ledger_scala_cases_lines {
  // A Scala original the replay writes for a scenario, read with a bound of `bound` character
  // examinations per character.
  type File = { scenario: str, bound: int }
  // What `xtask ledger-scala-cases lines` reports: for each line read, in order, what it opens
  // (`plain`, `heading-must` or `heading-should` after the heading's keyword, `case`) or binds
  // (`bind-literal` for a name bound to one string literal, `bind-other` otherwise), and why
  // reading stops, if it does: `unread` (a declaration this parser does not read), `scan-bound` or
  // `reader-bound` (a pass examined more than the bound allows), at line `unreadLine`.
  type Verdict = { kinds: List[str], unread: str, unreadLine: int }

  pure val LEDGER_BOUND = 8
  // The bound under which the grammar's own budget stops the matchers on a tagged case over 200
  // `in`s. At the ledger's bound no known input reaches that budget.
  pure val TIGHT_READER_BOUND = 5
  // The bound under which the budget runs out on a line after its verdict, while the reader works
  // out what the line carries to the next one: that line is listed, and reading stops at it.
  pure val CARRY_BOUND = 1

  pure def read(kinds: List[str]): Verdict = { kinds: kinds, unread: "", unreadLine: 0 }
  pure def stop(kinds: List[str], why: str, line: int): Verdict = { kinds: kinds, unread: why, unreadLine: line }

  // One file per line rule. The shapes the ledger reads: a string, `should`, concatenated and
  // variable headings (#141, #153), tagged and `within` cases. The rules that stop the reading: a
  // `when` heading, a body other than `in {`, an interpolated name (#1846), `it should "x"` that
  // is no case, a leftover keyword or declaration, two declaration sites, a declaration continued
  // over lines, the two bounds, and a line listed before the budget stops at it. A heading
  // inside a heading is read line by line: refusing it is the fold's rule, not a line's.
  pure val SCENARIOS = Map(
    "shape" -> read(["plain", "bind-literal", "heading-must", "case", "plain", "plain"]),
    "should-tagged" -> read(["plain", "heading-should", "case", "plain", "plain"]),
    "concat-within" -> read(["plain", "heading-must", "case", "plain", "plain"]),
    "variable-heading" -> read(["plain", "heading-should", "case", "plain", "plain"]),
    "when-heading" -> stop(["plain"], "unread", 2),
    "pending" -> stop(["plain", "heading-must"], "unread", 3),
    "interpolated" -> stop(["plain", "heading-must"], "unread", 3),
    "it-should-word" -> stop(["plain"], "unread", 2),
    "dense-line" -> stop(["plain", "heading-must"], "scan-bound", 3),
    "space-run" -> read(["plain", "heading-must", "case", "plain", "plain", "plain", "plain"]),
    "tagged-space-run" -> read(["plain", "heading-must", "case", "plain", "plain"]),
    "triple-binding" -> read(["plain", "bind-other", "plain"]),
    "brace-next-line" -> stop(["plain", "plain"], "unread", 3),
    "plus-next-line" -> stop(["plain", "heading-must", "plain"], "unread", 4),
    "in-next-line" -> stop(["plain", "heading-must", "plain"], "unread", 4),
    "residual-keyword" -> stop(["plain", "heading-must"], "unread", 3),
    "residual-declaration" -> stop(["plain"], "unread", 2),
    "two-sites-in-case" -> stop(["plain", "heading-must"], "unread", 3),
    "tagged-in-run" -> stop(["plain", "heading-must"], "unread", 3),
    "nested-heading" -> read(["plain", "heading-must", "heading-must", "case", "plain", "plain", "plain"]),
    "carry-past-bound" -> stop(["plain", "plain"], "reader-bound", 2),
  )

  pure def verdict(f: File): Verdict =
    if (f.scenario == "tagged-in-run" and f.bound == TIGHT_READER_BOUND) stop(["plain", "heading-must"], "reader-bound", 3)
    else SCENARIOS.get(f.scenario)

  pure def at(name: str): File = { scenario: name, bound: LEDGER_BOUND }

  pure val cases = [
    at("shape"),
    at("should-tagged"),
    at("concat-within"),
    at("variable-heading"),
    at("when-heading"),
    at("pending"),
    at("interpolated"),
    at("it-should-word"),
    at("dense-line"),
    at("space-run"),
    at("tagged-space-run"),
    at("triple-binding"),
    at("brace-next-line"),
    at("plus-next-line"),
    at("in-next-line"),
    at("residual-keyword"),
    at("residual-declaration"),
    at("two-sites-in-case"),
    at("tagged-in-run"),
    { scenario: "tagged-in-run", bound: TIGHT_READER_BOUND },
    at("nested-heading"),
    { scenario: "carry-past-bound", bound: CARRY_BOUND },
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

  pure val KINDS = Set("plain", "heading-must", "heading-should", "case", "bind-literal", "bind-other")
  pure val STOPS = Set("unread", "scan-bound", "reader-bound")
  val covered = and {
    SCENARIOS.keys().forall(n => cases.indices().exists(i => cases[i].scenario == n)),
    STOPS.forall(s => cases.indices().exists(i => verdict(cases[i]).unread == s)),
    KINDS.forall(k => cases.indices().exists(i => verdict(cases[i]).kinds.indices().exists(j => verdict(cases[i]).kinds[j] == k))),
  }
  // The rule, stated apart from the table: reading stops at one line, and the lines before it are
  // read; the line it stops at is listed too only when the budget ran out after its verdict. A
  // file read to its end has no line where it stopped.
  val safe = and {
    covered,
    Set(LEDGER_BOUND, TIGHT_READER_BOUND, CARRY_BOUND).contains(current.bound),
    result.unread == "" implies result.unreadLine == 0,
    result.unread != "" implies and {
      STOPS.contains(result.unread),
      or {
        result.kinds.length() == result.unreadLine - 1,
        result.unread == "reader-bound" and result.kinds.length() == result.unreadLine,
      },
    },
    result.kinds.indices().forall(j => KINDS.contains(result.kinds[j])),
  }

  run linesTest = init
    .then(all { assert(result == read(["plain", "bind-literal", "heading-must", "case", "plain", "plain"])), step })
    .then(all { assert(result.unread == ""), step })
}
