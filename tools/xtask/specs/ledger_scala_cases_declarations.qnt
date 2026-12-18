// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module ledger_scala_cases_declarations {
  // One line of a Scala original: `repeat` copies of a shape, optionally inside a comment, read
  // with a bound of `bound` character examinations per character of the input.
  // Each shape is one unit of text the replay writes, for example `"" taggedAs T in {} `.
  type Line = { shape: str, repeat: int, comment: str, bound: int }
  // What `xtask ledger-scala-cases declarations` reports for the file holding the line: the
  // declarations on the line or that its scan passed the bound, or why the file cannot be read.
  type Verdict = { count: int, exceeded: bool, unreadable: str }

  // A string literal followed, directly, through a tag, a concatenation or a dot, by `in`,
  // `ignore` or a heading keyword with its brace declares one case or heading.
  pure val DECLARING = Set("case", "tagged", "ignored", "heading", "concat", "dotted")
  // `"".` packs a string literal and a dot into three characters, so each unit costs the scan
  // more than its share of eight steps per character: three units fit in the bound, four do not.
  pure val DENSE_UNITS_WITHIN_BOUND = 3

  // A triple-quoted string the lexer cannot place makes the whole file unreadable: one that is
  // not closed, one that opens inside an interpolated expression (`s"""${ """...`), and one
  // followed by a case or heading keyword, which would name a declaration.
  // The replay writes each line as a file of its own, so these reasons name line 1.
  pure val UNREADABLE = Map(
    "triple-unclosed" -> "line 1: a triple-quoted string that is not closed",
    "triple-interpolated" -> "line 1: a triple-quoted string inside an interpolated expression",
    "triple-name" -> "line 1: a case or heading named by a triple-quoted string",
  )

  // The bound the ledger reads with: eight examinations per character.
  pure val LEDGER_BOUND = 8
  // A bound of one examination per character. Every pass examines each character at least once,
  // and the triple-quote pass examines a `"` again to tell it from a triple quote, so under this
  // bound a file without a `"`, `'` or `/` is read and any other file is not. At the ledger's bound
  // no known input reaches the triple-quote pass's limit (at most 6.98 examinations per character
  // over 23.3 million inputs), so this bound is what shows the limit is enforced.
  pure val TIGHT_BOUND = 1
  pure val TIGHT_EXCEEDED = "the lexer examined more than 1 characters per character of the file"
  pure val QUOTELESS = Set("plain")

  pure def counted(count: int, exceeded: bool): Verdict = { count: count, exceeded: exceeded, unreadable: "" }

  pure def verdict(l: Line): Verdict =
    if (l.bound == TIGHT_BOUND and not(QUOTELESS.contains(l.shape))) { count: 0, exceeded: false, unreadable: TIGHT_EXCEEDED }
    else if (l.comment != "none") counted(0, false)
    else if (UNREADABLE.keys().contains(l.shape)) { count: 0, exceeded: false, unreadable: UNREADABLE.get(l.shape) }
    else if (l.shape == "dense" and l.repeat > DENSE_UNITS_WITHIN_BOUND) counted(0, true)
    else if (DECLARING.contains(l.shape)) counted(l.repeat, false)
    else counted(0, false)

  pure def line(shape: str, repeat: int, comment: str): Line =
    { shape: shape, repeat: repeat, comment: comment, bound: LEDGER_BOUND }
  pure def tight(shape: str, repeat: int): Line = { shape: shape, repeat: repeat, comment: "none", bound: TIGHT_BOUND }

  pure val cases = [
    line("case", 1, "none"),
    line("tagged", 3, "none"),
    line("tag-only", 40, "none"),
    line("concat", 1, "none"),
    line("dotted", 2, "none"),
    line("ignored", 1, "line"),
    line("heading", 3, "none"),
    line("call", 3, "none"),
    line("quoted", 1, "none"),
    line("dense", 3, "none"),
    line("dense", 40, "none"),
    line("case", 40, "block"),
    line("tagged", 40, "none"),
    line("dense", 4, "line"),
    line("triple-value", 1, "none"),
    line("triple-unclosed", 1, "none"),
    line("triple-name", 1, "none"),
    line("triple-interpolated", 1, "none"),
    line("triple-name", 1, "line"),
    // Forty triple-quoted values on one line: the triple-quote pass reads them within its bound
    // only because it counts each line break once.
    line("triple-value", 40, "none"),
    // Under the tight bound: a file with no quote is read, and a triple-quoted value is not.
    tight("plain", 3),
    tight("triple-value", 1),
  ]

  var index: int
  var current: Line
  var result: Verdict

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = verdict(cases[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rule, stated without the decision order of `verdict`.
  val tightRejected = and { current.bound == TIGHT_BOUND, not(QUOTELESS.contains(current.shape)) }
  val read = not(tightRejected)
  val declared = and { read, current.comment == "none", DECLARING.contains(current.shape) }
  val overBound = and {
    read, current.comment == "none", current.shape == "dense", current.repeat > DENSE_UNITS_WITHIN_BOUND,
  }
  val unplaced = and { read, current.comment == "none", UNREADABLE.keys().contains(current.shape) }
  val covered = and {
    Set("case", "tagged", "ignored", "heading", "concat", "dotted", "tag-only", "call", "quoted", "dense", "triple-value")
      .forall(s => cases.indices().exists(i => cases[i].shape == s and cases[i].bound == LEDGER_BOUND)),
    cases.indices().exists(i => verdict(cases[i]).exceeded),
    UNREADABLE.keys().forall(s => cases.indices().exists(i => verdict(cases[i]).unreadable == UNREADABLE.get(s))),
    cases.indices().exists(i => verdict(cases[i]).unreadable == TIGHT_EXCEEDED),
    cases.indices().exists(i => cases[i].bound == TIGHT_BOUND and verdict(cases[i]).unreadable == ""),
  }
  val safe = and {
    covered,
    current.bound == LEDGER_BOUND or current.bound == TIGHT_BOUND,
    (result.unreadable == TIGHT_EXCEEDED) == tightRejected,
    result.exceeded == overBound,
    (result.unreadable != "" and result.unreadable != TIGHT_EXCEEDED) == unplaced,
    (result.count > 0) == declared,
    declared implies result.count == current.repeat,
    (result.exceeded or result.unreadable != "") implies result.count == 0,
  }

  run declarationsTest = init
    .then(all { assert(result == counted(1, false)), step })
    .then(all { assert(result == counted(3, false)), step })
    .then(all { assert(result == counted(0, false)), step })
    .then(all { assert(result == counted(1, false)), step })
}
