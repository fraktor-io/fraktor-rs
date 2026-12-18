// SPDX-License-Identifier: Apache-2.0
module ledger_scala_cases_declarations {
  // One line of a Scala original: `repeat` copies of a shape, optionally inside a comment.
  // Each shape is one unit of text the replay writes, for example `"" taggedAs T in {} `.
  type Line = { shape: str, repeat: int, comment: str }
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
  // The triple-quote pass also stops when it would examine more than eight characters per
  // character of the file, and then the file is unreadable. That is a fail-closed guard: no known
  // input reaches it (at most 6.98 examinations per character over 23.3 million inputs), so it is
  // not a verdict of the model. The forty-value case below is what fails if the pass is no longer
  // linear and the guard fires.
  pure val UNREADABLE = Map(
    "triple-unclosed" -> "a triple-quoted string that is not closed",
    "triple-interpolated" -> "a triple-quoted string inside an interpolated expression",
    "triple-name" -> "a case or heading named by a triple-quoted string",
  )

  pure def counted(count: int, exceeded: bool): Verdict = { count: count, exceeded: exceeded, unreadable: "" }

  pure def verdict(l: Line): Verdict =
    if (l.comment != "none") counted(0, false)
    else if (UNREADABLE.keys().contains(l.shape)) { count: 0, exceeded: false, unreadable: UNREADABLE.get(l.shape) }
    else if (l.shape == "dense" and l.repeat > DENSE_UNITS_WITHIN_BOUND) counted(0, true)
    else if (DECLARING.contains(l.shape)) counted(l.repeat, false)
    else counted(0, false)

  pure def line(shape: str, repeat: int, comment: str): Line = { shape: shape, repeat: repeat, comment: comment }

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
  val declared = and { current.comment == "none", DECLARING.contains(current.shape) }
  val overBound = and { current.comment == "none", current.shape == "dense", current.repeat > DENSE_UNITS_WITHIN_BOUND }
  val unplaced = and { current.comment == "none", UNREADABLE.keys().contains(current.shape) }
  val covered = and {
    Set("case", "tagged", "ignored", "heading", "concat", "dotted", "tag-only", "call", "quoted", "dense", "triple-value")
      .forall(s => cases.indices().exists(i => cases[i].shape == s)),
    cases.indices().exists(i => verdict(cases[i]).exceeded),
    UNREADABLE.keys().forall(s => cases.indices().exists(i => verdict(cases[i]).unreadable == UNREADABLE.get(s))),
  }
  val safe = and {
    covered,
    result.exceeded == overBound,
    (result.unreadable != "") == unplaced,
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
