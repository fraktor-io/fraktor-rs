// SPDX-License-Identifier: Apache-2.0
module ledger_scala_cases_declarations {
  // One line of a Scala original: `repeat` copies of a shape, optionally inside a comment.
  // Each shape is one unit of text the replay writes, for example `"" taggedAs T in {} `.
  type Line = { shape: str, repeat: int, comment: str }
  // What `xtask ledger-scala-cases declarations` reports for the line.
  type Verdict = { count: int, exceeded: bool }

  // A string literal followed, directly, through a tag, a concatenation or a dot, by `in`,
  // `ignore` or a heading keyword with its brace declares one case or heading.
  pure val DECLARING = Set("case", "tagged", "ignored", "heading", "concat", "dotted")
  // `"".` packs a string literal and a dot into three characters, so each unit costs the scan
  // more than its share of eight steps per character: three units fit in the bound, four do not.
  pure val DENSE_UNITS_WITHIN_BOUND = 3

  pure def verdict(l: Line): Verdict =
    if (l.comment != "none") { count: 0, exceeded: false }
    else if (l.shape == "dense" and l.repeat > DENSE_UNITS_WITHIN_BOUND) { count: 0, exceeded: true }
    else if (DECLARING.contains(l.shape)) { count: l.repeat, exceeded: false }
    else { count: 0, exceeded: false }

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
  val counted = and { current.comment == "none", DECLARING.contains(current.shape) }
  val overBound = and { current.comment == "none", current.shape == "dense", current.repeat > DENSE_UNITS_WITHIN_BOUND }
  val covered = and {
    Set("case", "tagged", "ignored", "heading", "concat", "dotted", "tag-only", "call", "quoted", "dense")
      .forall(s => cases.indices().exists(i => cases[i].shape == s)),
    cases.indices().exists(i => verdict(cases[i]).exceeded),
  }
  val safe = and {
    covered,
    result.exceeded == overBound,
    (result.count > 0) == counted,
    counted implies result.count == current.repeat,
    result.exceeded implies result.count == 0,
  }

  run declarationsTest = init
    .then(all { assert(result == { count: 1, exceeded: false }), step })
    .then(all { assert(result == { count: 3, exceeded: false }), step })
    .then(all { assert(result == { count: 0, exceeded: false }), step })
    .then(all { assert(result == { count: 1, exceeded: false }), step })
}
