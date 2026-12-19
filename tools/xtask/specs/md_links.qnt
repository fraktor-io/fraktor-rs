// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module md_links {
  // One relative link from a source file in `source` language to a target of kind `target`.
  type Link = { source: str, target: str, tracked: bool, sibling: bool, switcher: bool }

  pure def verdict(l: Link): str =
    if (not(l.tracked)) "missing"
    else if (l.switcher) "valid"
    else if (l.source == "ja" and l.target == "en" and l.sibling) "ja-to-en"
    else if (l.source == "en" and l.target == "ja") "en-to-ja"
    else "valid"

  // A link the CLI can meet in a real tree: a switcher crosses languages between Markdown files,
  // only an English target has a Japanese sibling, and a Japanese switcher is its target's sibling.
  pure def realizable(l: Link): bool = and {
    l.switcher implies (l.target != "other" and l.target != l.source),
    l.sibling implies l.target == "en",
    (l.switcher and l.source == "ja") implies l.sibling,
  }

  pure def link(source: str, target: str, tracked: bool, sibling: bool, switcher: bool): Link =
    { source: source, target: target, tracked: tracked, sibling: sibling, switcher: switcher }

  pure val cases = [
    link("en", "en", true, false, false),
    link("en", "ja", true, false, false),
    link("en", "ja", true, false, true),
    link("en", "en", false, false, false),
    link("en", "other", true, false, false),
    link("ja", "en", true, true, false),
    link("ja", "en", true, true, true),
    link("ja", "en", true, false, false),
    link("ja", "ja", true, false, false),
    link("ja", "en", false, true, true),
    link("ja", "other", true, false, false),
    link("en", "ja", false, false, false),
  ]

  var index: int
  var current: Link
  var result: str

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = verdict(cases[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rule, stated without the decision order of `verdict`.
  val rejected = or {
    not(current.tracked),
    and { not(current.switcher), current.source == "ja", current.target == "en", current.sibling },
    and { not(current.switcher), current.source == "en", current.target == "ja" },
  }
  val covered = Set("valid", "missing", "ja-to-en", "en-to-ja")
    .forall(v => cases.indices().exists(i => verdict(cases[i]) == v))
  val safe = and {
    covered,
    realizable(current),
    (result != "valid") == rejected,
    current.switcher implies (result == "valid" or result == "missing"),
  }

  run verdictsTest = init
    .then(all { assert(result == "valid"), step })
    .then(all { assert(result == "en-to-ja"), step })
    .then(all { assert(result == "valid"), step })
    .then(all { assert(result == "missing"), step })
}
