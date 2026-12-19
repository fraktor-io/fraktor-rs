// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Whether the local Rust preflight skips its stages for a documentation-only change (#1656).
module scope_select {
  // The facts the CLI reads from the changed paths, matching selection_scope_domain::Change:
  // `changed` is whether any path changed, and `docs` is whether every changed path is a
  // documentation path (true for an empty change, which the CLI then rejects on `changed`).
  type Change = { changed: bool, docs: bool }

  pure def verdict(c: Change): str =
    if (c.changed and c.docs) "docs-only" else "regular"

  pure def change(changed: bool, docs: bool): Change = { changed: changed, docs: docs }

  // A change the CLI can meet: no path is both absent and present.
  pure def realness(c: Change): bool = true

  pure val cases = [
    // A documentation-only change: examples/README.md alone or README.md alone.
    change(true, true),
    // A change naming a Rust path: Rust alone.
    change(true, false),
    // Documentation and a Rust path together.
    change(true, false),
    // A change with no documentation path (for example website/package.json).
    change(true, false),
    // An empty change is never documentation-only, even though every present path is documentation.
    change(false, true),
    // An empty change with no documentation path.
    change(false, false),
  ]

  var index: int
  var current: Change
  var result: str

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = verdict(cases[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rule, stated without the decision order of `verdict`: a documentation-only
  // change is exactly a change that has paths and whose every path is documentation.
  val isDocsOnly = current.changed and current.docs
  val covered = Set(true, false).forall(d => cases.indices().exists(i => (verdict(cases[i]) == "docs-only") == d))
  val safe = and {
    covered,
    realness(current),
    ((result == "docs-only") == isDocsOnly),
  }

  run verdictsTest = init.expect(result == "docs-only")
    .then(step).expect(result == "regular")
    .then(step).expect(result == "regular")
    .then(step).expect(result == "regular")
    .then(step).expect(result == "regular")
    .then(step).expect(result == "regular")
}
