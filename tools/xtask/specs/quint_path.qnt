// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module quint_path {
  // One `.github/workflows/ci.yml` line that runs `scripts/mbt_test_selection.py` (#1819).
  // `replaysQuint` is whether an MBT registration of mode `quint-connect` names the line's job and
  // step; `path` is "pinned" when the line starts with `PATH="$PWD/node_modules/.bin:$PATH" ` and
  // "inherited" otherwise.
  type Line = { replaysQuint: bool, path: str }

  pure def line(replaysQuint: bool, path: str): Line = { replaysQuint: replaysQuint, path: path }

  // What a runner provides after `npm ci`: only `node_modules/.bin/quint` (ubuntu-latest), or also
  // a global quint on PATH (the self-hosted image).
  pure val installs = Set("node-modules", "node-modules-and-global")

  // The quint the bare command `quint` of quint-connect runs: "pinned", "global" or "missing".
  pure def resolve(path: str, install: str): str =
    if (path == "pinned") "pinned" else if (install == "node-modules") "missing" else "global"

  pure def accepted(l: Line): bool = not(l.replaysQuint) or installs.forall(i => resolve(l.path, i) == "pinned")

  pure val cases = [
    // `Workflow replays` of check-tests after #1819.
    line(true, "pinned"),
    // `Workflow replays` of check-tests before #1819.
    line(true, "inherited"),
    // A selection line whose step has no quint-connect registration.
    line(false, "inherited"),
    line(false, "pinned"),
  ]

  var index: int
  var current: Line
  // The quint the line runs on ubuntu-latest and on the self-hosted image.
  var hosted: str
  var selfHosted: str
  var result: bool

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    hosted' = resolve(cases[i].path, "node-modules"),
    selfHosted' = resolve(cases[i].path, "node-modules-and-global"),
    result' = accepted(cases[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rule, stated without `resolve`: a line that replays Quint is accepted exactly when it puts
  // the pinned quint first on PATH.
  val pinnedPrefix = result == (not(current.replaysQuint) or current.path == "pinned")
  // An accepted replay line runs the pinned quint on both runner kinds.
  val sameQuint = (result and current.replaysQuint) implies (hosted == "pinned" and selfHosted == "pinned")
  // The #1819 line finds no quint on ubuntu-latest and the image's quint on the self-hosted pool.
  val inheritedShape = current.path == "inherited" implies (hosted == "missing" and selfHosted == "global")
  val covered = Set(true, false).forall(v => cases.indices().exists(i => accepted(cases[i]) == v))
  val safe = and {
    covered,
    pinnedPrefix,
    sameQuint,
    inheritedShape,
  }

  run pathTest = init
    .then(all { assert(result), step })
    .then(all { assert(not(result)), step })
    .then(all { assert(result), step })
    .then(all { assert(result), step })
}
