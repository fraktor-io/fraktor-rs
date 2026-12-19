// SPDX-License-Identifier: Apache-2.0
// Which files of a cargo build output `xtask wasm deps` lists for the #751 registration replay,
// and whether the listing passes (#1718). Each state is a build output of one line that names one
// file.
module wasm_deps {
  // The facts the CLI reads about the file: the line's `reason` is `compiler-artifact`, the name
  // ends in `.rlib`, and the path has `/<target>/` as a component.
  type File = { compilerArtifact: bool, rlib: bool, forTarget: bool }

  pure def listed(f: File): bool = f.compilerArtifact and f.rlib and f.forTarget

  // A build output whose only file is not listed names no rlib for the target, and fails.
  pure def outcome(anyListed: bool): str = if (anyListed) "listed" else "no-rlib"

  pure def file(compilerArtifact: bool, rlib: bool, forTarget: bool): File = {
    compilerArtifact: compilerArtifact, rlib: rlib, forTarget: forTarget,
  }

  pure val cases = [
    file(true, true, true),
    file(true, true, false),
    file(true, false, true),
    file(false, true, true),
    file(true, false, false),
    file(false, true, false),
    file(false, false, true),
    file(false, false, false),
    file(true, true, true),
  ]

  var index: int
  var current: File
  var result: str

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = outcome(listed(cases[i])),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rule, stated per fact: a host file, a non-rlib and a line that is not a compiler artifact
  // are each never listed, and every rlib cargo built for the target is.
  val safe = and {
    Set("listed", "no-rlib").forall(v => cases.indices().exists(i => outcome(listed(cases[i])) == v)),
    not(current.forTarget) implies result == "no-rlib",
    not(current.rlib) implies result == "no-rlib",
    not(current.compilerArtifact) implies result == "no-rlib",
    (current.compilerArtifact and current.rlib and current.forTarget) implies result == "listed",
  }

  run listingTest = init
    .then(all { assert(result == "listed"), step })
    .then(all { assert(result == "no-rlib"), step })
    .then(all { assert(result == "no-rlib"), step })
    .then(all { assert(result == "no-rlib"), step })
}
