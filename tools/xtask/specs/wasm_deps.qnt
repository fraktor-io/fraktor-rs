// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Which files of a cargo build output `xtask wasm deps` lists for the #751 registration replay,
// which of their directories it prints, and whether the listing passes (#1718). Each state is a
// build output of a few files. A directory is a list of path components, and `T` stands for the
// target.
module wasm_deps {
  // One file a line of the build output names: whether the line is a compiler artifact, the
  // components of the file's directory, and what follows the name's first dot.
  type File = { artifact: bool, dir: List[str], ext: str }

  // The name ends in `.rlib`: `rlib.d` only contains it, and `rmeta` is metadata.
  pure def rlib(f: File): bool = f.ext == "rlib"

  // The directory has the target as a whole component; `T-extra` only starts with it.
  pure def forTarget(f: File): bool = f.dir.indices().exists(i => f.dir[i] == "T")

  pure def listed(f: File): bool = f.artifact and rlib(f) and forTarget(f)

  // The directories printed: one per distinct directory of a listed file.
  pure def printed(files: List[File]): Set[List[str]] =
    files.indices().filter(i => listed(files[i])).map(i => files[i].dir)

  pure def outcome(files: List[File]): str = if (printed(files).size() > 0) "listed" else "no-rlib"

  pure val target = ["r", "target", "T", "debug", "build", "spin", "out"]
  pure val other = ["r", "target", "T", "debug", "build", "port", "out"]
  pure val host = ["r", "target", "debug", "build", "syn", "out"]
  pure val prefix = ["r", "target", "T-extra", "debug", "build", "spin", "out"]

  pure def file(artifact: bool, dir: List[str], ext: str): File = { artifact: artifact, dir: dir, ext: ext }

  pure val cases = [
    [file(true, target, "rlib"), file(true, other, "rlib"), file(true, host, "rlib")],
    [file(true, target, "rlib"), file(true, target, "rlib"), file(true, target, "rmeta")],
    [file(true, target, "rlib.d"), file(true, prefix, "rlib"), file(false, other, "rlib")],
    [file(true, other, "rlib"), file(true, target, "rlib"), file(true, other, "rlib")],
    [file(true, host, "rlib"), file(true, target, "rmeta"), file(false, target, "rlib")],
    [file(true, prefix, "rlib"), file(true, target, "rlib"), file(true, target, "rlib.d")],
    [file(false, target, "rlib"), file(false, other, "rlib"), file(true, other, "rlib")],
    [file(true, target, "rlib.d"), file(true, other, "rmeta"), file(true, prefix, "rlib")],
    [file(true, target, "rlib"), file(true, other, "rlib"), file(true, target, "rlib")],
  ]

  var index: int
  var current: List[File]
  var result: str
  var dirs: Set[List[str]]

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = outcome(cases[i]),
    dirs' = printed(cases[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rule, stated per file and per directory: a printed directory belongs to a listed file, the
  // directory of every listed file is printed, a host file, a non-rlib and a non-artifact are never
  // listed, and the listing passes exactly when it prints something.
  val safe = and {
    Set("listed", "no-rlib").forall(v => cases.indices().exists(i => outcome(cases[i]) == v)),
    dirs.forall(d => current.indices().exists(i => listed(current[i]) and current[i].dir == d)),
    current.indices().forall(i => listed(current[i]) implies dirs.contains(current[i].dir)),
    current.indices().forall(i => not(current[i].dir.indices().exists(k => current[i].dir[k] == "T"))
      implies not(listed(current[i]))),
    current.indices().forall(i => current[i].ext != "rlib" implies not(listed(current[i]))),
    current.indices().forall(i => not(current[i].artifact) implies not(listed(current[i]))),
    (result == "listed") == (dirs.size() > 0),
  }

  run listingTest = init
    .then(all { assert(result == "listed" and dirs.size() == 2), step })
    .then(all { assert(result == "listed" and dirs.size() == 1), step })
    .then(all { assert(result == "no-rlib"), step })
    .then(all { assert(result == "listed" and dirs.size() == 2), step })
    .then(all { assert(result == "no-rlib"), step })
}
