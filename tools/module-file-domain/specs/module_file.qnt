// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// #1808. Two decisions of cfg-std-forbid. `read`: where a `mod leaf;` item reads its file from, as
// rustc does: the directory of the file it is in, or the directory named after that file. A file
// is loaded by its name (`mod host;` reading `host.rs`) or by `#[path]`; the item may have its own
// `#[path]`. `verdict`: whether a file is built only with tests, from whether each `mod` item that
// loads it is under `cfg(test)`; a crate root never is.
module module_file {
  pure val LOADS = Set("byName", "byPath")
  pure val GATED = Set([], [true], [false], [true, true], [true, false], [false, true])

  var kind: str
  var loaded: str
  var hasPath: bool
  var readsOwnDir: bool
  var crateRoot: bool
  var gated: List[bool]
  var testOnly: bool

  pure def ownDir(load: str, path: bool): bool = path or load != "byName"
  pure def verdictOf(root: bool, gs: List[bool]): bool =
    not(root) and gs.length() > 0 and gs.foldl(true, (every, g) => every and g)

  action observe(load: str, path: bool): bool = all {
    kind' = "read", loaded' = load, hasPath' = path, readsOwnDir' = ownDir(load, path),
    crateRoot' = crateRoot, gated' = gated, testOnly' = testOnly,
  }

  action decide(root: bool, gs: List[bool]): bool = all {
    kind' = "verdict", loaded' = loaded, hasPath' = hasPath, readsOwnDir' = readsOwnDir,
    crateRoot' = root, gated' = gs, testOnly' = verdictOf(root, gs),
  }

  action init = all {
    kind' = "read", loaded' = "byName", hasPath' = false, readsOwnDir' = false,
    crateRoot' = false, gated' = [], testOnly' = false,
  }
  action step = any {
    nondet load = LOADS.oneOf()
    nondet path = Bool.oneOf()
    observe(load, path),
    nondet root = Bool.oneOf()
    nondet gs = GATED.oneOf()
    decide(root, gs),
  }

  val invariant = all {
    hasPath implies readsOwnDir,
    loaded == "byPath" implies readsOwnDir,
    (loaded == "byName" and not(hasPath)) implies not(readsOwnDir),
    testOnly == verdictOf(crateRoot, gated),
    crateRoot implies not(testOnly),
    gated.indices().exists(i => not(gated[i])) implies not(testOnly),
  }

  run resolutionTest = init.expect(not(readsOwnDir))
    .then(observe("byName", true)).expect(readsOwnDir)
    .then(observe("byPath", false)).expect(readsOwnDir)
    .then(observe("byPath", true)).expect(readsOwnDir)
    .then(observe("byName", false)).expect(not(readsOwnDir))

  run verdictTest = init
    .then(decide(false, [true])).expect(testOnly)
    .then(decide(false, [true, false])).expect(not(testOnly))
    .then(decide(true, [true])).expect(not(testOnly))
    .then(decide(false, [])).expect(not(testOnly))
    .then(decide(false, [false, true])).expect(not(testOnly))
}
