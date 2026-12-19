// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// #1808. Where a `mod leaf;` item reads its file from, as rustc does: the directory of the file it
// is in, or the directory named after that file. A file is loaded by its name (`mod host;` reading
// `host.rs`) or by `#[path]`; the item may have its own `#[path]`.
module module_file {
  pure val LOADS = Set("byName", "byPath")

  var loaded: str
  var hasPath: bool
  var readsOwnDir: bool

  pure def ownDir(load: str, path: bool): bool = path or load != "byName"

  action observe(load: str, path: bool): bool = all {
    loaded' = load, hasPath' = path, readsOwnDir' = ownDir(load, path),
  }

  action init = observe("byName", false)
  action step = {
    nondet load = LOADS.oneOf()
    nondet path = Bool.oneOf()
    observe(load, path)
  }

  val invariant = all {
    hasPath implies readsOwnDir,
    loaded == "byPath" implies readsOwnDir,
    (loaded == "byName" and not(hasPath)) implies not(readsOwnDir),
  }

  run resolutionTest = init.expect(not(readsOwnDir))
    .then(observe("byName", true)).expect(readsOwnDir)
    .then(observe("byPath", false)).expect(readsOwnDir)
    .then(observe("byPath", true)).expect(readsOwnDir)
    .then(observe("byName", false)).expect(not(readsOwnDir))
}
