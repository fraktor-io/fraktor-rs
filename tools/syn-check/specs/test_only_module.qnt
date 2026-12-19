// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// #1780. The declarations that load one kernel file, in source order, and whether cfg-std-forbid
// treats the file as built only with tests. Each declaration names where its cfg sits:
// on the `mod x;` item, on the enclosing inline module (outer or inner attribute), as the
// declaring file's `#![cfg(test)]`, on the sibling hook that loads the declaring test file
// (`#[cfg(test)] #[path = "x_test.rs"] mod tests;`, so the exemption follows the chain), as
// `cfg(any(test, feature = ..))`, a macro call that may expand to the declaration (`macro` in
// code built without tests, `testMacro` in a test file reached through a `cfg(test)` hook), or
// nowhere, or as a production declaration the rule resolves only partly: a `#[path]` in a sibling
// file (`siblingPath`), a `mod x;` in a file loaded by `#[path]` (`pathLoaded`), a `#[path]` with
// `..` (`parentPath`), or a `path` in `cfg_attr` (`cfgAttrPath`). A macro call is
// speculative: the expansion is not read, so it never counts as the one declaration that a
// test-only file needs.
module test_only_module {
  pure val GATES = Set("item", "inline", "innerInline", "file", "hook", "anyTest", "macro", "testMacro", "siblingPath", "pathLoaded", "parentPath", "cfgAttrPath", "none")
  pure val MAX_DECLS = 3

  var decls: List[str]
  var exempt: bool

  pure def gatedByCfg(gate: str): bool = Set("item", "inline", "innerInline", "file", "hook", "testMacro").contains(gate)
  pure def speculative(gate: str): bool = Set("macro", "testMacro").contains(gate)
  pure def testOnly(ds: List[str]): bool =
    ds.foldl(false, (real, d) => real or not(speculative(d))) and ds.foldl(true, (gated, d) => gated and gatedByCfg(d))

  action observe(ds: List[str]): bool = all { decls' = ds, exempt' = testOnly(ds) }
  // Another declaration of the same file, after the ones already there.
  action declare(gate: str): bool = observe(decls.append(gate))
  // A new file with one declaration.
  action restart(gate: str): bool = observe([gate])

  action init = observe([])
  action step = {
    nondet gate = GATES.oneOf()
    any {
      all { decls.length() < MAX_DECLS, declare(gate) },
      restart(gate),
    }
  }

  pure def reversed(ds: List[str]): List[str] = ds.foldl([], (acc, d) => [d].concat(acc))

  val invariant = all {
    exempt == testOnly(decls),
    exempt implies decls.length() > 0,
    decls.foldl(true, (onlyMacros, d) => onlyMacros and speculative(d)) implies not(exempt),
    decls.indices().exists(i => not(gatedByCfg(decls[i]))) implies not(exempt),
    testOnly(reversed(decls)) == exempt,
  }

  run declarationsTest = init.expect(not(exempt))
    .then(declare("item")).expect(exempt)
    .then(declare("none")).expect(not(exempt))
    .then(restart("inline")).expect(exempt)
    .then(declare("innerInline")).expect(exempt)
    .then(declare("file")).expect(exempt)
    .then(restart("anyTest")).expect(not(exempt))
    .then(restart("file")).expect(exempt)
    .then(declare("anyTest")).expect(not(exempt))
    .then(restart("none")).expect(not(exempt))
    .then(declare("item")).expect(not(exempt))
    .then(restart("hook")).expect(exempt)
    .then(declare("anyTest")).expect(not(exempt))
    .then(restart("item")).expect(exempt)
    .then(declare("macro")).expect(not(exempt))
    .then(restart("hook")).expect(exempt)
    .then(declare("hook")).expect(exempt)
    .then(restart("testMacro")).expect(not(exempt))
    .then(declare("item")).expect(exempt)
    .then(restart("inline")).expect(exempt)
    .then(declare("siblingPath")).expect(not(exempt))
    .then(restart("inline")).expect(exempt)
    .then(declare("pathLoaded")).expect(not(exempt))
    .then(restart("inline")).expect(exempt)
    .then(declare("parentPath")).expect(not(exempt))
    .then(restart("inline")).expect(exempt)
    .then(declare("cfgAttrPath")).expect(not(exempt))
}
