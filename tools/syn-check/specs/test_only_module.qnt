// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// #1780. The declarations that load one kernel file, in source order, and whether cfg-std-forbid
// treats the file as built only with tests. Each declaration names where its cfg sits:
// on the `mod x;` item, on the enclosing inline module (outer or inner attribute), as the
// declaring file's `#![cfg(test)]`, as `cfg(any(test, feature = ..))`, or nowhere.
module test_only_module {
  pure val GATES = Set("item", "inline", "innerInline", "file", "anyTest", "none")
  pure val MAX_DECLS = 3

  var decls: List[str]
  var exempt: bool

  pure def gatedByCfg(gate: str): bool = Set("item", "inline", "innerInline", "file").contains(gate)
  pure def testOnly(ds: List[str]): bool = ds.length() > 0 and ds.foldl(true, (gated, d) => gated and gatedByCfg(d))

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
}
