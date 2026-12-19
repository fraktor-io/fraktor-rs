// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Which files of a package count toward the flat limit (20). Five directories: the package
// root, its `src`, a module directory `src/inner`, `src/inner/src`, which is not a package's
// `src`, and `other`, a direct child of the package that is not `src`. Each holds `plain`
// ordinary leaves, `exempt` crate roots (only the package root and `src` have any), and `named`
// files that carry a crate-root name in a position where Cargo does not treat them as one.
// Crate roots are the package root's `build.rs` and `src`'s `lib.rs` and `main.rs`. So `lib.rs`
// and `main.rs` in the package root, `build.rs` in `src`, and all three names in `src/inner`,
// `src/inner/src` and `other` count.
module cohesion_leaf {
  pure val LIMIT = 20
  pure val DIRS = Set("pkg", "src", "inner", "deep", "other")

  type Dir = { plain: int, exempt: int, named: int }
  var pkg: Dir
  var src: Dir
  var inner: Dir
  var deep: Dir
  var other: Dir
  var event: str
  var pkgVerdict: str
  var srcVerdict: str
  var innerVerdict: str
  var deepVerdict: str
  var otherVerdict: str

  pure def verdict(d: Dir): str = if (d.plain + d.named > LIMIT) "overflow" else "clean"
  pure def maxExempt(name: str): int = if (name == "pkg") 1 else if (name == "src") 2 else 0
  pure def maxNamed(name: str): int = if (name == "pkg") 2 else if (name == "src") 1 else 3

  def dir(name: str): Dir =
    if (name == "pkg") pkg else if (name == "src") src else if (name == "inner") inner else if (name == "deep") deep else other

  action observe(name: str, p: Dir, s: Dir, i: Dir, d: Dir, o: Dir): bool = all {
    pkg' = p, src' = s, inner' = i, deep' = d, other' = o, event' = name,
    pkgVerdict' = verdict(p), srcVerdict' = verdict(s), innerVerdict' = verdict(i), deepVerdict' = verdict(d),
    otherVerdict' = verdict(o),
  }
  action change(event: str, name: str, d: Dir): bool = all {
    d.plain >= 0, d.plain <= LIMIT + 1,
    d.exempt >= 0, d.exempt <= maxExempt(name),
    d.named >= 0, d.named <= maxNamed(name),
    observe(
      event,
      if (name == "pkg") d else pkg,
      if (name == "src") d else src,
      if (name == "inner") d else inner,
      if (name == "deep") d else deep,
      if (name == "other") d else other,
    ),
  }

  // Every directory starts at the limit: the package root and `src` hold their crate roots on
  // top of 20 leaves; `src/inner`, `src/inner/src` and `other` hold 19 leaves and a `lib.rs`.
  action init = observe(
    "init",
    { plain: LIMIT, exempt: 1, named: 0 },
    { plain: LIMIT, exempt: 2, named: 0 },
    { plain: LIMIT - 1, exempt: 0, named: 1 },
    { plain: LIMIT - 1, exempt: 0, named: 1 },
    { plain: LIMIT - 1, exempt: 0, named: 1 },
  )
  action addLeaf(name: str): bool = change("addLeaf", name, dir(name).with("plain", dir(name).plain + 1))
  action removeLeaf(name: str): bool = change("removeLeaf", name, dir(name).with("plain", dir(name).plain - 1))
  action addRoot(name: str): bool = change("addRoot", name, dir(name).with("exempt", dir(name).exempt + 1))
  action removeRoot(name: str): bool = change("removeRoot", name, dir(name).with("exempt", dir(name).exempt - 1))
  action addNamed(name: str): bool = change("addNamed", name, dir(name).with("named", dir(name).named + 1))
  action removeNamed(name: str): bool = change("removeNamed", name, dir(name).with("named", dir(name).named - 1))

  action step = {
    nondet name = DIRS.oneOf()
    any { addLeaf(name), removeLeaf(name), addRoot(name), removeRoot(name), addNamed(name), removeNamed(name) }
  }

  val crateRootsNeverCount = DIRS.forall(name => dir(name).exempt == 0 or verdict(dir(name)) == verdict(dir(name).with("exempt", 0)))
  val bounded = DIRS.forall(name => all {
    dir(name).plain >= 0, dir(name).exempt >= 0, dir(name).exempt <= maxExempt(name),
    dir(name).named >= 0, dir(name).named <= maxNamed(name),
  })
  val invariant = all { crateRootsNeverCount, bounded }

  run atLimitTest = init.expect(all {
    pkgVerdict == "clean", srcVerdict == "clean", innerVerdict == "clean", deepVerdict == "clean", otherVerdict == "clean",
  })
  run srcOverTest = init.then(addLeaf("src")).expect(srcVerdict == "overflow")
  run srcRootsTest = init.then(removeRoot("src")).then(removeRoot("src")).then(addRoot("src"))
    .expect(srcVerdict == "clean")
  run pkgOverTest = init.then(addLeaf("pkg")).then(removeRoot("pkg")).expect(pkgVerdict == "overflow")
  // `lib.rs` in the package root is not a crate root.
  run pkgLibTest = init.then(addNamed("pkg")).expect(pkgVerdict == "overflow")
  // `build.rs` in `src` is not a crate root.
  run srcBuildTest = init.then(addNamed("src")).expect(srcVerdict == "overflow")
  run innerRootCountsTest = init.then(addNamed("inner")).expect(innerVerdict == "overflow")
  // A directory named `src` below a module directory is not a package's `src`.
  run deepSrcTest = init.then(addNamed("deep")).expect(deepVerdict == "overflow")
  run innerBoundaryTest = init.then(removeNamed("inner")).then(addLeaf("inner")).then(all { innerVerdict == "clean", addLeaf("inner") })
    .expect(innerVerdict == "overflow")
  run extractTest = init.then(addLeaf("src")).then(removeLeaf("src")).expect(srcVerdict == "clean")
  // A direct child of the package other than `src` is no package `src`: `main.rs` there counts.
  run otherTest = init.then(addNamed("other")).expect(otherVerdict == "overflow")
  // `main.rs` in the package root counts.
  run pkgMainTest = init.then(removeLeaf("pkg")).then(addNamed("pkg")).then(all { pkgVerdict == "clean", addNamed("pkg") })
    .expect(pkgVerdict == "overflow")
  // `build.rs` outside the package root counts.
  run innerBuildTest = init.then(removeLeaf("inner")).then(addNamed("inner")).then(all { innerVerdict == "clean", addNamed("inner") })
    .expect(innerVerdict == "overflow")
  run deepBuildTest = init.then(removeLeaf("deep")).then(addNamed("deep")).then(all { deepVerdict == "clean", addNamed("deep") })
    .expect(deepVerdict == "overflow")
  run otherBuildTest = init.then(removeLeaf("other")).then(addNamed("other")).then(all { otherVerdict == "clean", addNamed("other") })
    .expect(otherVerdict == "overflow")
}
