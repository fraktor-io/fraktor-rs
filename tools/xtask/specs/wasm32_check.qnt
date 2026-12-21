// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// The verdict `xtask wasm32-check` gives one workspace package in one feature mode (#1711).
module wasm32_check {
  // The facts the CLI reads: the role the words of the package name give it ("none" when the name
  // has no known shape), the feature mode, whether the normal dependency graph of that mode on
  // wasm32 holds another package whose role is a host adaptor, and whether it reaches `zstd-sys`
  // (native C compilation for wasm32, #2013).
  type Package = { role: str, mode: str, reachesHost: bool, reachesNativeC: bool }

  pure val roles = Set("layer", "adaptor", "host-adaptor", "testkit", "bundle", "none")

  pure def verdict(p: Package): str =
    if (p.role == "none") "unclassified"
    else if (p.role == "layer") "check"
    else if (p.role == "host-adaptor") "host-adaptor"
    else if (p.role == "adaptor") (if (p.reachesNativeC) "native-c" else "check")
    else if (p.role == "testkit") (
      if (p.reachesHost) "host-testkit"
      else if (p.reachesNativeC) "native-c"
      else "check"
    )
    else if (p.mode == "default" and p.reachesHost) "host-bundle"
    else if (p.reachesNativeC) "native-c"
    else "check"

  pure def package(role: str, mode: str, reachesHost: bool, reachesNativeC: bool): Package =
    { role: role, mode: mode, reachesHost: reachesHost, reachesNativeC: reachesNativeC }

  // Every role, mode, host-adaptor reachability and native-C (`zstd-sys`) reachability: the first
  // eight cover every verdict (including a bundle whose default mode reaches a host adaptor, one
  // whose default mode does not, a native-C adaptor, and a bundle without default features that
  // reaches both a host adaptor and `zstd-sys`, as in `fraktor-stream`).
  pure val cases = [
    package("layer", "no-default", false, false),
    package("bundle", "default", true, false),
    package("host-adaptor", "no-default", false, false),
    package("testkit", "default", true, false),
    package("none", "no-default", false, false),
    package("bundle", "default", false, false),
    package("adaptor", "no-default", false, true),
    package("bundle", "no-default", true, true),
    package("layer", "no-default", false, true),
    package("layer", "no-default", true, false),
    package("layer", "no-default", true, true),
    package("layer", "default", false, false),
    package("layer", "default", false, true),
    package("layer", "default", true, false),
    package("layer", "default", true, true),
    package("adaptor", "no-default", false, false),
    package("adaptor", "no-default", true, false),
    package("adaptor", "no-default", true, true),
    package("adaptor", "default", false, false),
    package("adaptor", "default", false, true),
    package("adaptor", "default", true, false),
    package("adaptor", "default", true, true),
    package("host-adaptor", "no-default", false, true),
    package("host-adaptor", "no-default", true, false),
    package("host-adaptor", "no-default", true, true),
    package("host-adaptor", "default", false, false),
    package("host-adaptor", "default", false, true),
    package("host-adaptor", "default", true, false),
    package("host-adaptor", "default", true, true),
    package("testkit", "no-default", false, false),
    package("testkit", "no-default", false, true),
    package("testkit", "no-default", true, false),
    package("testkit", "no-default", true, true),
    package("testkit", "default", false, false),
    package("testkit", "default", false, true),
    package("testkit", "default", true, true),
    package("bundle", "no-default", false, false),
    package("bundle", "no-default", false, true),
    package("bundle", "no-default", true, false),
    package("bundle", "default", false, true),
    package("bundle", "default", true, true),
    package("none", "no-default", false, true),
    package("none", "no-default", true, false),
    package("none", "no-default", true, true),
    package("none", "default", false, false),
    package("none", "default", false, true),
    package("none", "default", true, false),
    package("none", "default", true, true),
  ]

  var index: int
  var current: Package
  var result: str

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = verdict(cases[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rule, stated without the decision order of `verdict`: a package with no role gets no
  // verdict but `unclassified`; layers always compile; host adaptors never do; a testkit is
  // excluded as `host-testkit` when it reaches a host adaptor; a bundle in default mode is
  // excluded as `host-bundle` when it reaches a host adaptor; outside layers and host exclusions,
  // an adaptor, testkit or bundle reaching `zstd-sys` is excluded as `native-c` (#2013).
  val mustCheck = or {
    current.role == "layer",
    current.role == "adaptor" and not(current.reachesNativeC),
    current.role == "testkit" and not(current.reachesHost) and not(current.reachesNativeC),
    current.role == "bundle" and not(current.mode == "default" and current.reachesHost) and not(current.reachesNativeC),
  }
  val nativeCExcluded = and {
    current.reachesNativeC,
    or {
      current.role == "adaptor",
      current.role == "testkit" and not(current.reachesHost),
      current.role == "bundle" and not(current.mode == "default" and current.reachesHost),
    },
  }
  val covered = Set("check", "host-adaptor", "host-testkit", "host-bundle", "native-c", "unclassified")
    .forall(v => cases.indices().exists(i => verdict(cases[i]) == v))
  val exhaustive = roles.forall(r => Set("no-default", "default").forall(m => Set(false, true).forall(h =>
    Set(false, true).forall(c =>
      cases.indices().exists(i => cases[i] == package(r, m, h, c))
    )
  )))
  val safe = and {
    covered,
    exhaustive,
    roles.contains(current.role),
    (result == "unclassified") == (current.role == "none"),
    (result == "check") == mustCheck,
    (result == "host-adaptor") == (current.role == "host-adaptor"),
    (result == "host-testkit") == (current.role == "testkit" and current.reachesHost),
    (result == "host-bundle") == (current.role == "bundle" and current.mode == "default" and current.reachesHost),
    (result == "native-c") == nativeCExcluded,
  }

  run verdictsTest = init
    .then(all { assert(result == "check"), step })
    .then(all { assert(result == "host-bundle"), step })
    .then(all { assert(result == "host-adaptor"), step })
    .then(all { assert(result == "host-testkit"), step })
    .then(all { assert(result == "unclassified"), step })
    .then(all { assert(result == "check"), step })
    .then(all { assert(result == "native-c"), step })
    .then(all { assert(result == "native-c"), step })
}
